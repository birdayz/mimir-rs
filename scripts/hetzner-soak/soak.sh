#!/usr/bin/env bash
# Mixed Go + Rust Mimir soak on one Hetzner Cloud server. See README.md.
#
#   soak.sh up      [--name N] [--rust-image IMG] [--go-image IMG] [--tee-image IMG] [--duration-s S] [--qps Q] [--type T] [--location L] [--ssh-key K]
#   soak.sh status  [--name N]
#   soak.sh fetch   [--name N] [--dest DIR]     # copies out.tgz and renders report.md
#   soak.sh down    [--name N]                  # deletes the server and its firewall
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
CMD="${1:-}"
shift || true

NAME=mimir-soak
RUST_IMAGE=""
# shellcheck source=../../UPSTREAM_MIMIR
source "$ROOT/UPSTREAM_MIMIR"
GO_IMAGE="grafana/mimir:$UPSTREAM_MIMIR_VERSION"
TEE_IMAGE="grafana/query-tee:$UPSTREAM_MIMIR_VERSION"
DUR_S=43200
QPS=2.0
TYPE=ccx43
LOCATION=fsn1
SSH_KEY=""
DEST=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --name) NAME="$2"; shift 2 ;;
    --rust-image) RUST_IMAGE="$2"; shift 2 ;;
    --go-image) GO_IMAGE="$2"; shift 2 ;;
    --tee-image) TEE_IMAGE="$2"; shift 2 ;;
    --duration-s) DUR_S="$2"; shift 2 ;;
    --qps) QPS="$2"; shift 2 ;;
    --type) TYPE="$2"; shift 2 ;;
    --location) LOCATION="$2"; shift 2 ;;
    --ssh-key) SSH_KEY="$2"; shift 2 ;;
    --dest) DEST="$2"; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done

if [[ -z "${HCLOUD_TOKEN:-}" && -f "${HOME}/hetzner_api_key" ]]; then
  HCLOUD_TOKEN="$(tr -d '[:space:]' < "${HOME}/hetzner_api_key")"
  export HCLOUD_TOKEN
fi

SSH_OPTS=(-o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10)
ip_of() { hcloud server ip "$NAME"; }
remote() { ssh "${SSH_OPTS[@]}" "root@$(ip_of)" "$@"; }

case "$CMD" in
  up)
    [[ "$DUR_S" -ge 900 ]] || { echo "--duration-s must be at least 900" >&2; exit 1; }
    [[ -n "$RUST_IMAGE" ]] || RUST_IMAGE="ghcr.io/birdayz/mimir-rs:$("$ROOT/scripts/build-version.sh")"
    # Only commits on main are published; fail before creating anything if the tag is missing.
    if [[ "$RUST_IMAGE" == ghcr.io/* ]]; then
      repo="${RUST_IMAGE#ghcr.io/}"; tag="${repo##*:}"; repo="${repo%:*}"
      token="$(curl -fsS "https://ghcr.io/token?scope=repository:$repo:pull" | sed 's/.*"token":"\([^"]*\)".*/\1/')"
      code="$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $token" \
        -H 'Accept: application/vnd.oci.image.index.v1+json,application/vnd.docker.distribution.manifest.list.v2+json' \
        "https://ghcr.io/v2/$repo/manifests/$tag")"
      [[ "$code" == 200 ]] || { echo "image $RUST_IMAGE not found (HTTP $code); pass --rust-image" >&2; exit 1; }
    fi
    if [[ -z "$SSH_KEY" ]]; then
      # The Hetzner key whose fingerprint matches a local public key.
      for pub in "$HOME"/.ssh/id_ed25519.pub "$HOME"/.ssh/id_ecdsa.pub "$HOME"/.ssh/id_rsa.pub; do
        [[ -f "$pub" ]] || continue
        fp="$(ssh-keygen -l -E md5 -f "$pub" | awk '{print $2}' | sed 's/^MD5://')"
        SSH_KEY="$(hcloud ssh-key list -o noheader -o columns=name,fingerprint | awk -v fp="$fp" '$2 == fp {print $1}')"
        [[ -n "$SSH_KEY" ]] && break
      done
      [[ -n "$SSH_KEY" ]] || { echo "no Hetzner SSH key matches ~/.ssh/id_*.pub; pass --ssh-key" >&2; exit 1; }
    fi
    echo "soak $NAME: rust=$RUST_IMAGE go=$GO_IMAGE tee=$TEE_IMAGE duration=${DUR_S}s qps=$QPS type=$TYPE"
    INIT="$(mktemp)"
    cat > "$INIT" <<'EOF'
#cloud-config
package_update: true
packages: [docker.io, docker-compose-v2, bc, jq]
runcmd:
  - systemctl enable --now docker
  - touch /var/lib/cloud/soak-ready
EOF
    hcloud firewall create --name "$NAME-fw" --label cluster=mimir-stress >/dev/null
    hcloud firewall add-rule "$NAME-fw" --direction in --protocol tcp --port 22 \
      --source-ips 0.0.0.0/0 --source-ips ::/0 >/dev/null
    hcloud server create --name "$NAME" --type "$TYPE" --image ubuntu-24.04 --location "$LOCATION" \
      --ssh-key "$SSH_KEY" --firewall "$NAME-fw" --label cluster=mimir-stress --user-data-from-file "$INIT" >/dev/null
    rm -f "$INIT"
    IP="$(ip_of)"
    ssh-keygen -R "$IP" >/dev/null 2>&1 || true
    for _ in $(seq 1 60); do
      remote test -f /var/lib/cloud/soak-ready 2>/dev/null && break
      sleep 10
    done
    DEPLOY="$(mktemp -d)"
    python3 "$HERE/gen.py" --out "$DEPLOY" --rust-image "$RUST_IMAGE" --go-image "$GO_IMAGE" --tee-image "$TEE_IMAGE"
    cp "$HERE"/{run.sh,collect.sh,cgexporter.py} "$DEPLOY/"
    cp -r "$ROOT/tests/soak-ctl" "$DEPLOY/soakctl-src"
    tar -C "$DEPLOY" -czf - . | remote 'mkdir -p /opt/soak && tar xzf - -C /opt/soak'
    rm -rf "$DEPLOY"
    remote "cd /opt/soak && docker run --rm -v /opt/soak/soakctl-src:/src -w /src -e CGO_ENABLED=0 golang:1.25 go build -o soakctl . \
      && mv soakctl-src/soakctl . && docker compose pull -q && chmod +x run.sh collect.sh \
      && systemd-run --unit=soak --setenv=DUR_S=$DUR_S --setenv=QPS=$QPS /opt/soak/run.sh"
    echo "started on $IP; follow with: $0 status --name $NAME"
    ;;
  status)
    remote 'cd /opt/soak/out 2>/dev/null || exit 1
      grep "^\[" run.log | tail -n 5
      echo "write failures: $(wc -l < write/failures.jsonl 2>/dev/null)"
      echo "query diffs logged: $(wc -l < query/diffs.jsonl 2>/dev/null)"
      tail -n 1 write.log | cut -c1-300
      ls verify 2>/dev/null; test -f /opt/soak/out.tgz && echo "DONE: out.tgz ready"' || true
    ;;
  fetch)
    DEST="${DEST:-$ROOT/target/hetzner-soak-$NAME}"
    mkdir -p "$DEST"
    scp "${SSH_OPTS[@]}" "root@$(ip_of):/opt/soak/out.tgz" "$DEST/out.tgz"
    tar xzf "$DEST/out.tgz" -C "$DEST"
    python3 "$HERE/report.py" "$DEST/out" > "$DEST/report.md"
    echo "report: $DEST/report.md"
    ;;
  down)
    hcloud server delete "$NAME" || true
    hcloud firewall delete "$NAME-fw" || true
    ;;
  *)
    sed -n '2,8p' "$0"
    exit 2
    ;;
esac
