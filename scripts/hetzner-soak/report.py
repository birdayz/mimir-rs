#!/usr/bin/env python3
"""Render a Markdown report from an extracted soak out/ directory (see collect.sh)."""
import json
import os
import sys

D = sys.argv[1]
MB = 1 / 1048576
FENCE = "`" * 3


def J(p):
    try:
        with open(os.path.join(D, p)) as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def T(p):
    try:
        with open(os.path.join(D, p)) as f:
            return f.read()
    except OSError:
        return ""


def prom(n):
    return ((J("prom/" + n + ".json") or {}).get("data") or {}).get("result") or []


def by_job(n, scale=1.0):
    return {r["metric"]["job"]: float(r["value"][1]) * scale for r in prom(n) if r["metric"].get("job") and r["metric"].get("component")}


def by_name(n, scale=1.0):
    return {r["metric"]["name"]: float(r["value"][1]) * scale for r in prom(n) if r["metric"].get("name")}


def f(x, d=0):
    return "-" if x is None or x != x else f"{x:.{d}f}"


def block(text):
    return FENCE + "\n" + text.rstrip("\n") + "\n" + FENCE + "\n"


cpu, rss_avg, rss_max = by_job("cpu_cores"), by_job("rss_avg", MB), by_job("rss_max", MB)
rss_2h, rss_end, fds = by_job("rss_at_2h", MB), by_job("rss_at_end", MB), by_job("fds_max")
ccpu, ws_max = by_name("c_cpu_cores"), by_name("c_ws_max", MB)
procs = [dict(zip(("n", "ip", "impl", "tgt"), l.split())) for l in T("procs.txt").split("\n") if l.strip()]
ts, te = int(T("t_start") or 0), int(T("t_write_end") or 0)
out = [f"# Mixed Go + Rust Mimir soak report\n\nWrite window: {ts} to {te} ({(te - ts) / 3600:.2f}h)\n"]

w = J("write/summary.json") or {}
q = J("query/summary.json") or {}
vdir = os.path.join(D, "verify")
verifies = [J("verify/" + fn) for fn in sorted(os.listdir(vdir))] if os.path.isdir(vdir) else []

# Verdict: the run fails on any wrong, missing or unexpected sample, missing readback pass, Go/Rust
# difference, query-tee mismatch, failed query or write, comparisons that did not run, and any
# container restart or OOM kill.
problems = []
if len(verifies) < 4:
    problems.append(f"{len(verifies)}/4 readback passes")
for v in verifies:
    t = v["total"]
    for key in ("wrong_value", "missing", "unexpected", "series_missing", "series_bad_labels"):
        if t[key]:
            problems.append(f"{v['name']}: {key}={t[key]}")
counters = q.get("counters") or {}
if not q.get("final"):
    problems.append("query driver did not finish (no final summary)")
matches = 0
for k, n in counters.items():
    if k.startswith("soak_direct_compare_total") and 'verdict="match"' in k:
        matches += n
    elif k.startswith("soak_direct_compare_total") and n:
        problems.append(f"{k}={n:g}")
    elif k.startswith("soak_query_total") and 'result="error"' in k and n:
        problems.append(f"{k}={n:g}")
if not matches:
    problems.append("no direct Go/Rust comparison matched")
tee_success = 0
for r in prom("tee_compared"):
    if r["metric"].get("result") == "success":
        tee_success += float(r["value"][1])
    elif float(r["value"][1]) > 0:
        problems.append(f"query-tee {r['metric'].get('route')} {r['metric'].get('result')}={r['value'][1]}")
if not tee_success:
    problems.append("no successful query-tee comparison")
# A restart also resets counters (query-tee's comparison counts, a Mimir process's metrics).
for line in T("containers.txt").splitlines():
    if " restarts=0 " not in line or "oom=true" in line:
        problems.append("container: " + line.split(" started=")[0])
failed_writes = (w.get("counters") or {}).get('soak_write_requests_total{result="failed"}', 0)
if failed_writes:
    problems.append(f"failed writes={failed_writes:g}")
out.append("**Verdict: " + ("PASS" if not problems else "FAIL") + "**" + "".join("\n- " + p for p in problems) + "\n")
# A 1h readback window is served by the store-gateways alone only if it ended more than
# query_ingesters_within (3h) before the readback started; the first one ends at ts + 1h.
tv = int(T("t_verify_start") or 0)
if not tv or tv - 3 * 3600 <= ts + 3600:
    out.append("Note: no readback window ended more than query_ingesters_within (3h) before the readback, so none was served by the store-gateways alone.\n")

out.append("## Writes\n\n" + block(json.dumps(w.get("counters"), indent=1, sort_keys=True) + "\nlatency " + json.dumps(w.get("latency"))))

out.append("## Queries (driver)\n\n" + block("\n".join(f"{k} {v:g}" for k, v in sorted((q.get("counters") or {}).items())) + f"\ndiffs_logged {q.get('diffs_logged')}"))
out.append("| key | n | p50 | p95 | p99 | max |\n|---|---:|---:|---:|---:|---:|")
for k, v in sorted((q.get("latency") or {}).items()):
    out.append(f"| {k} | {v['n']:.0f} | {v['p50']:.3f} | {v['p95']:.3f} | {v['p99']:.3f} | {v['max']:.3f} |")

out.append("\n## query-tee\n\n| route | result | count |\n|---|---|---:|")
for r in prom("tee_compared"):
    out.append(f"| {r['metric'].get('route')} | {r['metric'].get('result')} | {r['value'][1]} |")

out.append("\n## Readback verification\n\n| pass | expected | ok | wrong | missing | unexpected | uncertain | series missing | query errors | lost |\n|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
for v in verifies:
    t = v["total"]
    out.append(f"| {v['name']} | {t['expected_samples']} | {t['ok']} | {t['wrong_value']} | {t['missing']} | {t['unexpected']} | {t['uncertain_present']} | {t['series_missing']} | {t['query_errors']} | {v['lost']} |")

out.append("\n## Resources per process (over the write window)\n\n| process | impl | cores (proc) | cores (cgroup) | RSS avg MB | RSS peak MB | RSS @2h | RSS @end | cgroup WS peak MB | FDs max |\n|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
for p in procs:
    n = p["n"]
    out.append(f"| {n} | {p['impl']} | {f(cpu.get(n), 3)} | {f(ccpu.get(n), 3)} | {f(rss_avg.get(n))} | {f(rss_max.get(n))} | {f(rss_2h.get(n))} | {f(rss_end.get(n))} | {f(ws_max.get(n))} | {f(fds.get(n))} |")

out.append("\n### Rust vs Go by component\n\n| component | Go cores | Rust cores | CPU ratio | Go RSS peak | Rust RSS peak | RSS ratio | Go FDs | Rust FDs |\n|---|---:|---:|---:|---:|---:|---:|---:|---:|")
for c in dict.fromkeys(p["tgt"] for p in procs):
    def agg(impl, m, how=sum):
        vals = [m.get(p["n"], float("nan")) for p in procs if p["tgt"] == c and p["impl"] == impl]
        return how(vals) if vals else float("nan")
    gc, rc, gr, rr = agg("go", cpu), agg("rust", cpu), agg("go", rss_max, max), agg("rust", rss_max, max)
    out.append(f"| {c} | {f(gc, 3)} | {f(rc, 3)} | {f(gc / rc if rc else float('nan'), 2)}x | {f(gr)} | {f(rr)} | {f(gr / rr if rr else float('nan'), 2)}x | {f(agg('go', fds, max))} | {f(agg('rust', fds, max))} |")

out.append("\n## Health\n\n" + block(T("containers.txt") + "\n" + T("logcounts.txt")))
out.append("## Drain (docker stop -t 90)\n\n" + block(T("drain.txt")))
out.append("## Orchestrator log tail\n\n" + block("\n".join([l for l in T("run.log").split("\n") if l.startswith("[")][-20:])))
print("\n".join(out))
