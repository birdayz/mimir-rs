//! Flag registration and ring-disabled handler parity.
//!
//! Ported from github.com/grafana/mimir/pkg/util/validation/exporter/exporter.go
//! and ring.go.

use mimir_config::flags::FlagSet;
use mimir_overrides_exporter::Config;

#[derive(Default)]
struct Wrap {
    cfg: Config,
}

#[test]
fn registered_flags_match_go_flag_names() {
    let mut flags: FlagSet<Wrap> = FlagSet::new();
    let cfg = Config::default();
    cfg.register_flags(&mut flags, |w| &w.cfg, |w| &mut w.cfg);
    let mut names: Vec<String> = flags.flag_names().map(str::to_string).collect::<Vec<_>>();
    names.sort();
    assert_eq!(
        names,
        vec![
            "overrides-exporter.enabled-metrics",
            "overrides-exporter.ring.auto-forget-unhealthy-periods",
            "overrides-exporter.ring.consul.acl-token",
            "overrides-exporter.ring.consul.cas-retry-delay",
            "overrides-exporter.ring.consul.client-timeout",
            "overrides-exporter.ring.consul.consistent-reads",
            "overrides-exporter.ring.consul.hostname",
            "overrides-exporter.ring.consul.watch-burst-size",
            "overrides-exporter.ring.consul.watch-rate-limit",
            "overrides-exporter.ring.enabled",
            "overrides-exporter.ring.etcd.dial-timeout",
            "overrides-exporter.ring.etcd.endpoints",
            "overrides-exporter.ring.etcd.max-retries",
            "overrides-exporter.ring.etcd.password",
            "overrides-exporter.ring.etcd.tls-ca-path",
            "overrides-exporter.ring.etcd.tls-cert-path",
            "overrides-exporter.ring.etcd.tls-cipher-suites",
            "overrides-exporter.ring.etcd.tls-enabled",
            "overrides-exporter.ring.etcd.tls-insecure-skip-verify",
            "overrides-exporter.ring.etcd.tls-key-path",
            "overrides-exporter.ring.etcd.tls-min-version",
            "overrides-exporter.ring.etcd.tls-server-name",
            "overrides-exporter.ring.etcd.username",
            "overrides-exporter.ring.heartbeat-period",
            "overrides-exporter.ring.heartbeat-timeout",
            "overrides-exporter.ring.instance-addr",
            "overrides-exporter.ring.instance-enable-ipv6",
            "overrides-exporter.ring.instance-id",
            "overrides-exporter.ring.instance-interface-names",
            "overrides-exporter.ring.instance-port",
            "overrides-exporter.ring.multi.mirror-enabled",
            "overrides-exporter.ring.multi.mirror-timeout",
            "overrides-exporter.ring.multi.primary",
            "overrides-exporter.ring.multi.secondary",
            "overrides-exporter.ring.prefix",
            "overrides-exporter.ring.store",
            "overrides-exporter.ring.wait-stability-max-duration",
            "overrides-exporter.ring.wait-stability-min-duration",
        ]
    );
}
