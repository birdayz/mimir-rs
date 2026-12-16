//! metaconvert binary entrypoint.
//!
//! Ported from github.com/grafana/mimir/cmd/metaconvert/main.go.

fn main() {
    mimir_common::raise_nofile_rlimit();

    std::process::exit(mimir_metaconvert::run());
}
