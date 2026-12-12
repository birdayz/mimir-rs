//! metaconvert binary entrypoint.
//!
//! Ported from github.com/grafana/mimir/cmd/metaconvert/main.go.

fn main() {
    std::process::exit(mimir_metaconvert::run());
}
