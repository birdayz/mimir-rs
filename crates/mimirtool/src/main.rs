//! Ported from github.com/grafana/mimir/cmd/mimirtool/main.go.

fn main() {
    mimir_common::raise_nofile_rlimit();

    let mut argv = std::env::args();
    let argv0 = argv.next().unwrap_or_else(|| "mimirtool".to_string());
    let args: Vec<String> = argv.collect();
    std::process::exit(mimirtool::commands::main(&argv0, &args));
}
