use mimir_promql::parse::Options;
use mimir_promql::Parser;

#[test]
fn smoke() {
    let p = mimir_promql::new_parser(Options::default());
    for q in [
        "1",
        "1h30m",
        "foo",
        "sum(foo)",
        "topk(5, foo)",
        "-Inf ^ 2",
        "foo[5m] offset 1m",
        "foo[1h:min_of(1m, 2m)]",
        "a - on() c",
        "foo[9.5e10]",
        "5m1h",
    ] {
        let (e, err) = p.parse_expr(q);
        println!(
            "Q={q:?} err={:?} expr={:?}",
            err.as_ref().err().map(|e| e.error_string()),
            e.as_ref().map(|e| e.to_string())
        );
    }
}
