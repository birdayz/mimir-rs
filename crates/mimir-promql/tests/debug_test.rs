mod common;
use common::*;
use mimir_promql::*;
#[test]
fn dbg() {
    let p = new_parser(Options::default());
    for q in [
        "sum(",
        "sum(rate(",
        "sum without(==)(some_metric)",
        "topk(some_metric,)",
    ] {
        let (e, err) = p.parse_expr(q);
        println!(
            "Q={q:?} e={:?} err={:?}",
            e.as_ref().map(|x| x.to_string()),
            err.err().map(|f| f
                .errors
                .0
                .iter()
                .map(|e| (e.err.clone(), e.position_range))
                .collect::<Vec<_>>())
        );
    }
    let cases = load("oracle_parse.json");
    for case in jarr(&cases) {
        let input = jstr(&case[0]);
        if input.starts_with("count by (__name__)") {
            let (e, err) = p.parse_expr(input);
            println!(
                "Q={input:?} e={:?} err={:?}",
                e.as_ref().map(|x| x.to_string()),
                err.err().map(|f| f
                    .errors
                    .0
                    .iter()
                    .map(|e| (e.err.clone(), e.position_range))
                    .collect::<Vec<_>>())
            );
        }
    }
}
