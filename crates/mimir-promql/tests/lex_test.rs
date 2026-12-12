//! Ported from github.com/prometheus/prometheus/promql/parser/lex_test.go

mod common;

use common::*;
use mimir_promql::{Item, ItemType, Lexer};

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/lex_test.go::TestLexer
fn test_lexer() {
    let groups = load("oracle_lex.json");
    let groups = jarr(&groups);
    for group in groups {
        let name = jstr(&group[0]);
        let cases = jarr(&group[1]);
        for case in cases {
            let input_bytes = jstring_from_bytes(&case[4]);
            let input = String::from_utf8_lossy(&input_bytes).into_owned();
            let expected = jarr(&case[1]);
            let fail = jbool(&case[2]);
            let series_desc = jbool(&case[3]);
            let mut lex = Lexer::from_bytes(&input_bytes);
            lex.set_series_desc(series_desc);
            let mut got = Vec::new();
            let mut got_err = None;
            loop {
                let item = lex.next_item();
                if item.typ == ItemType::Eof {
                    break;
                }
                if item.typ == ItemType::Error && got_err.is_none() {
                    got_err = Some(item.val.clone());
                }
                got.push(item);
            }
            if fail {
                assert!(got_err.is_some(), "[{name}] {input:?}: expected lex error");
                continue;
            }
            assert_eq!(
                got.len(),
                expected.len(),
                "[{name}] {input:?}: item count (err {got_err:?})"
            );
            for (i, item) in expected.iter().enumerate() {
                let want = Item::new(
                    unsafe { std::mem::transmute::<i64, ItemType>(jint(&item[0])) },
                    jint(&item[1]),
                    jstr(&item[2]),
                );
                assert_eq!(got[i], want, "[{name}] {input:?} item {i}");
            }
        }
    }
}
