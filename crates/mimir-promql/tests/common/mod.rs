#![allow(dead_code)]

//! Shared fixture loading and AST comparison helpers for upstream parser tests.

use std::fs;

use mimir_promql::*;
use serde_json::Value;

pub fn load(name: &str) -> Value {
    let path = format!("{}/tests/fixtures/{name}", env!("CARGO_MANIFEST_DIR"));
    let data = fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {path}: {e}"));
    serde_json::from_str(&data).unwrap_or_else(|e| panic!("parse {path}: {e}"))
}

pub fn jfloat(v: &Value) -> f64 {
    match v {
        Value::Number(n) => n.as_f64().unwrap(),
        Value::String(s) => match s.as_str() {
            "+Inf" => f64::INFINITY,
            "-Inf" => f64::NEG_INFINITY,
            "NaN" => f64::NAN,
            other => other.parse().unwrap(),
        },
        _ => panic!("bad float {v}"),
    }
}

pub fn jint(v: &Value) -> i64 {
    v.as_i64().unwrap()
}

pub fn jstr(v: &Value) -> &str {
    v.as_str().unwrap()
}

pub fn jbool(v: &Value) -> bool {
    v.as_bool().unwrap()
}

pub fn jbytes(v: &Value) -> Vec<u8> {
    if v.is_null() {
        return Vec::new();
    }
    if let Some(s) = v.as_str() {
        return base64_decode(s);
    }
    jarr(v).iter().map(|b| b.as_u64().unwrap() as u8).collect()
}

fn base64_decode(s: &str) -> Vec<u8> {
    const TABLE: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = Vec::with_capacity(s.len() / 4 * 3);
    let mut buf = 0u32;
    let mut bits = 0u32;
    for b in s.bytes() {
        if b == b'=' {
            break;
        }
        let Some(pos) = TABLE.iter().position(|&c| c == b) else {
            continue;
        };
        buf = (buf << 6) | pos as u32;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((buf >> bits) as u8);
            buf &= (1 << bits) - 1;
        }
    }
    out
}

pub fn jstring_from_bytes(v: &Value) -> Vec<u8> {
    if v.is_null() {
        return Vec::new();
    }
    jbytes(v)
}

pub fn jarr(v: &Value) -> Vec<Value> {
    if v.is_null() {
        return Vec::new();
    }
    v.as_array().unwrap().clone()
}

pub fn compare_expr(got: Option<&Expr>, want: &Value, ctx: &str) {
    if want.is_null() {
        assert!(got.is_none(), "{ctx}: expected nil expr, got {got:?}");
        return;
    }
    let got = got.unwrap_or_else(|| panic!("{ctx}: expected expr, got none"));
    compare_expr_inner(got, want, ctx);
}

fn compare_expr_inner(got: &Expr, want: &Value, ctx: &str) {
    let ty = jstr(&want["type"]);
    let range = &want["range"];
    let (gs, ge) = if range["start"].as_i64() == Some(-999) {
        (got.position_range().start, got.position_range().end)
    } else {
        (
            range["start"].as_i64().unwrap(),
            range["end"].as_i64().unwrap(),
        )
    };
    assert_eq!(
        (got.position_range().start, got.position_range().end),
        (gs, ge),
        "{ctx}: position range for {ty}"
    );
    match ty {
        "NumberLiteral" => {
            let Expr::NumberLiteral(n) = got else {
                panic!("{ctx}: expected NumberLiteral, got {got:?}")
            };
            let want_val = jfloat(&want["val"]);
            assert!(
                (n.val.is_nan() && want_val.is_nan()) || n.val == want_val,
                "{ctx}: number val {} != {}",
                n.val,
                want_val
            );
            assert_eq!(n.duration, jbool(&want["duration"]), "{ctx}: duration");
        }
        "StringLiteral" => {
            let Expr::StringLiteral(s) = got else {
                panic!("{ctx}: expected StringLiteral, got {got:?}")
            };
            assert_eq!(s.val, jstr(&want["val"]), "{ctx}: string val");
        }
        "VectorSelector" => {
            let Expr::VectorSelector(vs) = got else {
                panic!("{ctx}: expected VectorSelector, got {got:?}")
            };
            assert_eq!(vs.name, jstr(&want["name"]), "{ctx}: vs name");
            assert_eq!(
                vs.original_offset_ns,
                jint(&want["originalOffset"]),
                "{ctx}: original offset"
            );
            assert_eq!(vs.offset_ns, jint(&want["offset"]), "{ctx}: offset");
            assert_eq!(vs.anchored, jbool(&want["anchored"]), "{ctx}: anchored");
            assert_eq!(vs.smoothed, jbool(&want["smoothed"]), "{ctx}: smoothed");
            assert_eq!(
                vs.bypass_empty_matcher_check,
                jbool(&want["bypassEmptyMatcherCheck"]),
                "{ctx}: bypass empty"
            );
            assert_eq!(
                vs.skip_histogram_buckets,
                jbool(&want["skipHistogramBuckets"]),
                "{ctx}: skip hist"
            );
            let want_ts = &want["timestamp"];
            if want_ts.is_null() {
                assert!(vs.timestamp.is_none(), "{ctx}: timestamp");
            } else {
                assert_eq!(vs.timestamp, Some(jint(want_ts)), "{ctx}: timestamp");
            }
            let want_soe = jstr(&want["startOrEnd"]);
            let got_soe = if vs.start_or_end == ItemType::Eof {
                "<Item 0>".to_string()
            } else {
                vs.start_or_end.to_string()
            };
            assert_eq!(got_soe, want_soe, "{ctx}: startOrEnd");
            compare_matchers(&vs.label_matchers, &want["matchers"], ctx);
            compare_expr(
                vs.original_offset_expr.as_deref(),
                &want["originalOffsetExpr"],
                ctx,
            );
        }
        "AggregateExpr" => {
            let Expr::Aggregate(a) = got else {
                panic!("{ctx}: expected AggregateExpr, got {got:?}")
            };
            assert_eq!(a.op.to_string(), jstr(&want["op"]), "{ctx}: agg op");
            assert_eq!(a.without, jbool(&want["without"]), "{ctx}: without");
            let want_grouping: Vec<String> = jarr(&want["grouping"])
                .iter()
                .map(|v| jstr(v).to_string())
                .collect();
            assert_eq!(a.grouping, want_grouping, "{ctx}: grouping");
            compare_expr(a.expr.as_deref(), &want["expr"], ctx);
            compare_expr(a.param.as_deref(), &want["param"], ctx);
        }
        "BinaryExpr" => {
            let Expr::Binary(b) = got else {
                panic!("{ctx}: expected BinaryExpr, got {got:?}")
            };
            assert_eq!(b.op.to_string(), jstr(&want["op"]), "{ctx}: binop");
            assert_eq!(
                b.return_bool,
                jbool(&want["returnBool"]),
                "{ctx}: returnBool"
            );
            compare_expr(Some(&b.lhs), &want["lhs"], ctx);
            compare_expr(Some(&b.rhs), &want["rhs"], ctx);
            compare_vector_matching(b.vector_matching.as_ref(), &want["vectorMatching"], ctx);
        }
        "Call" => {
            let Expr::Call(c) = got else {
                panic!("{ctx}: expected Call, got {got:?}")
            };
            assert_eq!(c.func.name, jstr(&want["func"]), "{ctx}: func");
            let args = jarr(&want["args"]);
            assert_eq!(c.args.0.len(), args.len(), "{ctx}: arg count");
            for (i, arg) in c.args.0.iter().enumerate() {
                compare_expr_inner(arg, &args[i], ctx);
            }
        }
        "MatrixSelector" => {
            let Expr::MatrixSelector(m) = got else {
                panic!("{ctx}: expected MatrixSelector, got {got:?}")
            };
            assert_eq!(m.range_ns, jint(&want["rangeNs"]), "{ctx}: range");
            assert_eq!(m.end_pos, jint(&want["endPos"]), "{ctx}: endPos");
            compare_expr(Some(&m.vector_selector), &want["vectorSelector"], ctx);
            compare_expr(m.range_expr.as_deref(), &want["rangeExpr"], ctx);
        }
        "SubqueryExpr" => {
            let Expr::Subquery(s) = got else {
                panic!("{ctx}: expected SubqueryExpr, got {got:?}")
            };
            assert_eq!(s.range_ns, jint(&want["rangeNs"]), "{ctx}: range");
            assert_eq!(
                s.original_offset_ns,
                jint(&want["originalOffset"]),
                "{ctx}: orig offset"
            );
            assert_eq!(s.offset_ns, jint(&want["offset"]), "{ctx}: offset");
            assert_eq!(s.step_ns, jint(&want["step"]), "{ctx}: step");
            assert_eq!(s.end_pos, jint(&want["endPos"]), "{ctx}: endPos");
            let want_ts = &want["timestamp"];
            if want_ts.is_null() {
                assert!(s.timestamp.is_none(), "{ctx}: timestamp");
            } else {
                assert_eq!(s.timestamp, Some(jint(want_ts)), "{ctx}: timestamp");
            }
            let got_soe = if s.start_or_end == ItemType::Eof {
                "<Item 0>".to_string()
            } else {
                s.start_or_end.to_string()
            };
            assert_eq!(got_soe, jstr(&want["startOrEnd"]), "{ctx}: startOrEnd");
            compare_expr(Some(&s.expr), &want["expr"], ctx);
            compare_expr(s.range_expr.as_deref(), &want["rangeExpr"], ctx);
            compare_expr(
                s.original_offset_expr.as_deref(),
                &want["originalOffsetExpr"],
                ctx,
            );
            compare_expr(s.step_expr.as_deref(), &want["stepExpr"], ctx);
        }
        "ParenExpr" => {
            let Expr::Paren(p) = got else {
                panic!("{ctx}: expected ParenExpr, got {got:?}")
            };
            compare_expr(Some(&p.expr), &want["expr"], ctx);
        }
        "UnaryExpr" => {
            let Expr::Unary(u) = got else {
                panic!("{ctx}: expected UnaryExpr, got {got:?}")
            };
            assert_eq!(u.op.to_string(), jstr(&want["op"]), "{ctx}: unary op");
            assert_eq!(u.start_pos, jint(&want["startPos"]), "{ctx}: startPos");
            compare_expr(Some(&u.expr), &want["expr"], ctx);
        }
        "StepInvariantExpr" => {
            let Expr::StepInvariant(s) = got else {
                panic!("{ctx}: expected StepInvariantExpr, got {got:?}")
            };
            compare_expr(Some(&s.expr), &want["expr"], ctx);
        }
        "DurationExpr" => {
            let Expr::Duration(d) = got else {
                panic!("{ctx}: expected DurationExpr, got {got:?}")
            };
            assert_eq!(d.op.to_string(), jstr(&want["op"]), "{ctx}: duration op");
            assert_eq!(d.wrapped, jbool(&want["wrapped"]), "{ctx}: wrapped");
            assert_eq!(d.start_pos, jint(&want["startPos"]), "{ctx}: startPos");
            assert_eq!(d.end_pos, jint(&want["endPos"]), "{ctx}: endPos");
            compare_expr(d.lhs.as_deref(), &want["lhs"], ctx);
            compare_expr(d.rhs.as_deref(), &want["rhs"], ctx);
        }
        other => panic!("{ctx}: unknown expected type {other}"),
    }
}

pub fn compare_matchers(got: &[mimir_tsdb::matcher::LabelMatcher], want: &Value, ctx: &str) {
    let want = jarr(want);
    assert_eq!(got.len(), want.len(), "{ctx}: matcher count");
    for (i, m) in want.iter().enumerate() {
        let (ty, name, value) = (jstr(&m[0]), jstr(&m[1]), jstr(&m[2]));
        let got_ty = match got[i].match_type {
            mimir_tsdb::matcher::MatchType::Equal => "=",
            mimir_tsdb::matcher::MatchType::NotEqual => "!=",
            mimir_tsdb::matcher::MatchType::RegexMatch => "=~",
            mimir_tsdb::matcher::MatchType::RegexNotMatch => "!~",
        };
        assert_eq!(got_ty, ty, "{ctx}: matcher {i} type");
        assert_eq!(got[i].name, name, "{ctx}: matcher {i} name");
        assert_eq!(got[i].value, value, "{ctx}: matcher {i} value");
    }
}

pub fn compare_vector_matching(got: Option<&VectorMatching>, want: &Value, ctx: &str) {
    if want.as_object().is_none_or(|o| o.is_empty()) {
        assert!(got.is_none(), "{ctx}: expected nil vector matching");
        return;
    }
    let got = got.unwrap_or_else(|| panic!("{ctx}: expected vector matching"));
    assert_eq!(got.card.as_str(), jstr(&want["card"]), "{ctx}: card");
    assert_eq!(got.on, jbool(&want["on"]), "{ctx}: on");
    let ml: Vec<String> = jarr(&want["matchingLabels"])
        .iter()
        .map(|v| jstr(v).to_string())
        .collect();
    assert_eq!(got.matching_labels, ml, "{ctx}: matchingLabels");
    let inc: Vec<String> = jarr(&want["include"])
        .iter()
        .map(|v| jstr(v).to_string())
        .collect();
    assert_eq!(got.include, inc, "{ctx}: include");
    let fill = &want["fill"];
    let lhs = fill.get("lhs").map(jfloat);
    let rhs = fill.get("rhs").map(jfloat);
    assert_eq!(got.fill_values.lhs, lhs, "{ctx}: fill lhs");
    assert_eq!(got.fill_values.rhs, rhs, "{ctx}: fill rhs");
}
