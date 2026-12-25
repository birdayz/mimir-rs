//! Go `fmt` / `strconv` / `time` formatting used by alert templates.
//!
//! Ported from Go's strconv/ftoa.go, fmt/format.go, fmt/print.go and
//! time/format.go (as used by github.com/prometheus/prometheus/template).

pub(crate) struct Digits {
    pub digits: Vec<u8>,
    pub dp: i32,
}

fn decimal_digits(v: f64, prec: Option<usize>) -> Digits {
    let s = match prec {
        None => mimir_common::go_float::shortest_exp(v.abs()),
        Some(p) => format!("{:.*e}", p.saturating_sub(1), v.abs()),
    };
    let (mantissa, exp) = s.split_once('e').unwrap_or((&s, "0"));
    let exp: i32 = exp.parse().unwrap_or(0);
    let mut digits: Vec<u8> = mantissa.bytes().filter(|b| b.is_ascii_digit()).collect();
    while digits.len() > 1 && digits.last() == Some(&b'0') {
        digits.pop();
    }
    if digits == *b"0" {
        return Digits {
            digits: Vec::new(),
            dp: 0,
        };
    }
    Digits {
        digits,
        dp: exp + 1,
    }
}

fn fmt_e(neg: bool, d: &Digits, prec: i32, upper: bool) -> String {
    let mut out = String::new();
    if neg {
        out.push('-');
    }
    let first = d.digits.first().copied().unwrap_or(b'0');
    out.push(first as char);
    if prec > 0 {
        out.push('.');
        let mut i = 1usize;
        let m = (d.digits.len()).min(prec as usize + 1);
        while i < m {
            out.push(d.digits[i] as char);
            i += 1;
        }
        while i <= prec as usize {
            out.push('0');
            i += 1;
        }
    }
    out.push(if upper { 'E' } else { 'e' });
    let exp = if d.digits.is_empty() { 0 } else { d.dp - 1 };
    if exp < 0 {
        out.push('-');
    } else {
        out.push('+');
    }
    let e = exp.unsigned_abs();
    if e < 10 {
        out.push('0');
    }
    out.push_str(&e.to_string());
    out
}

fn fmt_f(neg: bool, d: &Digits, prec: i32) -> String {
    let mut out = String::new();
    if neg {
        out.push('-');
    }
    if d.dp > 0 {
        let m = (d.digits.len() as i32).min(d.dp);
        for i in 0..m {
            out.push(d.digits[i as usize] as char);
        }
        for _ in m..d.dp {
            out.push('0');
        }
    } else {
        out.push('0');
    }
    if prec > 0 {
        out.push('.');
        for i in 1..=prec {
            let j = d.dp + i - 1;
            let ch = if j < 0 || j as usize >= d.digits.len() {
                b'0'
            } else {
                d.digits[j as usize]
            };
            out.push(ch as char);
        }
    }
    out
}

/// strconv.FormatFloat(v, fmt, prec, 64). prec < 0 means shortest.
pub(crate) fn format_float(v: f64, fmt: char, prec: i32) -> String {
    if v.is_nan() {
        return "NaN".into();
    }
    if v.is_infinite() {
        return if v > 0.0 {
            "+Inf".into()
        } else {
            "-Inf".into()
        };
    }
    let neg = v.is_sign_negative();
    let shortest = prec < 0;
    match fmt {
        'e' | 'E' => {
            let d = if shortest {
                decimal_digits(v, None)
            } else {
                decimal_digits(v, Some(prec as usize + 1))
            };
            let p = if shortest {
                d.digits.len().max(1) as i32 - 1
            } else {
                prec
            };
            fmt_e(neg, &d, p, fmt == 'E')
        }
        'f' | 'F' => {
            if shortest {
                let d = decimal_digits(v, None);
                let p = (d.digits.len() as i32 - d.dp).max(0);
                fmt_f(neg, &d, p)
            } else {
                let s = format!("{:.*}", prec as usize, v.abs());
                if neg {
                    format!("-{s}")
                } else {
                    s
                }
            }
        }
        _ => {
            let upper = fmt == 'G';
            let (d, mut p) = if shortest {
                let d = decimal_digits(v, None);
                let n = d.digits.len() as i32;
                (d, n)
            } else {
                let p = if prec == 0 { 1 } else { prec };
                (decimal_digits(v, Some(p as usize)), p)
            };
            let nd = d.digits.len() as i32;
            let mut eprec = p;
            if eprec > nd && nd >= d.dp {
                eprec = nd;
            }
            if shortest {
                eprec = 6;
            }
            let exp = d.dp - 1;
            if nd == 0 {
                return fmt_f(neg, &d, 0);
            }
            if exp < -4 || exp >= eprec {
                if p > nd {
                    p = nd;
                }
                return fmt_e(neg, &d, p - 1, upper);
            }
            if p > d.dp {
                p = nd;
            }
            fmt_f(neg, &d, (p - d.dp).max(0))
        }
    }
}

/// fmt %v for float64.
pub(crate) fn format_float_v(v: f64) -> String {
    format_float(v, 'g', -1)
}

pub(crate) fn duration_string(d: i64) -> String {
    if d == 0 {
        return "0s".into();
    }
    let neg = d < 0;
    let u = d.unsigned_abs();
    let mut out = String::new();
    if u < 1_000_000_000 {
        let (unit, div, prec) = if u < 1_000 {
            ("ns", 1u64, 0)
        } else if u < 1_000_000 {
            ("µs", 1_000, 3)
        } else {
            ("ms", 1_000_000, 6)
        };
        out.push_str(&frac_string(u, div, prec));
        out.push_str(unit);
    } else {
        let total_secs = u / 1_000_000_000;
        let frac = u % 1_000_000_000;
        let hours = total_secs / 3600;
        let minutes = (total_secs / 60) % 60;
        let secs = total_secs % 60;
        if hours > 0 {
            out.push_str(&format!("{hours}h"));
        }
        if hours > 0 || minutes > 0 {
            out.push_str(&format!("{minutes}m"));
        }
        out.push_str(&secs.to_string());
        if frac > 0 {
            let mut f = format!("{frac:09}");
            while f.ends_with('0') {
                f.pop();
            }
            out.push('.');
            out.push_str(&f);
        }
        out.push('s');
    }
    if neg {
        format!("-{out}")
    } else {
        out
    }
}

fn frac_string(u: u64, div: u64, prec: usize) -> String {
    let int = u / div;
    let frac = u % div;
    if frac == 0 || prec == 0 {
        return int.to_string();
    }
    let mut f = format!("{frac:0width$}", width = prec);
    while f.ends_with('0') {
        f.pop();
    }
    format!("{int}.{f}")
}

/// time.Time.String() for a UTC time given in Unix nanoseconds.
pub(crate) fn time_string(unix_nanos: i64) -> String {
    let secs = unix_nanos.div_euclid(1_000_000_000);
    let nanos = unix_nanos.rem_euclid(1_000_000_000) as u32;
    let Some(t) = chrono::DateTime::<chrono::Utc>::from_timestamp(secs, nanos) else {
        return String::new();
    };
    let mut out = t.format("%Y-%m-%d %H:%M:%S").to_string();
    if nanos > 0 {
        let mut f = format!("{nanos:09}");
        while f.ends_with('0') {
            f.pop();
        }
        out.push('.');
        out.push_str(&f);
    }
    out.push_str(" +0000 UTC");
    out
}

/// url.QueryEscape.
pub(crate) fn query_escape(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char);
            }
            b' ' => out.push('+'),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// strconv.Quote.
pub(crate) fn go_quote(s: &str) -> String {
    let mut out = String::from("\"");
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{7}' => out.push_str("\\a"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\u{b}' => out.push_str("\\v"),
            c if (c as u32) < 0x20 || c as u32 == 0x7f => {
                out.push_str(&format!("\\x{:02x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn go_float_formatting_matches_strconv() {
        assert_eq!(format_float_v(2.0), "2");
        assert_eq!(format_float_v(0.5), "0.5");
        assert_eq!(format_float_v(1e21), "1e+21");
        assert_eq!(format_float_v(123456789.0), "1.23456789e+08");
        assert_eq!(format_float_v(100000.0), "100000");
        assert_eq!(format_float_v(1000000.0), "1e+06");
        assert_eq!(format_float_v(0.0001), "0.0001");
        assert_eq!(format_float_v(0.00001), "1e-05");
        assert_eq!(format_float_v(-1.5), "-1.5");
        assert_eq!(format_float_v(0.0), "0");
        assert_eq!(format_float_v(f64::INFINITY), "+Inf");
        assert_eq!(format_float(1.234, 'g', 4), "1.234");
        assert_eq!(format_float(1.0, 'g', 4), "1");
        assert_eq!(format_float(1234.0, 'g', 4), "1234");
        assert_eq!(format_float(12345.0, 'g', 4), "1.234e+04");
        assert_eq!(format_float(500.0, 'g', 4), "500");
        assert_eq!(format_float(12.34, 'g', 4), "12.34");
        assert_eq!(format_float(0.0, 'g', 4), "0");
        assert_eq!(format_float(2.0, 'f', 1), "2.0");
        assert_eq!(format_float(1.5, 'e', 2), "1.50e+00");
        assert_eq!(format_float(1.25, 'e', -1), "1.25e+00");
        assert_eq!(format_float_v(2f64.powi(-25)), "2.9802322387695312e-08");
    }

    #[test]
    fn go_duration_and_time_strings() {
        assert_eq!(duration_string(0), "0s");
        assert_eq!(duration_string(1_500_000_000), "1.5s");
        assert_eq!(duration_string(3_600_000_000_000), "1h0m0s");
        assert_eq!(duration_string(500_000_000), "500ms");
        assert_eq!(duration_string(-61_000_000_000), "-1m1s");
        assert_eq!(
            time_string(1_700_000_000_000_000_000),
            "2023-11-14 22:13:20 +0000 UTC"
        );
        assert_eq!(
            time_string(1_700_000_000_500_000_000),
            "2023-11-14 22:13:20.5 +0000 UTC"
        );
    }
}
