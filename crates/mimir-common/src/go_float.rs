//! Shortest float formatting with the rounding of Go's `strconv.FormatFloat(f, _, -1, 64)`.
//!
//! Ported from Go's standard library: `src/strconv/ftoa.go`. A float can lie exactly between two
//! shortest decimals: Go takes the one with an even last digit, Rust's `Display` rounds up.

/// Go `strconv.FormatFloat(v, 'f', -1, 64)` for a finite `v`.
pub fn shortest(v: f64) -> String {
    let mut s = format!("{v}");
    round_tie_to_even(&mut s, 0, v);
    s
}

/// `{v:e}` with the digits of Go's `strconv.FormatFloat(v, 'e', -1, 64)` for a finite `v`. The
/// exponent is in Rust's format, without a `+` and a leading zero.
pub fn shortest_exp(v: f64) -> String {
    let mut s = format!("{v:e}");
    round_tie_to_even(&mut s, 0, v);
    s
}

/// Go `strconv.FormatFloat(v, 'g', digits, 64)` for at least one digit.
pub fn general(v: f64, digits: usize) -> String {
    if !v.is_finite() {
        return crate::logging::go_format_float_v(v);
    }
    let s = format!("{:.*e}", digits - 1, v);
    let Some((mantissa, exp)) = s.split_once('e') else {
        return s;
    };
    let mantissa = if mantissa.contains('.') {
        mantissa.trim_end_matches('0').trim_end_matches('.')
    } else {
        mantissa
    };
    let exp: i32 = exp.parse().unwrap_or(0);
    if exp < -4 || exp >= digits as i32 {
        return format!("{mantissa}e{exp:+03}");
    }
    s.parse::<f64>().map_or(s, |rounded| rounded.to_string())
}

/// Gives `out[start..]`, which is `v` in the format of `{}` or `{:e}`, the last digit Go prints.
pub fn round_tie_to_even(out: &mut String, start: usize, v: f64) {
    let text = &out[start..];
    let (mantissa, exp) = text.split_once('e').unwrap_or((text, "0"));
    let Some(last) = mantissa.rfind(|c| matches!(c, '1'..='9')) else {
        return;
    };
    // An even digit cannot be the wrong one: the other candidate is odd.
    if mantissa.as_bytes()[last] % 2 == 0 {
        return;
    }
    let end = mantissa.find('.').unwrap_or(mantissa.len());
    let last_digit_exp =
        exp.parse().unwrap_or(0) + end as i32 - last as i32 - i32::from(last < end);
    // v is an odd number times 2^shift. With a negative shift it has exactly -shift decimal places,
    // and half a unit of the last digit is one place more than that digit.
    let bits = v.to_bits();
    let biased_exp = (bits >> 52) as i32 & 0x7ff;
    let significand = bits & ((1 << 52) - 1) | u64::from(biased_exp > 0) << 52;
    let shift = biased_exp.max(1) - 1075 + significand.trailing_zeros() as i32;
    if (shift < 0 && last_digit_exp != shift + 1) || (shift >= 0 && last_digit_exp <= 0) {
        return;
    }
    let digits = mantissa[..=last]
        .bytes()
        .filter(u8::is_ascii_digit)
        .skip_while(|b| *b == b'0')
        .count();
    // A double has at most 767 significant digits.
    let exact = format!("{:.*e}", 767, v.abs());
    let exact: Vec<u8> = exact.bytes().filter(u8::is_ascii_digit).collect();
    let is_tie = exact[digits] == b'5' && exact[digits + 1..768].iter().all(|b| *b == b'0');
    let even = exact[digits - 1];
    if !is_tie || even % 2 != 0 {
        return;
    }
    let mut candidate = text.to_string();
    candidate.replace_range(last..=last, (even as char).encode_utf8(&mut [0; 4]));
    if candidate.parse() == Ok(v) {
        out.replace_range(start.., &candidate);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ties_round_to_even() {
        let v = 101390447851464.0 + 0.125;
        assert_eq!(shortest(v), "101390447851464.12");
        assert_eq!(shortest(-v), "-101390447851464.12");
        assert_eq!(shortest(v + 0.25), "101390447851464.38");
        assert_eq!(shortest_exp(v), "1.0139044785146412e14");
        assert_eq!(shortest_exp(2f64.powi(-25)), "2.9802322387695312e-8");
        assert_eq!(shortest(2f64.powi(-25)), "0.000000029802322387695312");
        let mut out = "[".to_string();
        out.push_str("101390447851464.13");
        round_tie_to_even(&mut out, 1, v);
        assert_eq!(out, "[101390447851464.12");
    }

    #[test]
    fn general_matches_go() {
        for (v, want) in [
            (0.0, "0"),
            (5.0, "5"),
            (10.0, "10"),
            (67.0, "67"),
            (99.9, "1e+02"),
            (100.0, "1e+02"),
            (136.0, "1.4e+02"),
            (0.123, "0.12"),
            (0.0000123, "1.2e-05"),
        ] {
            assert_eq!(general(v, 2), want);
        }
    }

    #[test]
    fn other_values_are_unchanged() {
        for v in [
            0.0,
            -0.0,
            0.1,
            1.5,
            1e21,
            5e-324,
            f64::MAX,
            2f64.powi(-24),
            123456789.0,
        ] {
            assert_eq!(shortest(v), format!("{v}"));
            assert_eq!(shortest_exp(v), format!("{v:e}"));
        }
    }
}
