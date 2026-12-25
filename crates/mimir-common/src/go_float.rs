//! Shortest float formatting with the rounding of Go's `strconv.FormatFloat(f, _, -1, 64)`.
//!
//! Ported from Go's standard library: `src/strconv/ftoa.go`. A float can lie exactly between two
//! shortest decimals: Go takes the one with an even last digit, Rust's `Display` rounds up.

/// Go `strconv.FormatFloat(v, 'f', -1, 64)` for a finite `v`.
pub fn shortest(v: f64) -> String {
    let mut s = format!("{v}");
    round_tie_to_even(&mut s, v);
    s
}

/// `{v:e}` with the digits of Go's `strconv.FormatFloat(v, 'e', -1, 64)` for a finite `v`. The
/// exponent is in Rust's format, without a `+` and a leading zero.
pub fn shortest_exp(v: f64) -> String {
    let mut s = format!("{v:e}");
    round_tie_to_even(&mut s, v);
    s
}

fn round_tie_to_even(s: &mut String, v: f64) {
    let mantissa_len = s.find('e').unwrap_or(s.len());
    let mantissa = &s.as_bytes()[..mantissa_len];
    let digits = mantissa
        .iter()
        .filter(|b| b.is_ascii_digit())
        .skip_while(|b| **b == b'0')
        .count();
    let Some(last) = mantissa
        .iter()
        .rposition(|b| matches!(b, b'1'..=b'9'))
        .filter(|_| digits > 14)
    else {
        return;
    };
    // An even digit cannot be the wrong one: the other candidate is odd.
    if mantissa[last] % 2 == 0 {
        return;
    }
    let zeros = mantissa[last + 1..]
        .iter()
        .filter(|b| b.is_ascii_digit())
        .count();
    let digits = digits - zeros;
    // A double has at most 767 significant digits.
    let exact = format!("{:.*e}", 767, v.abs());
    let exact: Vec<u8> = exact.bytes().filter(u8::is_ascii_digit).collect();
    let is_tie = exact[digits] == b'5' && exact[digits + 1..768].iter().all(|b| *b == b'0');
    let even = exact[digits - 1];
    if !is_tie || even % 2 != 0 {
        return;
    }
    let mut candidate = s.clone();
    candidate.replace_range(last..=last, (even as char).encode_utf8(&mut [0; 4]));
    if candidate.parse() == Ok(v) {
        *s = candidate;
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
