//! MIME and address helpers for the email notifier.
//!
//! Ported from Go stdlib behaviour used by
//! github.com/prometheus/alertmanager/notify/email/email.go:
//! `mime.QEncoding.Encode`, `mime/quotedprintable.Writer`,
//! `mime/multipart.Writer` and `net/mail.ParseAddressList`.

const UPPERHEX: &[u8; 16] = b"0123456789ABCDEF";
/// `maxEncodedWordLen` (75) minus `=?UTF-8?q?` and `?=`.
const MAX_CONTENT_LEN: usize = 75 - 10 - 2;

fn needs_encoding(s: &str) -> bool {
    s.chars().any(|c| !(' '..='~').contains(&c) && c != '\t')
}

fn write_q_string(out: &mut String, s: &str) {
    for &b in s.as_bytes() {
        match b {
            b' ' => out.push('_'),
            b'!'..=b'~' if b != b'=' && b != b'?' && b != b'_' => out.push(b as char),
            _ => {
                out.push('=');
                out.push(UPPERHEX[(b >> 4) as usize] as char);
                out.push(UPPERHEX[(b & 0x0f) as usize] as char);
            }
        }
    }
}

/// Go `mime.QEncoding.Encode("utf-8", s)`: ASCII text without control
/// characters is returned unchanged, anything else becomes RFC 2047 Q-encoded
/// words of at most 75 characters.
pub fn q_encode_header(s: &str) -> String {
    if !needs_encoding(s) {
        return s.to_string();
    }
    let mut out = String::from("=?utf-8?q?");
    let mut current_len = 0usize;
    for c in s.chars() {
        let (rune_len, enc_len) = if (' '..='~').contains(&c) && !matches!(c, '=' | '?' | '_') {
            (1, 1)
        } else {
            (c.len_utf8(), 3 * c.len_utf8())
        };
        if current_len + enc_len > MAX_CONTENT_LEN {
            out.push_str("?= =?utf-8?q?");
            current_len = 0;
        }
        let mut buf = [0u8; 4];
        let encoded = c.encode_utf8(&mut buf);
        debug_assert_eq!(encoded.len(), rune_len);
        write_q_string(&mut out, encoded);
        current_len += enc_len;
    }
    out.push_str("?=");
    out
}

/// Go `quotedprintable.NewWriter` (non-binary mode) over a whole body.
pub fn quoted_printable(input: &[u8]) -> String {
    const LINE_MAX_LEN: usize = 76;
    struct Writer {
        out: Vec<u8>,
        line: Vec<u8>,
        cr: bool,
    }
    impl Writer {
        fn flush(&mut self) {
            self.out.append(&mut self.line);
        }
        fn insert_crlf(&mut self) {
            self.line.extend_from_slice(b"\r\n");
            self.flush();
        }
        fn insert_soft_line_break(&mut self) {
            self.line.push(b'=');
            self.insert_crlf();
        }
        fn encode(&mut self, b: u8) {
            if LINE_MAX_LEN - 1 - self.line.len() < 3 {
                self.insert_soft_line_break();
            }
            self.line.push(b'=');
            self.line.push(UPPERHEX[(b >> 4) as usize]);
            self.line.push(UPPERHEX[(b & 0x0f) as usize]);
        }
        fn check_last_byte(&mut self) {
            if let Some(&b) = self.line.last() {
                if b == b' ' || b == b'\t' {
                    self.line.pop();
                    self.encode(b);
                }
            }
        }
        fn write_plain(&mut self, b: u8) {
            if b == b'\n' || b == b'\r' {
                if self.cr && b == b'\n' {
                    self.cr = false;
                    return;
                }
                if b == b'\r' {
                    self.cr = true;
                }
                self.check_last_byte();
                self.insert_crlf();
                return;
            }
            if self.line.len() == LINE_MAX_LEN - 1 {
                self.insert_soft_line_break();
            }
            self.line.push(b);
            self.cr = false;
        }
    }
    let mut w = Writer {
        out: Vec::with_capacity(input.len() + input.len() / 8),
        line: Vec::with_capacity(LINE_MAX_LEN + 2),
        cr: false,
    };
    for &b in input {
        match b {
            b'!'..=b'~' if b != b'=' => w.write_plain(b),
            b' ' | b'\t' | b'\n' | b'\r' => w.write_plain(b),
            _ => w.encode(b),
        }
    }
    w.check_last_byte();
    w.flush();
    String::from_utf8_lossy(&w.out).into_owned()
}

/// Go `multipart.NewWriter` boundary: 30 random bytes, hex encoded.
pub fn random_boundary() -> String {
    (0..30)
        .map(|_| format!("{:02x}", rand::random::<u8>()))
        .collect()
}

/// One `multipart.Writer.CreatePart` + body, headers in sorted order.
pub fn multipart_part(boundary: &str, first: bool, headers: &[(&str, &str)], body: &str) -> String {
    let mut sorted = headers.to_vec();
    sorted.sort();
    let mut out = if first {
        format!("--{boundary}\r\n")
    } else {
        format!("\r\n--{boundary}\r\n")
    };
    for (k, v) in sorted {
        out.push_str(&format!("{k}: {v}\r\n"));
    }
    out.push_str("\r\n");
    out.push_str(body);
    out
}

pub fn multipart_close(boundary: &str) -> String {
    format!("\r\n--{boundary}--\r\n")
}

/// Go `net/mail.ParseAddressList`, reduced to the bare addresses: display
/// names (quoted or not), angle-addr syntax, comments and empty list elements
/// are handled; the result is what `MAIL FROM` / `RCPT TO` need.
pub fn parse_address_list(input: &str) -> Result<Vec<String>, String> {
    let mut parts: Vec<String> = Vec::new();
    let mut cur = String::new();
    let (mut in_quote, mut in_angle, mut comment_depth, mut escaped) = (false, false, 0usize, false);
    for c in input.chars() {
        if escaped {
            cur.push(c);
            escaped = false;
            continue;
        }
        match c {
            '\\' if in_quote || comment_depth > 0 => {
                cur.push(c);
                escaped = true;
            }
            '"' if comment_depth == 0 => {
                in_quote = !in_quote;
                cur.push(c);
            }
            '(' if !in_quote => {
                comment_depth += 1;
                cur.push(c);
            }
            ')' if !in_quote && comment_depth > 0 => {
                comment_depth -= 1;
                cur.push(c);
            }
            '<' if !in_quote && comment_depth == 0 => {
                in_angle = true;
                cur.push(c);
            }
            '>' if !in_quote && comment_depth == 0 => {
                in_angle = false;
                cur.push(c);
            }
            ',' if !in_quote && !in_angle && comment_depth == 0 => {
                parts.push(std::mem::take(&mut cur));
            }
            _ => cur.push(c),
        }
    }
    parts.push(cur);
    if in_quote {
        return Err("mail: unclosed quoted-string".into());
    }
    let mut out = Vec::new();
    for part in parts {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        out.push(parse_single_address(part)?);
    }
    if out.is_empty() {
        return Err("mail: no address".into());
    }
    Ok(out)
}

fn strip_comments(s: &str) -> String {
    let (mut out, mut depth, mut in_quote) = (String::new(), 0usize, false);
    for c in s.chars() {
        match c {
            '"' if depth == 0 => {
                in_quote = !in_quote;
                out.push(c);
            }
            '(' if !in_quote => depth += 1,
            ')' if !in_quote && depth > 0 => depth -= 1,
            _ if depth == 0 => out.push(c),
            _ => {}
        }
    }
    out
}

fn parse_single_address(part: &str) -> Result<String, String> {
    let part = strip_comments(part);
    let part = part.trim();
    let addr = if let Some(start) = part.rfind('<') {
        let rest = &part[start + 1..];
        let end = rest.find('>').ok_or("mail: unclosed angle-addr")?;
        if !rest[end + 1..].trim().is_empty() {
            return Err("mail: unexpected text after angle-addr".into());
        }
        rest[..end].trim().to_string()
    } else {
        part.to_string()
    };
    let addr = addr.trim_matches('"').to_string();
    match addr.rsplit_once('@') {
        Some((local, domain))
            if !local.is_empty()
                && !domain.is_empty()
                && !addr.contains(char::is_whitespace)
                && !addr.contains(['<', '>', ',']) =>
        {
            Ok(addr)
        }
        _ => Err(format!("mail: missing '@' or angle-addr in {part:?}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn q_encoding_matches_go() {
        assert_eq!(q_encode_header("plain subject [FIRING:1]"), "plain subject [FIRING:1]");
        assert_eq!(
            q_encode_header("[FIRING:3] WtAlert Ünï"),
            "=?utf-8?q?[FIRING:3]_WtAlert_=C3=9Cn=C3=AF?="
        );
        assert_eq!(q_encode_header("μ-value"), "=?utf-8?q?=CE=BC-value?=");
        assert_eq!(q_encode_header("a=b ü"), "=?utf-8?q?a=3Db_=C3=BC?=");
    }

    #[test]
    fn q_encoding_splits_long_words_without_breaking_runes() {
        let encoded = q_encode_header(&"ü".repeat(40));
        for word in encoded.split(' ') {
            assert!(word.starts_with("=?utf-8?q?") && word.ends_with("?="), "{word}");
            assert!(word.len() <= 75, "{word}");
        }
        assert!(encoded.contains("?= =?utf-8?q?"));
    }

    #[test]
    fn quoted_printable_matches_go_writer() {
        assert_eq!(quoted_printable(b"hello world"), "hello world");
        assert_eq!(quoted_printable("ü=".as_bytes()), "=C3=BC=3D");
        assert_eq!(quoted_printable(b"a \nb"), "a=20\r\nb");
        assert_eq!(quoted_printable(b"a\r\nb"), "a\r\nb");
        assert_eq!(quoted_printable(b"trailing "), "trailing=20");
        let long = quoted_printable("x".repeat(100).as_bytes());
        assert_eq!(long, format!("{}=\r\n{}", "x".repeat(75), "x".repeat(25)));
    }

    #[test]
    fn address_list_extracts_bare_addresses() {
        assert_eq!(
            parse_address_list("Ops <ops@example.com>, \"Ü, nï\" <u@example.com>, plain@example.com,")
                .unwrap(),
            vec!["ops@example.com", "u@example.com", "plain@example.com"]
        );
        assert_eq!(
            parse_address_list("alertmanager@example.com (Alerts)").unwrap(),
            vec!["alertmanager@example.com"]
        );
        assert!(parse_address_list("").is_err());
        assert!(parse_address_list("no-at-sign").is_err());
        assert!(parse_address_list("Name <broken@example.com").is_err());
    }

    #[test]
    fn multipart_assembly_matches_go_writer_layout() {
        let part = multipart_part(
            "b",
            true,
            &[
                ("Content-Type", "text/plain; charset=UTF-8"),
                ("Content-Transfer-Encoding", "quoted-printable"),
            ],
            "body",
        );
        assert_eq!(
            part,
            "--b\r\nContent-Transfer-Encoding: quoted-printable\r\nContent-Type: text/plain; charset=UTF-8\r\n\r\nbody"
        );
        assert_eq!(multipart_close("b"), "\r\n--b--\r\n");
        assert_eq!(random_boundary().len(), 60);
    }
}
