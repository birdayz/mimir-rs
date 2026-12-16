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

/// An address as it goes into an SMTP `MAIL FROM`/`RCPT TO` path: `parse_address_list`
/// returns the *decoded* local part, which must be quoted again (RFC 5321 4.1.2) unless
/// it is a plain dot-atom.
pub fn smtp_path_address(address: &str) -> String {
    let Some(at) = address.rfind('@') else {
        return address.to_string();
    };
    let (local, domain) = address.split_at(at);
    if !local.is_empty() && local.split('.').all(|part| !part.is_empty() && part.chars().all(|c| is_atext(c, false))) {
        return address.to_string();
    }
    let mut out = String::with_capacity(address.len() + 2);
    out.push('"');
    for c in local.chars() {
        if matches!(c, '"' | '\\') {
            out.push('\\');
        }
        out.push(c);
    }
    out.push('"');
    out.push_str(domain);
    out
}

/// Go `net/mail.ParseAddressList`, reduced to the bare addresses (`Address.Address`):
/// a port of Go's `addrParser` (mailboxes, quoted local parts, groups, comments and
/// obsolete empty list elements). Display names are consumed, not returned.
pub fn parse_address_list(input: &str) -> Result<Vec<String>, String> {
    AddrParser { s: input }.parse_address_list()
}

struct AddrParser<'a> {
    s: &'a str,
}

fn is_vchar(c: char) -> bool {
    ('!'..='~').contains(&c) || !c.is_ascii()
}

fn is_wsp(c: char) -> bool {
    c == ' ' || c == '\t'
}

fn is_atext(c: char, dot: bool) -> bool {
    match c {
        '.' => dot,
        '(' | ')' | '<' | '>' | '[' | ']' | ':' | ';' | '@' | '\\' | ',' | '"' => false,
        c => is_vchar(c),
    }
}

fn is_qtext(c: char) -> bool {
    c != '\\' && c != '"' && is_vchar(c)
}

fn is_dtext(c: char) -> bool {
    c != '[' && c != ']' && c != '\\' && is_vchar(c)
}

impl<'a> AddrParser<'a> {
    fn empty(&self) -> bool {
        self.s.is_empty()
    }
    fn peek(&self) -> Option<char> {
        self.s.chars().next()
    }
    fn consume(&mut self, c: char) -> bool {
        if self.peek() == Some(c) {
            self.s = &self.s[c.len_utf8()..];
            true
        } else {
            false
        }
    }
    fn skip_space(&mut self) {
        self.s = self.s.trim_start_matches([' ', '\t']);
    }
    fn skip_cfws(&mut self) -> bool {
        self.skip_space();
        while self.consume('(') {
            if self.consume_comment().is_none() {
                return false;
            }
            self.skip_space();
        }
        true
    }
    fn consume_comment(&mut self) -> Option<String> {
        let mut depth = 1usize;
        let mut comment = String::new();
        while !self.empty() && depth > 0 {
            let mut c = self.peek()?;
            if c == '\\' && self.s.len() > 1 {
                self.s = &self.s[1..];
                c = self.peek()?;
            } else if c == '(' {
                depth += 1;
            } else if c == ')' {
                depth -= 1;
            }
            if depth > 0 {
                comment.push(c);
            }
            self.s = &self.s[c.len_utf8()..];
        }
        (depth == 0).then_some(comment)
    }

    fn parse_address_list(&mut self) -> Result<Vec<String>, String> {
        let mut list = Vec::new();
        loop {
            self.skip_space();
            if self.consume(',') {
                continue;
            }
            list.extend(self.parse_address(true)?);
            if !self.skip_cfws() {
                return Err("mail: misformatted parenthetical comment".into());
            }
            if self.empty() {
                break;
            }
            if self.peek() != Some(',') {
                return Err("mail: expected comma".into());
            }
            while self.consume(',') {
                self.skip_space();
            }
            if self.empty() {
                break;
            }
        }
        Ok(list)
    }

    fn parse_address(&mut self, handle_group: bool) -> Result<Vec<String>, String> {
        self.skip_space();
        if self.empty() {
            return Err("mail: no address".into());
        }
        if let Ok(spec) = self.consume_addr_spec() {
            self.skip_space();
            if self.peek() == Some('(') {
                self.consume_display_name_comment()?;
            }
            return Ok(vec![spec]);
        }
        let mut display_name = String::new();
        if self.peek() != Some('<') {
            display_name = self.consume_phrase()?;
        }
        self.skip_space();
        if handle_group && self.consume(':') {
            return self.consume_group_list();
        }
        if !self.consume('<') {
            return if display_name.chars().all(|c| is_atext(c, true)) {
                Err("mail: missing '@' or angle-addr".into())
            } else {
                Err("mail: no angle-addr".into())
            };
        }
        let spec = self.consume_addr_spec()?;
        if !self.consume('>') {
            return Err("mail: unclosed angle-addr".into());
        }
        Ok(vec![spec])
    }

    fn consume_group_list(&mut self) -> Result<Vec<String>, String> {
        let mut group = Vec::new();
        self.skip_space();
        if self.consume(';') {
            if !self.skip_cfws() {
                return Err("mail: misformatted parenthetical comment".into());
            }
            return Ok(group);
        }
        loop {
            self.skip_space();
            group.extend(self.parse_address(false)?);
            if !self.skip_cfws() {
                return Err("mail: misformatted parenthetical comment".into());
            }
            if self.consume(';') {
                if !self.skip_cfws() {
                    return Err("mail: misformatted parenthetical comment".into());
                }
                break;
            }
            if !self.consume(',') {
                return Err("mail: expected comma".into());
            }
        }
        Ok(group)
    }

    fn consume_addr_spec(&mut self) -> Result<String, String> {
        let orig = self.s;
        let result = self.addr_spec_inner();
        if result.is_err() {
            self.s = orig;
        }
        result
    }

    fn addr_spec_inner(&mut self) -> Result<String, String> {
        self.skip_space();
        if self.empty() {
            return Err("mail: no addr-spec".into());
        }
        let local = if self.peek() == Some('"') {
            let q = self.consume_quoted_string()?;
            if q.is_empty() {
                return Err("mail: empty quoted string in addr-spec".into());
            }
            q
        } else {
            self.consume_atom(true, false)?
        };
        if !self.consume('@') {
            return Err("mail: missing @ in addr-spec".into());
        }
        self.skip_space();
        if self.empty() {
            return Err("mail: no domain in addr-spec".into());
        }
        let domain = if self.peek() == Some('[') {
            self.consume_domain_literal()?
        } else {
            self.consume_atom(true, false)?
        };
        Ok(format!("{local}@{domain}"))
    }

    fn consume_phrase(&mut self) -> Result<String, String> {
        let mut words: Vec<String> = Vec::new();
        let mut err: Option<String> = None;
        loop {
            if !words.is_empty() && !self.skip_cfws() {
                return Err("mail: misformatted parenthetical comment".into());
            }
            self.skip_space();
            if self.empty() {
                break;
            }
            let word = if self.peek() == Some('"') {
                self.consume_quoted_string()
            } else {
                self.consume_atom(true, true).and_then(|w| check_encoded_word(&w).map(|()| w))
            };
            match word {
                Ok(w) => words.push(w),
                Err(e) => {
                    err = Some(e);
                    break;
                }
            }
        }
        if let (Some(e), true) = (err, words.is_empty()) {
            return Err(format!("mail: missing word in phrase: {e}"));
        }
        Ok(words.join(" "))
    }

    fn consume_quoted_string(&mut self) -> Result<String, String> {
        let body = &self.s[1..];
        let mut out = String::new();
        let mut escaped = false;
        for (i, c) in body.char_indices() {
            if escaped {
                if !is_vchar(c) && !is_wsp(c) {
                    return Err(format!("mail: bad character in quoted-string: {c:?}"));
                }
                out.push(c);
                escaped = false;
            } else if is_qtext(c) || is_wsp(c) {
                out.push(c);
            } else if c == '"' {
                self.s = &body[i + 1..];
                return Ok(out);
            } else if c == '\\' {
                escaped = true;
            } else {
                return Err(format!("mail: bad character in quoted-string: {c:?}"));
            }
        }
        Err("mail: unclosed quoted-string".into())
    }

    fn consume_atom(&mut self, dot: bool, permissive: bool) -> Result<String, String> {
        let end = self
            .s
            .char_indices()
            .find(|&(_, c)| !is_atext(c, dot))
            .map_or(self.s.len(), |(i, _)| i);
        if end == 0 {
            return Err("mail: invalid string".into());
        }
        let atom = &self.s[..end];
        self.s = &self.s[end..];
        if !permissive {
            if atom.starts_with('.') {
                return Err("mail: leading dot in atom".into());
            }
            if atom.contains("..") {
                return Err("mail: double dot in atom".into());
            }
            if atom.ends_with('.') {
                return Err("mail: trailing dot in atom".into());
            }
        }
        Ok(atom.to_string())
    }

    fn consume_domain_literal(&mut self) -> Result<String, String> {
        if !self.consume('[') {
            return Err("mail: missing \"[\" in domain-literal".into());
        }
        let mut len = 0usize;
        let dtext = self.s;
        loop {
            let Some(c) = self.peek() else {
                return Err("mail: unclosed domain-literal".into());
            };
            if c == ']' {
                break;
            }
            if !is_dtext(c) {
                return Err(format!("mail: bad character in domain-literal: {c:?}"));
            }
            len += c.len_utf8();
            self.s = &self.s[c.len_utf8()..];
        }
        let dtext = &dtext[..len];
        if !self.consume(']') {
            return Err("mail: unclosed domain-literal".into());
        }
        if let Some(addr) = dtext.strip_prefix("IPv6:") {
            if addr.parse::<std::net::IpAddr>().is_err() {
                return Err(format!("mail: invalid IPv6 address in domain-literal: {dtext:?}"));
            }
        } else {
            let v4 = match dtext.parse::<std::net::IpAddr>() {
                Ok(std::net::IpAddr::V4(_)) => true,
                Ok(std::net::IpAddr::V6(v6)) => v6.to_ipv4_mapped().is_some(),
                Err(_) => false,
            };
            if !v4 {
                return Err(format!("mail: invalid IP address in domain-literal: {dtext:?}"));
            }
        }
        Ok(format!("[{dtext}]"))
    }

    fn consume_display_name_comment(&mut self) -> Result<(), String> {
        if !self.consume('(') {
            return Err("mail: comment does not start with (".into());
        }
        let comment = self
            .consume_comment()
            .ok_or("mail: misformatted parenthetical comment")?;
        for word in comment.split([' ', '\t']).filter(|w| !w.is_empty()) {
            check_encoded_word(word)?;
        }
        Ok(())
    }
}

/// Go's RFC 2047 decoder only knows UTF-8, ISO-8859-1 and US-ASCII; any other charset in
/// an encoded word is an error.
fn check_encoded_word(word: &str) -> Result<(), String> {
    let Some(rest) = word.strip_prefix("=?").and_then(|w| w.strip_suffix("?=")) else {
        return Ok(());
    };
    let mut parts = rest.splitn(3, '?');
    let (Some(charset), Some(enc), Some(_)) = (parts.next(), parts.next(), parts.next()) else {
        return Ok(());
    };
    if !matches!(enc, "q" | "Q" | "b" | "B") {
        return Ok(());
    }
    let charset = charset.split('*').next().unwrap_or(charset);
    if ["utf-8", "iso-8859-1", "us-ascii"]
        .iter()
        .any(|c| charset.eq_ignore_ascii_case(c))
    {
        Ok(())
    } else {
        Err(format!("charset not supported: {charset:?}"))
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
    fn smtp_paths_requote_local_parts_that_are_not_dot_atoms() {
        for (decoded, path) in [
            ("ops@example.com", "ops@example.com"),
            ("a.b+c@example.com", "a.b+c@example.com"),
            ("a b@example.com", "\"a b\"@example.com"),
            ("a..b@example.com", "\"a..b\"@example.com"),
            (".a@example.com", "\".a\"@example.com"),
            ("a,b@example.com", "\"a,b\"@example.com"),
            ("a\"b@example.com", "\"a\\\"b\"@example.com"),
            ("a\\b@example.com", "\"a\\\\b\"@example.com"),
            ("a(b)@example.com", "\"a(b)\"@example.com"),
            ("ü@example.com", "ü@example.com"),
            ("u@[192.0.2.1]", "u@[192.0.2.1]"),
            ("", ""),
        ] {
            assert_eq!(smtp_path_address(decoded), path, "{decoded}");
        }
        for source in ["\"a b\"@example.com", "\"a\\\"b\"@example.com", "\"a,b\"@example.com"] {
            let decoded = parse_address_list(source).unwrap();
            assert_eq!(smtp_path_address(&decoded[0]), source);
        }
    }

    #[test]
    fn address_list_handles_quoted_local_parts_and_groups() {
        assert_eq!(
            parse_address_list("\"ops\"@example.com").unwrap(),
            vec!["ops@example.com"]
        );
        assert_eq!(
            parse_address_list("\"a b\"@example.com, Team: one@example.com, \"Two\" <two@example.com>;, last@example.com")
                .unwrap(),
            vec!["a b@example.com", "one@example.com", "two@example.com", "last@example.com"]
        );
        assert_eq!(parse_address_list("Empty:;, x@example.com").unwrap(), vec!["x@example.com"]);
        assert_eq!(
            parse_address_list("u@[192.0.2.1], <v@example.com>").unwrap(),
            vec!["u@[192.0.2.1]", "v@example.com"]
        );
        assert!(parse_address_list("a@b@example.com").is_err());
        assert!(parse_address_list("\"\"@example.com").is_err());
        assert!(parse_address_list("x@[999.1.1.1]").is_err());
        assert!(parse_address_list("Name <a@example.com> junk").is_err());
        assert!(parse_address_list("=?koi8-r?q?x?= <a@example.com>").is_err());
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
