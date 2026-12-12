//! Ported from github.com/prometheus/prometheus/promql/parser/posrange/posrange.go

/// A byte position in a query string. Negative values mean undefined.
pub type Pos = i64;

/// A half-open byte range in the input query.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct PositionRange {
    pub start: Pos,
    pub end: Pos,
}

impl PositionRange {
    pub const fn new(start: Pos, end: Pos) -> Self {
        Self { start, end }
    }

    /// Converts the start position to a line:col string, matching Go's
    /// PositionRange.StartPosInput.
    pub fn start_pos_input(&self, query: &str, line_offset: i64) -> String {
        if query.is_empty() {
            return "unknown position".to_string();
        }
        let pos = self.start;
        if pos < 0 || pos as usize > query.len() {
            return "invalid position".to_string();
        }
        let pos = pos as usize;
        let mut last_line_break: i64 = -1;
        let mut line = line_offset + 1;
        for (i, c) in query[..pos].char_indices() {
            if c == '\n' {
                last_line_break = i as i64;
                line += 1;
            }
        }
        let col = pos as i64 - last_line_break;
        format!("{line}:{col}")
    }
}
