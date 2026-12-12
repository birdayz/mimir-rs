//! Ported from github.com/prometheus/prometheus/promql/parser/value.go

/// The type of a PromQL value.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ValueType {
    None,
    Vector,
    Scalar,
    Matrix,
    String,
}

impl ValueType {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Vector => "vector",
            Self::Scalar => "scalar",
            Self::Matrix => "matrix",
            Self::String => "string",
        }
    }
}

impl std::fmt::Display for ValueType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Returns the user-facing terminology for a value type.
pub fn documented_type(t: ValueType) -> String {
    match t {
        ValueType::Vector => "instant vector".to_string(),
        ValueType::Matrix => "range vector".to_string(),
        other => other.as_str().to_string(),
    }
}
