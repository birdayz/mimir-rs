//! Silence protobuf messages.
//!
//! Ported from github.com/prometheus/alertmanager/silence/silencepb/silence.proto

use prost::Message;
use prost_types::Timestamp;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, ::prost::Enumeration)]
#[repr(i32)]
pub enum MatcherType {
    Equal = 0,
    Regexp = 1,
    NotEqual = 2,
    NotRegexp = 3,
}

#[derive(Clone, PartialEq, Message)]
pub struct Matcher {
    #[prost(enumeration = "MatcherType", tag = "1")]
    pub r#type: i32,
    #[prost(string, tag = "2")]
    pub name: String,
    #[prost(string, tag = "3")]
    pub pattern: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct Comment {
    #[prost(string, tag = "1")]
    pub author: String,
    #[prost(string, tag = "2")]
    pub comment: String,
    #[prost(message, optional, tag = "3")]
    pub timestamp: Option<Timestamp>,
}

#[derive(Clone, PartialEq, Message)]
pub struct MatcherSet {
    #[prost(message, repeated, tag = "1")]
    pub matchers: Vec<Matcher>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Silence {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(message, repeated, tag = "2")]
    pub matchers: Vec<Matcher>,
    #[prost(message, optional, tag = "3")]
    pub starts_at: Option<Timestamp>,
    #[prost(message, optional, tag = "4")]
    pub ends_at: Option<Timestamp>,
    #[prost(message, optional, tag = "5")]
    pub updated_at: Option<Timestamp>,
    #[prost(message, repeated, tag = "7")]
    pub comments: Vec<Comment>,
    #[prost(string, tag = "8")]
    pub created_by: String,
    #[prost(string, tag = "9")]
    pub comment: String,
    #[prost(map = "string, string", tag = "10")]
    pub annotations: std::collections::HashMap<String, String>,
    #[prost(message, repeated, tag = "11")]
    pub matcher_sets: Vec<MatcherSet>,
    #[prost(message, repeated, tag = "12")]
    pub receiver_matcher_sets: Vec<MatcherSet>,
}

#[derive(Clone, PartialEq, Message)]
pub struct MeshSilence {
    #[prost(message, optional, tag = "1")]
    pub silence: Option<Silence>,
    #[prost(message, optional, tag = "2")]
    pub expires_at: Option<Timestamp>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Silences {
    #[prost(message, repeated, tag = "1")]
    pub silences: Vec<Silence>,
}
