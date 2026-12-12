//! Notification log protobuf messages.
//!
//! Ported from github.com/prometheus/alertmanager/nflog/nflogpb/nflog.proto
//! (Alertmanager v0.34.1). The field tags are wire-compatible with Go.

use prost::Message;
use prost_types::Timestamp;

#[derive(Clone, PartialEq, Message)]
pub struct Receiver {
    #[prost(string, tag = "1")]
    pub group_name: String,
    #[prost(string, tag = "2")]
    pub integration: String,
    #[prost(uint32, tag = "3")]
    pub idx: u32,
}

#[derive(Clone, PartialEq, Message)]
pub struct Entry {
    #[prost(bytes = "vec", tag = "1")]
    pub group_key: Vec<u8>,
    #[prost(message, optional, tag = "2")]
    pub receiver: Option<Receiver>,
    #[prost(bytes = "vec", tag = "3")]
    pub group_hash: Vec<u8>,
    #[prost(bool, tag = "4")]
    pub resolved: bool,
    #[prost(message, optional, tag = "5")]
    pub timestamp: Option<Timestamp>,
    #[prost(uint64, repeated, packed = "true", tag = "6")]
    pub firing_alerts: Vec<u64>,
    #[prost(uint64, repeated, packed = "true", tag = "7")]
    pub resolved_alerts: Vec<u64>,
    #[prost(map = "string, message", tag = "8")]
    pub receiver_data: std::collections::HashMap<String, ReceiverDataValue>,
}

#[derive(Clone, PartialEq, Message)]
pub struct MeshEntry {
    #[prost(message, optional, tag = "1")]
    pub entry: Option<Entry>,
    #[prost(message, optional, tag = "2")]
    pub expires_at: Option<Timestamp>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ReceiverDataValue {
    #[prost(oneof = "receiver_data_value::Value", tags = "1, 2, 3")]
    pub value: Option<receiver_data_value::Value>,
}

pub mod receiver_data_value {
    #[derive(Clone, PartialEq, ::prost::Oneof)]
    pub enum Value {
        #[prost(string, tag = "1")]
        StrVal(String),
        #[prost(int64, tag = "2")]
        IntVal(i64),
        #[prost(double, tag = "3")]
        DoubleVal(f64),
    }
}
