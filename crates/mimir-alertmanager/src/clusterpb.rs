//! Protobuf types from Prometheus Alertmanager cluster protocol.
//!
//! Ported from github.com/prometheus/alertmanager/cluster/clusterpb/cluster.proto

use prost::Message;

#[derive(Clone, PartialEq, Message)]
pub struct Part {
    #[prost(string, tag = "1")]
    pub key: String,
    #[prost(bytes = "vec", tag = "2")]
    pub data: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
pub struct FullState {
    #[prost(message, repeated, tag = "1")]
    pub parts: Vec<Part>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum MemberlistMessageKind {
    Stream = 0,
    Packet = 1,
}

#[derive(Clone, PartialEq, Message)]
pub struct MemberlistMessage {
    #[prost(string, tag = "1")]
    pub version: String,
    #[prost(enumeration = "MemberlistMessageKind", tag = "2")]
    pub kind: i32,
    #[prost(string, tag = "3")]
    pub from_addr: String,
    #[prost(bytes = "vec", tag = "4")]
    pub msg: Vec<u8>,
}
