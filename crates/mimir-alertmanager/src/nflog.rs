//! Notification log storage and deduplication state.
//!
//! Ported from Prometheus Alertmanager's nflog package. Each state entry is a
//! protobuf-delimited MeshEntry, exactly as produced by Go's protodelim.

pub mod nflogpb;
pub mod store;

pub use nflogpb::{Entry, MeshEntry, Receiver, ReceiverDataValue};

/// nflog query parameter compatibility helpers.
pub type QueryParam = fn(&mut NflogQuery) -> Result<()>;
#[derive(Debug, Clone, Default)]
pub struct NflogQuery {
    pub receiver: Option<Receiver>,
    pub group_key: String,
}
pub fn q_receiver(receiver: Receiver) -> impl Fn(&mut NflogQuery) -> Result<()> {
    move |q| {
        q.receiver = Some(receiver.clone());
        Ok(())
    }
}
pub fn q_group_key(group_key: impl Into<String>) -> impl Fn(&mut NflogQuery) -> Result<()> {
    let group_key = group_key.into();
    move |q| {
        q.group_key = group_key.clone();
        Ok(())
    }
}

use chrono::{DateTime, TimeZone, Utc};
use prost::Message;
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::time::Duration;

pub const ERR_NOT_FOUND: &str = "not found";
pub const ERR_INVALID_STATE: &str = "invalid state";

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("not found")]
    NotFound,
    #[error("invalid state")]
    InvalidState,
    #[error("no query parameters specified")]
    NoQueryParams,
    #[error("protobuf decode: {0}")]
    Decode(#[from] prost::DecodeError),
    #[error("protobuf encode: {0}")]
    Encode(#[from] prost::EncodeError),
    #[error("I/O: {0}")]
    Io(#[from] std::io::Error),
}
pub type Result<T> = std::result::Result<T, Error>;

fn ts(t: DateTime<Utc>) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: t.timestamp(),
        nanos: t.timestamp_subsec_nanos() as i32,
    }
}
fn ts_time(t: Option<&prost_types::Timestamp>) -> Option<DateTime<Utc>> {
    t.and_then(|t| Utc.timestamp_opt(t.seconds, t.nanos.max(0) as u32).single())
}

/// Receiver data is used by integrations that need stable per-receiver state.
#[derive(Debug, Clone, Default)]
pub struct Store {
    pub data: std::collections::HashMap<String, ReceiverDataValue>,
}
impl Store {
    pub fn new(entry: Option<&Entry>) -> Self {
        Self {
            data: entry.map(|e| e.receiver_data.clone()).unwrap_or_default(),
        }
    }
    pub fn get_int(&self, key: &str) -> Option<i64> {
        match self.data.get(key).and_then(|v| v.value.as_ref()) {
            Some(nflogpb::receiver_data_value::Value::IntVal(v)) => Some(*v),
            _ => None,
        }
    }
    pub fn get_float(&self, key: &str) -> Option<f64> {
        match self.data.get(key).and_then(|v| v.value.as_ref()) {
            Some(nflogpb::receiver_data_value::Value::DoubleVal(v)) => Some(*v),
            _ => None,
        }
    }
    pub fn get_str(&self, key: &str) -> Option<&str> {
        match self.data.get(key).and_then(|v| v.value.as_ref()) {
            Some(nflogpb::receiver_data_value::Value::StrVal(v)) => Some(v),
            _ => None,
        }
    }
    pub fn set_int(&mut self, key: impl Into<String>, v: i64) {
        self.data.insert(
            key.into(),
            ReceiverDataValue {
                value: Some(nflogpb::receiver_data_value::Value::IntVal(v)),
            },
        );
    }
    pub fn set_float(&mut self, key: impl Into<String>, v: f64) {
        self.data.insert(
            key.into(),
            ReceiverDataValue {
                value: Some(nflogpb::receiver_data_value::Value::DoubleVal(v)),
            },
        );
    }
    pub fn set_str(&mut self, key: impl Into<String>, v: impl Into<String>) {
        self.data.insert(
            key.into(),
            ReceiverDataValue {
                value: Some(nflogpb::receiver_data_value::Value::StrVal(v.into())),
            },
        );
    }
    pub fn delete(&mut self, key: &str) {
        self.data.remove(key);
    }
}

fn state_key(group_key: &str, receiver: &Receiver) -> String {
    format!(
        "{group_key}\n{}\n{}\n{}",
        receiver.group_name, receiver.integration, receiver.idx
    )
}

/// Notification log.
type BroadcastFn = std::sync::Arc<dyn Fn(&[u8]) + Send + Sync>;

pub struct Log {
    inner: parking_lot::RwLock<BTreeMap<String, MeshEntry>>,
    retention: Duration,
    broadcast: parking_lot::RwLock<BroadcastFn>,
}
impl Log {
    pub fn new(retention: Duration) -> Self {
        Self {
            inner: parking_lot::RwLock::new(BTreeMap::new()),
            retention,
            broadcast: parking_lot::RwLock::new(std::sync::Arc::new(|_| {})),
        }
    }
    pub fn set_broadcast(&self, f: BroadcastFn) {
        *self.broadcast.write() = f;
    }
    pub fn log(
        &self,
        receiver: Receiver,
        group_key: impl Into<String>,
        firing: Vec<u64>,
        resolved: Vec<u64>,
        store: Option<&Store>,
        expiry: Duration,
    ) -> Result<()> {
        self.log_at(receiver, group_key, firing, resolved, store, expiry, Utc::now())
    }
    #[allow(clippy::too_many_arguments)]
    pub fn log_at(
        &self,
        receiver: Receiver,
        group_key: impl Into<String>,
        firing: Vec<u64>,
        resolved: Vec<u64>,
        store: Option<&Store>,
        expiry: Duration,
        now: DateTime<Utc>,
    ) -> Result<()> {
        let group_key = group_key.into();
        let key = state_key(&group_key, &receiver);
        let mut inner = self.inner.write();
        if let Some(prev) = inner.get(&key) {
            if ts_time(prev.entry.as_ref().and_then(|e| e.timestamp.as_ref()))
                .is_some_and(|t| t > now)
            {
                return Ok(());
            }
        }
        let mut expires = now
            + chrono::Duration::from_std(self.retention)
                .unwrap_or_else(|_| chrono::Duration::zero());
        if !expiry.is_zero() && self.retention > expiry {
            expires = now
                + chrono::Duration::from_std(expiry).unwrap_or_else(|_| chrono::Duration::zero());
        }
        let entry = Entry {
            group_key: group_key.clone().into_bytes(),
            receiver: Some(receiver),
            group_hash: Vec::new(),
            resolved: false,
            timestamp: Some(ts(now)),
            firing_alerts: firing,
            resolved_alerts: resolved,
            receiver_data: store.map(|s| s.data.clone()).unwrap_or_default(),
        };
        let mesh = MeshEntry {
            entry: Some(entry),
            expires_at: Some(ts(expires)),
        };
        let mut bytes = Vec::new();
        mesh.encode_length_delimited(&mut bytes)?;
        inner.insert(key, mesh);
        drop(inner);
        (self.broadcast.read())(&bytes);
        Ok(())
    }
    pub fn query_params(&self, params: &[QueryParam]) -> Result<Vec<Entry>> {
        let mut q = NflogQuery::default();
        for p in params {
            p(&mut q)?;
        }
        let receiver = q.receiver.ok_or(Error::NoQueryParams)?;
        self.query(&receiver, &q.group_key).map(|e| vec![e])
    }
    pub fn query(&self, receiver: &Receiver, group_key: &str) -> Result<Entry> {
        if group_key.is_empty() {
            return Err(Error::NoQueryParams);
        }
        self.inner
            .read()
            .get(&state_key(group_key, receiver))
            .and_then(|m| m.entry.clone())
            .ok_or(Error::NotFound)
    }
    pub fn gc(&self) -> Result<usize> {
        self.gc_at(Utc::now())
    }
    pub fn gc_at(&self, now: DateTime<Utc>) -> Result<usize> {
        let mut inner = self.inner.write();
        let before = inner.len();
        for e in inner.values() {
            if e.expires_at
                .as_ref()
                .is_none_or(|t| t.seconds == 0 && t.nanos == 0)
            {
                return Err(Error::InvalidState);
            }
        }
        inner.retain(|_, e| ts_time(e.expires_at.as_ref()).is_some_and(|t| t > now));
        Ok(before - inner.len())
    }
    pub fn snapshot<W: Write>(&self, mut w: W) -> Result<u64> {
        let inner = self.inner.read();
        let mut n = 0;
        for e in inner.values() {
            let mut b = Vec::new();
            e.encode_length_delimited(&mut b)?;
            n += b.len() as u64;
            w.write_all(&b)?;
        }
        Ok(n)
    }
    pub fn marshal_binary(&self) -> Result<Vec<u8>> {
        let mut v = Vec::new();
        self.snapshot(&mut v)?;
        Ok(v)
    }
    pub fn load_snapshot<R: Read>(&mut self, r: R) -> Result<()> {
        self.inner.write().clone_from(&decode_state(r)?);
        Ok(())
    }
    pub fn merge(&self, bytes: &[u8]) -> Result<()> {
        let incoming = decode_state(bytes)?;
        let now = Utc::now();
        let mut merged = 0usize;
        let mut inner = self.inner.write();
        for (key, entry) in incoming {
            if ts_time(entry.expires_at.as_ref()).is_some_and(|t| t <= now) {
                continue;
            }
            let newer = inner.get(&key).is_none_or(|old| {
                ts_time(old.entry.as_ref().and_then(|e| e.timestamp.as_ref()))
                    < ts_time(entry.entry.as_ref().and_then(|e| e.timestamp.as_ref()))
            });
            if newer {
                inner.insert(key, entry);
                merged += 1;
            }
        }
        drop(inner);
        // Go only re-gossips entries it did not know yet, and never
        // oversized messages (they already reached every peer).
        if !oversized_message(bytes) {
            let broadcast = self.broadcast.read().clone();
            for _ in 0..merged {
                broadcast(bytes);
            }
        }
        Ok(())
    }
    pub fn len(&self) -> usize {
        self.inner.read().len()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}
/// Go `cluster.MaxGossipPacketSize`.
pub const MAX_GOSSIP_PACKET_SIZE: usize = 1400;

/// Go `cluster.OversizedMessage`.
pub fn oversized_message(b: &[u8]) -> bool {
    b.len() > MAX_GOSSIP_PACKET_SIZE / 2
}

fn decode_state<R: Read>(mut r: R) -> Result<BTreeMap<String, MeshEntry>> {
    let mut b = Vec::new();
    r.read_to_end(&mut b)?;
    let mut s = &b[..];
    let mut out = BTreeMap::new();
    while !s.is_empty() {
        let m = MeshEntry::decode_length_delimited(&mut s)?;
        let e = m.entry.clone().ok_or(Error::InvalidState)?;
        let rec = e.receiver.clone().ok_or(Error::InvalidState)?;
        out.insert(state_key(&String::from_utf8_lossy(&e.group_key), &rec), m);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn recv() -> Receiver {
        Receiver {
            group_name: "g".into(),
            integration: "webhook".into(),
            idx: 0,
        }
    }
    #[test]
    fn log_query_and_snapshot() {
        let l = Log::new(Duration::from_secs(3600));
        let mut st = Store::default();
        st.set_str("k", "v");
        l.log(
            recv(),
            "group",
            vec![1, 2],
            vec![],
            Some(&st),
            Duration::ZERO,
        )
        .unwrap();
        let e = l.query(&recv(), "group").unwrap();
        assert_eq!(e.firing_alerts, vec![1, 2]);
        assert_eq!(st.get_str("k"), Some("v"));
        let b = l.marshal_binary().unwrap();
        let mut l2 = Log::new(Duration::from_secs(3600));
        l2.load_snapshot(b.as_slice()).unwrap();
        assert_eq!(l2.len(), 1);
    }
    #[test]
    fn gc_expired() {
        let l = Log::new(Duration::from_secs(1));
        l.log(recv(), "g", vec![], vec![], None, Duration::from_secs(1))
            .unwrap();
        assert_eq!(
            l.gc_at(Utc::now() + chrono::Duration::seconds(2)).unwrap(),
            1
        );
    }
}
