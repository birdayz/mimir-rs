//! Ported from github.com/grafana/mimir/pkg/mimirpb/compat.go,
//! compat_slice.go, custom.go, errors.go, query_response_extra.go, and validate.go.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use prost::Message as _;
use xxhash_rust::xxh64::{xxh64, Xxh64};

use crate::cortexpb;

/// Matches `nonStableHashFastPathCap` in `pkg/mimirpb/compat.go`.
pub const NON_STABLE_HASH_FAST_PATH_CAP: usize = 1024;

static IS_TESTING_JSON: AtomicBool = AtomicBool::new(false);

pub fn set_json_testing_mode(enabled: bool) {
    IS_TESTING_JSON.store(enabled, Ordering::Relaxed);
}

#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LabelAdapter {
    pub name: String,
    pub value: String,
}

impl prost::Message for LabelAdapter {
    fn encode_raw(&self, buf: &mut impl bytes::BufMut) {
        if !self.name.is_empty() {
            prost::encoding::string::encode(1, &self.name, buf);
        }
        if !self.value.is_empty() {
            prost::encoding::string::encode(2, &self.value, buf);
        }
    }

    fn merge_field(
        &mut self,
        tag: u32,
        wire_type: prost::encoding::WireType,
        buf: &mut impl bytes::Buf,
        ctx: prost::encoding::DecodeContext,
    ) -> Result<(), prost::DecodeError> {
        match tag {
            1 => prost::encoding::string::merge(wire_type, &mut self.name, buf, ctx)?,
            2 => prost::encoding::string::merge(wire_type, &mut self.value, buf, ctx)?,
            _ => prost::encoding::skip_field(wire_type, tag, buf, ctx)?,
        }
        Ok(())
    }

    fn encoded_len(&self) -> usize {
        let mut len = 0;
        if !self.name.is_empty() {
            len += prost::encoding::string::encoded_len(1, &self.name);
        }
        if !self.value.is_empty() {
            len += prost::encoding::string::encoded_len(2, &self.value);
        }
        len
    }

    fn clear(&mut self) {
        self.name.clear();
        self.value.clear();
    }
}

pub type UnsafeMutableLabel = LabelAdapter;
pub type UnsafeMutableString = String;

impl LabelAdapter {
    pub fn new(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            value: value.into(),
        }
    }

    pub fn encoded_len(&self) -> usize {
        let mut n = 0usize;
        if !self.name.is_empty() {
            let l = self.name.len();
            n += 1 + l + prost::encoding::encoded_len_varint(l as u64);
        }
        if !self.value.is_empty() {
            let l = self.value.len();
            n += 1 + l + prost::encoding::encoded_len_varint(l as u64);
        }
        n
    }

    pub fn marshal(&self) -> Result<Vec<u8>, prost::EncodeError> {
        let pair = cortexpb::LabelPair {
            name: Bytes::copy_from_slice(self.name.as_bytes()),
            value: Bytes::copy_from_slice(self.value.as_bytes()),
        };
        Ok(pair.encode_to_vec())
    }

    pub fn unmarshal(&mut self, data: &[u8]) -> Result<(), prost::DecodeError> {
        let pair = cortexpb::LabelPair::decode(data)?;
        self.name = bytes_as_lossy_str(&pair.name).into_owned();
        self.value = bytes_as_lossy_str(&pair.value).into_owned();
        Ok(())
    }

    pub fn compare(&self, other: &Self) -> std::cmp::Ordering {
        self.name
            .cmp(&other.name)
            .then_with(|| self.value.cmp(&other.value))
    }
}

impl From<&cortexpb::LabelPair> for LabelAdapter {
    fn from(lp: &cortexpb::LabelPair) -> Self {
        Self {
            name: bytes_as_lossy_str(&lp.name).into_owned(),
            value: bytes_as_lossy_str(&lp.value).into_owned(),
        }
    }
}

impl From<&LabelAdapter> for cortexpb::LabelPair {
    fn from(la: &LabelAdapter) -> Self {
        Self {
            name: Bytes::copy_from_slice(la.name.as_bytes()),
            value: Bytes::copy_from_slice(la.value.as_bytes()),
        }
    }
}

/// Prometheus `labels.Label` representation.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PromLabel {
    pub name: String,
    pub value: String,
}

/// Sealed, validated Prometheus `stringlabels` buffer.
///
/// Values can only be produced by encoding valid UTF-8 string pairs, so consumers may skip
/// framing and UTF-8 validation when wrapping the bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ValidStringLabels(Bytes);

impl ValidStringLabels {
    /// Returns the shared empty `stringlabels` value.
    pub fn empty() -> Self {
        static EMPTY: OnceLock<ValidStringLabels> = OnceLock::new();
        EMPTY.get_or_init(|| Self(Bytes::new())).clone()
    }

    /// Encodes valid `(name, value)` string pairs using Prometheus `stringlabels` framing.
    pub fn from_pairs<'a>(
        pairs: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Result<Self, &'static str> {
        let mut pairs: Vec<(&str, &str)> = pairs.into_iter().collect();
        pairs.sort_by(|a, b| a.0.cmp(b.0));
        let mut data = Vec::new();
        for (name, value) in pairs {
            if name.len() > MAX_STRINGLABEL_LEN || value.len() > MAX_STRINGLABEL_LEN {
                return Err("string too long to encode as label");
            }
            push_stringlabel_bytes(&mut data, name.as_bytes());
            push_stringlabel_bytes(&mut data, value.as_bytes());
        }
        if data.is_empty() {
            return Ok(Self::empty());
        }
        Ok(Self(Bytes::from(data)))
    }

    /// Encodes `PromLabels::try_encode_stringlabels_bytes` output without re-validation.
    pub fn try_from_prom_labels(labels: &PromLabels) -> Result<Self, &'static str> {
        let bytes = labels.try_encode_stringlabels_bytes()?;
        if bytes.is_empty() {
            return Ok(Self::empty());
        }
        Ok(Self(bytes))
    }

    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    #[inline]
    pub fn into_bytes(self) -> Bytes {
        self.0
    }
}

/// Prometheus `labels.Labels` representation with optional contiguous backing buffer (`CopyLabels`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PromLabels {
    pub labels: Vec<PromLabel>,
}

impl PromLabels {
    pub fn from_strings(pairs: &[&str]) -> Self {
        assert!(pairs.len().is_multiple_of(2), "pairs must have even length");
        let mut labels = Vec::with_capacity(pairs.len() / 2);
        for [name, value] in pairs.as_chunks::<2>().0 {
            labels.push(PromLabel {
                name: (*name).to_string(),
                value: (*value).to_string(),
            });
        }
        labels.sort_by(|a, b| a.name.cmp(&b.name));
        Self { labels }
    }

    pub fn from_map(map: &BTreeMap<&str, &str>) -> Self {
        let mut labels: Vec<PromLabel> = map
            .iter()
            .map(|(k, v)| PromLabel {
                name: (*k).to_string(),
                value: (*v).to_string(),
            })
            .collect();
        labels.sort_by(|a, b| a.name.cmp(&b.name));
        Self { labels }
    }

    pub fn get(&self, name: &str) -> Option<&str> {
        self.labels
            .iter()
            .find(|l| l.name == name)
            .map(|l| l.value.as_str())
    }

    /// Returns the Prometheus `stringlabels` flat-buffer byte size (`labels.Labels.ByteSize()`).
    pub fn byte_size(&self) -> usize {
        self.labels
            .iter()
            .map(|l| {
                stringlabel_size_len(l.name.len())
                    + l.name.len()
                    + stringlabel_size_len(l.value.len())
                    + l.value.len()
            })
            .sum()
    }

    /// Computes Prometheus `labels.Labels.Hash()` (`xxhash64` seed 0 over the `stringlabels` buffer).
    pub fn hash(&self) -> u64 {
        hash_stringlabels_iter(
            self.labels
                .iter()
                .map(|l| (l.name.as_bytes(), l.value.as_bytes())),
        )
    }

    pub fn try_encode_stringlabels_bytes(&self) -> Result<Bytes, &'static str> {
        if self.labels.is_empty() {
            return Ok(Bytes::new());
        }
        let mut cap = 0usize;
        for l in &self.labels {
            let nlen = l.name.len();
            let vlen = l.value.len();
            if nlen > MAX_STRINGLABEL_LEN || vlen > MAX_STRINGLABEL_LEN {
                return Err("string too long to encode as label");
            }
            cap = cap
                .checked_add(stringlabel_size_len(nlen) + nlen + stringlabel_size_len(vlen) + vlen)
                .ok_or("string too long to encode as label")?;
        }
        let mut data = Vec::with_capacity(cap);
        for l in &self.labels {
            push_stringlabel_bytes(&mut data, l.name.as_bytes());
            push_stringlabel_bytes(&mut data, l.value.as_bytes());
        }
        Ok(Bytes::from(data))
    }

    pub fn encode_stringlabels_bytes(&self) -> Bytes {
        self.try_encode_stringlabels_bytes()
            .expect("string too long to encode as label")
    }
}

pub const MAX_STRINGLABEL_LEN: usize = (1 << 24) - 1;

#[inline]
fn stringlabel_size_len(len: usize) -> usize {
    if len < 255 {
        1
    } else {
        4
    }
}

#[inline]
fn push_stringlabel_bytes(buf: &mut Vec<u8>, s: &[u8]) {
    let len = s.len();
    debug_assert!(len <= MAX_STRINGLABEL_LEN);
    if len < 255 {
        buf.push(len as u8);
    } else {
        buf.push(255u8);
        buf.push((len & 0xff) as u8);
        buf.push(((len >> 8) & 0xff) as u8);
        buf.push(((len >> 16) & 0xff) as u8);
    }
    buf.extend_from_slice(s);
}

#[inline]
fn write_stringlabel_into_buf(buf: &mut [u8], pos: &mut usize, s: &[u8]) {
    let len = s.len();
    if len < 255 {
        buf[*pos] = len as u8;
        *pos += 1;
    } else {
        buf[*pos] = 255u8;
        buf[*pos + 1] = (len & 0xff) as u8;
        buf[*pos + 2] = ((len >> 8) & 0xff) as u8;
        buf[*pos + 3] = ((len >> 16) & 0xff) as u8;
        *pos += 4;
    }
    buf[*pos..*pos + len].copy_from_slice(s);
    *pos += len;
}

#[inline]
fn update_stringlabel_hasher(h: &mut Xxh64, s: &[u8]) {
    let len = s.len();
    if len < 255 {
        h.update(&[len as u8]);
    } else {
        h.update(&[
            255u8,
            (len & 0xff) as u8,
            ((len >> 8) & 0xff) as u8,
            ((len >> 16) & 0xff) as u8,
        ]);
    }
    h.update(s);
}

fn hash_stringlabels_iter<'a>(iter: impl Iterator<Item = (&'a [u8], &'a [u8])>) -> u64 {
    let mut stack = [0u8; NON_STABLE_HASH_FAST_PATH_CAP];
    let mut pos = 0usize;
    let mut hasher: Option<Xxh64> = None;
    for (name, value) in iter {
        if let Some(ref mut h) = hasher {
            update_stringlabel_hasher(h, name);
            update_stringlabel_hasher(h, value);
            continue;
        }
        let needed = stringlabel_size_len(name.len())
            + name.len()
            + stringlabel_size_len(value.len())
            + value.len();
        if pos + needed <= stack.len() {
            write_stringlabel_into_buf(&mut stack, &mut pos, name);
            write_stringlabel_into_buf(&mut stack, &mut pos, value);
        } else {
            let mut h = Xxh64::new(0);
            h.update(&stack[..pos]);
            update_stringlabel_hasher(&mut h, name);
            update_stringlabel_hasher(&mut h, value);
            hasher = Some(h);
        }
    }
    match hasher {
        Some(h) => h.digest(),
        None => xxh64(&stack[..pos], 0),
    }
}

#[inline]
pub(crate) fn bytes_as_lossy_str(b: &[u8]) -> Cow<'_, str> {
    match simdutf8::basic::from_utf8(b) {
        Ok(s) => Cow::Borrowed(s),
        Err(_) => String::from_utf8_lossy(b),
    }
}

#[inline]
pub fn are_label_pairs_sorted_by_name(ls: &[cortexpb::LabelPair]) -> bool {
    for i in 1..ls.len() {
        let prev = bytes_as_lossy_str(&ls[i - 1].name);
        let cur = bytes_as_lossy_str(&ls[i].name);
        if cur.as_ref() < prev.as_ref() {
            return false;
        }
    }
    true
}

#[inline]
pub fn are_label_adapters_sorted_by_name(ls: &[LabelAdapter]) -> bool {
    for i in 1..ls.len() {
        if ls[i].name < ls[i - 1].name {
            return false;
        }
    }
    true
}

pub fn hash_label_adapters(ls: &[LabelAdapter]) -> u64 {
    if are_label_adapters_sorted_by_name(ls) {
        hash_stringlabels_iter(ls.iter().map(|l| (l.name.as_bytes(), l.value.as_bytes())))
    } else {
        let mut idxs: Vec<usize> = (0..ls.len()).collect();
        idxs.sort_by(|&a, &b| ls[a].name.cmp(&ls[b].name));
        hash_stringlabels_iter(
            idxs.into_iter()
                .map(|i| (ls[i].name.as_bytes(), ls[i].value.as_bytes())),
        )
    }
}

pub fn hash_label_pairs(ls: &[cortexpb::LabelPair]) -> u64 {
    if !are_label_pairs_sorted_by_name(ls) {
        return from_label_pairs_to_labels(ls).hash();
    }
    let mut stack = [0u8; NON_STABLE_HASH_FAST_PATH_CAP];
    let mut pos = 0usize;
    let mut hasher: Option<Xxh64> = None;
    for l in ls {
        let name = bytes_as_lossy_str(&l.name);
        let value = bytes_as_lossy_str(&l.value);
        let nb = name.as_bytes();
        let vb = value.as_bytes();
        if let Some(ref mut h) = hasher {
            update_stringlabel_hasher(h, nb);
            update_stringlabel_hasher(h, vb);
            continue;
        }
        let needed =
            stringlabel_size_len(nb.len()) + nb.len() + stringlabel_size_len(vb.len()) + vb.len();
        if pos + needed <= stack.len() {
            write_stringlabel_into_buf(&mut stack, &mut pos, nb);
            write_stringlabel_into_buf(&mut stack, &mut pos, vb);
        } else {
            let mut h = Xxh64::new(0);
            h.update(&stack[..pos]);
            update_stringlabel_hasher(&mut h, nb);
            update_stringlabel_hasher(&mut h, vb);
            hasher = Some(h);
        }
    }
    match hasher {
        Some(h) => h.digest(),
        None => xxh64(&stack[..pos], 0),
    }
}

#[inline]
pub fn are_str_pairs_sorted_by_name(pairs: &[(&str, &str)]) -> bool {
    pairs.windows(2).all(|w| w[0].0 <= w[1].0)
}

/// Exact Prometheus stringlabels hash over an iterator already in canonical name order.
pub fn hash_sorted_str_pairs<'a>(pairs: impl Iterator<Item = (&'a str, &'a str)>) -> u64 {
    hash_stringlabels_iter(pairs.map(|(n, v)| (n.as_bytes(), v.as_bytes())))
}

pub fn prom_labels_eq_str_pairs(labels: &PromLabels, pairs: &[(&str, &str)]) -> bool {
    labels.labels.len() == pairs.len()
        && labels
            .labels
            .iter()
            .zip(pairs.iter())
            .all(|(label, &(name, value))| label.name == name && label.value == value)
}

pub fn prom_labels_eq_adapters(a: &PromLabels, b: &[LabelAdapter]) -> bool {
    a.labels.len() == b.len()
        && a.labels
            .iter()
            .zip(b.iter())
            .all(|(x, y)| x.name == y.name && x.value == y.value)
}

pub fn prom_labels_eq_pairs(a: &PromLabels, b: &[cortexpb::LabelPair]) -> bool {
    a.labels.len() == b.len()
        && a.labels.iter().zip(b.iter()).all(|(x, y)| {
            let yn = bytes_as_lossy_str(&y.name);
            let yv = bytes_as_lossy_str(&y.value);
            x.name == yn.as_ref() && x.value == yv.as_ref()
        })
}

pub fn from_label_pairs_to_labels(ls: &[cortexpb::LabelPair]) -> PromLabels {
    let mut labels: Vec<PromLabel> = ls
        .iter()
        .map(|l| PromLabel {
            name: bytes_as_lossy_str(&l.name).into_owned(),
            value: bytes_as_lossy_str(&l.value).into_owned(),
        })
        .collect();
    if !labels.windows(2).all(|w| w[0].name <= w[1].name) {
        labels.sort_by(|a, b| a.name.cmp(&b.name));
    }
    PromLabels { labels }
}

const ERR_STRING_TOO_LONG: &str = "string too long to encode as label";

/// Reusable, call-local scratch buffer for Prometheus `stringlabels` framing.
#[derive(Debug, Default)]
pub(crate) struct StringLabelsScratch {
    buf: Vec<u8>,
}

impl StringLabelsScratch {
    /// Encodes pairs in the given order. Returns false, leaving buf empty, if any name or
    /// value is longer than MAX_STRINGLABEL_LEN.
    pub(crate) fn encode_str_pairs<'a, I>(&mut self, pairs: I) -> bool
    where
        I: IntoIterator<Item = (&'a str, &'a str)>,
        I::IntoIter: Clone,
    {
        self.buf.clear();
        let iter = pairs.into_iter();
        let mut total = 0usize;
        for (name, value) in iter.clone() {
            if name.len() > MAX_STRINGLABEL_LEN || value.len() > MAX_STRINGLABEL_LEN {
                return false;
            }
            let Some(next) = total
                .checked_add(stringlabel_size_len(name.len()))
                .and_then(|n| n.checked_add(name.len()))
                .and_then(|n| n.checked_add(stringlabel_size_len(value.len())))
                .and_then(|n| n.checked_add(value.len()))
            else {
                return false;
            };
            total = next;
        }
        self.buf.reserve(total);
        for (name, value) in iter {
            push_stringlabel_bytes(&mut self.buf, name.as_bytes());
            push_stringlabel_bytes(&mut self.buf, value.as_bytes());
        }
        true
    }

    pub(crate) fn encode_prom_labels(&mut self, labels: &PromLabels) -> bool {
        self.encode_str_pairs(
            labels
                .labels
                .iter()
                .map(|l| (l.name.as_str(), l.value.as_str())),
        )
    }

    #[inline]
    pub(crate) fn as_bytes(&self) -> &[u8] {
        &self.buf
    }

    #[inline]
    pub(crate) fn hash(&self) -> u64 {
        xxh64(&self.buf, 0)
    }

    pub(crate) fn to_valid(&self) -> ValidStringLabels {
        if self.buf.is_empty() {
            return ValidStringLabels::empty();
        }
        ValidStringLabels(Bytes::copy_from_slice(&self.buf))
    }
}

#[derive(Debug)]
enum SharedRepr {
    Valid(ValidStringLabels),
    Oversize(PromLabels),
}

/// Reference-counted label set. The common case stores only a contiguous
/// `stringlabels` buffer; oversized sets retain their `PromLabels`.
#[derive(Clone, Debug)]
pub struct SharedPromLabels {
    inner: Arc<SharedRepr>,
}

impl SharedPromLabels {
    pub fn new(labels: PromLabels) -> Self {
        match ValidStringLabels::try_from_prom_labels(&labels) {
            Ok(valid) => Self {
                inner: Arc::new(SharedRepr::Valid(valid)),
            },
            Err(_) => Self {
                inner: Arc::new(SharedRepr::Oversize(labels)),
            },
        }
    }

    pub(crate) fn from_valid(valid: ValidStringLabels) -> Self {
        Self {
            inner: Arc::new(SharedRepr::Valid(valid)),
        }
    }

    pub fn empty() -> Self {
        static EMPTY: OnceLock<Arc<SharedRepr>> = OnceLock::new();
        Self {
            inner: Arc::clone(
                EMPTY.get_or_init(|| Arc::new(SharedRepr::Valid(ValidStringLabels::empty()))),
            ),
        }
    }

    #[inline]
    pub fn try_valid_stringlabels(&self) -> Result<ValidStringLabels, &'static str> {
        match self.inner.as_ref() {
            SharedRepr::Valid(valid) => Ok(valid.clone()),
            SharedRepr::Oversize(_) => Err(ERR_STRING_TOO_LONG),
        }
    }

    #[inline]
    pub fn try_stringlabels_bytes(&self) -> Result<Bytes, &'static str> {
        self.try_valid_stringlabels()
            .map(ValidStringLabels::into_bytes)
    }

    #[inline]
    pub fn stringlabels_bytes(&self) -> Bytes {
        self.try_stringlabels_bytes().expect(ERR_STRING_TOO_LONG)
    }

    #[inline]
    pub fn has_valid_stringlabels(&self) -> Result<(), &'static str> {
        match self.inner.as_ref() {
            SharedRepr::Valid(_) => Ok(()),
            SharedRepr::Oversize(_) => Err(ERR_STRING_TOO_LONG),
        }
    }

    pub fn len(&self) -> usize {
        match self.inner.as_ref() {
            SharedRepr::Valid(valid) => ValidPairIter {
                data: valid.as_bytes(),
                pos: 0,
            }
            .count(),
            SharedRepr::Oversize(labels) => labels.labels.len(),
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        match self.inner.as_ref() {
            SharedRepr::Valid(valid) => valid.as_bytes().is_empty(),
            SharedRepr::Oversize(labels) => labels.labels.is_empty(),
        }
    }

    #[inline]
    pub fn byte_size(&self) -> usize {
        match self.inner.as_ref() {
            SharedRepr::Valid(valid) => valid.as_bytes().len(),
            SharedRepr::Oversize(labels) => labels.byte_size(),
        }
    }

    #[inline]
    pub fn hash(&self) -> u64 {
        match self.inner.as_ref() {
            SharedRepr::Valid(valid) => xxh64(valid.as_bytes(), 0),
            SharedRepr::Oversize(labels) => labels.hash(),
        }
    }

    pub fn to_prom_labels(&self) -> PromLabels {
        match self.inner.as_ref() {
            SharedRepr::Valid(valid) => {
                let data = valid.as_bytes();
                let mut labels = Vec::with_capacity(self.len());
                let mut pos = 0usize;
                while pos < data.len() {
                    let (name, next) = next_stringlabel(data, pos);
                    let (value, next) = next_stringlabel(data, next);
                    labels.push(PromLabel {
                        name: std::str::from_utf8(name)
                            .expect("ValidStringLabels holds UTF-8")
                            .to_owned(),
                        value: std::str::from_utf8(value)
                            .expect("ValidStringLabels holds UTF-8")
                            .to_owned(),
                    });
                    pos = next;
                }
                PromLabels { labels }
            }
            SharedRepr::Oversize(labels) => labels.clone(),
        }
    }

    pub fn compare(&self, other: &Self) -> i32 {
        if Self::ptr_eq(self, other) {
            return 0;
        }
        if let (SharedRepr::Valid(a), SharedRepr::Valid(b)) =
            (self.inner.as_ref(), other.inner.as_ref())
        {
            if a.as_bytes() == b.as_bytes() {
                return 0;
            }
        }
        let mut a = self.pairs();
        let mut b = other.pairs();
        loop {
            match (a.next(), b.next()) {
                (Some((an, av)), Some((bn, bv))) => {
                    match an.cmp(bn) {
                        std::cmp::Ordering::Less => return -1,
                        std::cmp::Ordering::Greater => return 1,
                        std::cmp::Ordering::Equal => {}
                    }
                    match av.cmp(bv) {
                        std::cmp::Ordering::Less => return -1,
                        std::cmp::Ordering::Greater => return 1,
                        std::cmp::Ordering::Equal => {}
                    }
                }
                (None, None) => return 0,
                (None, Some(_)) => return -1,
                (Some(_), None) => return 1,
            }
        }
    }

    pub(crate) fn eq_encoded(&self, encoded: &[u8]) -> bool {
        match self.inner.as_ref() {
            SharedRepr::Valid(valid) => valid.as_bytes() == encoded,
            SharedRepr::Oversize(_) => false,
        }
    }

    pub(crate) fn eq_oversize_pairs(&self, pairs: &[(&str, &str)]) -> bool {
        match self.inner.as_ref() {
            SharedRepr::Valid(_) => false,
            SharedRepr::Oversize(labels) => prom_labels_eq_str_pairs(labels, pairs),
        }
    }

    #[inline]
    pub fn ptr_eq(a: &Self, b: &Self) -> bool {
        Arc::ptr_eq(&a.inner, &b.inner)
    }

    fn pairs(&self) -> PairIter<'_> {
        match self.inner.as_ref() {
            SharedRepr::Valid(valid) => PairIter::Valid(ValidPairIter {
                data: valid.as_bytes(),
                pos: 0,
            }),
            SharedRepr::Oversize(labels) => PairIter::Prom(labels.labels.iter()),
        }
    }
}

#[inline]
fn next_stringlabel(data: &[u8], pos: usize) -> (&[u8], usize) {
    let len = if data[pos] < 255 {
        data[pos] as usize
    } else {
        data[pos + 1] as usize | (data[pos + 2] as usize) << 8 | (data[pos + 3] as usize) << 16
    };
    let start = if data[pos] < 255 { pos + 1 } else { pos + 4 };
    (&data[start..start + len], start + len)
}

struct ValidPairIter<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Iterator for ValidPairIter<'a> {
    type Item = (&'a [u8], &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        if self.pos >= self.data.len() {
            return None;
        }
        let (name, next) = next_stringlabel(self.data, self.pos);
        let (value, next) = next_stringlabel(self.data, next);
        self.pos = next;
        Some((name, value))
    }
}

enum PairIter<'a> {
    Valid(ValidPairIter<'a>),
    Prom(std::slice::Iter<'a, PromLabel>),
}

impl<'a> Iterator for PairIter<'a> {
    type Item = (&'a [u8], &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            PairIter::Valid(iter) => iter.next(),
            PairIter::Prom(iter) => iter.next().map(|l| (l.name.as_bytes(), l.value.as_bytes())),
        }
    }
}

fn label_pairs_eq<'a>(
    a: impl Iterator<Item = (&'a [u8], &'a [u8])>,
    b: impl Iterator<Item = (&'a [u8], &'a [u8])>,
) -> bool {
    let mut a = a.peekable();
    let mut b = b.peekable();
    loop {
        match (a.next(), b.next()) {
            (None, None) => return true,
            (Some((an, av)), Some((bn, bv))) => {
                if an != bn || av != bv {
                    return false;
                }
            }
            _ => return false,
        }
    }
}

impl Default for SharedPromLabels {
    fn default() -> Self {
        Self::empty()
    }
}

impl AsRef<PromLabels> for PromLabels {
    #[inline]
    fn as_ref(&self) -> &PromLabels {
        self
    }
}

impl From<PromLabels> for SharedPromLabels {
    fn from(labels: PromLabels) -> Self {
        Self::new(labels)
    }
}

impl PartialEq for SharedPromLabels {
    fn eq(&self, other: &Self) -> bool {
        Self::ptr_eq(self, other) || label_pairs_eq(self.pairs(), other.pairs())
    }
}

impl Eq for SharedPromLabels {}

impl PartialEq<PromLabels> for SharedPromLabels {
    fn eq(&self, other: &PromLabels) -> bool {
        self.len() == other.labels.len()
            && self
                .pairs()
                .zip(other.labels.iter())
                .all(|((n, v), l)| n == l.name.as_bytes() && v == l.value.as_bytes())
    }
}

impl PartialEq<SharedPromLabels> for PromLabels {
    #[inline]
    fn eq(&self, other: &SharedPromLabels) -> bool {
        other == self
    }
}

/// Compact contiguous-buffer copy of labels (ported from `CopyLabels` in `pkg/mimirpb/compat_slice.go`).
/// Stores all label names and values in one contiguous `String` allocation with byte offsets.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContiguousLabels {
    backing: String,
    offsets: Vec<(usize, usize, usize, usize)>,
}

impl ContiguousLabels {
    pub fn from_labels(input: &[PromLabel]) -> Self {
        let total: usize = input.iter().map(|l| l.name.len() + l.value.len()).sum();
        let mut backing = String::with_capacity(total);
        let mut offsets = Vec::with_capacity(input.len());
        for l in input {
            let n_start = backing.len();
            backing.push_str(&l.name);
            let n_end = backing.len();
            let v_start = backing.len();
            backing.push_str(&l.value);
            let v_end = backing.len();
            offsets.push((n_start, n_end, v_start, v_end));
        }
        Self { backing, offsets }
    }

    pub fn len(&self) -> usize {
        self.offsets.len()
    }

    pub fn is_empty(&self) -> bool {
        self.offsets.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.offsets
            .iter()
            .map(|&(ns, ne, vs, ve)| (&self.backing[ns..ne], &self.backing[vs..ve]))
    }

    pub fn to_vec(&self) -> Vec<PromLabel> {
        self.iter()
            .map(|(n, v)| PromLabel {
                name: n.to_string(),
                value: v.to_string(),
            })
            .collect()
    }

    pub fn backing_ptr(&self) -> *const u8 {
        self.backing.as_ptr()
    }

    pub fn slices_with_ptrs(&self) -> Vec<(&str, &str)> {
        self.iter().collect()
    }
}

pub fn copy_labels(input: &[PromLabel]) -> ContiguousLabels {
    ContiguousLabels::from_labels(input)
}

pub fn from_label_adapters_to_labels(ls: &[LabelAdapter]) -> PromLabels {
    PromLabels {
        labels: ls
            .iter()
            .map(|l| PromLabel {
                name: l.name.clone(),
                value: l.value.clone(),
            })
            .collect(),
    }
}

pub fn from_label_adapters_to_labels_with_copy(ls: &[LabelAdapter]) -> PromLabels {
    let mut labels: Vec<PromLabel> = ls
        .iter()
        .map(|l| PromLabel {
            name: l.name.clone(),
            value: l.value.clone(),
        })
        .collect();
    if !labels.windows(2).all(|w| w[0].name <= w[1].name) {
        labels.sort_by(|a, b| a.name.cmp(&b.name));
    }
    PromLabels { labels }
}

pub fn from_labels_to_label_adapters(ls: &PromLabels) -> Vec<LabelAdapter> {
    ls.labels
        .iter()
        .map(|l| LabelAdapter {
            name: l.name.clone(),
            value: l.value.clone(),
        })
        .collect()
}

/// Compares two slices of `LabelAdapter`, matching Prometheus `labels.Compare` semantics.
/// Ported from `CompareLabelAdapters` in `pkg/mimirpb/compat.go`.
pub fn compare_label_adapters(a: &[LabelAdapter], b: &[LabelAdapter]) -> i32 {
    let min_len = a.len().min(b.len());
    for i in 0..min_len {
        match a[i].name.cmp(&b[i].name) {
            std::cmp::Ordering::Less => return -1,
            std::cmp::Ordering::Greater => return 1,
            std::cmp::Ordering::Equal => {}
        }
        match a[i].value.cmp(&b[i].value) {
            std::cmp::Ordering::Less => return -1,
            std::cmp::Ordering::Greater => return 1,
            std::cmp::Ordering::Equal => {}
        }
    }
    match a.len().cmp(&b.len()) {
        std::cmp::Ordering::Less => -1,
        std::cmp::Ordering::Greater => 1,
        std::cmp::Ordering::Equal => 0,
    }
}

/// Returns whether labels are sorted by their names in lexicographic ascending order,
/// with each name appearing once. Ported from `AreLabelNamesSortedAndUnique` in `pkg/mimirpb/validate.go`.
pub fn are_label_names_sorted_and_unique(labels: &[LabelAdapter]) -> bool {
    for i in 1..labels.len() {
        if labels[i].name <= labels[i - 1].name {
            return false;
        }
    }
    true
}

/// Ported from `NonStableHash` in `pkg/mimirpb/compat.go`.
pub fn non_stable_hash(ls: &[LabelAdapter]) -> u64 {
    let mut buf = [0u8; NON_STABLE_HASH_FAST_PATH_CAP];
    let mut len = 0usize;
    for (i, v) in ls.iter().enumerate() {
        let needed = v.name.len() + v.value.len() + 2;
        if len + needed >= NON_STABLE_HASH_FAST_PATH_CAP {
            let mut hasher = Xxh64::new(0);
            hasher.update(&buf[..len]);
            for rem in &ls[i..] {
                hasher.update(rem.name.as_bytes());
                hasher.update(&[0xff]);
                hasher.update(rem.value.as_bytes());
                hasher.update(&[0xff]);
            }
            return hasher.digest();
        }
        buf[len..len + v.name.len()].copy_from_slice(v.name.as_bytes());
        len += v.name.len();
        buf[len] = 0xff;
        len += 1;
        buf[len..len + v.value.len()].copy_from_slice(v.value.as_bytes());
        len += v.value.len();
        buf[len] = 0xff;
        len += 1;
    }
    xxh64(&buf[..len], 0)
}

pub fn from_label_adapters_to_key_string(ls: &[LabelAdapter]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(1024);
    for l in ls {
        buf.push(0xff);
        buf.extend_from_slice(l.name.as_bytes());
        buf.push(0xff);
        buf.extend_from_slice(l.value.as_bytes());
    }
    buf
}

#[inline]
fn is_go_print(ch: char) -> bool {
    crate::go_strconv::is_print(ch)
}

#[inline]
fn append_go_escaped_rune(out: &mut String, ch: char) {
    use std::fmt::Write as _;
    if ch == '"' || ch == '\\' {
        out.push('\\');
        out.push(ch);
        return;
    }
    if is_go_print(ch) {
        out.push(ch);
        return;
    }
    match ch {
        '\x07' => out.push_str("\\a"),
        '\x08' => out.push_str("\\b"),
        '\x0c' => out.push_str("\\f"),
        '\n' => out.push_str("\\n"),
        '\r' => out.push_str("\\r"),
        '\t' => out.push_str("\\t"),
        '\x0b' => out.push_str("\\v"),
        _ => {
            let r = ch as u32;
            if r < 0x20 || r == 0x7f {
                let _ = write!(out, "\\x{r:02x}");
            } else if r < 0x10000 {
                let _ = write!(out, "\\u{r:04x}");
            } else {
                let _ = write!(out, "\\U{r:08x}");
            }
        }
    }
}

/// Appends a double-quoted string matching Go's `strconv.AppendQuote`.
pub fn append_go_quote_str(out: &mut String, s: &str) {
    out.push('"');
    for ch in s.chars() {
        append_go_escaped_rune(out, ch);
    }
    out.push('"');
}

/// Appends a double-quoted byte slice matching Go's `strconv.AppendQuote` (escaping invalid UTF-8 bytes as `\xNN`).
pub fn append_go_quote_bytes(out: &mut String, bytes: &[u8]) {
    use std::fmt::Write as _;
    out.push('"');
    for chunk in bytes.utf8_chunks() {
        for ch in chunk.valid().chars() {
            append_go_escaped_rune(out, ch);
        }
        for &b in chunk.invalid() {
            let _ = write!(out, "\\x{b:02x}");
        }
    }
    out.push('"');
}

pub fn from_label_adapters_to_string(ls: &[LabelAdapter]) -> String {
    let mut out = String::new();
    let mut metric_name_idx = None;
    for (i, l) in ls.iter().enumerate() {
        if l.name == "__name__" {
            out.push_str(&l.value);
            metric_name_idx = Some(i);
            break;
        }
    }
    let mut count = 0usize;
    for (i, l) in ls.iter().enumerate() {
        if Some(i) == metric_name_idx {
            continue;
        }
        if count == 0 {
            out.push('{');
        } else {
            out.push_str(", ");
        }
        out.push_str(&l.name);
        out.push('=');
        append_go_quote_str(&mut out, &l.value);
        count += 1;
    }
    if count > 0 {
        out.push('}');
    }
    if out.is_empty() {
        return "{}".to_string();
    }
    out
}

/// Prometheus `model.MetricType` equivalent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModelMetricType {
    Counter,
    Gauge,
    Histogram,
    GaugeHistogram,
    Summary,
    Info,
    Stateset,
    Unknown,
}

impl ModelMetricType {
    pub fn as_str(&self) -> &'static str {
        match self {
            ModelMetricType::Counter => "counter",
            ModelMetricType::Gauge => "gauge",
            ModelMetricType::Histogram => "histogram",
            ModelMetricType::GaugeHistogram => "gaugehistogram",
            ModelMetricType::Summary => "summary",
            ModelMetricType::Info => "info",
            ModelMetricType::Stateset => "stateset",
            ModelMetricType::Unknown => "unknown",
        }
    }
}

/// Ported from `MetricMetadataMetricTypeToMetricType` in `pkg/mimirpb/compat.go`.
pub fn metric_metadata_metric_type_to_metric_type(mt: i32) -> ModelMetricType {
    use cortexpb::metric_metadata::MetricType;
    match MetricType::try_from(mt) {
        Ok(MetricType::Unknown) => ModelMetricType::Unknown,
        Ok(MetricType::Counter) => ModelMetricType::Counter,
        Ok(MetricType::Gauge) => ModelMetricType::Gauge,
        Ok(MetricType::Histogram) => ModelMetricType::Histogram,
        Ok(MetricType::Gaugehistogram) => ModelMetricType::GaugeHistogram,
        Ok(MetricType::Summary) => ModelMetricType::Summary,
        Ok(MetricType::Info) => ModelMetricType::Info,
        Ok(MetricType::Stateset) => ModelMetricType::Stateset,
        Err(_) => ModelMetricType::Unknown,
    }
}

/// Prometheus `promql.FPoint` equivalent.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PromFPoint {
    pub t: i64,
    pub f: f64,
}

/// Prometheus `promql.HPoint` equivalent.
#[derive(Clone, Debug, PartialEq)]
pub struct PromHPoint {
    pub t: i64,
    pub h: PromFloatHistogram,
}

/// Prometheus `histogram.Span` equivalent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PromSpan {
    pub offset: i32,
    pub length: u32,
}

/// Prometheus `histogram.CounterResetHint` equivalent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum CounterResetHint {
    UnknownCounterReset = 0,
    CounterReset = 1,
    NotCounterReset = 2,
    GaugeType = 3,
}

/// Prometheus `histogram.Histogram` equivalent.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PromHistogram {
    pub counter_reset_hint: i32,
    pub schema: i32,
    pub zero_threshold: f64,
    pub zero_count: u64,
    pub count: u64,
    pub sum: f64,
    pub positive_spans: Vec<PromSpan>,
    pub negative_spans: Vec<PromSpan>,
    pub positive_buckets: Vec<i64>,
    pub negative_buckets: Vec<i64>,
    pub custom_values: Vec<f64>,
}

/// Prometheus `histogram.FloatHistogram` equivalent.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PromFloatHistogram {
    pub counter_reset_hint: i32,
    pub schema: i32,
    pub zero_threshold: f64,
    pub zero_count: f64,
    pub count: f64,
    pub sum: f64,
    pub positive_spans: Vec<PromSpan>,
    pub negative_spans: Vec<PromSpan>,
    pub positive_buckets: Vec<f64>,
    pub negative_buckets: Vec<f64>,
    pub custom_values: Vec<f64>,
}

/// Prometheus `model.HistogramBucket` equivalent.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PromHistogramBucket {
    pub boundaries: i32,
    pub lower: f64,
    pub upper: f64,
    pub count: f64,
}

/// Prometheus `model.SampleHistogram` equivalent.
#[derive(Clone, Debug, PartialEq)]
pub struct PromSampleHistogram {
    pub count: f64,
    pub sum: f64,
    pub buckets: Vec<PromHistogramBucket>,
}

/// Prometheus `model.SampleHistogramPair` equivalent.
#[derive(Clone, Debug, PartialEq)]
pub struct PromSampleHistogramPair {
    pub timestamp: i64,
    pub histogram: Option<PromSampleHistogram>,
}

pub fn from_fpoints_to_float_samples(points: &[PromFPoint]) -> Vec<cortexpb::FloatSample> {
    points
        .iter()
        .map(|p| cortexpb::FloatSample {
            timestamp_ms: p.t,
            value: p.f,
        })
        .collect()
}

pub fn from_float_samples_to_fpoints(samples: &[cortexpb::FloatSample]) -> Vec<PromFPoint> {
    samples
        .iter()
        .map(|s| PromFPoint {
            t: s.timestamp_ms,
            f: s.value,
        })
        .collect()
}

pub fn from_hpoints_to_histograms(points: &[PromHPoint]) -> Vec<cortexpb::FloatHistogramPair> {
    points
        .iter()
        .map(|p| cortexpb::FloatHistogramPair {
            timestamp_ms: p.t,
            histogram: Some(float_histogram_from_prometheus_model(&p.h)),
        })
        .collect()
}

pub fn from_histograms_to_hpoints(histograms: &[cortexpb::FloatHistogramPair]) -> Vec<PromHPoint> {
    histograms
        .iter()
        .map(|p| PromHPoint {
            t: p.timestamp_ms,
            h: p.histogram
                .as_ref()
                .map(float_histogram_to_prometheus_model)
                .unwrap_or_default(),
        })
        .collect()
}

pub fn float_histogram_to_prometheus_model(h: &cortexpb::FloatHistogram) -> PromFloatHistogram {
    PromFloatHistogram {
        counter_reset_hint: h.counter_reset_hint as i32,
        schema: h.schema,
        zero_threshold: h.zero_threshold,
        zero_count: h.zero_count,
        count: h.count,
        sum: h.sum,
        positive_spans: h
            .positive_spans
            .iter()
            .map(|s| PromSpan {
                offset: s.offset,
                length: s.length,
            })
            .collect(),
        negative_spans: h
            .negative_spans
            .iter()
            .map(|s| PromSpan {
                offset: s.offset,
                length: s.length,
            })
            .collect(),
        positive_buckets: h.positive_buckets.clone(),
        negative_buckets: h.negative_buckets.clone(),
        custom_values: h.custom_values.clone(),
    }
}

pub fn float_histogram_from_prometheus_model(h: &PromFloatHistogram) -> cortexpb::FloatHistogram {
    cortexpb::FloatHistogram {
        counter_reset_hint: h.counter_reset_hint as u32,
        schema: h.schema,
        zero_threshold: h.zero_threshold,
        zero_count: h.zero_count,
        count: h.count,
        sum: h.sum,
        positive_spans: h
            .positive_spans
            .iter()
            .map(|s| cortexpb::BucketSpan {
                offset: s.offset,
                length: s.length,
            })
            .collect(),
        negative_spans: h
            .negative_spans
            .iter()
            .map(|s| cortexpb::BucketSpan {
                offset: s.offset,
                length: s.length,
            })
            .collect(),
        positive_buckets: h.positive_buckets.clone(),
        negative_buckets: h.negative_buckets.clone(),
        custom_values: h.custom_values.clone(),
    }
}

fn from_spans_proto_to_spans(spans: &[cortexpb::BucketSpan]) -> Vec<PromSpan> {
    spans
        .iter()
        .map(|s| PromSpan {
            offset: s.offset,
            length: s.length,
        })
        .collect()
}

fn from_spans_to_spans_proto(spans: &[PromSpan]) -> Vec<cortexpb::BucketSpan> {
    spans
        .iter()
        .map(|s| cortexpb::BucketSpan {
            offset: s.offset,
            length: s.length,
        })
        .collect()
}

pub fn deltas_to_counts(deltas: &[i64]) -> Vec<f64> {
    let mut counts = Vec::with_capacity(deltas.len());
    let mut cur = 0.0f64;
    for &d in deltas {
        cur += d as f64;
        counts.push(cur);
    }
    counts
}

pub fn from_histogram_proto_to_histogram(hp: &cortexpb::Histogram) -> PromHistogram {
    assert!(
        !hp.is_float_histogram(),
        "FromHistogramProtoToHistogram called on float histogram"
    );
    let count = match hp.count {
        Some(cortexpb::histogram::Count::CountInt(c)) => c,
        _ => 0,
    };
    let zero_count = match hp.zero_count {
        Some(cortexpb::histogram::ZeroCount::ZeroCountInt(zc)) => zc,
        _ => 0,
    };
    PromHistogram {
        counter_reset_hint: hp.reset_hint,
        schema: hp.schema,
        zero_threshold: hp.zero_threshold,
        zero_count,
        count,
        sum: hp.sum,
        positive_spans: from_spans_proto_to_spans(&hp.positive_spans),
        negative_spans: from_spans_proto_to_spans(&hp.negative_spans),
        positive_buckets: hp.positive_deltas.clone(),
        negative_buckets: hp.negative_deltas.clone(),
        custom_values: hp.custom_values.clone(),
    }
}

pub fn from_histogram_proto_to_float_histogram(hp: &cortexpb::Histogram) -> PromFloatHistogram {
    assert!(
        !hp.is_float_histogram(),
        "FromHistogramProtoToFloatHistogram called on float histogram"
    );
    let count = match hp.count {
        Some(cortexpb::histogram::Count::CountInt(c)) => c as f64,
        _ => 0.0,
    };
    let zero_count = match hp.zero_count {
        Some(cortexpb::histogram::ZeroCount::ZeroCountInt(zc)) => zc as f64,
        _ => 0.0,
    };
    PromFloatHistogram {
        counter_reset_hint: hp.reset_hint,
        schema: hp.schema,
        zero_threshold: hp.zero_threshold,
        zero_count,
        count,
        sum: hp.sum,
        positive_spans: from_spans_proto_to_spans(&hp.positive_spans),
        negative_spans: from_spans_proto_to_spans(&hp.negative_spans),
        positive_buckets: deltas_to_counts(&hp.positive_deltas),
        negative_buckets: deltas_to_counts(&hp.negative_deltas),
        custom_values: hp.custom_values.clone(),
    }
}

pub fn from_float_histogram_proto_to_float_histogram(
    hp: &cortexpb::Histogram,
) -> PromFloatHistogram {
    assert!(
        hp.is_float_histogram(),
        "FromFloatHistogramProtoToFloatHistogram called on integer histogram"
    );
    let count = match hp.count {
        Some(cortexpb::histogram::Count::CountFloat(c)) => c,
        _ => 0.0,
    };
    let zero_count = match hp.zero_count {
        Some(cortexpb::histogram::ZeroCount::ZeroCountFloat(zc)) => zc,
        _ => 0.0,
    };
    PromFloatHistogram {
        counter_reset_hint: hp.reset_hint,
        schema: hp.schema,
        zero_threshold: hp.zero_threshold,
        zero_count,
        count,
        sum: hp.sum,
        positive_spans: from_spans_proto_to_spans(&hp.positive_spans),
        negative_spans: from_spans_proto_to_spans(&hp.negative_spans),
        positive_buckets: hp.positive_counts.clone(),
        negative_buckets: hp.negative_counts.clone(),
        custom_values: hp.custom_values.clone(),
    }
}

pub fn from_histogram_to_histogram_proto(timestamp: i64, h: &PromHistogram) -> cortexpb::Histogram {
    cortexpb::Histogram {
        count: Some(cortexpb::histogram::Count::CountInt(h.count)),
        sum: h.sum,
        schema: h.schema,
        zero_threshold: h.zero_threshold,
        zero_count: Some(cortexpb::histogram::ZeroCount::ZeroCountInt(h.zero_count)),
        negative_spans: from_spans_to_spans_proto(&h.negative_spans),
        negative_deltas: h.negative_buckets.clone(),
        negative_counts: Vec::new(),
        positive_spans: from_spans_to_spans_proto(&h.positive_spans),
        positive_deltas: h.positive_buckets.clone(),
        positive_counts: Vec::new(),
        reset_hint: h.counter_reset_hint,
        timestamp,
        custom_values: h.custom_values.clone(),
    }
}

pub fn from_float_histogram_to_histogram_proto(
    timestamp: i64,
    fh: &PromFloatHistogram,
) -> cortexpb::Histogram {
    cortexpb::Histogram {
        count: Some(cortexpb::histogram::Count::CountFloat(fh.count)),
        sum: fh.sum,
        schema: fh.schema,
        zero_threshold: fh.zero_threshold,
        zero_count: Some(cortexpb::histogram::ZeroCount::ZeroCountFloat(
            fh.zero_count,
        )),
        negative_spans: from_spans_to_spans_proto(&fh.negative_spans),
        negative_deltas: Vec::new(),
        negative_counts: fh.negative_buckets.clone(),
        positive_spans: from_spans_to_spans_proto(&fh.positive_spans),
        positive_deltas: Vec::new(),
        positive_counts: fh.positive_buckets.clone(),
        reset_hint: fh.counter_reset_hint,
        timestamp,
        custom_values: fh.custom_values.clone(),
    }
}

pub fn from_histogram_proto_to_prom_histogram(hp: &cortexpb::Histogram) -> PromSampleHistogram {
    if hp.is_float_histogram() {
        from_float_histogram_to_prom_histogram(&from_float_histogram_proto_to_float_histogram(hp))
    } else {
        from_histogram_to_prom_histogram(&from_histogram_proto_to_histogram(hp))
    }
}

pub fn from_histogram_to_prom_histogram(h: &PromHistogram) -> PromSampleHistogram {
    let fh = PromFloatHistogram {
        counter_reset_hint: h.counter_reset_hint,
        schema: h.schema,
        zero_threshold: h.zero_threshold,
        zero_count: h.zero_count as f64,
        count: h.count as f64,
        sum: h.sum,
        positive_spans: h.positive_spans.clone(),
        negative_spans: h.negative_spans.clone(),
        positive_buckets: deltas_to_counts(&h.positive_buckets),
        negative_buckets: deltas_to_counts(&h.negative_buckets),
        custom_values: h.custom_values.clone(),
    };
    from_float_histogram_to_prom_histogram(&fh)
}

#[inline]
fn ldexp(frac: f64, exp: i32) -> f64 {
    frac * 2.0_f64.powi(exp)
}

fn get_bound_exponential(idx: i32, schema: i32) -> f64 {
    if schema < 0 {
        let exp = (idx as i64) << (-schema);
        if exp == 1024 {
            return f64::MAX;
        }
        return ldexp(1.0, exp as i32);
    }

    let frac_idx = (idx & ((1 << schema) - 1)) as usize;
    // Prometheus uses the lower adjacent float, not FRAC_1_SQRT_2.
    #[allow(clippy::approx_constant)]
    let sqrt_half = 0.7071067811865475;
    let frac = match schema {
        0 => 0.5_f64,
        1 => [0.5_f64, sqrt_half][frac_idx],
        2 => [0.5_f64, 0.5946035575013605, sqrt_half, 0.8408964152537144][frac_idx],
        _ => {
            // Exact formula matching Prometheus precomputed bounds table: 2^((frac_idx / 2^schema) - 1)
            2.0_f64.powf((frac_idx as f64) / ((1u32 << schema) as f64) - 1.0)
        }
    };
    let exp = (idx >> schema) + 1;
    if frac == 0.5 && exp == 1025 {
        return f64::MAX;
    }
    ldexp(frac, exp)
}

fn get_bound(idx: i32, schema: i32, custom_values: &[f64]) -> f64 {
    if schema == cortexpb::NATIVE_HISTOGRAMS_WITH_CUSTOM_BUCKETS_SCHEMA {
        let len = custom_values.len() as i32;
        if idx == len {
            f64::INFINITY
        } else if idx == -1 {
            f64::NEG_INFINITY
        } else {
            custom_values[idx as usize]
        }
    } else {
        get_bound_exponential(idx, schema)
    }
}

fn collect_buckets(
    spans: &[PromSpan],
    buckets: &[f64],
    schema: i32,
    positive: bool,
    custom_values: &[f64],
) -> Vec<PromHistogramBucket> {
    let mut out = Vec::with_capacity(buckets.len());
    let mut idx = 0i32;
    let mut bucket_i = 0usize;
    for span in spans {
        idx += span.offset;
        for _ in 0..span.length {
            let count = buckets[bucket_i];
            bucket_i += 1;
            let (lower, upper) = if positive {
                (
                    get_bound(idx - 1, schema, custom_values),
                    get_bound(idx, schema, custom_values),
                )
            } else {
                (
                    -get_bound(idx, schema, custom_values),
                    -get_bound(idx - 1, schema, custom_values),
                )
            };
            let (lower_inc, upper_inc) =
                if schema == cortexpb::NATIVE_HISTOGRAMS_WITH_CUSTOM_BUCKETS_SCHEMA {
                    (idx == 0, true)
                } else {
                    (lower < 0.0, upper > 0.0)
                };
            let boundaries = match (lower_inc, upper_inc) {
                (true, true) => 3,
                (true, false) => 1,
                (false, true) => 0,
                (false, false) => 2,
            };
            out.push(PromHistogramBucket {
                boundaries,
                lower,
                upper,
                count,
            });
            idx += 1;
        }
    }
    out
}

/// Converts `PromFloatHistogram` to `PromSampleHistogram` in exact Prometheus bucket order
/// (negative buckets ascending, zero bucket, positive buckets ascending), omitting empty buckets.
/// Ported from `FromFloatHistogramToPromHistogram` in `pkg/mimirpb/compat.go`.
pub fn from_float_histogram_to_prom_histogram(h: &PromFloatHistogram) -> PromSampleHistogram {
    let mut neg = collect_buckets(
        &h.negative_spans,
        &h.negative_buckets,
        h.schema,
        false,
        &h.custom_values,
    );
    neg.reverse(); // negative buckets iterate from lowest (-inf) towards 0

    let mut buckets = Vec::with_capacity(neg.len() + 1 + h.positive_buckets.len());
    for mut b in neg {
        if b.upper < 0.0 && b.upper > -h.zero_threshold {
            b.upper = -h.zero_threshold;
        }
        if b.count != 0.0 {
            buckets.push(b);
        }
    }
    if h.zero_count != 0.0 && h.schema != cortexpb::NATIVE_HISTOGRAMS_WITH_CUSTOM_BUCKETS_SCHEMA {
        buckets.push(PromHistogramBucket {
            boundaries: 3,
            lower: -h.zero_threshold,
            upper: h.zero_threshold,
            count: h.zero_count,
        });
    }
    let pos = collect_buckets(
        &h.positive_spans,
        &h.positive_buckets,
        h.schema,
        true,
        &h.custom_values,
    );
    for mut b in pos {
        if b.lower > 0.0 && b.lower < h.zero_threshold {
            b.lower = h.zero_threshold;
        }
        if b.count != 0.0 {
            buckets.push(b);
        }
    }

    PromSampleHistogram {
        count: h.count,
        sum: h.sum,
        buckets,
    }
}

pub fn from_float_histogram_to_sample_histogram(
    h: &PromFloatHistogram,
) -> cortexpb::SampleHistogram {
    let sh = from_float_histogram_to_prom_histogram(h);
    cortexpb::SampleHistogram {
        count: sh.count,
        sum: sh.sum,
        buckets: sh
            .buckets
            .into_iter()
            .map(|b| cortexpb::HistogramBucket {
                boundaries: b.boundaries,
                lower: b.lower,
                upper: b.upper,
                count: b.count,
            })
            .collect(),
    }
}

fn format_prom_float(v: f64) -> String {
    if v.is_nan() {
        "NaN".to_string()
    } else if v == f64::INFINITY {
        "+Inf".to_string()
    } else if v == f64::NEG_INFINITY {
        "-Inf".to_string()
    } else if v == 0.0 {
        "0".to_string()
    } else {
        v.to_string()
    }
}

fn parse_prom_float(s: &str) -> Result<f64, String> {
    match s {
        "NaN" => Ok(f64::NAN),
        "+Inf" | "Inf" => Ok(f64::INFINITY),
        "-Inf" => Ok(f64::NEG_INFINITY),
        _ => s
            .parse::<f64>()
            .map_err(|e| format!("failed to parse float '{s}': {e}")),
    }
}

/// Ported from `FloatSample.MarshalJSON` in `pkg/mimirpb/compat.go`.
pub fn marshal_float_sample_json(sample: cortexpb::FloatSample) -> Result<String, String> {
    if IS_TESTING_JSON.load(Ordering::Relaxed) && sample.value.is_nan() {
        return Err("test sample".to_string());
    }
    let t = (sample.timestamp_ms as f64) / 1000.0;
    let t_str = if t == 0.0 {
        "0".to_string()
    } else {
        t.to_string()
    };
    let v_str =
        serde_json::to_string(&format_prom_float(sample.value)).map_err(|e| e.to_string())?;
    Ok(format!("[{t_str},{v_str}]"))
}

/// Ported from `FloatSample.UnmarshalJSON` in `pkg/mimirpb/compat.go`.
pub fn unmarshal_float_sample_json(data: &[u8]) -> Result<cortexpb::FloatSample, String> {
    let val: serde_json::Value = serde_json::from_slice(data).map_err(|e| e.to_string())?;
    let arr = val
        .as_array()
        .ok_or_else(|| "expected JSON array".to_string())?;
    if arr.len() != 2 {
        return Err("expected 2-element array".to_string());
    }
    let t_sec = arr[0]
        .as_f64()
        .ok_or_else(|| "expected timestamp number".to_string())?;
    let v_str = arr[1]
        .as_str()
        .ok_or_else(|| "expected string value".to_string())?;
    let value = parse_prom_float(v_str)?;
    if IS_TESTING_JSON.load(Ordering::Relaxed) && value.is_nan() {
        return Err("test sample".to_string());
    }
    let timestamp_ms = (t_sec * 1000.0) as i64;
    Ok(cortexpb::FloatSample {
        value,
        timestamp_ms,
    })
}

/// Ported from `SampleHistogramPair.MarshalJSON` in `pkg/mimirpb/compat.go`.
pub fn marshal_sample_histogram_pair_json(
    pair: &cortexpb::SampleHistogramPair,
) -> Result<String, String> {
    let t = (pair.timestamp as f64) / 1000.0;
    let t_str = if t == 0.0 {
        "0".to_string()
    } else {
        t.to_string()
    };
    let hist = pair
        .histogram
        .as_ref()
        .ok_or_else(|| "missing histogram".to_string())?;
    let mut buckets_json = String::from("[");
    for (i, b) in hist.buckets.iter().enumerate() {
        if i > 0 {
            buckets_json.push(',');
        }
        buckets_json.push_str(&format!(
            "[{},{},{},{}]",
            b.boundaries,
            serde_json::to_string(&format_prom_float(b.lower)).unwrap(),
            serde_json::to_string(&format_prom_float(b.upper)).unwrap(),
            serde_json::to_string(&format_prom_float(b.count)).unwrap(),
        ));
    }
    buckets_json.push(']');
    let count_str = serde_json::to_string(&format_prom_float(hist.count)).unwrap();
    let sum_str = serde_json::to_string(&format_prom_float(hist.sum)).unwrap();
    Ok(format!(
        "[{t_str},{{\"count\":{count_str},\"sum\":{sum_str},\"buckets\":{buckets_json}}}]"
    ))
}

fn parse_model_time(token: &str) -> Result<i64, String> {
    let (base, fraction) = token.split_once('.').unwrap_or((token, ""));
    let seconds = base.parse::<i64>().map_err(|e| e.to_string())?;
    let mut ms = 0;
    for (digit, place) in fraction.bytes().zip([100, 10, 1]) {
        if !digit.is_ascii_digit() {
            return Err("invalid timestamp fraction".to_string());
        }
        ms += i64::from(digit - b'0') * place;
    }
    if base.starts_with('-') {
        ms = -ms;
    }
    Ok(seconds.wrapping_mul(1000).wrapping_add(ms))
}

/// Ported from `SampleHistogramPair.UnmarshalJSON` in `pkg/mimirpb/compat.go`.
pub fn unmarshal_sample_histogram_pair_json(
    data: &[u8],
) -> Result<cortexpb::SampleHistogramPair, String> {
    let (raw_time, histogram): (&serde_json::value::RawValue, serde_json::Value) =
        serde_json::from_slice(data).map_err(|e| e.to_string())?;
    let timestamp = parse_model_time(raw_time.get())?;
    let obj = histogram
        .as_object()
        .ok_or_else(|| "expected histogram object".to_string())?;
    let count = parse_prom_float(
        obj.get("count")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "missing count".to_string())?,
    )?;
    let sum = parse_prom_float(
        obj.get("sum")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "missing sum".to_string())?,
    )?;
    let buckets_arr = match obj.get("buckets") {
        None | Some(serde_json::Value::Null) => &[][..],
        Some(serde_json::Value::Array(values)) => values.as_slice(),
        _ => return Err("expected buckets array".to_string()),
    };
    let mut buckets = Vec::with_capacity(buckets_arr.len());
    for b in buckets_arr {
        let ba = b
            .as_array()
            .ok_or_else(|| "expected bucket array".to_string())?;
        if ba.len() != 4 {
            return Err("expected 4-element bucket".to_string());
        }
        let boundaries = ba[0]
            .as_i64()
            .ok_or_else(|| "expected boundaries int".to_string())? as i32;
        let lower = parse_prom_float(
            ba[1]
                .as_str()
                .ok_or_else(|| "expected lower string".to_string())?,
        )?;
        let upper = parse_prom_float(
            ba[2]
                .as_str()
                .ok_or_else(|| "expected upper string".to_string())?,
        )?;
        let bcount = parse_prom_float(
            ba[3]
                .as_str()
                .ok_or_else(|| "expected count string".to_string())?,
        )?;
        buckets.push(cortexpb::HistogramBucket {
            boundaries,
            lower,
            upper,
            count: bcount,
        });
    }
    Ok(cortexpb::SampleHistogramPair {
        timestamp,
        histogram: Some(cortexpb::SampleHistogram {
            count,
            sum,
            buckets,
        }),
    })
}

/// Ported from `PreallocatingMetric` in `pkg/mimirpb/compat.go`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PreallocatingMetric {
    pub metric: cortexpb::Metric,
}

impl PreallocatingMetric {
    pub fn unmarshal(&mut self, data: &[u8]) -> Result<(), prost::DecodeError> {
        if let Some(num_labels) = Self::labels_count(data) {
            if num_labels > 0 {
                self.metric.labels = Vec::with_capacity(num_labels);
            }
        }
        self.metric.merge(data)
    }

    pub fn marshal(&self) -> Vec<u8> {
        self.metric.encode_to_vec()
    }

    /// Pre-scans protobuf bytes to count `Metric.labels` (tag 1, wire type 2) without allocating.
    pub fn labels_count(data: &[u8]) -> Option<usize> {
        let mut idx = 0usize;
        let len = data.len();
        let mut num_labels = 0usize;
        while idx < len {
            let mut wire = 0u64;
            let mut shift = 0u32;
            loop {
                if shift >= 64 || idx >= len {
                    return None;
                }
                let b = data[idx];
                idx += 1;
                wire |= ((b & 0x7f) as u64) << shift;
                if b < 0x80 {
                    break;
                }
                shift += 7;
            }
            let field_num = (wire >> 3) as i32;
            let wire_type = (wire & 0x7) as u8;
            if wire_type == 4 || field_num <= 0 {
                return None;
            }
            if field_num == 1 {
                if wire_type != 2 {
                    return None;
                }
                let mut msglen = 0usize;
                let mut shift = 0u32;
                loop {
                    if shift >= 64 || idx >= len {
                        return None;
                    }
                    let b = data[idx];
                    idx += 1;
                    msglen |= ((b & 0x7f) as usize) << shift;
                    if b < 0x80 {
                        break;
                    }
                    shift += 7;
                }
                let post_idx = idx.checked_add(msglen)?;
                if post_idx > len {
                    return None;
                }
                num_labels += 1;
                idx = post_idx;
            } else {
                break;
            }
        }
        Some(num_labels)
    }
}

#[cfg(test)]
mod shared_labels_tests {
    use super::*;

    #[test]
    fn hash_pairs_and_adapters_match_prom_labels_hash_including_overflow_and_invalid_utf8() {
        let small = vec![
            cortexpb::LabelPair::from_strs("__name__", "up"),
            cortexpb::LabelPair::from_strs("empty", ""),
            cortexpb::LabelPair::from_strs("job", "prometheus"),
        ];
        let small_prom = from_label_pairs_to_labels(&small);
        let small_adapters: Vec<LabelAdapter> = small.iter().map(LabelAdapter::from).collect();
        assert_eq!(hash_label_pairs(&small), small_prom.hash());
        assert_eq!(hash_label_adapters(&small_adapters), small_prom.hash());
        assert!(prom_labels_eq_pairs(&small_prom, &small));
        assert!(prom_labels_eq_adapters(&small_prom, &small_adapters));

        let long_val = "x".repeat(600);
        let large = vec![
            cortexpb::LabelPair::from_strs("a", &long_val),
            cortexpb::LabelPair::from_strs("b", &long_val),
        ];
        let large_prom = from_label_pairs_to_labels(&large);
        let large_adapters: Vec<LabelAdapter> = large.iter().map(LabelAdapter::from).collect();
        assert_eq!(hash_label_pairs(&large), large_prom.hash());
        assert_eq!(hash_label_adapters(&large_adapters), large_prom.hash());
        assert!(prom_labels_eq_pairs(&large_prom, &large));

        let invalid = vec![cortexpb::LabelPair {
            name: Bytes::from_static(b"bad"),
            value: Bytes::from_static(&[0xff, 0xfe, b'a']),
        }];
        let invalid_prom = from_label_pairs_to_labels(&invalid);
        assert_eq!(hash_label_pairs(&invalid), invalid_prom.hash());
        assert!(prom_labels_eq_pairs(&invalid_prom, &invalid));

        // Golden stringlabels bytes & xxhash64 parity (including empty value, 254/255-byte lengths,
        // >1024-byte overflow, and lossy UTF-8).
        let mut expected_small_bytes = Vec::new();
        for (n, v) in [("__name__", "up"), ("empty", ""), ("job", "prometheus")] {
            expected_small_bytes.push(n.len() as u8);
            expected_small_bytes.extend_from_slice(n.as_bytes());
            expected_small_bytes.push(v.len() as u8);
            expected_small_bytes.extend_from_slice(v.as_bytes());
        }
        let shared = SharedPromLabels::new(small_prom.clone());
        assert_eq!(shared, small_prom);
        assert_eq!(small_prom, shared);
        assert_eq!(
            shared.try_stringlabels_bytes().unwrap().as_ref(),
            expected_small_bytes.as_slice()
        );
        let expected_small_hash = xxh64(&expected_small_bytes, 0);
        assert_eq!(small_prom.hash(), expected_small_hash);
        assert_eq!(hash_label_pairs(&small), expected_small_hash);
        assert_eq!(hash_label_adapters(&small_adapters), expected_small_hash);

        // Two sets differing only by an empty-valued label must have distinct hashes (matches Go).
        let without_empty = PromLabels::from_strings(&["__name__", "up", "job", "prometheus"]);
        assert_ne!(small_prom.hash(), without_empty.hash());

        // 254-byte (1-byte length prefix) vs 255-byte (4-byte length prefix) boundary check.
        let v254 = "a".repeat(254);
        let v255 = "b".repeat(255);
        let boundary = PromLabels::from_strings(&["k1", &v254, "k2", &v255]);
        let mut expected_boundary = Vec::new();
        expected_boundary.push(2);
        expected_boundary.extend_from_slice(b"k1");
        expected_boundary.push(254);
        expected_boundary.extend_from_slice(v254.as_bytes());
        expected_boundary.push(2);
        expected_boundary.extend_from_slice(b"k2");
        expected_boundary.extend_from_slice(&[255, 255, 0, 0]);
        expected_boundary.extend_from_slice(v255.as_bytes());
        assert_eq!(
            boundary.try_encode_stringlabels_bytes().unwrap().as_ref(),
            expected_boundary.as_slice()
        );
        assert_eq!(boundary.hash(), xxh64(&expected_boundary, 0));

        // Unsorted pairs & adapters canonicalize to identical sorted labels & hashes.
        let reversed_pairs = vec![
            cortexpb::LabelPair::from_strs("job", "prometheus"),
            cortexpb::LabelPair::from_strs("empty", ""),
            cortexpb::LabelPair::from_strs("__name__", "up"),
        ];
        let reversed_adapters: Vec<LabelAdapter> =
            reversed_pairs.iter().map(LabelAdapter::from).collect();
        assert_eq!(from_label_pairs_to_labels(&reversed_pairs), small_prom);
        assert_eq!(
            from_label_adapters_to_labels_with_copy(&reversed_adapters),
            small_prom
        );
        assert_eq!(hash_label_pairs(&reversed_pairs), expected_small_hash);
        assert_eq!(hash_label_adapters(&reversed_adapters), expected_small_hash);

        // Oversized label (>= 2^24 bytes) must return Err rather than silently wrapping 24-bit length.
        let oversized = PromLabels {
            labels: vec![PromLabel {
                name: "k".to_string(),
                value: "z".repeat(MAX_STRINGLABEL_LEN + 1),
            }],
        };
        assert!(oversized.try_encode_stringlabels_bytes().is_err());
        let oversized_shared = SharedPromLabels::new(oversized);
        assert_eq!(
            oversized_shared.try_valid_stringlabels().unwrap_err(),
            "string too long to encode as label"
        );
        assert!(oversized_shared.try_stringlabels_bytes().is_err());
    }

    #[test]
    fn valid_stringlabels_encodes_exact_prometheus_framing() {
        let empty_from_pairs = ValidStringLabels::from_pairs(std::iter::empty()).unwrap();
        assert_eq!(empty_from_pairs, ValidStringLabels::empty());
        assert!(empty_from_pairs.as_bytes().is_empty());
        assert_eq!(
            ValidStringLabels::try_from_prom_labels(&PromLabels::default()).unwrap(),
            ValidStringLabels::empty()
        );

        let v254 = "a".repeat(254);
        let v255 = "b".repeat(255);
        let v300 = "c".repeat(300);
        let pairs = [
            ("__name__", "up"),
            ("empty", ""),
            ("k254", v254.as_str()),
            ("k255", v255.as_str()),
            ("k300", v300.as_str()),
        ];
        let mut expected = Vec::new();
        expected.extend_from_slice(&[8]);
        expected.extend_from_slice(b"__name__");
        expected.extend_from_slice(&[2]);
        expected.extend_from_slice(b"up");
        expected.extend_from_slice(&[5]);
        expected.extend_from_slice(b"empty");
        expected.extend_from_slice(&[0]);
        expected.extend_from_slice(&[4]);
        expected.extend_from_slice(b"k254");
        expected.extend_from_slice(&[254]);
        expected.extend_from_slice(v254.as_bytes());
        expected.extend_from_slice(&[4]);
        expected.extend_from_slice(b"k255");
        expected.extend_from_slice(&[255, 255, 0, 0]);
        expected.extend_from_slice(v255.as_bytes());
        expected.extend_from_slice(&[4]);
        expected.extend_from_slice(b"k300");
        expected.extend_from_slice(&[255, 44, 1, 0]);
        expected.extend_from_slice(v300.as_bytes());

        let from_pairs = ValidStringLabels::from_pairs(pairs).unwrap();
        assert_eq!(from_pairs.as_bytes(), expected.as_slice());

        let prom = PromLabels {
            labels: pairs
                .iter()
                .map(|(name, value)| PromLabel {
                    name: (*name).to_string(),
                    value: (*value).to_string(),
                })
                .collect(),
        };
        let from_prom = ValidStringLabels::try_from_prom_labels(&prom).unwrap();
        assert_eq!(from_prom, from_pairs);
        assert_eq!(from_prom.into_bytes().as_ref(), expected.as_slice());

        let shared = SharedPromLabels::new(prom);
        assert_eq!(
            shared.try_valid_stringlabels().unwrap().as_bytes(),
            expected.as_slice()
        );
        assert_eq!(
            shared.try_stringlabels_bytes().unwrap().as_ref(),
            expected.as_slice()
        );
    }

    #[test]
    fn byte_size_matches_encoded_stringlabels_len_including_empty_values() {
        let single_empty = PromLabels::from_strings(&["a", ""]);
        let single_shared = SharedPromLabels::new(single_empty.clone());
        let single_encoded = single_shared.try_stringlabels_bytes().unwrap();
        assert_eq!(single_encoded.len(), 3);
        assert_eq!(single_empty.byte_size(), single_encoded.len());

        let long_name = "k".repeat(255);
        let cases = [
            PromLabels::default(),
            single_empty,
            PromLabels::from_strings(&["__name__", "up", "empty", "", "job", "api"]),
            PromLabels::from_strings(&[&long_name, "", "z", &"v".repeat(255)]),
        ];
        for labels in cases {
            let shared = SharedPromLabels::new(labels.clone());
            let encoded = shared.try_stringlabels_bytes().unwrap();
            assert_eq!(labels.byte_size(), encoded.len());
        }
    }
    fn random_pairs(rng: &mut impl rand::Rng, n: usize, max_len: usize) -> Vec<(String, String)> {
        const NAMES: &[&str] = &["a", "b", "ab", "__name__", "job", "é", "🦀", "label_name"];
        const VALUES: &[&str] = &["", "v", "x", "value", "héllo", "🦀🦀", "0123456789"];
        const LENS: &[usize] = &[0, 1, 254, 255, 256, 511, 1024, 65_535, 70_000];
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            let mut name = if rng.gen_ratio(1, 4) {
                let len = LENS[rng.gen_range(0..LENS.len())];
                "n".repeat(len)
            } else {
                NAMES[rng.gen_range(0..NAMES.len())].to_string()
            };
            let mut value = if rng.gen_ratio(1, 3) {
                let len = LENS[rng.gen_range(0..LENS.len())];
                "v".repeat(len)
            } else {
                VALUES[rng.gen_range(0..VALUES.len())].to_string()
            };
            name.truncate(max_len);
            value.truncate(max_len);
            out.push((name, value));
        }
        out
    }

    #[test]
    fn scratch_encoding_matches_prom_labels_oracle() {
        use rand::{rngs::StdRng, Rng, SeedableRng};
        let mut rng = StdRng::seed_from_u64(0x7f_dec0);
        for case in 0..5000 {
            let n = rng.gen_range(0..=40);
            let pairs = random_pairs(&mut rng, n, 70_000);
            let mut scratch = StringLabelsScratch::default();
            let encoded =
                scratch.encode_str_pairs(pairs.iter().map(|(n, v)| (n.as_str(), v.as_str())));
            let prom = PromLabels {
                labels: pairs
                    .iter()
                    .map(|(name, value)| PromLabel {
                        name: name.clone(),
                        value: value.clone(),
                    })
                    .collect(),
            };
            assert!(encoded, "{case}");
            assert_eq!(
                scratch.as_bytes(),
                prom.try_encode_stringlabels_bytes().unwrap().as_ref(),
                "{case}"
            );
            assert_eq!(scratch.hash(), prom.hash(), "{case}");
            assert_eq!(scratch.as_bytes().len(), prom.byte_size(), "{case}");
            if are_str_pairs_sorted_by_name(
                &pairs
                    .iter()
                    .map(|(n, v)| (n.as_str(), v.as_str()))
                    .collect::<Vec<_>>(),
            ) {
                assert_eq!(
                    scratch.hash(),
                    hash_sorted_str_pairs(pairs.iter().map(|(n, v)| (n.as_str(), v.as_str()))),
                    "{case}"
                );
            }
        }

        for len in [65_535usize, 70_000] {
            let pairs = [("n".repeat(len), "v".repeat(len))];
            let mut scratch = StringLabelsScratch::default();
            assert!(scratch.encode_str_pairs(pairs.iter().map(|(n, v)| (n.as_str(), v.as_str()))));
            let prom = PromLabels {
                labels: vec![PromLabel {
                    name: pairs[0].0.clone(),
                    value: pairs[0].1.clone(),
                }],
            };
            assert_eq!(
                scratch.as_bytes(),
                prom.try_encode_stringlabels_bytes().unwrap().as_ref()
            );
            assert_eq!(scratch.hash(), prom.hash());
            assert_eq!(scratch.as_bytes().len(), prom.byte_size());
        }
    }

    #[test]
    fn shared_prom_labels_accessors_match_prom_labels() {
        use rand::{rngs::StdRng, Rng, SeedableRng};
        let mut rng = StdRng::seed_from_u64(0x7f_acce55);
        let mut sets = Vec::new();
        for _ in 0..300 {
            let n = rng.gen_range(0..=12);
            let pairs = random_pairs(&mut rng, n, 256);
            sets.push(PromLabels {
                labels: pairs
                    .iter()
                    .map(|(name, value)| PromLabel {
                        name: name.clone(),
                        value: value.clone(),
                    })
                    .collect(),
            });
        }
        for (i, labels) in sets.iter().enumerate() {
            let shared = SharedPromLabels::new(labels.clone());
            assert_eq!(&shared.to_prom_labels(), labels, "{i}");
            assert_eq!(shared.len(), labels.labels.len(), "{i}");
            assert_eq!(shared.is_empty(), labels.labels.is_empty(), "{i}");
            assert_eq!(shared.hash(), labels.hash(), "{i}");
            assert_eq!(shared.byte_size(), labels.byte_size(), "{i}");
            assert_eq!(
                shared.try_stringlabels_bytes().unwrap().as_ref(),
                labels.try_encode_stringlabels_bytes().unwrap().as_ref(),
                "{i}"
            );
            assert!(shared.has_valid_stringlabels().is_ok(), "{i}");
            assert!(shared == *labels, "{i}");
            assert!(*labels == shared, "{i}");
            assert!(SharedPromLabels::ptr_eq(&shared, &shared.clone()), "{i}");
            for (j, other) in sets.iter().enumerate() {
                let other_shared = SharedPromLabels::new(other.clone());
                let expected = compare_prom_labels_test(labels, other);
                assert_eq!(
                    shared.compare(&other_shared).signum(),
                    expected.signum(),
                    "{i} vs {j}"
                );
            }
        }

        let b = SharedPromLabels::new(PromLabels::from_strings(&["b", "1"]));
        let ab = SharedPromLabels::new(PromLabels::from_strings(&["ab", "1"]));
        assert_eq!(
            b.compare(&ab).signum(),
            compare_prom_labels_test(
                &PromLabels::from_strings(&["b", "1"]),
                &PromLabels::from_strings(&["ab", "1"]),
            )
            .signum()
        );
        let prefix = SharedPromLabels::new(PromLabels::from_strings(&["a", "1"]));
        let longer = SharedPromLabels::new(PromLabels::from_strings(&["a", "1", "b", "2"]));
        assert_eq!(prefix.compare(&longer), -1);
    }

    fn compare_prom_labels_test(a: &PromLabels, b: &PromLabels) -> i32 {
        let min = a.labels.len().min(b.labels.len());
        for i in 0..min {
            match a.labels[i].name.cmp(&b.labels[i].name) {
                std::cmp::Ordering::Less => return -1,
                std::cmp::Ordering::Greater => return 1,
                std::cmp::Ordering::Equal => {}
            }
            match a.labels[i].value.cmp(&b.labels[i].value) {
                std::cmp::Ordering::Less => return -1,
                std::cmp::Ordering::Greater => return 1,
                std::cmp::Ordering::Equal => {}
            }
        }
        a.labels.len().cmp(&b.labels.len()) as i32
    }

    #[test]
    fn shared_prom_labels_oversize_variant() {
        let labels = PromLabels {
            labels: vec![PromLabel {
                name: "k".to_string(),
                value: "z".repeat(MAX_STRINGLABEL_LEN + 1),
            }],
        };
        let shared = SharedPromLabels::new(labels.clone());
        assert_eq!(
            shared.try_valid_stringlabels().unwrap_err(),
            "string too long to encode as label"
        );
        assert_eq!(
            shared.has_valid_stringlabels().unwrap_err(),
            "string too long to encode as label"
        );
        assert_eq!(shared.hash(), labels.hash());
        assert_eq!(shared.byte_size(), labels.byte_size());
        assert_eq!(shared.to_prom_labels(), labels);
        let mut scratch = StringLabelsScratch::default();
        assert!(scratch.encode_prom_labels(&PromLabels::from_strings(&["k", "short"])));
        assert!(!shared.eq_encoded(scratch.as_bytes()));

        let valid = SharedPromLabels::new(PromLabels::from_strings(&["a", "1"]));
        assert_eq!(
            shared.compare(&valid).signum(),
            compare_prom_labels_test(&labels, &PromLabels::from_strings(&["a", "1"]),).signum()
        );
        assert_eq!(
            valid.compare(&shared).signum(),
            compare_prom_labels_test(&PromLabels::from_strings(&["a", "1"]), &labels,).signum()
        );
    }

    #[test]
    fn empty_is_shared_static() {
        for shared in [
            SharedPromLabels::empty(),
            SharedPromLabels::new(PromLabels::default()),
        ] {
            assert!(shared.is_empty());
            assert_eq!(shared.len(), 0);
            assert_eq!(shared.byte_size(), 0);
            assert_eq!(shared.hash(), xxh64(&[], 0));
            assert!(shared.try_stringlabels_bytes().unwrap().is_empty());
        }
    }

    #[test]
    fn lossy_utf8_conversion_matches_std_for_valid_and_invalid_bytes() {
        let cases: &[&[u8]] = &[
            b"",
            b"ascii",
            "héllo 🦀".as_bytes(),
            &[0xc3, 0x28],
            &[0xe2, 0x82],
            &[0xf0, 0x28, 0x8c, 0xbc],
            &[0xed, 0xa0, 0x80],
            &[0xf4, 0x90, 0x80, 0x80],
            &[0xff, 0xfe, b'a'],
        ];
        for bytes in cases {
            let expected = String::from_utf8_lossy(bytes);
            let actual = bytes_as_lossy_str(bytes);
            assert_eq!(actual.as_bytes(), expected.as_bytes(), "{bytes:?}");
            assert_eq!(
                matches!(actual, Cow::Owned(_)),
                matches!(expected, Cow::Owned(_)),
                "{bytes:?}"
            );
        }
    }
}
