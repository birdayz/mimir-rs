//! Carrier-based propagation of auxiliary request information.
//!
//! Ported from github.com/grafana/mimir/pkg/util/propagation/propagation.go

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::error::Error as StdError;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::marker::PhantomData;
use std::sync::Arc;

pub mod middleware;

pub use middleware::{middleware, Middleware};

/// Errors returned while extracting or injecting propagated values.
pub type BoxError = Box<dyn StdError + Send + Sync + 'static>;

/// Result type used by propagation operations.
pub type Result<T> = std::result::Result<T, BoxError>;

/// A typed key for a value stored in a Context.
///
/// The Rust type parameter plays the role of the Go context key's static type, so equal string
/// identifiers with different key types cannot collide.
pub struct ContextKey<K> {
    id: String,
    _key_type: PhantomData<fn() -> K>,
}

impl<K> ContextKey<K> {
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            _key_type: PhantomData,
        }
    }

    pub fn id(&self) -> &str {
        &self.id
    }
}

impl<K> Clone for ContextKey<K> {
    fn clone(&self) -> Self {
        Self::new(self.id.clone())
    }
}

impl<K> fmt::Debug for ContextKey<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ContextKey").field("id", &self.id).finish()
    }
}

impl<K> PartialEq for ContextKey<K> {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl<K> Eq for ContextKey<K> {}

impl<K> Hash for ContextKey<K> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}

impl<K> From<&str> for ContextKey<K> {
    fn from(value: &str) -> Self {
        Self::new(value)
    }
}

impl<K> From<String> for ContextKey<K> {
    fn from(value: String) -> Self {
        Self::new(value)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct ContextEntryKey {
    key_type: TypeId,
    id: String,
}

impl ContextEntryKey {
    fn new<K: 'static>(key: &ContextKey<K>) -> Self {
        Self {
            key_type: TypeId::of::<K>(),
            id: key.id.clone(),
        }
    }
}

/// An immutable context holding typed key/value pairs.
///
/// This is the local equivalent of Go's context.Context for the values propagated by Mimir.
/// Cloning is cheap; adding a value creates a derived context while leaving the parent unchanged.
#[derive(Clone, Default)]
pub struct Context {
    values: Arc<HashMap<ContextEntryKey, Arc<dyn Any + Send + Sync>>>,
}

impl fmt::Debug for Context {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Context")
            .field("values", &self.values.len())
            .finish()
    }
}

impl Context {
    pub fn background() -> Self {
        Self::default()
    }

    pub fn with_value<K, V>(&self, key: ContextKey<K>, value: V) -> Self
    where
        K: 'static,
        V: Send + Sync + 'static,
    {
        let mut next = self.clone();
        Arc::make_mut(&mut next.values).insert(ContextEntryKey::new(&key), Arc::new(value));
        next
    }

    pub fn with_value_ref<K, V>(&self, key: &ContextKey<K>, value: V) -> Self
    where
        K: 'static,
        V: Send + Sync + 'static,
    {
        self.with_value(key.clone(), value)
    }

    /// Stores a typed value under a string key using a caller-provided key type.
    pub fn with_typed_value<K, V>(&self, id: impl Into<String>, value: V) -> Self
    where
        K: 'static,
        V: Send + Sync + 'static,
    {
        self.with_value(ContextKey::<K>::new(id), value)
    }

    /// Reads a typed value stored under a string key using a caller-provided key type.
    pub fn typed_value<K, V>(&self, id: &str) -> Option<&V>
    where
        K: 'static,
        V: Send + Sync + 'static,
    {
        self.value::<K, V>(&ContextKey::<K>::new(id))
    }

    pub fn value<K, V>(&self, key: &ContextKey<K>) -> Option<&V>
    where
        K: 'static,
        V: Send + Sync + 'static,
    {
        self.values
            .get(&ContextEntryKey::new(key))
            .and_then(|value| value.downcast_ref::<V>())
    }

    pub fn get<K, V>(&self, key: &ContextKey<K>) -> Option<&V>
    where
        K: 'static,
        V: Send + Sync + 'static,
    {
        self.value(key)
    }

    pub fn contains_key<K: 'static>(&self, key: &ContextKey<K>) -> bool {
        self.values.contains_key(&ContextEntryKey::new(key))
    }
}

/// Extractor represents something that extracts auxiliary information from a request.
pub trait Extractor: Send + Sync {
    /// Extracts auxiliary information from carrier and returns a context derived from ctx.
    fn extract_from_carrier(&self, ctx: &Context, carrier: &dyn Carrier) -> Result<Context>;

    #[allow(non_snake_case)]
    fn ExtractFromCarrier(&self, ctx: &Context, carrier: &dyn Carrier) -> Result<Context> {
        self.extract_from_carrier(ctx, carrier)
    }
}

/// Injector represents something that adds auxiliary information to a request.
pub trait Injector: Send + Sync {
    /// Injects auxiliary information from ctx into carrier.
    fn inject_to_carrier(&self, ctx: &Context, carrier: &mut dyn Carrier) -> Result<()>;

    #[allow(non_snake_case)]
    fn InjectToCarrier(&self, ctx: &Context, carrier: &mut dyn Carrier) -> Result<()> {
        self.inject_to_carrier(ctx, carrier)
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct NoopExtractor;

impl Extractor for NoopExtractor {
    fn extract_from_carrier(&self, ctx: &Context, _carrier: &dyn Carrier) -> Result<Context> {
        Ok(ctx.clone())
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct NoopInjector;

impl Injector for NoopInjector {
    fn inject_to_carrier(&self, _ctx: &Context, _carrier: &mut dyn Carrier) -> Result<()> {
        Ok(())
    }
}

/// A no-op implementation of both Extractor and Injector.
#[derive(Debug, Default, Clone, Copy)]
pub struct Noop;

impl Extractor for Noop {
    fn extract_from_carrier(&self, ctx: &Context, _carrier: &dyn Carrier) -> Result<Context> {
        Ok(ctx.clone())
    }
}

impl Injector for Noop {
    fn inject_to_carrier(&self, _ctx: &Context, _carrier: &mut dyn Carrier) -> Result<()> {
        Ok(())
    }
}

/// Runs a list of extractors in order, passing each derived context to the next one.
#[derive(Default)]
pub struct MultiExtractor {
    pub extractors: Vec<Box<dyn Extractor>>,
}

impl MultiExtractor {
    pub fn new(extractors: Vec<Box<dyn Extractor>>) -> Self {
        Self { extractors }
    }
}

impl Extractor for MultiExtractor {
    fn extract_from_carrier(&self, ctx: &Context, carrier: &dyn Carrier) -> Result<Context> {
        let mut ctx = ctx.clone();
        for extractor in &self.extractors {
            ctx = extractor.extract_from_carrier(&ctx, carrier)?;
        }
        Ok(ctx)
    }
}

/// Runs a list of injectors in order, stopping at the first error.
#[derive(Default)]
pub struct MultiInjector {
    pub injectors: Vec<Box<dyn Injector>>,
}

impl MultiInjector {
    pub fn new(injectors: Vec<Box<dyn Injector>>) -> Self {
        Self { injectors }
    }
}

impl Injector for MultiInjector {
    fn inject_to_carrier(&self, ctx: &Context, carrier: &mut dyn Carrier) -> Result<()> {
        for injector in &self.injectors {
            injector.inject_to_carrier(ctx, carrier)?;
        }
        Ok(())
    }
}

/// A carrier of key/value pairs for a request, such as HTTP headers.
///
/// Keys are canonicalized like Go's textproto.CanonicalMIMEHeaderKey.
pub trait Carrier {
    /// Returns the first value with the given name, or an empty string if it is absent.
    fn get(&self, name: &str) -> String;

    /// Returns all values with the given name, or an empty vector if it is absent.
    fn get_all(&self, name: &str) -> Vec<String>;

    /// Appends value to the values stored for name.
    fn add(&mut self, name: &str, value: &str);

    /// Replaces the values stored for name.
    fn set_all(&mut self, name: &str, value: Vec<String>);

    #[allow(non_snake_case)]
    fn Get(&self, name: &str) -> String {
        self.get(name)
    }

    #[allow(non_snake_case)]
    fn GetAll(&self, name: &str) -> Vec<String> {
        self.get_all(name)
    }

    #[allow(non_snake_case)]
    fn Add(&mut self, name: &str, value: &str) {
        self.add(name, value);
    }

    #[allow(non_snake_case)]
    fn SetAll(&mut self, name: &str, value: Vec<String>) {
        self.set_all(name, value);
    }
}

/// Canonicalizes an HTTP header key using Go textproto.CanonicalMIMEHeaderKey rules.
///
/// Invalid header field bytes are returned unchanged, matching the Go function.
pub fn canonical_mime_header_key(key: &str) -> String {
    if !key.bytes().all(is_valid_header_field_byte) {
        return key.to_string();
    }

    let mut out = String::with_capacity(key.len());
    let mut upper = true;
    for byte in key.bytes() {
        let ch = if upper {
            byte.to_ascii_uppercase()
        } else {
            byte.to_ascii_lowercase()
        };
        out.push(ch as char);
        upper = ch == b'-';
    }
    out
}

fn is_valid_header_field_byte(byte: u8) -> bool {
    matches!(
        byte,
        b'!' | b'#'
            | b'$'
            | b'%'
            | b'&'
            | b'\''
            | b'*'
            | b'+'
            | b'-'
            | b'.'
            | b'^'
            | b'_'
            | b'\x60'
            | b'|'
            | b'~'
            | b'0'..=b'9'
            | b'a'..=b'z'
            | b'A'..=b'Z'
    )
}

/// textproto.CanonicalMIMEHeaderKey spelling for callers mirroring Go directly.
#[allow(non_snake_case)]
pub fn CanonicalMIMEHeaderKey(key: &str) -> String {
    canonical_mime_header_key(key)
}

/// A Carrier backed by a string map keyed by canonical MIME header names.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MapCarrier {
    values: HashMap<String, Vec<String>>,
}

impl MapCarrier {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn into_inner(self) -> HashMap<String, Vec<String>> {
        self.values
    }

    pub fn as_map(&self) -> &HashMap<String, Vec<String>> {
        &self.values
    }
}

impl MapCarrier {
    /// Builds a carrier from Go-style map literal entries.
    pub fn from_entries<K, V, I>(entries: I) -> Self
    where
        K: Into<String>,
        V: Into<String>,
        I: IntoIterator<Item = (K, Vec<V>)>,
    {
        let mut carrier = Self::new();
        for (name, values) in entries {
            carrier.set_all(
                &name.into(),
                values.into_iter().map(Into::into).collect::<Vec<String>>(),
            );
        }
        carrier
    }
}

impl From<HashMap<String, Vec<String>>> for MapCarrier {
    fn from(values: HashMap<String, Vec<String>>) -> Self {
        let mut carrier = Self::new();
        for (name, vals) in values {
            carrier.set_all(&name, vals);
        }
        carrier
    }
}

impl<K, V, const N: usize> From<[(K, Vec<V>); N]> for MapCarrier
where
    K: Into<String>,
    V: Into<String>,
{
    fn from(entries: [(K, Vec<V>); N]) -> Self {
        Self::from_entries(entries)
    }
}

impl<K, V> From<Vec<(K, Vec<V>)>> for MapCarrier
where
    K: Into<String>,
    V: Into<String>,
{
    fn from(entries: Vec<(K, Vec<V>)>) -> Self {
        Self::from_entries(entries)
    }
}

impl<K, V> FromIterator<(K, V)> for MapCarrier
where
    K: Into<String>,
    V: Into<String>,
{
    fn from_iter<T: IntoIterator<Item = (K, V)>>(iter: T) -> Self {
        let mut carrier = Self::new();
        for (name, value) in iter {
            carrier.add(&name.into(), &value.into());
        }
        carrier
    }
}

impl Carrier for MapCarrier {
    fn get(&self, name: &str) -> String {
        self.get_all(name).first().cloned().unwrap_or_default()
    }

    fn get_all(&self, name: &str) -> Vec<String> {
        self.values
            .get(&canonical_mime_header_key(name))
            .cloned()
            .unwrap_or_default()
    }

    fn add(&mut self, name: &str, value: &str) {
        self.values
            .entry(canonical_mime_header_key(name))
            .or_default()
            .push(value.to_string());
    }

    fn set_all(&mut self, name: &str, value: Vec<String>) {
        self.values.insert(canonical_mime_header_key(name), value);
    }
}

/// A Carrier backed by hyper::HeaderMap.
#[derive(Clone, Debug, Default)]
pub struct HttpHeaderCarrier(pub hyper::HeaderMap);

impl HttpHeaderCarrier {
    pub fn new(headers: hyper::HeaderMap) -> Self {
        Self(headers)
    }

    pub fn into_inner(self) -> hyper::HeaderMap {
        self.0
    }

    pub fn as_header_map(&self) -> &hyper::HeaderMap {
        &self.0
    }
}

impl From<hyper::HeaderMap> for HttpHeaderCarrier {
    fn from(headers: hyper::HeaderMap) -> Self {
        Self(headers)
    }
}

impl From<HttpHeaderCarrier> for hyper::HeaderMap {
    fn from(carrier: HttpHeaderCarrier) -> Self {
        carrier.0
    }
}

impl Carrier for HttpHeaderCarrier {
    fn get(&self, name: &str) -> String {
        self.0
            .get(name)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_string()
    }

    fn get_all(&self, name: &str) -> Vec<String> {
        self.0
            .get_all(name)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .map(str::to_string)
            .collect()
    }

    fn add(&mut self, name: &str, value: &str) {
        let Ok(name) =
            hyper::header::HeaderName::from_bytes(canonical_mime_header_key(name).as_bytes())
        else {
            return;
        };
        let Ok(value) = hyper::header::HeaderValue::from_str(value) else {
            return;
        };
        self.0.append(name, value);
    }

    fn set_all(&mut self, name: &str, value: Vec<String>) {
        let Ok(name) =
            hyper::header::HeaderName::from_bytes(canonical_mime_header_key(name).as_bytes())
        else {
            return;
        };
        self.0.remove(&name);
        for value in value {
            if let Ok(value) = hyper::header::HeaderValue::from_str(&value) {
                self.0.append(name.clone(), value);
            }
        }
    }
}

#[cfg(test)]
mod tests;
