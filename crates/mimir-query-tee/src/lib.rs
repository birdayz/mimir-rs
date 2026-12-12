//! Ported from github.com/grafana/mimir/tools/querytee, cmd/query-tee, and pkg/util/instrumentation.
//!
//! Query-tee proxies Prometheus query requests to multiple backends and compares
//! their responses for conformance and performance testing.

pub mod backend;
pub mod comparator;
pub mod config;
pub mod endpoint;
pub mod instrumentation;
pub mod logging;
pub mod proxy;
pub mod transform;

pub use backend::*;
pub use comparator::*;
pub use config::*;
pub use endpoint::*;
pub use proxy::*;
pub use transform::*;
