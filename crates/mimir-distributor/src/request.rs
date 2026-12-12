//! Lazy push request body and cleanup management.
//!
//! Ported from github.com/grafana/mimir/pkg/distributor/request.go

use std::time::Duration;

use mimir_config::NameValidationScheme;
use mimir_proto::cortexpb::WriteRequest;

pub type Cleanup = Box<dyn FnOnce() + Send>;

/// Accepts closures, boxed cleanup callbacks, or optional callbacks.
pub trait IntoCleanup {
    fn into_cleanup(self) -> Option<Cleanup>;
}

impl<F> IntoCleanup for F
where
    F: FnOnce() + Send + 'static,
{
    fn into_cleanup(self) -> Option<Cleanup> {
        Some(Box::new(self))
    }
}

impl IntoCleanup for Option<Cleanup> {
    fn into_cleanup(self) -> Option<Cleanup> {
        self
    }
}

/// Supplier result: the parsed body (if successful), an optional cleanup to
/// run when the request is cleaned up, the pre-conversion body size, and the
/// parse error.
pub type SupplierResult = (Option<WriteRequest>, Option<Cleanup>, usize, Option<String>);

/// Lazy request-body supplier. Like the upstream `supplierFunc`, it must
/// return either a body or an error.
pub type SupplierFunc = Box<dyn FnOnce() -> SupplierResult + Send>;

/// A push request that lazily materialises its body and runs registered
/// cleanups in reverse (defer-like) order.
pub struct Request {
    // Keeps up to ten cleanups inline to avoid a separate allocation.
    cleanups_inline: Vec<Cleanup>,
    get_request: Option<SupplierFunc>,
    request: Option<WriteRequest>,
    err: Option<String>,
    uncompressed_body_size: usize,
    initialized: bool,
    on_init: Option<Box<dyn FnOnce() + Send>>,

    /// Value of the configured `group` label for customer metrics.
    pub group: String,
    /// Artificial delay for the request. Negative means "not set".
    pub artificial_delay: Option<Duration>,
    pub content_length: i64,
    /// Set by the WithCleanup wrapper and cleared by the next PushFunc.
    pub needs_cleanup: bool,
    /// Overrides the tenant's name validation scheme for this request.
    pub name_validation_scheme_override: Option<NameValidationScheme>,
}

impl Request {
    /// Creates a request from a lazy supplier.
    pub fn new(supplier: SupplierFunc) -> Self {
        Self {
            cleanups_inline: Vec::with_capacity(10),
            get_request: Some(supplier),
            request: None,
            err: None,
            uncompressed_body_size: 0,
            initialized: false,
            on_init: None,
            group: String::new(),
            artificial_delay: None,
            content_length: 0,
            needs_cleanup: false,
            name_validation_scheme_override: None,
        }
    }

    /// Creates a request whose body is already parsed.
    pub fn new_parsed(request: WriteRequest, uncompressed_body_size: usize) -> Self {
        Self::new(Box::new(move || {
            (Some(request), None, uncompressed_body_size, None)
        }))
    }

    pub fn set_on_init(&mut self, on_init: impl FnOnce() + Send + 'static) {
        self.on_init = Some(Box::new(on_init));
    }

    fn init_write_request(&mut self) {
        if self.initialized {
            return;
        }
        self.initialized = true;
        if let Some(supplier) = self.get_request.take() {
            let (request, cleanup, uncompressed_body_size, err) = supplier();
            self.request = request;
            self.uncompressed_body_size = uncompressed_body_size;
            self.err = err;
            if self.request.is_none() && self.err.is_none() {
                self.err = Some(
                    "push.Request supplierFunc returned a nil body and a nil error, either should be non-nil"
                        .to_string(),
                );
            }
            self.add_cleanup(cleanup);
        }
        if let Some(on_init) = self.on_init.take() {
            on_init();
        }
    }

    /// Returns the request body, invoking the supplier only once.
    pub fn write_request(&mut self) -> (Option<&WriteRequest>, Option<&str>) {
        self.init_write_request();
        (self.request.as_ref(), self.err.as_deref())
    }

    /// Returns the pre-conversion body size, invoking the supplier once.
    pub fn uncompressed_body_size(&mut self) -> usize {
        self.init_write_request();
        self.uncompressed_body_size
    }

    /// Adds a cleanup callback. `None` is ignored.
    pub fn add_cleanup(&mut self, cleanup: impl IntoCleanup) {
        if let Some(cleanup) = cleanup.into_cleanup() {
            self.cleanups_inline.push(cleanup);
        }
    }

    /// Runs all registered cleanups in reverse order, then forgets them.
    pub fn clean_up(&mut self) {
        while let Some(cleanup) = self.cleanups_inline.pop() {
            cleanup();
        }
    }

    /// Returns the parsed body only if the supplier has already run.
    pub fn parsed_request(&self) -> Option<&WriteRequest> {
        self.request.as_ref()
    }

    /// Mutable access to the parsed body once initialized, if any.
    pub fn request_mut(&mut self) -> Option<&mut WriteRequest> {
        self.init_write_request();
        self.request.as_mut()
    }

    /// Takes ownership of the parsed body once initialized, if any.
    pub fn take_request(&mut self) -> Option<WriteRequest> {
        self.init_write_request();
        self.request.take()
    }
}

impl Drop for Request {
    fn drop(&mut self) {
        // Go callers explicitly invoke CleanUp via middleware; ensuring it here
        // avoids leaking buffers when a caller forgets.
        self.clean_up();
    }
}
