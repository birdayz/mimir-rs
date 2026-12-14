//! Cooperative cancellation for decode loops that run below the evaluator.
//!
//! Storage iterators and the native-histogram-to-classic conversion have no handle on the
//! query, so `Query::exec` installs a check on the executing thread that those loops poll.

use std::cell::RefCell;
use std::sync::Arc;

use super::engine::EngineError;

pub(super) type CancelCheck = Arc<dyn Fn() -> Option<EngineError> + Send + Sync>;

const CHECK_INTERVAL_MASK: usize = 0x3ff;

thread_local! {
    static CURRENT: RefCell<Option<CancelCheck>> = const { RefCell::new(None) };
}

pub(super) struct CancelScope {
    previous: Option<CancelCheck>,
}

impl Drop for CancelScope {
    fn drop(&mut self) {
        let previous = self.previous.take();
        CURRENT.with(|current| *current.borrow_mut() = previous);
    }
}

pub(super) fn enter(check: CancelCheck) -> CancelScope {
    let previous = CURRENT.with(|current| current.borrow_mut().replace(check));
    CancelScope { previous }
}

pub(super) fn check() -> Result<(), EngineError> {
    let check = CURRENT.with(|current| current.borrow().clone());
    match check.and_then(|check| check()) {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

/// Polls once every 1024 iterations so dense decode loops pay almost nothing.
pub(super) fn check_every(iteration: usize) -> Result<(), EngineError> {
    if iteration & CHECK_INTERVAL_MASK == 0 {
        check()
    } else {
        Ok(())
    }
}
