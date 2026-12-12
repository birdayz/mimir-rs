//! Ported from github.com/grafana/mimir/pkg/util/sync/wait_with_timeout.go.

use std::sync::{Arc, Barrier};
use std::time::Duration;

/// Waits for `done` to reach zero, returning an error after `timeout`.
pub fn wait_with_timeout(done: Arc<Barrier>, timeout: Duration) -> Result<(), String> {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        done.wait();
        let _ = tx.send(());
    });
    match rx.recv_timeout(timeout) {
        Ok(()) => Ok(()),
        Err(_) => Err(format!("WaitGroup.Wait() timed out after {timeout:?}")),
    }
}

/// Tracks a Go-style WaitGroup counter.
#[derive(Debug)]
pub struct WaitGroup {
    state: Arc<(std::sync::Mutex<usize>, std::sync::Condvar)>,
}

impl Default for WaitGroup {
    fn default() -> Self {
        Self {
            state: Arc::new((std::sync::Mutex::new(0), std::sync::Condvar::new())),
        }
    }
}

impl Clone for WaitGroup {
    fn clone(&self) -> Self {
        Self {
            state: Arc::clone(&self.state),
        }
    }
}

impl WaitGroup {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add(&self, delta: isize) {
        let (lock, cv) = &*self.state;
        let mut count = lock.lock().unwrap_or_else(|p| p.into_inner());
        if delta < 0 {
            *count = count.saturating_sub(delta.unsigned_abs());
        } else {
            *count += delta as usize;
        }
        if *count == 0 {
            cv.notify_all();
        }
    }

    pub fn done(&self) {
        self.add(-1);
    }

    pub fn wait(&self) {
        let (lock, cv) = &*self.state;
        let mut count = lock.lock().unwrap_or_else(|p| p.into_inner());
        while *count != 0 {
            count = cv.wait(count).unwrap_or_else(|p| p.into_inner());
        }
    }

    pub fn wait_with_timeout(&self, timeout: Duration) -> Result<(), String> {
        let wg = self.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            wg.wait();
            let _ = tx.send(());
        });
        match rx.recv_timeout(timeout) {
            Ok(()) => Ok(()),
            Err(_) => Err(format!("WaitGroup.Wait() timed out after {timeout:?}")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    // Upstream: pkg/util/sync/wait_with_timeout_test.go::TestWaitWithTimeout
    #[test]
    fn test_wait_with_timeout() {
        let wg = WaitGroup::new();
        wg.add(1);
        let wg2 = wg.clone();
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(10));
            wg2.done();
        });
        assert!(wg.wait_with_timeout(Duration::from_secs(10)).is_ok());

        let wg = WaitGroup::new();
        wg.add(1);
        let err = wg.wait_with_timeout(Duration::from_millis(10)).unwrap_err();
        assert!(err.contains("timed out"));
        wg.done();
    }
}
