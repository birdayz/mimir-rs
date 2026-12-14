//! Ruler sync queue and worker.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/ruler_sync_queue.go.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::{Condvar, Mutex};

pub const DEFAULT_RULER_SYNC_POLL_FREQUENCY: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ServiceState {
    New,
    Running,
    Stopping,
    Terminated,
}

struct QueueState {
    queue: BTreeSet<String>,
    running: bool,
    state: ServiceState,
}

pub struct RulerSyncQueue {
    queue: Arc<Mutex<QueueState>>,
    poll_chan: std::sync::mpsc::Sender<Vec<String>>,
    receiver: Arc<Mutex<std::sync::mpsc::Receiver<Vec<String>>>>,
    poll_frequency: Duration,
    wake: Arc<(Mutex<bool>, Condvar)>,
    stopped: Arc<AtomicBool>,
}

impl RulerSyncQueue {
    pub fn new(poll_frequency: Duration) -> Self {
        let (sender, receiver) = std::sync::mpsc::channel();
        Self {
            queue: Arc::new(Mutex::new(QueueState {
                queue: BTreeSet::new(),
                running: false,
                state: ServiceState::New,
            })),
            poll_chan: sender,
            receiver: Arc::new(Mutex::new(receiver)),
            poll_frequency,
            wake: Arc::new((Mutex::new(false), Condvar::new())),
            stopped: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn start(&self) -> Result<(), String> {
        let mut state = self.queue.lock();
        if state.state == ServiceState::Running {
            return Ok(());
        }
        state.running = true;
        state.state = ServiceState::Running;
        drop(state);
        self.stopped.store(false, Ordering::SeqCst);

        let queue = Arc::clone(&self.queue);
        let sender = self.poll_chan.clone();
        let poll_frequency = self.poll_frequency;
        let wake = Arc::clone(&self.wake);
        let stopped = Arc::clone(&self.stopped);
        std::thread::spawn(move || {
            let mut next_poll = std::time::Instant::now();
            while !stopped.load(Ordering::SeqCst) {
                let now = std::time::Instant::now();
                if now >= next_poll {
                    let user_ids = {
                        let mut state = queue.lock();
                        if !state.running {
                            break;
                        }
                        let ids: Vec<String> = state.queue.iter().cloned().collect();
                        state.queue.clear();
                        ids
                    };
                    if !user_ids.is_empty() && sender.send(user_ids).is_err() {
                        break;
                    }
                    next_poll = now + poll_frequency;
                }
                let (lock, condvar) = &*wake;
                let mut notified = lock.lock();
                let _ = condvar.wait_for(&mut notified, Duration::from_millis(1));
            }
            let mut state = queue.lock();
            state.running = false;
            state.state = ServiceState::Terminated;
        });
        Ok(())
    }

    pub fn stop(&self) -> Result<(), String> {
        let mut state = self.queue.lock();
        state.running = false;
        if state.state != ServiceState::Terminated {
            state.state = ServiceState::Stopping;
        }
        self.stopped.store(true, Ordering::SeqCst);
        drop(state);
        let (lock, condvar) = &*self.wake;
        *lock.lock() = true;
        condvar.notify_all();
        Ok(())
    }

    pub fn state(&self) -> ServiceState {
        self.queue.lock().state
    }

    pub fn enqueue(&self, user_ids: &[String]) {
        let mut state = self.queue.lock();
        for user in user_ids {
            state.queue.insert(user.clone());
        }
    }

    pub fn enqueue_one(&self, user_id: impl Into<String>) {
        self.enqueue(std::slice::from_ref(&user_id.into()));
    }

    pub fn poll(&self) -> Vec<String> {
        self.receiver
            .lock()
            .recv_timeout(Duration::from_millis(1))
            .unwrap_or_default()
    }

    pub fn poll_blocking(&self) -> Option<Vec<String>> {
        self.receiver.lock().recv().ok()
    }

    pub fn poll_timeout(&self, timeout: Duration) -> Option<Vec<String>> {
        self.receiver.lock().recv_timeout(timeout).ok()
    }

    pub fn poll_interval(&self) -> Duration {
        self.poll_frequency
    }

    pub fn is_running(&self) -> bool {
        self.queue.lock().running
    }
}

pub struct RulerSyncQueueProcessor {
    queue: Arc<RulerSyncQueue>,
    process: Arc<dyn Fn(Vec<String>) + Send + Sync>,
    stopped: Arc<AtomicBool>,
    state: Arc<Mutex<ServiceState>>,
}

impl RulerSyncQueueProcessor {
    pub fn new<F>(queue: Arc<RulerSyncQueue>, process: F) -> Self
    where
        F: Fn(Vec<String>) + Send + Sync + 'static,
    {
        Self {
            queue,
            process: Arc::new(process),
            stopped: Arc::new(AtomicBool::new(false)),
            state: Arc::new(Mutex::new(ServiceState::New)),
        }
    }

    pub fn start(&self) -> Result<(), String> {
        *self.state.lock() = ServiceState::Running;
        self.stopped.store(false, Ordering::SeqCst);
        let queue = Arc::clone(&self.queue);
        let process = Arc::clone(&self.process);
        let stopped = Arc::clone(&self.stopped);
        let state = Arc::clone(&self.state);
        std::thread::spawn(move || {
            while !stopped.load(Ordering::SeqCst) {
                if let Some(user_ids) = queue.poll_timeout(Duration::from_millis(10)) {
                    if !user_ids.is_empty() {
                        process(user_ids);
                    }
                }
            }
            *state.lock() = ServiceState::Terminated;
        });
        Ok(())
    }

    pub fn stop(&self) -> Result<(), String> {
        let mut state = self.state.lock();
        if *state != ServiceState::Terminated {
            *state = ServiceState::Stopping;
        }
        self.stopped.store(true, Ordering::SeqCst);
        Ok(())
    }

    pub fn state(&self) -> ServiceState {
        *self.state.lock()
    }
}
