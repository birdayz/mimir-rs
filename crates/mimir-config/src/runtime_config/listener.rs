//! Listener channels for github.com/grafana/dskit/runtimeconfig/manager.go.

use parking_lot::Mutex;
use std::sync::{Arc, Weak};
use tokio::sync::{mpsc, oneshot};

type Waiter<T> = Mutex<Option<oneshot::Sender<T>>>;

pub(super) enum Sender<T> {
    Buffered(mpsc::Sender<T>),
    Rendezvous(Arc<Waiter<T>>),
}

enum Receiver<T> {
    Buffered(mpsc::Receiver<T>),
    Rendezvous(Weak<Waiter<T>>),
}

pub struct RuntimeConfigListener<T>(Receiver<T>);

pub(super) fn channel<T>(capacity: usize) -> (Sender<T>, RuntimeConfigListener<T>) {
    if capacity == 0 {
        let waiter = Arc::new(Mutex::new(None));
        let rx = Receiver::Rendezvous(Arc::downgrade(&waiter));
        (Sender::Rendezvous(waiter), RuntimeConfigListener(rx))
    } else {
        let (tx, rx) = mpsc::channel(capacity);
        (
            Sender::Buffered(tx),
            RuntimeConfigListener(Receiver::Buffered(rx)),
        )
    }
}

impl<T> Sender<T> {
    /// Returns false once the receiver has been dropped.
    pub(super) fn notify(&self, value: T) -> bool {
        match self {
            Self::Buffered(tx) => !matches!(
                tx.try_send(value),
                Err(mpsc::error::TrySendError::Closed(_))
            ),
            Self::Rendezvous(slot) => {
                if let Some(waiter) = slot.lock().take() {
                    let _ = waiter.send(value);
                }
                Arc::weak_count(slot) != 0
            }
        }
    }
}

fn register<T>(slot: &Weak<Waiter<T>>) -> Option<oneshot::Receiver<T>> {
    let (tx, rx) = oneshot::channel();
    *slot.upgrade()?.lock() = Some(tx);
    Some(rx)
}

impl<T> RuntimeConfigListener<T> {
    pub async fn recv(&mut self) -> Option<T> {
        match &mut self.0 {
            Receiver::Buffered(rx) => rx.recv().await,
            Receiver::Rendezvous(slot) => register(slot)?.await.ok(),
        }
    }

    pub fn blocking_recv(&mut self) -> Option<T> {
        match &mut self.0 {
            Receiver::Buffered(rx) => rx.blocking_recv(),
            Receiver::Rendezvous(slot) => register(slot)?.blocking_recv().ok(),
        }
    }

    pub fn try_recv(&mut self) -> Result<T, mpsc::error::TryRecvError> {
        match &mut self.0 {
            Receiver::Buffered(rx) => rx.try_recv(),
            Receiver::Rendezvous(slot) if slot.strong_count() == 0 => {
                Err(mpsc::error::TryRecvError::Disconnected)
            }
            Receiver::Rendezvous(_) => Err(mpsc::error::TryRecvError::Empty),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::Future;
    use std::task::{Context, Poll, Waker};

    #[test]
    fn zero_capacity_only_notifies_pending_receives() {
        let (tx, mut rx) = channel(0);
        assert!(tx.notify(1));
        assert!(matches!(
            rx.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        let mut cx = Context::from_waker(Waker::noop());
        let mut recv = Box::pin(rx.recv());
        assert!(recv.as_mut().poll(&mut cx).is_pending());
        assert!(tx.notify(2));
        assert!(tx.notify(3));
        assert_eq!(recv.as_mut().poll(&mut cx), Poll::Ready(Some(2)));
        drop(recv);
        assert!(matches!(
            rx.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        let mut recv = std::pin::pin!(rx.recv());
        assert!(recv.as_mut().poll(&mut cx).is_pending());
        drop(tx);
        assert_eq!(recv.as_mut().poll(&mut cx), Poll::Ready(None));
    }
}
