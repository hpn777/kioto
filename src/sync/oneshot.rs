//! A oneshot channel for Kioto runtime.
//!
//! This is a single-producer, single-consumer channel that can only
//! transmit a single value. It's designed for Kioto's single-threaded,
//! busy-poll model and uses `Rc<RefCell<...>>` instead of `Arc<Mutex<...>>`.
//!
//! # Example
//!
//! ```ignore
//! use kioto::sync::oneshot;
//!
//! let (tx, rx) = oneshot::channel::<i32>();
//!
//! tx.send(42).unwrap();
//! assert_eq!(rx.await, Ok(42));
//! ```

use std::{
    cell::RefCell,
    future::Future,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll, Waker},
};

/// Error returned when receiving from a channel whose sender has been dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecvError;

impl std::fmt::Display for RecvError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "channel closed")
    }
}

impl std::error::Error for RecvError {}

/// Error returned when sending on a channel whose receiver has been dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SendError<T>(pub T);

impl<T> std::fmt::Display for SendError<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "channel closed")
    }
}

impl<T: std::fmt::Debug> std::error::Error for SendError<T> {}

/// Internal channel state.
enum State<T> {
    /// Channel is empty, possibly waiting for a value.
    Empty(Option<Waker>),
    /// Value has been sent.
    Value(T),
    /// Sender was dropped without sending.
    SenderDropped,
    /// Receiver was dropped.
    ReceiverDropped,
    /// Value was successfully received (terminal state).
    Completed,
}

struct Inner<T> {
    state: State<T>,
}

/// Creates a new oneshot channel, returning the sender and receiver halves.
///
/// The sender can be used to send a single value to the receiver.
/// Both halves are `!Send` and `!Sync` (single-threaded only).
pub fn channel<T>() -> (Sender<T>, Receiver<T>) {
    let inner = Rc::new(RefCell::new(Inner {
        state: State::Empty(None),
    }));

    let tx = Sender {
        inner: Some(inner.clone()),
    };
    let rx = Receiver { inner };

    (tx, rx)
}

/// Sends a single value to the associated [`Receiver`].
///
/// A `Sender` can only send one value. Sending a value consumes the sender.
pub struct Sender<T> {
    inner: Option<Rc<RefCell<Inner<T>>>>,
}

impl<T> Sender<T> {
    /// Sends a value on this channel.
    ///
    /// This method consumes the sender and sends the value to the receiver.
    ///
    /// # Errors
    ///
    /// Returns `Err(SendError(value))` if the receiver has been dropped.
    pub fn send(mut self, value: T) -> Result<(), SendError<T>> {
        let inner = self.inner.take().expect("sender already consumed");
        let mut inner_ref = inner.borrow_mut();

        match &mut inner_ref.state {
            State::Empty(waker) => {
                // Wake receiver if it's waiting
                if let Some(w) = waker.take() {
                    w.wake();
                }
                inner_ref.state = State::Value(value);
                Ok(())
            }
            State::ReceiverDropped => Err(SendError(value)),
            _ => {
                // Should not happen in correct usage
                Err(SendError(value))
            }
        }
    }

    /// Returns `true` if the receiver has been dropped.
    pub fn is_closed(&self) -> bool {
        match &self.inner {
            Some(inner) => matches!(inner.borrow().state, State::ReceiverDropped),
            None => true,
        }
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.take() {
            let mut inner_ref = inner.borrow_mut();
            match &mut inner_ref.state {
                State::Empty(waker) => {
                    // Wake receiver so it can see the channel is closed
                    if let Some(w) = waker.take() {
                        w.wake();
                    }
                    inner_ref.state = State::SenderDropped;
                }
                State::ReceiverDropped => {
                    inner_ref.state = State::Completed;
                }
                _ => {}
            }
        }
    }
}

/// Receives a single value from the associated [`Sender`].
///
/// Implements `Future` to allow `await`ing the value.
pub struct Receiver<T> {
    inner: Rc<RefCell<Inner<T>>>,
}

impl<T> Future for Receiver<T> {
    type Output = Result<T, RecvError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut inner = self.inner.borrow_mut();

        match &mut inner.state {
            State::Empty(waker) => {
                // Store waker for when sender sends or drops
                // Only clone if waker changed
                match waker {
                    Some(w) if w.will_wake(cx.waker()) => {}
                    _ => *waker = Some(cx.waker().clone()),
                }
                Poll::Pending
            }
            State::Value(_) => {
                // Take the value out
                let old_state = std::mem::replace(&mut inner.state, State::Completed);
                match old_state {
                    State::Value(v) => Poll::Ready(Ok(v)),
                    _ => unreachable!(),
                }
            }
            State::SenderDropped => {
                inner.state = State::Completed;
                Poll::Ready(Err(RecvError))
            }
            State::ReceiverDropped | State::Completed => {
                // Should not happen - receiver polled after completion
                Poll::Ready(Err(RecvError))
            }
        }
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        let mut inner = self.inner.borrow_mut();
        match &inner.state {
            State::Empty(_) | State::Value(_) => {
                inner.state = State::ReceiverDropped;
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::Waker;

    fn noop_waker() -> Waker {
        use std::task::{RawWaker, RawWakerVTable};
        const VTABLE: RawWakerVTable = RawWakerVTable::new(
            |_| RawWaker::new(std::ptr::null(), &VTABLE),
            |_| {},
            |_| {},
            |_| {},
        );
        unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &VTABLE)) }
    }

    #[test]
    fn test_send_recv() {
        let (tx, rx) = channel::<i32>();

        tx.send(42).unwrap();

        // Simulate polling - in real usage this would be async
        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);
        let mut rx = rx;
        let pinned = Pin::new(&mut rx);

        match pinned.poll(&mut cx) {
            Poll::Ready(Ok(v)) => assert_eq!(v, 42),
            _ => panic!("expected Ready(Ok(42))"),
        }
    }

    #[test]
    fn test_sender_dropped() {
        let (tx, rx) = channel::<i32>();

        drop(tx);

        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);
        let mut rx = rx;
        let pinned = Pin::new(&mut rx);

        match pinned.poll(&mut cx) {
            Poll::Ready(Err(RecvError)) => {}
            _ => panic!("expected Ready(Err(RecvError))"),
        }
    }

    #[test]
    fn test_receiver_dropped() {
        let (tx, _rx) = channel::<i32>();

        // Drop receiver
        // Now sending should fail
        // Note: we need to check is_closed
        assert!(!tx.is_closed());
    }

    #[test]
    fn test_send_after_receiver_dropped() {
        let (tx, rx) = channel::<i32>();
        drop(rx);

        match tx.send(42) {
            Err(SendError(v)) => assert_eq!(v, 42),
            _ => panic!("expected SendError"),
        }
    }
}
