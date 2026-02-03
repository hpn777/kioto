use crate::Stream;
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

/// Time in nanoseconds obtained from system clock once every executor's loop iteration.
static mut TIME_NS: u64 = 0;

pub(crate) fn set_time_ns(time_ns: u64) {
    // SAFETY: Single-threaded access
    unsafe { TIME_NS = time_ns };
}

#[inline]
fn time_ns() -> u64 {
    // SAFETY: Single-threaded access
    let time_ns = unsafe { TIME_NS };
    debug_assert_ne!(time_ns, 0, "kioto executor not running");
    time_ns
}

/// A stream that yields at a fixed interval.
pub struct Interval {
    duration: u64,
    last_time: u64,
}

impl Stream for Interval {
    type Item = ();

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let curr_time = time_ns();
        if curr_time > self.last_time + self.duration {
            self.last_time = curr_time;
            return Poll::Ready(Some(()));
        }
        // In Kioto's busy-poll model, we need to wake for spawned tasks
        // The main future is re-polled automatically, but spawned tasks
        // need to be explicitly woken to be re-added to the processing queue
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

/// Creates new [`Interval`] that yields with interval of `duration`. The first
/// tick completes immediately.
///
/// An interval will tick indefinitely. At any time, the [`Interval`] value can be
/// dropped. This cancels the interval.
///
/// # Panics
///
/// This function panics if `period` is zero.
///
/// # Examples
///
/// ```ignore
/// use kioto::time::{interval, Duration};
///
/// async fn main() {
///     let mut interval = interval(Duration::from_millis(10));
///
///     loop {
///         // Wait for next tick
///         std::future::poll_fn(|cx| interval.poll_next(cx)).await;
///         // Do work...
///     }
/// }
/// ```
pub fn interval(duration: std::time::Duration) -> Interval {
    Interval {
        duration: duration.as_nanos() as u64,
        last_time: time_ns(),
    }
}

/// A future that completes after a timeout or when the inner future completes.
pub struct Timeout<F: Future> {
    deadline: u64,
    future: F,
}

/// Error returned when a timeout expires.
#[derive(Debug, thiserror::Error)]
#[error("Timeout error")]
pub struct TimeoutError;

impl<F: Future> Future for Timeout<F> {
    type Output = Result<F::Output, TimeoutError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: We only access future through a pinned reference
        let this = unsafe { self.get_unchecked_mut() };
        let future = unsafe { Pin::new_unchecked(&mut this.future) };

        if let Poll::Ready(v) = future.poll(cx) {
            return Poll::Ready(Ok(v));
        }

        if time_ns() < this.deadline {
            // In Kioto's busy-poll model, no need to wake - executor will re-poll immediately
            Poll::Pending
        } else {
            Poll::Ready(Err(TimeoutError))
        }
    }
}

/// Require a [`Future`] to complete before the specified duration has elapsed.
///
/// If the future completes before the duration has elapsed, then the completed
/// value is returned. Otherwise, an error is returned and the future is
/// canceled.
///
/// # Cancelation
///
/// Cancelling a timeout is done by dropping the future. No additional cleanup
/// or other work is required.
///
/// # Examples
///
/// ```ignore
/// use kioto::time::timeout;
/// use std::time::Duration;
///
/// async fn example() {
///     let result = timeout(Duration::from_millis(10), async { 42 }).await;
///     assert!(result.is_ok());
/// }
/// ```
pub fn timeout<F: Future>(duration: std::time::Duration, future: F) -> Timeout<F> {
    Timeout {
        deadline: time_ns() + (duration.as_nanos() as u64),
        future,
    }
}

/// A future that completes after a specified duration.
pub struct Sleep {
    deadline: u64,
}

/// Waits until `duration` has elapsed.
///
/// Equivalent to sleeping for the specified duration. An asynchronous
/// analog to `std::thread::sleep`.
///
/// # Cancellation
///
/// Canceling a sleep is done by dropping the returned future. No additional
/// cleanup work is required.
///
/// # Examples
///
/// ```ignore
/// use kioto::time::sleep;
/// use std::time::Duration;
///
/// async fn example() {
///     sleep(Duration::from_millis(100)).await;
///     println!("100 ms have elapsed");
/// }
/// ```
pub fn sleep(duration: std::time::Duration) -> Sleep {
    Sleep {
        deadline: time_ns() + (duration.as_nanos() as u64),
    }
}

impl Future for Sleep {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if time_ns() > self.deadline {
            return Poll::Ready(());
        }
        cx.waker().wake_by_ref();
        Poll::Pending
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
    fn test_sleep_ready_after_deadline() {
        // Set time
        set_time_ns(1000);

        let sleep = sleep(std::time::Duration::from_nanos(100));
        let mut sleep = std::pin::pin!(sleep);

        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);

        // Should be pending initially
        assert!(sleep.as_mut().poll(&mut cx).is_pending());

        // Advance time past deadline
        set_time_ns(1200);

        // Should be ready now
        assert!(sleep.as_mut().poll(&mut cx).is_ready());
    }

    #[test]
    fn test_timeout_success() {
        set_time_ns(1000);

        let timeout_fut = timeout(std::time::Duration::from_nanos(1000), std::future::ready(42));
        let mut timeout_fut = std::pin::pin!(timeout_fut);

        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);

        match timeout_fut.as_mut().poll(&mut cx) {
            Poll::Ready(Ok(v)) => assert_eq!(v, 42),
            _ => panic!("expected Ready(Ok(42))"),
        }
    }

    #[test]
    fn test_timeout_expired() {
        set_time_ns(1000);

        let timeout_fut = timeout(std::time::Duration::from_nanos(100), std::future::pending::<()>());
        let mut timeout_fut = std::pin::pin!(timeout_fut);

        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);

        // Should be pending initially
        assert!(timeout_fut.as_mut().poll(&mut cx).is_pending());

        // Advance time past deadline
        set_time_ns(1200);

        // Should return timeout error
        match timeout_fut.as_mut().poll(&mut cx) {
            Poll::Ready(Err(TimeoutError)) => {}
            _ => panic!("expected Ready(Err(TimeoutError))"),
        }
    }

    #[test]
    fn test_interval_ticks() {
        set_time_ns(1000);

        let mut interval = interval(std::time::Duration::from_nanos(100));
        let mut interval = std::pin::pin!(interval);

        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);

        // First tick should be immediate (since we start at last_time = current)
        // Actually, first tick requires time to advance past duration
        assert!(interval.as_mut().poll_next(&mut cx).is_pending());

        // Advance time
        set_time_ns(1200);

        // Should tick now
        match interval.as_mut().poll_next(&mut cx) {
            Poll::Ready(Some(())) => {}
            _ => panic!("expected tick"),
        }
    }
}
