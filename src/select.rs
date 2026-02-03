//! Select macro for Kioto runtime.
//!
//! Provides a `select!` macro similar to `tokio::select!` but designed for
//! Kioto's single-threaded busy-poll model. Since Kioto continuously polls
//! all futures anyway, this implementation is simpler than Tokio's.
//!
//! # Differences from `tokio::select!`
//!
//! - **Biased by default**: Branches are polled in order; first ready wins.
//! - **No random branch selection**: Deterministic for low-latency scenarios.
//! - **Runtime-agnostic**: Actually works on any runtime (relies on polling).
//!
//! # Example
//!
//! ```ignore
//! use kioto::select;
//!
//! async fn example() {
//!     let fut1 = async { 1 };
//!     let fut2 = async { 2 };
//!
//!     select::select2(fut1, fut2, |v| println!("fut1: {v}"), |v| println!("fut2: {v}")).await;
//! }
//! ```

use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

/// Result of a two-way select operation.
pub enum Select2<A, B> {
    /// First future completed.
    First(A),
    /// Second future completed.
    Second(B),
}

/// A future that polls two futures and completes when either one completes.
///
/// This is biased: it polls the first future before the second.
pub struct Select2Future<F1, F2>
where
    F1: Future,
    F2: Future,
{
    fut1: F1,
    fut2: F2,
}

impl<F1, F2> Future for Select2Future<F1, F2>
where
    F1: Future,
    F2: Future,
{
    type Output = Select2<F1::Output, F2::Output>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: We only access futures through pinned references
        let this = unsafe { self.get_unchecked_mut() };

        // Poll first future (biased)
        let fut1 = unsafe { Pin::new_unchecked(&mut this.fut1) };
        if let Poll::Ready(v) = fut1.poll(cx) {
            return Poll::Ready(Select2::First(v));
        }

        // Poll second future
        let fut2 = unsafe { Pin::new_unchecked(&mut this.fut2) };
        if let Poll::Ready(v) = fut2.poll(cx) {
            return Poll::Ready(Select2::Second(v));
        }

        Poll::Pending
    }
}

/// Creates a future that completes when either of two futures completes.
///
/// This is biased: `fut1` is polled before `fut2`.
pub fn select2<F1, F2>(fut1: F1, fut2: F2) -> Select2Future<F1, F2>
where
    F1: Future,
    F2: Future,
{
    Select2Future { fut1, fut2 }
}

/// Result of a three-way select operation.
pub enum Select3<A, B, C> {
    First(A),
    Second(B),
    Third(C),
}

/// A future that polls three futures and completes when any one completes.
pub struct Select3Future<F1, F2, F3>
where
    F1: Future,
    F2: Future,
    F3: Future,
{
    fut1: F1,
    fut2: F2,
    fut3: F3,
}

impl<F1, F2, F3> Future for Select3Future<F1, F2, F3>
where
    F1: Future,
    F2: Future,
    F3: Future,
{
    type Output = Select3<F1::Output, F2::Output, F3::Output>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: We only access futures through pinned references
        let this = unsafe { self.get_unchecked_mut() };

        let fut1 = unsafe { Pin::new_unchecked(&mut this.fut1) };
        if let Poll::Ready(v) = fut1.poll(cx) {
            return Poll::Ready(Select3::First(v));
        }

        let fut2 = unsafe { Pin::new_unchecked(&mut this.fut2) };
        if let Poll::Ready(v) = fut2.poll(cx) {
            return Poll::Ready(Select3::Second(v));
        }

        let fut3 = unsafe { Pin::new_unchecked(&mut this.fut3) };
        if let Poll::Ready(v) = fut3.poll(cx) {
            return Poll::Ready(Select3::Third(v));
        }

        Poll::Pending
    }
}

/// Creates a future that completes when any of three futures completes.
pub fn select3<F1, F2, F3>(fut1: F1, fut2: F2, fut3: F3) -> Select3Future<F1, F2, F3>
where
    F1: Future,
    F2: Future,
    F3: Future,
{
    Select3Future { fut1, fut2, fut3 }
}

/// A biased `select!` macro for Kioto runtime.
///
/// Polls multiple futures in order and returns when the first one completes.
/// This is designed for Kioto's busy-poll model but works on any runtime.
///
/// # Syntax
///
/// ```ignore
/// kioto_select! {
///     result = some_future => {
///         // handle result
///     }
///     value = another_future => {
///         // handle value
///     }
/// }
/// ```
///
/// # Notes
///
/// - **Biased**: Futures are polled in declaration order.
/// - **Cancellation**: Non-completed futures are dropped when one completes.
/// - **No `else` branch**: All branches must be futures.
#[macro_export]
macro_rules! kioto_select {
    // Two branches
    (
        $pat1:pat = $fut1:expr => $body1:expr,
        $pat2:pat = $fut2:expr => $body2:expr $(,)?
    ) => {{
        let fut1 = $fut1;
        let fut2 = $fut2;
        match $crate::select::select2(fut1, fut2).await {
            $crate::select::Select2::First($pat1) => $body1,
            $crate::select::Select2::Second($pat2) => $body2,
        }
    }};

    // Three branches
    (
        $pat1:pat = $fut1:expr => $body1:expr,
        $pat2:pat = $fut2:expr => $body2:expr,
        $pat3:pat = $fut3:expr => $body3:expr $(,)?
    ) => {{
        let fut1 = $fut1;
        let fut2 = $fut2;
        let fut3 = $fut3;
        match $crate::select::select3(fut1, fut2, fut3).await {
            $crate::select::Select3::First($pat1) => $body1,
            $crate::select::Select3::Second($pat2) => $body2,
            $crate::select::Select3::Third($pat3) => $body3,
        }
    }};
}

pub use kioto_select;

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

    // Helper to poll a future once
    fn poll_once<F: Future + Unpin>(fut: &mut F) -> Poll<F::Output> {
        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);
        Pin::new(fut).poll(&mut cx)
    }

    #[test]
    fn test_select2_first_ready() {
        let fut1 = std::future::ready(1);
        let fut2 = std::future::pending::<i32>();

        let mut select_fut = select2(fut1, fut2);

        match poll_once(&mut select_fut) {
            Poll::Ready(Select2::First(v)) => assert_eq!(v, 1),
            _ => panic!("expected first future to complete"),
        }
    }

    #[test]
    fn test_select2_second_ready() {
        let fut1 = std::future::pending::<i32>();
        let fut2 = std::future::ready(2);

        let mut select_fut = select2(fut1, fut2);

        match poll_once(&mut select_fut) {
            Poll::Ready(Select2::Second(v)) => assert_eq!(v, 2),
            _ => panic!("expected second future to complete"),
        }
    }

    #[test]
    fn test_select2_both_ready_biased() {
        // When both are ready, first wins due to bias
        let fut1 = std::future::ready(1);
        let fut2 = std::future::ready(2);

        let mut select_fut = select2(fut1, fut2);

        match poll_once(&mut select_fut) {
            Poll::Ready(Select2::First(v)) => assert_eq!(v, 1),
            _ => panic!("expected first future to win (biased)"),
        }
    }

    #[test]
    fn test_select3_middle_ready() {
        let fut1 = std::future::pending::<i32>();
        let fut2 = std::future::ready(2);
        let fut3 = std::future::pending::<i32>();

        let mut select_fut = select3(fut1, fut2, fut3);

        match poll_once(&mut select_fut) {
            Poll::Ready(Select3::Second(v)) => assert_eq!(v, 2),
            _ => panic!("expected second future to complete"),
        }
    }
}
