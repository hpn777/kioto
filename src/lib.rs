//! Kioto is a minimal single-threaded async runtime for ultra-low-latency Linux systems.
//!
//! # Why not Tokio?
//!
//! * **Speed** - Tokio, because of its nature (multi-threaded by default) is not
//!   optimized for a single core.
//! * Tokio's task scheduling and budgeting is not configurable (eg force busy
//!   task to yield every 128 ticks)
//! * `yield_now` is strangely expensive (and after all is only rescheduling
//!   empty future)
//!
//! # Design Philosophy
//!
//! * **Single-threaded**: No synchronization overhead, designed for busy-poll loops
//! * **Epoll-based**: Direct Linux epoll syscalls for minimal I/O latency
//! * **Zero-allocation task wake**: Waker caching eliminates allocation on wake
//! * **Minimal dependencies**: Only `libc` and `thiserror` required
//!
//! # Components
//!
//! Task - the unit of work queued up for executor to poll. Wraps the `Future`
//!
//! Executor - Runs tasks to completion in a spin loop. Unlike Tokio's Scheduler,
//! it doesn't do any scheduling - just busy-polls all runnable tasks.
//!
//! Reactor - Epoll-based I/O readiness tracker. Non-blocking polls for socket events.

pub mod context;
pub mod executor;
pub mod net;
pub mod queue;
pub mod reactor;
pub mod select;
pub mod sync;
pub mod task;
pub mod time;
mod traits;

pub use executor::*;
pub use reactor::{Interest, Reactor, RegistrationHandle};
pub use task::*;
pub use traits::*;

/// Stream trait for async iteration.
///
/// This is a minimal implementation compatible with futures-core::Stream.
pub trait Stream {
    type Item;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>>;

    fn size_hint(&self) -> (usize, Option<usize>) {
        (0, None)
    }
}
