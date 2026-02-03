use crate::{Executor, Reactor};
use std::cell::UnsafeCell;

// Use UnsafeCell instead of static mut for Rust 2024 compatibility
struct GlobalContext {
    executor: UnsafeCell<Option<Executor>>,
    reactor: UnsafeCell<Option<Reactor>>,
}

// SAFETY: kioto is single-threaded only
unsafe impl Sync for GlobalContext {}

static CONTEXT: GlobalContext = GlobalContext {
    executor: UnsafeCell::new(None),
    reactor: UnsafeCell::new(None),
};

/// Create executor and put in the context
pub fn create_executor() -> Executor {
    let executor = Executor::default();
    // SAFETY: Single-threaded access
    unsafe { *CONTEXT.executor.get() = Some(executor.clone()) };

    // Create reactor for I/O readiness tracking
    match Reactor::new() {
        Ok(reactor) => unsafe { *CONTEXT.reactor.get() = Some(reactor) },
        Err(e) => {
            // Log error but don't fail - fall back to busy-poll mode
            eprintln!("kioto: Failed to create epoll reactor: {e}, falling back to busy-poll mode");
        }
    }

    executor
}

/// Returns current executor
pub(crate) fn current() -> Option<Executor> {
    // SAFETY: Single-threaded access
    unsafe { (*CONTEXT.executor.get()).clone() }
}

/// Returns current reactor (if available)
///
/// Returns a reference to avoid Rc clone overhead on every call.
#[inline]
pub fn reactor() -> Option<&'static Reactor> {
    // SAFETY: Single-threaded access, reactor lives for program duration
    unsafe { (*CONTEXT.reactor.get()).as_ref() }
}
