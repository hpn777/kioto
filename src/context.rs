use crate::{Executor, Reactor};
use std::cell::RefCell;

// Toki is single-threaded: every thread that runs an executor owns its own
// executor and reactor, so independent runtimes on other threads never share them.
thread_local! {
    static EXECUTOR: RefCell<Option<Executor>> = const { RefCell::new(None) };
    static REACTOR: RefCell<Option<Reactor>> = const { RefCell::new(None) };
}

/// Create executor and put in the context
pub fn create_executor() -> Executor {
    let executor = Executor::default();
    EXECUTOR.set(Some(executor.clone()));

    // Create reactor for I/O readiness tracking
    match Reactor::new() {
        Ok(reactor) => REACTOR.set(Some(reactor)),
        Err(e) => {
            // Log error but don't fail - fall back to busy-poll mode
            eprintln!("kioto: Failed to create epoll reactor: {e}, falling back to busy-poll mode");
        }
    }

    executor
}

/// Returns current executor
pub(crate) fn current() -> Option<Executor> {
    EXECUTOR.with_borrow(Clone::clone)
}

/// Runs `f` with the current reactor (if available)
///
/// Borrows instead of returning a handle to avoid Rc clone overhead on every call.
#[inline]
pub fn with_reactor<R>(f: impl FnOnce(&Reactor) -> R) -> Option<R> {
    REACTOR.with_borrow(|reactor| reactor.as_ref().map(f))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn executor_and_reactor_are_per_thread() {
        let _executor = create_executor();
        assert!(current().is_some() && with_reactor(|_| ()).is_some());
        std::thread::spawn(|| assert!(current().is_none() && with_reactor(|_| ()).is_none()))
            .join()
            .unwrap();
    }
}
