use crate::{
    context,
    queue::{create_queue, Receiver, Sender},
    time, Task, Wakeable,
};
use std::{
    future::Future,
    iter::from_fn,
    pin::pin,
    rc::Rc,
    task::{Context, Poll},
};

/// Kioto never sleeps, but to poll futures we need to pass Context with a Waker
struct DummyWaker;

impl Wakeable for DummyWaker {
    fn wake_by_ref(self: &Rc<Self>) {}
}

/// A super simple single-threaded futures executor for use in place of tokio for  
/// latency sensitive services.
pub struct Executor {
    sender: Sender<Rc<Task>>,
    receiver: Receiver<Rc<Task>>,
}

impl Default for Executor {
    fn default() -> Self {
        let (sender, receiver) = create_queue();
        Self { sender, receiver }
    }
}

impl Executor {
    /// Spawn a future into this executor
    ///
    /// Returns a JoinHandle that can be awaited to get the result.
    pub fn spawn<F>(&mut self, future: F) -> crate::task::JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        crate::task::spawn_local_inner(future, self.sender.clone())
    }

    /// Poll given future to completion
    ///
    /// Each time the main future yields `Pending`, poll all background tasks
    /// which have been either spawned or woken since main future's previous yield.
    pub fn block_on<F>(&mut self, future: F) -> F::Output
    where
        F: Future,
    {
        let dummy_waker = Rc::new(DummyWaker);
        let waker = Wakeable::into_waker(dummy_waker);
        let mut context = Context::from_waker(&waker);

        let mut future = pin!(future);

        loop {
            time::set_time_ns(get_time_ns());

            // Poll the reactor for I/O events (non-blocking)
            // This will wake tasks that have pending I/O
            if let Some(reactor) = context::reactor() {
                let _ = reactor.poll();
            }

            if let Poll::Ready(v) = future.as_mut().poll(&mut context) {
                return v;
            }
            for task in from_fn(|| self.receiver.pop()).take(self.receiver.len()) {
                task.process();
            }
        }
    }
}

impl Clone for Executor {
    fn clone(&self) -> Self {
        Executor {
            sender: self.sender.clone(),
            receiver: self.receiver.clone(),
        }
    }
}

/// Get current time in nanoseconds since Unix epoch
#[inline]
fn get_time_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::SystemTime::UNIX_EPOCH)
        .unwrap_or(std::time::Duration::ZERO)
        .as_nanos() as u64
}
