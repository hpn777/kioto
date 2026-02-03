use crate::{context, queue::Sender, Wakeable};
use std::{
    cell::{Cell, UnsafeCell},
    future::Future,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll, Waker},
};

type Inner = Pin<Box<dyn Future<Output = ()> + 'static>>;

/// Shared state between Task and JoinHandle
struct JoinState<T> {
    result: UnsafeCell<Option<T>>,
    waker: UnsafeCell<Option<Waker>>,
    completed: Cell<bool>,
}

/// Handle returned by spawn_local to await task completion
pub struct JoinHandle<T> {
    state: Rc<JoinState<T>>,
}

impl<T> Future for JoinHandle<T> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        if self.state.completed.get() {
            // SAFETY: Only accessed once after completion
            let result = unsafe { (*self.state.result.get()).take() };
            Poll::Ready(result.expect("JoinHandle polled after completion"))
        } else {
            // Store waker only if different (avoid unnecessary Rc operations)
            unsafe {
                let waker_slot = &mut *self.state.waker.get();
                match waker_slot {
                    Some(w) if w.will_wake(cx.waker()) => {}
                    _ => *waker_slot = Some(cx.waker().clone()),
                }
            }
            Poll::Pending
        }
    }
}

/// Wraps a future and waking mechanism
pub(crate) struct Task {
    future: UnsafeCell<Option<Inner>>,
    sender: Sender<Rc<Task>>,
    woken: Cell<bool>,
    /// Cached waker to avoid recreation on every process() call
    waker: UnsafeCell<Option<Waker>>,
}

impl Task {
    pub(crate) fn new(
        future: impl Future<Output = ()> + 'static,
        sender: Sender<Rc<Task>>,
    ) -> Self {
        Self {
            future: UnsafeCell::new(Some(Box::pin(future))),
            sender,
            woken: Cell::new(false),
            waker: UnsafeCell::new(None),
        }
    }

    pub(crate) fn process(self: Rc<Self>) {
        self.woken.replace(false);

        // SAFETY: Single-threaded access
        let fut = unsafe { &mut *self.future.get() };

        let inner = match fut {
            Some(inner) => inner,
            None => return,
        };

        // Get or create cached waker
        let waker = unsafe {
            let waker_slot = &mut *self.waker.get();
            if waker_slot.is_none() {
                *waker_slot = Some(Wakeable::into_waker(self.clone()));
            }
            waker_slot.as_ref().unwrap()
        };
        let mut context = Context::from_waker(waker);

        if inner.as_mut().poll(&mut context).is_ready() {
            *fut = None;
        }
    }
}

impl Wakeable for Task {
    // When task is woken it pushes itself into the executor's processing queue
    fn wake_by_ref(self: &Rc<Self>) {
        if !self.woken.replace(true) {
            self.sender.push(self.clone());
        }
    }
}

/// Spawn a future on the current executor.
///
/// Returns a `JoinHandle` that can be awaited to get the future's result.
///
/// # Panics
///
/// Panics if called outside of an executor context.
///
/// # Example
///
/// ```ignore
/// use kioto::task::spawn_local;
///
/// let handle = spawn_local(async { 42 });
/// let result = handle.await;
/// assert_eq!(result, 42);
/// ```
pub fn spawn_local<F>(f: F) -> JoinHandle<F::Output>
where
    F: Future + 'static,
    F::Output: 'static,
{
    let executor = context::current();
    if let Some(mut executor) = executor {
        executor.spawn(f)
    } else {
        panic!("kioto: spawn_local called outside of executor context");
    }
}

/// Internal spawn implementation that takes a sender directly
pub(crate) fn spawn_local_inner<F>(f: F, sender: Sender<Rc<Task>>) -> JoinHandle<F::Output>
where
    F: Future + 'static,
    F::Output: 'static,
{
    let join_state = Rc::new(JoinState {
        result: UnsafeCell::new(None),
        waker: UnsafeCell::new(None),
        completed: Cell::new(false),
    });

    let handle = JoinHandle {
        state: join_state.clone(),
    };

    // Wrap future to store result in join state
    let wrapper = async move {
        let result = f.await;
        // SAFETY: Single-threaded access
        unsafe {
            *join_state.result.get() = Some(result);
        }
        join_state.completed.set(true);
        // Wake the JoinHandle if someone is waiting
        if let Some(waker) = unsafe { (*join_state.waker.get()).take() } {
            waker.wake();
        }
    };

    let task = Task::new(wrapper, sender.clone());
    sender.push(Rc::new(task));

    handle
}

/// Yields execution back to the executor.
///
/// A task yields by awaiting on `yield_now()`, and may resume when that
/// future completes (with no output). The current task will be re-added as
/// a pending task at the back of the pending queue.
///
/// # Example
///
/// ```ignore
/// use kioto::task::yield_now;
///
/// async fn cooperative_task() {
///     for i in 0..100 {
///         // Do some work
///         if i % 10 == 0 {
///             yield_now().await;
///         }
///     }
/// }
/// ```
pub async fn yield_now() {
    struct YieldNow {
        yielded: bool,
    }

    impl Future for YieldNow {
        type Output = ();

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            if self.yielded {
                Poll::Ready(())
            } else {
                self.yielded = true;
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        }
    }

    YieldNow { yielded: false }.await
}
