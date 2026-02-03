use std::{cell::UnsafeCell, collections::VecDeque, rc::Rc};

/// Receiving part of the Dequeue
pub struct Receiver<T> {
    vec: Rc<UnsafeCell<VecDeque<T>>>,
}

impl<T> Receiver<T> {
    pub fn pop(&self) -> Option<T> {
        // SAFETY: Single-threaded access guaranteed by design
        unsafe { (*self.vec.get()).pop_front() }
    }

    pub fn len(&self) -> usize {
        // SAFETY: Single-threaded access guaranteed by design
        unsafe { (*self.vec.get()).len() }
    }

    #[allow(unused)]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Sending part of the Dequeue
pub struct Sender<T> {
    vec: Rc<UnsafeCell<VecDeque<T>>>,
}

impl<T> Sender<T> {
    pub fn push(&self, t: T) {
        // SAFETY: Single-threaded access guaranteed by design
        unsafe { (*self.vec.get()).push_back(t) };
    }
}

impl<T> Clone for Receiver<T> {
    fn clone(&self) -> Self {
        Self {
            vec: Rc::clone(&self.vec),
        }
    }
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        Self {
            vec: Rc::clone(&self.vec),
        }
    }
}

/// Creates a simple double ended queue where Sender and Receiver can be independently shared
/// between tasks. Based on VecDeque.
///
/// This is designed for single-threaded use only. The initial capacity is 1024 items.
pub fn create_queue<T>() -> (Sender<T>, Receiver<T>) {
    let vec = Rc::new(UnsafeCell::new(VecDeque::with_capacity(1024)));
    let vec_clone = Rc::clone(&vec);
    (Sender { vec }, Receiver { vec: vec_clone })
}
