use std::{
    mem::ManuallyDrop,
    rc::Rc,
    task::{RawWaker, RawWakerVTable, Waker},
};

pub trait Wakeable: Sized {
    fn wake(self: Rc<Self>) {
        Self::wake_by_ref(&self)
    }
    fn wake_by_ref(self: &'_ Rc<Self>);
    fn into_waker(self: Rc<Self>) -> Waker {
        unsafe { Waker::from_raw(Self::into_raw_waker(self)) }
    }
}

trait WakeableTraitObject: Wakeable + Sized {
    fn into_raw_waker(self: Rc<Self>) -> RawWaker {
        let raw_wakeable: *const () = Rc::into_raw(self).cast();
        let raw_wakeabe_vtable = &Self::WAKER_VTABLE;
        RawWaker::new(raw_wakeable, raw_wakeabe_vtable)
    }

    // https://docs.rs/crate/embly/0.0.5/source/src/task.rs
    const WAKER_VTABLE: RawWakerVTable = RawWakerVTable::new(
        {
            unsafe fn clone<T: Wakeable>(wakeable: *const ()) -> RawWaker {
                let wakeable: *const T = wakeable.cast();
                let wakeable_ref: &Rc<T> = &ManuallyDrop::new(Rc::from_raw(wakeable));

                Rc::clone(wakeable_ref).into_raw_waker()
            }
            clone::<Self>
        },
        {
            unsafe fn wake<T: Wakeable>(wakeable: *const ()) {
                let wakeable: *const T = wakeable.cast();
                let wakeable: Rc<T> = Rc::from_raw(wakeable);
                Wakeable::wake(wakeable);
            }
            wake::<Self>
        },
        {
            unsafe fn wake_by_ref<T: Wakeable>(wakeable: *const ()) {
                let wakeable: *const T = wakeable.cast();
                let wakeable_ref = &*ManuallyDrop::new(Rc::from_raw(wakeable));
                Wakeable::wake_by_ref(wakeable_ref);
            }
            wake_by_ref::<Self>
        },
        {
            unsafe fn drop<T: Wakeable>(wakeable: *const ()) {
                let wakeable: *const T = wakeable.cast();
                std::mem::drop(Rc::from_raw(wakeable));
            }
            drop::<Self>
        },
    );
}

impl<T: Wakeable> WakeableTraitObject for T {}
