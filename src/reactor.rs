//! Epoll-based reactor for kioto
//!
//! This module provides a non-blocking epoll reactor that integrates with kioto's
//! busy-poll model. It tracks socket readiness without blocking, allowing kioto to:
//! - Skip polling idle sockets (no data available)
//! - Immediately process sockets with pending data
//! - Maintain low-latency for active connections while scaling to many idle ones

use std::{
    cell::{Cell, RefCell},
    io,
    os::unix::io::RawFd,
    rc::Rc,
    task::Waker,
};

/// Events we're interested in
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Interest {
    Read,
    ReadWrite,
}

impl Interest {
    fn to_epoll_events(self) -> i32 {
        match self {
            Interest::Read => libc::EPOLLIN,
            Interest::ReadWrite => libc::EPOLLIN | libc::EPOLLOUT,
        }
    }
}

/// Readiness state for a registered fd
#[derive(Default)]
struct Registration {
    /// Waker to call when fd becomes readable
    read_waker: Option<Waker>,
    /// Waker to call when fd becomes writable
    write_waker: Option<Waker>,
    /// Current readiness state
    read_ready: Cell<bool>,
    write_ready: Cell<bool>,
}

/// Handle to a registration, returned when registering an fd
pub struct RegistrationHandle {
    fd: RawFd,
    // Use Rc instead of Weak to avoid upgrade() overhead on every operation
    reactor: Rc<RefCell<ReactorInner>>,
}

impl Drop for RegistrationHandle {
    fn drop(&mut self) {
        let _ = self.reactor.borrow_mut().deregister(self.fd);
    }
}

impl RegistrationHandle {
    /// Check if the fd is ready for reading (non-blocking check)
    #[inline]
    pub fn is_read_ready(&self) -> bool {
        self.reactor.borrow().is_read_ready(self.fd)
    }

    /// Check if the fd is ready for writing (non-blocking check)
    #[inline]
    pub fn is_write_ready(&self) -> bool {
        self.reactor.borrow().is_write_ready(self.fd)
    }

    /// Clear read readiness (call after WouldBlock from read)
    #[inline]
    pub fn clear_read_ready(&self) {
        self.reactor.borrow().clear_read_ready(self.fd);
    }

    /// Clear write readiness (call after WouldBlock from write)
    #[inline]
    pub fn clear_write_ready(&self) {
        self.reactor.borrow().clear_write_ready(self.fd);
    }

    /// Register a waker to be called when read-ready
    #[inline]
    pub fn register_read_waker(&self, waker: &Waker) {
        self.reactor.borrow_mut().register_read_waker(self.fd, waker);
    }

    /// Register a waker to be called when write-ready
    #[inline]
    pub fn register_write_waker(&self, waker: &Waker) {
        self.reactor.borrow_mut().register_write_waker(self.fd, waker);
    }
}

struct ReactorInner {
    epoll_fd: RawFd,
    // Use Vec instead of HashMap for O(1) fd lookup without hashing overhead
    // Index directly by fd (file descriptors are small integers on Linux)
    registrations: Vec<Option<Registration>>,
    events_buf: Vec<libc::epoll_event>,
}

impl ReactorInner {
    fn new() -> io::Result<Self> {
        let epoll_fd = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
        if epoll_fd < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            epoll_fd,
            // Start with capacity for 64 fds, will grow as needed
            registrations: Vec::with_capacity(64),
            // Start with smaller event buffer, grows if needed
            events_buf: vec![unsafe { std::mem::zeroed() }; 64],
        })
    }

    fn ensure_capacity(&mut self, fd: RawFd) {
        let idx = fd as usize;
        if idx >= self.registrations.len() {
            self.registrations.resize_with(idx + 1, || None);
        }
    }

    fn register(&mut self, fd: RawFd, interest: Interest) -> io::Result<()> {
        let mut event = libc::epoll_event {
            events: (interest.to_epoll_events() | libc::EPOLLET) as u32, // Edge-triggered
            u64: fd as u64,
        };

        let result = unsafe { libc::epoll_ctl(self.epoll_fd, libc::EPOLL_CTL_ADD, fd, &mut event) };

        if result < 0 {
            return Err(io::Error::last_os_error());
        }

        self.ensure_capacity(fd);
        self.registrations[fd as usize] = Some(Registration::default());
        Ok(())
    }

    fn deregister(&mut self, fd: RawFd) -> io::Result<()> {
        let result =
            unsafe { libc::epoll_ctl(self.epoll_fd, libc::EPOLL_CTL_DEL, fd, std::ptr::null_mut()) };

        let idx = fd as usize;
        if idx < self.registrations.len() {
            self.registrations[idx] = None;
        }

        if result < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    #[inline]
    fn is_read_ready(&self, fd: RawFd) -> bool {
        let idx = fd as usize;
        self.registrations
            .get(idx)
            .and_then(|r| r.as_ref())
            .map(|r| r.read_ready.get())
            .unwrap_or(false)
    }

    #[inline]
    fn is_write_ready(&self, fd: RawFd) -> bool {
        let idx = fd as usize;
        self.registrations
            .get(idx)
            .and_then(|r| r.as_ref())
            .map(|r| r.write_ready.get())
            .unwrap_or(false)
    }

    #[inline]
    fn clear_read_ready(&self, fd: RawFd) {
        let idx = fd as usize;
        if let Some(Some(reg)) = self.registrations.get(idx) {
            reg.read_ready.set(false);
        }
    }

    #[inline]
    fn clear_write_ready(&self, fd: RawFd) {
        let idx = fd as usize;
        if let Some(Some(reg)) = self.registrations.get(idx) {
            reg.write_ready.set(false);
        }
    }

    fn register_read_waker(&mut self, fd: RawFd, waker: &Waker) {
        let idx = fd as usize;
        if let Some(Some(reg)) = self.registrations.get_mut(idx) {
            // Only clone waker if it's different (avoid unnecessary Rc operations)
            match &reg.read_waker {
                Some(existing) if existing.will_wake(waker) => { /* same waker, skip */ }
                _ => reg.read_waker = Some(waker.clone()),
            }
        }
    }

    fn register_write_waker(&mut self, fd: RawFd, waker: &Waker) {
        let idx = fd as usize;
        if let Some(Some(reg)) = self.registrations.get_mut(idx) {
            // Only clone waker if it's different (avoid unnecessary Rc operations)
            match &reg.write_waker {
                Some(existing) if existing.will_wake(waker) => { /* same waker, skip */ }
                _ => reg.write_waker = Some(waker.clone()),
            }
        }
    }

    /// Poll for events without blocking (timeout = 0)
    /// Returns the number of events processed
    fn poll(&mut self) -> io::Result<usize> {
        let num_events = unsafe {
            libc::epoll_wait(
                self.epoll_fd,
                self.events_buf.as_mut_ptr(),
                self.events_buf.len() as i32,
                0, // Non-blocking: timeout = 0
            )
        };

        if num_events < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                return Ok(0);
            }
            return Err(err);
        }

        for i in 0..num_events as usize {
            let event = &self.events_buf[i];
            let fd = event.u64 as RawFd;
            let events = event.events as i32;
            let idx = fd as usize;

            if let Some(Some(reg)) = self.registrations.get(idx) {
                if events & libc::EPOLLIN != 0 {
                    reg.read_ready.set(true);
                    if let Some(waker) = &reg.read_waker {
                        waker.wake_by_ref();
                    }
                }
                if events & libc::EPOLLOUT != 0 {
                    reg.write_ready.set(true);
                    if let Some(waker) = &reg.write_waker {
                        waker.wake_by_ref();
                    }
                }
                if events & (libc::EPOLLERR | libc::EPOLLHUP) != 0 {
                    // On error or hangup, mark both as ready so the task can handle it
                    reg.read_ready.set(true);
                    reg.write_ready.set(true);
                    if let Some(waker) = &reg.read_waker {
                        waker.wake_by_ref();
                    }
                    if let Some(waker) = &reg.write_waker {
                        waker.wake_by_ref();
                    }
                }
            }
        }

        Ok(num_events as usize)
    }
}

impl Drop for ReactorInner {
    fn drop(&mut self) {
        unsafe {
            libc::close(self.epoll_fd);
        }
    }
}

/// The main reactor handle
#[derive(Clone)]
pub struct Reactor {
    inner: Rc<RefCell<ReactorInner>>,
}

impl Reactor {
    /// Create a new reactor
    pub fn new() -> io::Result<Self> {
        Ok(Self {
            inner: Rc::new(RefCell::new(ReactorInner::new()?)),
        })
    }

    /// Register a file descriptor with the reactor
    pub fn register(&self, fd: RawFd, interest: Interest) -> io::Result<RegistrationHandle> {
        self.inner.borrow_mut().register(fd, interest)?;
        Ok(RegistrationHandle {
            fd,
            reactor: Rc::clone(&self.inner),
        })
    }

    /// Poll for I/O events (non-blocking)
    /// Call this in the executor's main loop
    pub fn poll(&self) -> io::Result<usize> {
        self.inner.borrow_mut().poll()
    }
}
