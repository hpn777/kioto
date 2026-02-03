//! `TcpStream` owned split support.
//!
//! A `TcpStream` can be split into an [`OwnedReadHalf`] and a [`OwnedWriteHalf`]
//! with the `TcpStream::into_split` method.  [`OwnedReadHalf`] implements
//! `AsyncRead` while `OwnedWriteHalf` implements `AsyncWrite` (with `tokio-compat` feature).
//!
//! Compared to the generic split of [`AsyncRead`] + [`AsyncWrite`], this specialized
//! split has no associated overhead and enforces all invariants at the type
//! level.

use super::TcpStream;

#[cfg(feature = "tokio-compat")]
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use std::{
    cell::RefCell,
    net::{Shutdown, SocketAddr},
    pin::Pin,
    rc::Rc,
};
use std::{
    io,
    task::{Context, Poll},
};

/// Owned read half of a [`TcpStream`]
///
/// Reading from an [`OwnedReadHalf`] is usually done using the convenience methods found
/// on the `AsyncReadExt` trait (with `tokio-compat` feature).
#[derive(Debug)]
pub struct OwnedReadHalf {
    inner: Rc<RefCell<TcpStream>>,
}

/// Owned write half of a [`TcpStream`]
///
/// Note that in the [`AsyncWrite`] implementation of this type, `poll_shutdown` will
/// shut down the TCP stream in the write direction.
///
/// Dropping the write half will close the TCP stream in both directions.
///
/// Writing to an [`OwnedWriteHalf`] is usually done using the convenience methods found
/// on the `AsyncWriteExt` trait (with `tokio-compat` feature).
#[derive(Debug)]
pub struct OwnedWriteHalf {
    inner: Rc<RefCell<TcpStream>>,
    shutdown_on_drop: bool,
}

/// Splits [TcpStream] into ([OwnedReadHalf], [OwnedWriteHalf])
pub fn split_owned(stream: TcpStream) -> (OwnedReadHalf, OwnedWriteHalf) {
    let rc = Rc::new(RefCell::new(stream));
    let read = OwnedReadHalf {
        inner: Rc::clone(&rc),
    };
    let write = OwnedWriteHalf {
        inner: rc,
        shutdown_on_drop: true,
    };
    (read, write)
}

impl OwnedReadHalf {}

#[cfg(feature = "tokio-compat")]
impl AsyncRead for OwnedReadHalf {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.inner.borrow_mut().poll_read_priv(cx, buf)
    }
}

impl OwnedWriteHalf {
    /// Destroy the write half, but don't close the stream until the read half
    /// is dropped. If the read half has already been dropped, this closes the
    /// stream.
    pub fn forget(mut self) {
        self.shutdown_on_drop = false;
        drop(self);
    }

    /// Returns the local address.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.borrow().local_addr()
    }
}

impl Drop for OwnedWriteHalf {
    fn drop(&mut self) {
        if self.shutdown_on_drop {
            self.inner.borrow().shutdown(Shutdown::Both).ok();
        }
    }
}

#[cfg(feature = "tokio-compat")]
impl AsyncWrite for OwnedWriteHalf {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.inner.borrow_mut().poll_write_priv(cx, buf)
    }

    #[inline]
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        // tcp flush is a no-op
        Poll::Ready(Ok(()))
    }

    // `poll_shutdown` on a write half shutdowns the stream in the "write" direction.
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.inner.borrow().shutdown(Shutdown::Write).into()
    }
}
