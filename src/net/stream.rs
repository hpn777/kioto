use super::split_owned::{split_owned, OwnedReadHalf, OwnedWriteHalf};
use crate::{context, Interest, RegistrationHandle};
use std::{
    fmt,
    io::{self, Read, Write},
    net::{self, Shutdown, SocketAddr},
    os::unix::io::AsRawFd,
    pin::Pin,
    task::{Context, Poll},
};

#[cfg(feature = "tokio-compat")]
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// A TCP stream between a local and a remote socket.
///
/// A TCP stream can either be created by connecting to an endpoint, via the
/// [TcpStream::connect] method.
///
/// Reading and writing to a [TcpStream] is done using the `AsyncRead` and
/// `AsyncWrite` traits (with the `tokio-compat` feature) or by using
/// `poll_read_priv` and `poll_write_priv` methods directly.
///
/// # Examples
///
/// ```ignore
/// use kioto::net::TcpStream;
/// use std::error::Error;
///
/// async fn main() -> Result<(), Box<dyn Error>> {
///     // Connect to a peer
///     let mut stream = TcpStream::connect(&"127.0.0.1:8080".parse()?, true)?;
///
///     // Use with tokio::io::AsyncWriteExt (requires tokio-compat feature)
///     // stream.write_all(b"hello world!").await?;
///
///     Ok(())
/// }
/// ```
pub struct TcpStream {
    std: net::TcpStream,
    /// Registration with the reactor (if available)
    /// When Some, we use epoll-based readiness tracking
    /// When None, we fall back to busy-poll mode
    registration: Option<RegistrationHandle>,
}

impl TcpStream {
    /// Opens a TCP connection to a remote host.
    ///
    /// Note: This performs a blocking connect. For non-blocking connect,
    /// use `from_std` with a pre-connected socket.
    pub fn connect(addr: &SocketAddr, nodelay: bool) -> io::Result<TcpStream> {
        let std = std::net::TcpStream::connect(addr)?;
        std.set_nodelay(nodelay)?;
        TcpStream::from_std(std)
    }

    /// Creates a TcpStream from a standard library TcpStream.
    ///
    /// The socket will be set to non-blocking mode and registered
    /// with the reactor for epoll-based readiness tracking.
    pub fn from_std(std: net::TcpStream) -> io::Result<TcpStream> {
        std.set_nonblocking(true)?;

        // Try to register with the reactor for epoll-based readiness tracking
        let registration = context::with_reactor(|reactor| {
            reactor.register(std.as_raw_fd(), Interest::ReadWrite).ok()
        })
        .flatten();

        Ok(Self { std, registration })
    }

    /// Returns the local address that this stream is bound to.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.std.local_addr()
    }

    /// Returns the remote address that this stream is connected to.
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.std.peer_addr()
    }

    /// Shuts down the read, write, or both halves of this connection.
    pub fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        self.std.shutdown(how)
    }

    /// Splits a `TcpStream` into a read half and a write half, which can be used
    /// to read and write the stream concurrently.
    ///
    /// **Note:** Dropping the write half will close the TCP stream in both directions.
    pub fn into_split(self) -> (OwnedReadHalf, OwnedWriteHalf) {
        split_owned(self)
    }

    /// Poll for read readiness and read data into the buffer.
    ///
    /// This is the core read implementation used by both the direct API
    /// and the AsyncRead trait implementation.
    #[cfg(feature = "tokio-compat")]
    pub(crate) fn poll_read_priv(
        &mut self,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        // If we have a reactor registration, check readiness first
        if let Some(ref reg) = self.registration {
            if !reg.is_read_ready() {
                // Not ready yet - register waker and return pending without syscall
                reg.register_read_waker(cx.waker());
                return Poll::Pending;
            }
        }

        let b =
            unsafe { &mut *(buf.unfilled_mut() as *mut [std::mem::MaybeUninit<u8>] as *mut [u8]) };

        match self.std.read(b) {
            Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                // Clear readiness and register for next notification
                if let Some(ref reg) = self.registration {
                    reg.clear_read_ready();
                    reg.register_read_waker(cx.waker());
                } else {
                    // Fall back to busy-poll mode
                    cx.waker().wake_by_ref();
                }
                Poll::Pending
            }
            Err(e) => Poll::Ready(Err(e)),
            Ok(n) => {
                unsafe {
                    buf.assume_init(n);
                };
                buf.advance(n);
                Poll::Ready(Ok(()))
            }
        }
    }

    /// Poll for read readiness and read data into the buffer (no tokio dependency).
    #[cfg(not(feature = "tokio-compat"))]
    pub(crate) fn poll_read_priv(
        &mut self,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        // If we have a reactor registration, check readiness first
        if let Some(ref reg) = self.registration {
            if !reg.is_read_ready() {
                // Not ready yet - register waker and return pending without syscall
                reg.register_read_waker(cx.waker());
                return Poll::Pending;
            }
        }

        match self.std.read(buf) {
            Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                // Clear readiness and register for next notification
                if let Some(ref reg) = self.registration {
                    reg.clear_read_ready();
                    reg.register_read_waker(cx.waker());
                } else {
                    // Fall back to busy-poll mode
                    cx.waker().wake_by_ref();
                }
                Poll::Pending
            }
            Err(e) => Poll::Ready(Err(e)),
            Ok(n) => Poll::Ready(Ok(n)),
        }
    }

    /// Poll for write readiness and write data from the buffer.
    pub(super) fn poll_write_priv(
        &mut self,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        // If we have a reactor registration, check readiness first
        if let Some(ref reg) = self.registration {
            if !reg.is_write_ready() {
                // Not ready yet - register waker and return pending without syscall
                reg.register_write_waker(cx.waker());
                return Poll::Pending;
            }
        }

        match self.std.write(buf) {
            Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                // Clear readiness and register for next notification
                if let Some(ref reg) = self.registration {
                    reg.clear_write_ready();
                    reg.register_write_waker(cx.waker());
                } else {
                    // Fall back to busy-poll mode
                    cx.waker().wake_by_ref();
                }
                Poll::Pending
            }
            x => Poll::Ready(x),
        }
    }
}

// ===== tokio::io::AsyncRead / AsyncWrite implementations =====

#[cfg(feature = "tokio-compat")]
impl AsyncRead for TcpStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.poll_read_priv(cx, buf)
    }
}

#[cfg(feature = "tokio-compat")]
impl AsyncWrite for TcpStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.poll_write_priv(cx, buf)
    }

    #[inline]
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        // tcp flush is a no-op
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.std.shutdown(std::net::Shutdown::Write)?;
        Poll::Ready(Ok(()))
    }
}

impl fmt::Debug for TcpStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.std.fmt(f)
    }
}

impl AsRawFd for TcpStream {
    fn as_raw_fd(&self) -> std::os::unix::io::RawFd {
        self.std.as_raw_fd()
    }
}
