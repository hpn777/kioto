use super::stream::TcpStream;
use crate::{context, Interest, RegistrationHandle, Stream};
use std::{
    future::poll_fn,
    io,
    net::SocketAddr,
    os::unix::io::AsRawFd,
    task::{Context, Poll},
};



/// A TCP socket server, listening for connections.
///
/// You can accept a new connection by using the [`accept`](`TcpListener::accept`) method.
/// TcpListener also implements the [`Stream`] trait for iteration.
///
/// # Examples
///
/// ```ignore
/// use kioto::net::TcpListener;
/// use std::io;
///
/// async fn main() -> io::Result<()> {
///     let mut listener = TcpListener::bind(&"127.0.0.1:8080".parse().unwrap(), true)?;
///
///     loop {
///         let (socket, addr) = listener.accept().await?;
///         println!("new client: {:?}", addr);
///     }
/// }
/// ```
pub struct TcpListener {
    std: std::net::TcpListener,
    nodelay: bool,
    /// Registration with the reactor (if available)
    registration: Option<RegistrationHandle>,
}

impl TcpListener {
    /// Creates a new TcpListener which will be bound to the specified address.
    ///
    /// The returned listener is ready for accepting connections.
    ///
    /// Binding with a port number of 0 will request that the OS assigns a port
    /// to this listener.
    pub fn bind(addr: &SocketAddr, nodelay: bool) -> io::Result<TcpListener> {
        let std = std::net::TcpListener::bind(addr)?;
        std.set_nonblocking(true)?;
        TcpListener::from_std(std, nodelay)
    }

    /// Accepts a new incoming connection from this listener.
    ///
    /// This function will yield once a new TCP connection is established. When
    /// established, the corresponding [`TcpStream`] and the remote peer's
    /// address will be returned.
    pub async fn accept(&mut self) -> io::Result<(TcpStream, SocketAddr)> {
        poll_fn(|cx| self.poll_accept(cx)).await
    }

    /// Attempts to poll `SocketAddr` and `TcpStream` bound to this address.
    ///
    /// In case if I/O resource isn't ready yet, `Poll::Pending` is returned and
    /// current task will be notified by a waker.
    pub fn poll_accept(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<(TcpStream, SocketAddr)>> {
        let (std, addr) = match self.poll_accept_std(cx) {
            Poll::Ready(Ok(pair)) => pair,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Pending => return Poll::Pending,
        };
        std.set_nodelay(self.nodelay)?;
        let stream = TcpStream::from_std(std)?;
        Poll::Ready(Ok((stream, addr)))
    }

    fn poll_accept_std(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<(std::net::TcpStream, SocketAddr)>> {
        // If we have a reactor registration, check readiness first
        if let Some(ref reg) = self.registration {
            if !reg.is_read_ready() {
                // Not ready yet - register waker and return pending without syscall
                reg.register_read_waker(cx.waker());
                return Poll::Pending;
            }
        }

        match self.std.accept() {
            Ok(pair) => Poll::Ready(Ok(pair)),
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
        }
    }

    /// Creates a new TCP listener from the standard library's TCP listener.
    pub fn from_std(std: std::net::TcpListener, nodelay: bool) -> io::Result<TcpListener> {
        // Try to register with the reactor for epoll-based readiness tracking
        let registration =
            context::with_reactor(|reactor| reactor.register(std.as_raw_fd(), Interest::Read).ok())
                .flatten();

        Ok(TcpListener {
            std,
            nodelay,
            registration,
        })
    }

    /// Returns the local address that this listener is bound to.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.std.local_addr()
    }
}

impl Stream for TcpListener {
    type Item = io::Result<TcpStream>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let (socket, _) = match self.poll_accept(cx) {
            Poll::Ready(Ok(pair)) => pair,
            Poll::Ready(Err(e)) => return Poll::Ready(Some(Err(e))),
            Poll::Pending => return Poll::Pending,
        };
        Poll::Ready(Some(Ok(socket)))
    }
}

#[cfg(feature = "tokio-compat")]
impl tokio_stream::Stream for TcpListener {
    type Item = io::Result<TcpStream>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let (socket, _) = match self.poll_accept(cx) {
            Poll::Ready(Ok(pair)) => pair,
            Poll::Ready(Err(e)) => return Poll::Ready(Some(Err(e))),
            Poll::Pending => return Poll::Pending,
        };
        Poll::Ready(Some(Ok(socket)))
    }
}

impl AsRawFd for TcpListener {
    fn as_raw_fd(&self) -> std::os::unix::io::RawFd {
        self.std.as_raw_fd()
    }
}
