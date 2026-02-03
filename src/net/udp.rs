use std::{
    io, net,
    task::{Context, Poll},
};

#[cfg(feature = "tokio-compat")]
use tokio::io::{AsyncRead, ReadBuf};

/// Wrapper around std linux socket for UDP.
///
/// Currently only supports reading. This is a minimal implementation
/// for use cases where only receiving UDP datagrams is needed.
pub struct UdpSocket(std::net::UdpSocket);

impl UdpSocket {
    /// Creates a UdpSocket from a standard library UdpSocket.
    pub fn from_std(socket: net::UdpSocket) -> Result<Self, io::Error> {
        socket.set_nonblocking(true)?;
        Ok(Self(socket))
    }
}

#[cfg(feature = "tokio-compat")]
impl AsyncRead for UdpSocket {
    #[inline(always)]
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let b =
            unsafe { &mut *(buf.unfilled_mut() as *mut [std::mem::MaybeUninit<u8>] as *mut [u8]) };
        match self.0.recv(b) {
            Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
            Err(e) => Poll::Ready(Err(e)),
            Ok(n) => {
                unsafe {
                    buf.assume_init(n);
                }
                buf.advance(n);
                Poll::Ready(Ok(()))
            }
        }
    }
}
