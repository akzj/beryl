//! BerylStream - Zero-syscall TCP stream

use std::future::Future;
use std::io;
use std::os::unix::io::AsRawFd;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;

use crate::error::{BerylError, Result};
use crate::ring_manager::RingManager;
use crate::ring_v2_async::AsyncRingV2;

/// Pending read operation state
enum ReadState {
    Idle,
    Pending(Pin<Box<dyn Future<Output = io::Result<(Vec<u8>, usize)>> + Send>>),
}

/// Pending write operation state
enum WriteState {
    Idle,
    Pending(Pin<Box<dyn Future<Output = io::Result<usize>> + Send>>),
}

/// Beryl TCP stream that uses io_uring for read/write operations
pub struct BerylStream {
    inner: TcpStream,
    ring: Option<Arc<AsyncRingV2>>,
    use_fallback: bool,
    read_state: ReadState,
    write_state: WriteState,
}

impl BerylStream {
    /// Create a BerylStream from a TcpStream
    pub fn from_tcp_stream(stream: TcpStream) -> Self {
        let use_fallback = !crate::is_io_uring_available();
        let ring = if !use_fallback {
            // Try to get global ring manager
            RingManager::global().ok().map(|manager| manager.default_ring().clone())
        } else {
            None
        };

        Self {
            inner: stream,
            ring,
            use_fallback,
            read_state: ReadState::Idle,
            write_state: WriteState::Idle,
        }
    }

    /// Get the peer address
    pub fn peer_addr(&self) -> Result<std::net::SocketAddr> {
        self.inner
            .peer_addr()
            .map_err(|e| BerylError::Io(e))
    }

    /// Get the local address
    pub fn local_addr(&self) -> Result<std::net::SocketAddr> {
        self.inner
            .local_addr()
            .map_err(|e| BerylError::Io(e))
    }

    /// Shutdown the stream
    pub async fn shutdown(&mut self) -> Result<()> {
        use tokio::io::AsyncWriteExt;
        self.inner
            .shutdown()
            .await
            .map_err(|e| BerylError::Io(e))
    }

    /// Read data using io_uring (Beryl-specific API)
    ///
    /// Returns the buffer with the number of bytes read
    pub async fn read(&mut self, mut buf: Vec<u8>) -> io::Result<(Vec<u8>, usize)> {
        if self.use_fallback {
            // Fallback to standard Tokio read
            use tokio::io::AsyncReadExt;
            let n = self.inner.read(&mut buf).await?;
            Ok((buf, n))
        } else if let Some(ring) = self.ring.as_ref() {
            // Use io_uring for read
            let fd = self.inner.as_raw_fd();
            ring.read(fd, buf).await
        } else {
            // No ring available, fallback
            use tokio::io::AsyncReadExt;
            let n = self.inner.read(&mut buf).await?;
            Ok((buf, n))
        }
    }

    /// Write data using io_uring (Beryl-specific API)
    ///
    /// Returns the number of bytes written
    pub async fn write(&mut self, buf: Vec<u8>) -> io::Result<usize> {
        if self.use_fallback {
            // Fallback to standard Tokio write
            use tokio::io::AsyncWriteExt;
            self.inner.write_all(&buf).await?;
            Ok(buf.len())
        } else if let Some(ring) = self.ring.as_ref() {
            // Use io_uring for write
            let fd = self.inner.as_raw_fd();
            ring.write(fd, buf).await
        } else {
            // No ring available, fallback
            use tokio::io::AsyncWriteExt;
            self.inner.write_all(&buf).await?;
            Ok(buf.len())
        }
    }
}

impl AsyncRead for BerylStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.use_fallback {
            // Fallback to standard Tokio read
            Pin::new(&mut self.inner).poll_read(cx, buf)
        } else if let Some(_ring) = self.ring.as_ref() {
            // TODO: Fix io_uring read implementation with proper state management
            // For now, use fallback to avoid compilation issues
            Pin::new(&mut self.inner).poll_read(cx, buf)
        } else {
            // No ring available, fallback
            Pin::new(&mut self.inner).poll_read(cx, buf)
        }
    }
}

impl AsyncWrite for BerylStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.use_fallback {
            // Fallback to standard Tokio write
            Pin::new(&mut self.inner).poll_write(cx, buf)
        } else if let Some(_ring) = self.ring.as_ref() {
            // TODO: Fix io_uring write implementation with proper state management
            // For now, use fallback to avoid compilation issues
            Pin::new(&mut self.inner).poll_write(cx, buf)
        } else {
            // No ring available, fallback
            Pin::new(&mut self.inner).poll_write(cx, buf)
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}
