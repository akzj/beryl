//! BerylListener - Zero-syscall TCP listener

use std::net::SocketAddr;
use std::os::unix::io::{AsRawFd, RawFd};
use std::sync::Arc;

use tokio::net::TcpListener;

use crate::error::{BerylError, Result};
use crate::ring::Ring;

/// Beryl TCP listener that uses io_uring for accept operations
pub struct BerylListener {
    listener: TcpListener,
    ring: Arc<parking_lot::Mutex<Ring>>,
    // Fallback to standard Tokio if io_uring is not available
    use_fallback: bool,
}

impl BerylListener {
    /// Bind to the given address
    pub async fn bind(addr: impl tokio::net::ToSocketAddrs) -> Result<Self> {
        let listener = TcpListener::bind(addr)
            .await
            .map_err(|e| BerylError::Io(e))?;

        // Check if io_uring is available
        let use_fallback = !crate::is_io_uring_available();

        let ring = if use_fallback {
            // Create a dummy ring for fallback mode
            Arc::new(parking_lot::Mutex::new(
                Ring::new(256, false).unwrap_or_else(|_| {
                    // If ring creation fails, we'll use fallback
                    panic!("Failed to create ring even in fallback mode")
                }),
            ))
        } else {
            // Create io_uring ring with SQPOLL if available
            let sqpoll = true; // Enable SQPOLL by default
            Arc::new(parking_lot::Mutex::new(
                Ring::new(1024, sqpoll).map_err(|e| BerylError::RingSetup(format!("{}", e)))?,
            ))
        };

        Ok(Self {
            listener,
            ring,
            use_fallback,
        })
    }

    /// Accept a new connection
    pub async fn accept(&self) -> Result<(crate::stream::BerylStream, SocketAddr)> {
        if self.use_fallback {
            // Fallback to standard Tokio accept
            let (stream, addr) = self
                .listener
                .accept()
                .await
                .map_err(|e| BerylError::Io(e))?;
            Ok((crate::stream::BerylStream::from_tcp_stream(stream), addr))
        } else {
            // Use io_uring for accept
            self.accept_with_uring().await
        }
    }

    async fn accept_with_uring(&self) -> Result<(crate::stream::BerylStream, SocketAddr)> {
        // For now, fallback to standard accept
        // TODO: Implement actual io_uring accept
        let (stream, addr) = self
            .listener
            .accept()
            .await
            .map_err(|e| BerylError::Io(e))?;
        Ok((crate::stream::BerylStream::from_tcp_stream(stream), addr))
    }

    /// Get the local address this listener is bound to
    pub fn local_addr(&self) -> Result<SocketAddr> {
        self.listener.local_addr().map_err(|e| BerylError::Io(e))
    }
}

impl AsRawFd for BerylListener {
    fn as_raw_fd(&self) -> RawFd {
        self.listener.as_raw_fd()
    }
}
