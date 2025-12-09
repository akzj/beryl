//! Beryl - Zero-syscall TCP I/O engine for Tokio
//!
//! Beryl is not a replacement for Tokio, but an "external engine" that:
//! - Takes over TCP receive/send hot paths (read/write/epoll)
//! - Reduces syscalls to 0 through per-core io_uring + busy-loop
//! - Seamlessly returns data to Tokio tasks when ready, no code changes needed

#![warn(missing_docs)]
#![warn(warnings)]

mod engine;
mod error;
mod listener;
mod ring;
mod ring_manager;
mod ring_v2_async;
mod stream;

pub use error::{BerylError, Result};
pub use listener::BerylListener;
pub use ring_v2_async::{AsyncRingV2, RingConfig as AsyncRingConfig};
pub use stream::BerylStream;

/// Check if io_uring is available on this system
pub fn is_io_uring_available() -> bool {
    ring::is_io_uring_available()
}

