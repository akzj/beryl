use std::io;

use thiserror::Error;

/// Beryl-specific error types
#[derive(Error, Debug)]
pub enum BerylError {
    /// IO error from the underlying system
    #[error("IO error: {0}")]
    Io(#[from] io::Error),

    /// io_uring setup failed
    #[error("io_uring setup failed: {0}")]
    RingSetup(String),

    /// io_uring operation failed
    #[error("io_uring operation failed: {0}")]
    RingOperation(String),

    /// Channel communication error
    #[error("Channel error: {0}")]
    Channel(String),

    /// Not supported on this system
    #[error("Not supported: {0}")]
    NotSupported(String),
}

/// Result type alias for Beryl operations
pub type Result<T> = std::result::Result<T, BerylError>;

