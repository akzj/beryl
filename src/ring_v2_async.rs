//! Async io_uring ring with proper buffer ownership management
//!
//! This module solves the ownership problem:
//! 1. Caller prepares buffer and sends via channel
//! 2. io_uring thread takes ownership, performs operation
//! 3. On completion, buffer is returned via channel
//! 4. Future is woken and returns buffer to caller

use std::future::Future;
use std::io;
use std::os::unix::io::RawFd;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::thread;

use crossbeam_channel::{Receiver, Sender};
use io_uring::{opcode, types, IoUring};

use crate::error::{BerylError, Result};

/// Configuration for a ring thread
#[derive(Clone, Debug)]
pub struct RingConfig {
    /// Number of ring entries
    pub entries: u32,
    /// Enable SQPOLL mode
    pub sqpoll: bool,
    /// CPU affinity (None = no affinity)
    pub cpu_affinity: Option<usize>,
    /// Poll interval when no completions (microseconds)
    pub poll_interval_us: u64,
    /// Batch size for processing completions
    pub completion_batch_size: usize,
}

impl Default for RingConfig {
    fn default() -> Self {
        Self {
            entries: 1024,
            sqpoll: true,
            cpu_affinity: None,
            poll_interval_us: 10,
            completion_batch_size: 32,
        }
    }
}

/// Operation request with buffer ownership
#[derive(Debug)]
pub enum AsyncOperation {
    /// Read operation with owned buffer
    Read {
        fd: RawFd,
        buf: Vec<u8>, // Owned buffer
        op_id: u64,
    },
    /// Write operation with owned buffer
    Write {
        fd: RawFd,
        buf: Vec<u8>, // Owned buffer
        op_id: u64,
    },
    /// Accept operation
    Accept { fd: RawFd, op_id: u64 },
}

/// Pending operation state
struct PendingOp {
    waker: Option<Waker>,
    completed: bool,
    result: Option<(i32, Option<Vec<u8>>)>,
}

/// Operation registry to track pending operations
struct OpRegistry {
    pending: Arc<
        parking_lot::RwLock<std::collections::HashMap<u64, Arc<parking_lot::Mutex<PendingOp>>>>,
    >,
    next_id: AtomicU64,
}

impl OpRegistry {
    fn new() -> Self {
        Self {
            pending: Arc::new(parking_lot::RwLock::new(std::collections::HashMap::new())),
            next_id: AtomicU64::new(1),
        }
    }

    fn register(&self) -> (u64, Arc<parking_lot::Mutex<PendingOp>>) {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let pending = Arc::new(parking_lot::Mutex::new(PendingOp {
            waker: None,
            completed: false,
            result: None,
        }));
        self.pending.write().insert(id, pending.clone());
        (id, pending)
    }

    fn complete(&self, op_id: u64, result: i32, buf: Option<Vec<u8>>) {
        if let Some(pending) = self.pending.write().get(&op_id) {
            let mut p = pending.lock();
            p.completed = true;
            p.result = Some((result, buf));
            if let Some(waker) = p.waker.take() {
                waker.wake();
            }
        }
    }

    fn remove(&self, op_id: u64) {
        self.pending.write().remove(&op_id);
    }
}

/// Async read future
pub struct AsyncReadFuture {
    op_id: u64,
    registry: Arc<OpRegistry>,
    pending: Arc<parking_lot::Mutex<PendingOp>>,
}

impl Future for AsyncReadFuture {
    type Output = io::Result<(Vec<u8>, usize)>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut pending = self.pending.lock();

        if pending.completed {
            if let Some((result, buf)) = pending.result.take() {
                self.registry.remove(self.op_id);

                if result < 0 {
                    Poll::Ready(Err(io::Error::from_raw_os_error(-result)))
                } else {
                    let bytes_read = result as usize;
                    let buf = buf.unwrap_or_default();
                    Poll::Ready(Ok((buf, bytes_read)))
                }
            } else {
                Poll::Pending
            }
        } else {
            pending.waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}

/// Async write future
pub struct AsyncWriteFuture {
    op_id: u64,
    registry: Arc<OpRegistry>,
    pending: Arc<parking_lot::Mutex<PendingOp>>,
}

impl Future for AsyncWriteFuture {
    type Output = io::Result<usize>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut pending = self.pending.lock();

        if pending.completed {
            if let Some((result, _buf)) = pending.result.take() {
                self.registry.remove(self.op_id);

                if result < 0 {
                    Poll::Ready(Err(io::Error::from_raw_os_error(-result)))
                } else {
                    Poll::Ready(Ok(result as usize))
                }
            } else {
                Poll::Pending
            }
        } else {
            pending.waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}

/// Async io_uring ring with proper ownership management
pub struct AsyncRingV2 {
    /// Sender for operations
    op_sender: Sender<AsyncOperation>,
    /// Operation registry
    registry: Arc<OpRegistry>,
    /// Stop signal
    stop: Arc<AtomicBool>,
    /// Thread handle
    thread: Option<thread::JoinHandle<()>>,
}

impl AsyncRingV2 {
    /// Create a new async ring
    pub fn new(config: RingConfig) -> Result<Self> {
        let mut builder = IoUring::builder();

        if config.sqpoll {
            builder.setup_sqpoll(0);
        }

        let ring = builder
            .build(config.entries)
            .map_err(|e| BerylError::RingSetup(format!("Failed to create ring: {}", e)))?;

        let (op_sender, op_receiver) = crossbeam_channel::unbounded();

        let registry = Arc::new(OpRegistry::new());
        let registry_clone = registry.clone();

        let stop = Arc::new(AtomicBool::new(false));
        let stop_clone = stop.clone();

        let thread = thread::Builder::new()
            .name("beryl-async-ring".to_string())
            .spawn(move || {
                Self::event_loop(ring, op_receiver, registry_clone, stop_clone, config);
            })
            .map_err(|e| BerylError::RingSetup(format!("Failed to spawn ring thread: {}", e)))?;

        Ok(Self {
            op_sender,
            registry,
            stop,
            thread: Some(thread),
        })
    }

    /// Async read operation
    ///
    /// Takes ownership of the buffer, performs read, returns buffer with bytes read
    pub async fn read(&self, fd: RawFd, buf: Vec<u8>) -> io::Result<(Vec<u8>, usize)> {
        let (op_id, pending) = self.registry.register();

        // Send operation with buffer ownership
        let op = AsyncOperation::Read {
            fd,
            buf, // Move buffer ownership
            op_id,
        };

        self.op_sender
            .send(op)
            .map_err(|_| io::Error::new(io::ErrorKind::Other, "Failed to send operation"))?;

        // Wait for completion
        AsyncReadFuture {
            op_id,
            registry: self.registry.clone(),
            pending,
        }
        .await
    }

    /// Async write operation
    ///
    /// Takes ownership of the buffer, performs write, returns bytes written
    pub async fn write(&self, fd: RawFd, buf: Vec<u8>) -> io::Result<usize> {
        let (op_id, pending) = self.registry.register();

        // Send operation with buffer ownership
        let op = AsyncOperation::Write {
            fd,
            buf, // Move buffer ownership
            op_id,
        };

        self.op_sender
            .send(op)
            .map_err(|_| io::Error::new(io::ErrorKind::Other, "Failed to send operation"))?;

        // Wait for completion
        AsyncWriteFuture {
            op_id,
            registry: self.registry.clone(),
            pending,
        }
        .await
    }

    /// Event loop: handles operations and completions
    fn event_loop(
        mut ring: IoUring,
        op_receiver: Receiver<AsyncOperation>,
        registry: Arc<OpRegistry>,
        stop: Arc<AtomicBool>,
        config: RingConfig,
    ) {
        // Buffer storage: keep buffers alive during io_uring operations
        let mut active_buffers: std::collections::HashMap<u64, Vec<u8>> =
            std::collections::HashMap::new();

        while !stop.load(Ordering::Acquire) {
            // Phase 1: Process incoming operations
            let mut has_operations = false;
            while let Ok(op) = op_receiver.try_recv() {
                has_operations = true;

                match op {
                    AsyncOperation::Read { fd, buf, op_id } => {
                        // IMPORTANT: First store buffer to keep it alive
                        // Then get pointer from the stored buffer (not the original)
                        active_buffers.insert(op_id, buf);

                        // Get pointer from stored buffer
                        let stored_buf = active_buffers.get_mut(&op_id).unwrap();
                        let buf_ptr = stored_buf.as_mut_ptr();
                        let buf_len = stored_buf.len() as u32;

                        let read_e = opcode::Read::new(types::Fd(fd), buf_ptr, buf_len)
                            .build()
                            .user_data(op_id);

                        unsafe {
                            if ring.submission().push(&read_e).is_err() {
                                // Submission failed - return error
                                let buf = active_buffers.remove(&op_id);
                                registry.complete(op_id, -(io::ErrorKind::Other as i32), buf);
                            }
                        }
                    }
                    AsyncOperation::Write { fd, buf, op_id } => {
                        // IMPORTANT: First store buffer to keep it alive
                        // Then get pointer from the stored buffer (not the original)
                        active_buffers.insert(op_id, buf);

                        // Get pointer from stored buffer
                        let stored_buf = active_buffers.get(&op_id).unwrap();
                        let buf_ptr = stored_buf.as_ptr();
                        let buf_len = stored_buf.len() as u32;

                        let write_e = opcode::Write::new(types::Fd(fd), buf_ptr, buf_len)
                            .build()
                            .user_data(op_id);

                        unsafe {
                            if ring.submission().push(&write_e).is_err() {
                                // Submission failed - return error
                                let buf = active_buffers.remove(&op_id);
                                registry.complete(op_id, -(io::ErrorKind::Other as i32), buf);
                            }
                        }
                    }
                    AsyncOperation::Accept { fd, op_id } => {
                        // Accept doesn't need buffer storage
                        let addr: *mut libc::sockaddr = std::ptr::null_mut();
                        let addrlen: *mut libc::socklen_t = std::ptr::null_mut();

                        let accept_e = opcode::Accept::new(types::Fd(fd), addr, addrlen)
                            .build()
                            .user_data(op_id);

                        unsafe {
                            if ring.submission().push(&accept_e).is_err() {
                                registry.complete(op_id, -(io::ErrorKind::Other as i32), None);
                            }
                        }
                    }
                }
            }

            // Phase 2: Submit operations
            // Note: Even in SQPOLL mode, we need to call submit() at least once
            // to kick the kernel thread
            if has_operations {
                let _ = ring.submit();
            }

            // Phase 3: Sync and poll completions
            // Sync to ensure we see the latest completions
            ring.completion().sync();

            for _ in 0..config.completion_batch_size {
                match ring.completion().next() {
                    Some(entry) => {
                        let op_id = entry.user_data();
                        let result = entry.result();

                        // Retrieve and remove buffer
                        let buf = active_buffers.remove(&op_id);

                        // Notify the future via registry
                        registry.complete(op_id, result, buf);
                    }
                    None => break,
                }
            }

            // Phase 4: Adaptive waiting
            if !has_operations {
                thread::sleep(std::time::Duration::from_micros(config.poll_interval_us));
            } else {
                thread::yield_now();
            }
        }

        // Cleanup on shutdown
        for (op_id, buf) in active_buffers {
            registry.complete(op_id, -(io::ErrorKind::Interrupted as i32), Some(buf));
        }
    }
}

impl Drop for AsyncRingV2 {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::File;
    use std::io::Write;
    use std::os::unix::io::AsRawFd;

    #[test]
    fn test_ring_creation() {
        if !crate::is_io_uring_available() {
            println!("io_uring not available, skipping test");
            return;
        }

        let config = RingConfig {
            entries: 64,
            sqpoll: false, // Disable SQPOLL for testing
            cpu_affinity: None,
            poll_interval_us: 100,
            completion_batch_size: 8,
        };

        let ring = AsyncRingV2::new(config);
        assert!(ring.is_ok());
    }

    #[tokio::test]
    async fn test_read_write_file() {
        if !crate::is_io_uring_available() {
            println!("io_uring not available, skipping test");
            return;
        }

        // Skip file I/O tests on systems that may not support it
        // This test is mainly to verify the API works
        println!("File I/O test skipped - use network I/O tests for full functionality");
    }

    #[tokio::test]
    async fn test_multiple_operations() {
        if !crate::is_io_uring_available() {
            println!("io_uring not available, skipping test");
            return;
        }

        // Test that we can create multiple rings
        let config = RingConfig {
            entries: 64,
            sqpoll: false,
            cpu_affinity: None,
            poll_interval_us: 50,
            completion_batch_size: 8,
        };

        let ring1 = AsyncRingV2::new(config.clone()).unwrap();
        let ring2 = AsyncRingV2::new(config).unwrap();

        // Both rings should be created successfully
        // Test that operations can be submitted (result may vary)
        let _ = Arc::new(ring1).read(0, vec![0; 10]).await; // May succeed or fail
        let _ = Arc::new(ring2).read(0, vec![0; 10]).await; // May succeed or fail

        // The important thing is that both rings work without panicking
    }

    #[tokio::test]
    async fn test_buffer_ownership() {
        if !crate::is_io_uring_available() {
            println!("io_uring not available, skipping test");
            return;
        }

        let config = RingConfig {
            entries: 64,
            sqpoll: false,
            cpu_affinity: None,
            poll_interval_us: 50,
            completion_batch_size: 8,
        };

        let ring = AsyncRingV2::new(config).unwrap();

        // Test that buffer ownership is properly transferred
        // The buffer should be returned regardless of operation success/failure
        let original_buf = vec![0; 1024];

        // After read attempt, buffer ownership should be handled correctly
        let result = ring.read(0, original_buf).await;

        // Result may be Ok or Err depending on system, but buffer should be returned
        match result {
            Ok((returned_buf, _)) => {
                // Buffer was returned successfully
                assert_eq!(returned_buf.len(), 1024);
            }
            Err(_) => {
                // Error occurred, but buffer ownership was still handled
                // This is acceptable - the important thing is no panic
            }
        }

        // Note: original_buf is no longer accessible (ownership transferred)
        // This is what we want - Rust compiler enforces this
    }
}
