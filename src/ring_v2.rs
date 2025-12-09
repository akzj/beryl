//! io_uring ring with single-threaded event loop model
//! 
//! This module implements a per-core io_uring model where:
//! - Each ring has a dedicated thread that handles both submission and polling
//! - External threads submit requests via high-performance channels (lock-free)
//! - The io_uring thread periodically polls for completions
//! - Multiple rings can be created for multi-core systems

use std::os::unix::io::RawFd;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;

use crossbeam_channel::{Receiver, Sender};
use io_uring::{opcode, types, IoUring};

use crate::error::{BerylError, Result};

/// Operation types that can be submitted to the ring
#[derive(Debug, Clone)]
pub enum RingOperation {
    /// Accept operation
    Accept {
        fd: RawFd,
        addr: *mut libc::sockaddr,
        addrlen: *mut libc::socklen_t,
        user_data: u64,
    },
    /// Read operation
    Read {
        fd: RawFd,
        buf_ptr: *mut u8,
        len: u32,
        user_data: u64,
    },
    /// Write operation
    Write {
        fd: RawFd,
        buf_ptr: *const u8,
        len: u32,
        user_data: u64,
    },
}

/// Completion event
#[derive(Debug, Clone, Copy)]
pub struct Completion {
    /// User data associated with the operation
    pub user_data: u64,
    /// Result: positive = success (bytes/fd), negative = errno
    pub result: i32,
}

/// Completion callback type
pub type CompletionCallback = Box<dyn Fn(Completion) + Send + Sync>;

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

/// Single-threaded io_uring ring with event loop
pub struct RingV2 {
    /// Sender for submitting operations (can be cloned for multi-producer)
    pub sender: Sender<RingOperation>,
    /// Receiver for completion events (single consumer)
    pub completion_receiver: Receiver<Completion>,
    /// Stop signal
    stop: Arc<AtomicBool>,
    /// Thread handle
    thread: Option<thread::JoinHandle<()>>,
}

impl RingV2 {
    /// Create a new ring with dedicated thread
    pub fn new(config: RingConfig) -> Result<Self> {
        let mut builder = IoUring::builder();
        
        if config.sqpoll {
            builder.setup_sqpoll(0);
        }

        let ring = builder
            .build(config.entries)
            .map_err(|e| BerylError::RingSetup(format!("Failed to create ring: {}", e)))?;

        // Create channels for operations and completions
        let (op_sender, op_receiver) = crossbeam_channel::unbounded();
        let (completion_sender, completion_receiver) = crossbeam_channel::unbounded();
        
        let stop = Arc::new(AtomicBool::new(false));
        let stop_clone = stop.clone();

        // Spawn dedicated thread for this ring
        let thread = thread::Builder::new()
            .name(format!("beryl-ring-{}", config.cpu_affinity.unwrap_or(0)))
            .spawn(move || {
                Self::event_loop(
                    ring,
                    op_receiver,
                    completion_sender,
                    stop_clone,
                    config,
                );
            })
            .map_err(|e| BerylError::RingSetup(format!("Failed to spawn ring thread: {}", e)))?;

        Ok(Self {
            sender: op_sender,
            completion_receiver,
            stop,
            thread: Some(thread),
        })
    }

    /// Submit an operation (non-blocking, via channel)
    pub fn submit(&self, op: RingOperation) -> Result<()> {
        self.sender
            .send(op)
            .map_err(|e| BerylError::Channel(format!("Failed to send operation: {}", e)))
    }

    /// Get next completion (non-blocking)
    pub fn try_recv_completion(&self) -> Option<Completion> {
        self.completion_receiver.try_recv().ok()
    }

    /// Get next completion (blocking)
    pub fn recv_completion(&self) -> Result<Completion> {
        self.completion_receiver
            .recv()
            .map_err(|e| BerylError::Channel(format!("Failed to receive completion: {}", e)))
    }

    /// Event loop: handles both submission and polling in a single thread
    fn event_loop(
        mut ring: IoUring,
        op_receiver: Receiver<RingOperation>,
        completion_sender: Sender<Completion>,
        stop: Arc<AtomicBool>,
        config: RingConfig,
    ) {
        // Set CPU affinity if specified
        if let Some(cpu) = config.cpu_affinity {
            // TODO: Implement CPU affinity setting using libc
            // For now, just log
            if cfg!(debug_assertions) {
                eprintln!("Ring thread should be bound to CPU {}", cpu);
            }
        }

        let mut stats_submitted = 0u64;
        let mut stats_completed = 0u64;
        let mut last_stats = std::time::Instant::now();

        // Main event loop
        while !stop.load(Ordering::Acquire) {
            // Phase 1: Process incoming operations (non-blocking)
            let mut has_operations = false;
            while let Ok(op) = op_receiver.try_recv() {
                has_operations = true;
                stats_submitted += 1;

                match op {
                    RingOperation::Accept {
                        fd,
                        addr,
                        addrlen,
                        user_data,
                    } => {
                        let accept_e = opcode::Accept::new(types::Fd(fd), addr, addrlen)
                            .build()
                            .user_data(user_data);

                        unsafe {
                            if let Err(e) = ring.submission().push(&accept_e) {
                                // Send error completion
                                let _ = completion_sender.send(Completion {
                                    user_data,
                                    result: -(e as i32),
                                });
                            }
                        }
                    }
                    RingOperation::Read {
                        fd,
                        buf_ptr,
                        len,
                        user_data,
                    } => {
                        let read_e = opcode::Read::new(types::Fd(fd), buf_ptr, len)
                            .build()
                            .user_data(user_data);

                        unsafe {
                            if let Err(e) = ring.submission().push(&read_e) {
                                let _ = completion_sender.send(Completion {
                                    user_data,
                                    result: -(e as i32),
                                });
                            }
                        }
                    }
                    RingOperation::Write {
                        fd,
                        buf_ptr,
                        len,
                        user_data,
                    } => {
                        let write_e = opcode::Write::new(types::Fd(fd), buf_ptr, len)
                            .build()
                            .user_data(user_data);

                        unsafe {
                            if let Err(e) = ring.submission().push(&write_e) {
                                let _ = completion_sender.send(Completion {
                                    user_data,
                                    result: -(e as i32),
                                });
                            }
                        }
                    }
                }
            }

            // Phase 2: Submit operations (if not in SQPOLL mode)
            if has_operations && !config.sqpoll {
                if let Err(e) = ring.submit() {
                    eprintln!("Failed to submit ring: {}", e);
                }
            }

            // Phase 3: Poll for completions (batch processing)
            let mut processed = 0;
            for _ in 0..config.completion_batch_size {
                match ring.completion().next() {
                    Some(entry) => {
                        processed += 1;
                        stats_completed += 1;

                        let completion = Completion {
                            user_data: entry.user_data(),
                            result: entry.result(),
                        };

                        // Send completion (non-blocking, drop if channel is full)
                        if completion_sender.try_send(completion).is_err() {
                            // Channel full - in production, might want to handle this differently
                            if cfg!(debug_assertions) {
                                eprintln!("Completion channel full, dropping completion");
                            }
                        }
                    }
                    None => break,
                }
            }

            // Phase 4: Adaptive waiting
            if processed == 0 && !has_operations {
                // No work done - sleep briefly
                thread::sleep(std::time::Duration::from_micros(config.poll_interval_us));
            } else {
                // Had work - yield to allow other threads
                thread::yield_now();
            }

            // Periodic statistics
            if last_stats.elapsed().as_secs() >= 5 {
                if cfg!(debug_assertions) {
                    eprintln!(
                        "Ring stats: {} submitted, {} completed",
                        stats_submitted, stats_completed
                    );
                }
                last_stats = std::time::Instant::now();
                stats_submitted = 0;
                stats_completed = 0;
            }
        }

        // Drain remaining completions on shutdown
        while let Some(entry) = ring.completion().next() {
            let _ = completion_sender.send(Completion {
                user_data: entry.user_data(),
                result: entry.result(),
            });
        }
    }
}

impl Drop for RingV2 {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}

/// Multi-ring manager for per-core io_uring
pub struct RingManager {
    rings: Vec<RingV2>,
    current_ring: usize,
}

impl RingManager {
    /// Create a ring manager with multiple rings (one per core)
    pub fn new_per_core(config: RingConfig) -> Result<Self> {
        let num_cores = num_cpus::get();
        let mut rings = Vec::with_capacity(num_cores);

        for cpu_id in 0..num_cores {
            let mut ring_config = config.clone();
            ring_config.cpu_affinity = Some(cpu_id);
            
            let ring = RingV2::new(ring_config)?;
            rings.push(ring);
        }

        Ok(Self {
            rings,
            current_ring: 0,
        })
    }

    /// Submit operation to a ring (round-robin or by CPU)
    pub fn submit(&self, op: RingOperation) -> Result<()> {
        // Simple round-robin for now
        // In production, might want to use CPU affinity or hash-based routing
        let ring_idx = self.current_ring % self.rings.len();
        self.rings[ring_idx].submit(op)
    }

    /// Get completion from any ring (non-blocking)
    pub fn try_recv_completion(&mut self) -> Option<Completion> {
        // Check all rings for completions
        for ring in &self.rings {
            if let Some(completion) = ring.try_recv_completion() {
                return Some(completion);
            }
        }
        None
    }
}

