//! io_uring ring management and operations

use std::os::unix::io::RawFd;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;

use io_uring::{opcode, types, IoUring};
use parking_lot::Mutex;

use crate::error::{BerylError, Result};

/// Check if io_uring is available on this system
pub fn is_io_uring_available() -> bool {
    // Try to create a small ring to check availability
    IoUring::new(8).is_ok()
}

/// io_uring ring wrapper with SQPOLL support
#[allow(dead_code)]
pub struct Ring {
    ring: Arc<Mutex<IoUring>>,
    sqpoll_thread: Option<std::thread::JoinHandle<()>>,
    stop: Arc<AtomicBool>,
    sqpoll_mode: bool,
}

#[allow(dead_code)]
impl Ring {
    /// Create a new io_uring ring with specified entries
    pub fn new(entries: u32, sqpoll: bool) -> Result<Self> {
        let mut builder = IoUring::builder();

        if sqpoll {
            // Enable SQPOLL mode for kernel 5.19+
            builder.setup_sqpoll(0);
        }

        let ring = builder
            .build(entries)
            .map_err(|e| BerylError::RingSetup(format!("Failed to create ring: {}", e)))?;

        let ring_arc = Arc::new(Mutex::new(ring));
        let stop = Arc::new(AtomicBool::new(false));

        let sqpoll_thread = if sqpoll {
            // Start SQPOLL thread to handle completion events
            // In SQPOLL mode, kernel automatically polls the submission queue,
            // so we don't need to call submit() manually. The thread mainly
            // monitors the ring and can process completion events if needed.
            let thread_ring = ring_arc.clone();
            let stop_clone = stop.clone();

            Some(
                thread::Builder::new()
                    .name("beryl-sqpoll".to_string())
                    .spawn(move || {
                        Self::sqpoll_thread_loop(thread_ring, stop_clone);
                    })
                    .map_err(|e| {
                        BerylError::RingSetup(format!("Failed to spawn SQPOLL thread: {}", e))
                    })?,
            )
        } else {
            None
        };

        Ok(Self {
            ring: ring_arc,
            sqpoll_thread,
            stop,
            sqpoll_mode: sqpoll,
        })
    }

    /// Submit an accept operation
    pub fn submit_accept(
        &mut self,
        fd: RawFd,
        addr: *mut libc::sockaddr,
        addrlen: *mut libc::socklen_t,
    ) -> Result<()> {
        let mut ring = self.ring.lock();
        let accept_e = opcode::Accept::new(types::Fd(fd), addr, addrlen)
            .build()
            .user_data(0);

        unsafe {
            ring.submission()
                .push(&accept_e)
                .map_err(|e| BerylError::RingOperation(format!("Failed to submit accept: {}", e)))?;
        }

        // In SQPOLL mode, kernel automatically processes submissions, no need to call submit()
        if !self.sqpoll_mode {
            ring.submit()
                .map_err(|e| BerylError::RingOperation(format!("Failed to submit ring: {}", e)))?;
        }

        Ok(())
    }

    /// Submit a read operation
    pub fn submit_read(&mut self, fd: RawFd, buf: &mut [u8]) -> Result<()> {
        let mut ring = self.ring.lock();
        let read_e = opcode::Read::new(types::Fd(fd), buf.as_mut_ptr(), buf.len() as u32)
            .build()
            .user_data(0);

        unsafe {
            ring.submission()
                .push(&read_e)
                .map_err(|e| BerylError::RingOperation(format!("Failed to submit read: {}", e)))?;
        }

        // In SQPOLL mode, kernel automatically processes submissions
        if !self.sqpoll_mode {
            ring.submit()
                .map_err(|e| BerylError::RingOperation(format!("Failed to submit ring: {}", e)))?;
        }

        Ok(())
    }

    /// Submit a write operation
    pub fn submit_write(&mut self, fd: RawFd, buf: &[u8]) -> Result<()> {
        let mut ring = self.ring.lock();
        let write_e = opcode::Write::new(types::Fd(fd), buf.as_ptr(), buf.len() as u32)
            .build()
            .user_data(0);

        unsafe {
            ring.submission()
                .push(&write_e)
                .map_err(|e| BerylError::RingOperation(format!("Failed to submit write: {}", e)))?;
        }

        // In SQPOLL mode, kernel automatically processes submissions
        if !self.sqpoll_mode {
            ring.submit()
                .map_err(|e| BerylError::RingOperation(format!("Failed to submit ring: {}", e)))?;
        }

        Ok(())
    }

    /// Wait for completion events
    pub fn wait_for_completion(&mut self) -> Result<io_uring::cqueue::Entry> {
        let mut ring = self.ring.lock();
        // Get the completion entry while holding the lock
        // Entry implements Copy, so we can return it after releasing the lock
        let entry = ring
            .completion()
            .next()
            .ok_or_else(|| BerylError::RingOperation("No completion available".to_string()))?;
        Ok(entry)
    }

    /// Get a reference to the underlying ring (locked)
    pub fn inner(&self) -> parking_lot::MutexGuard<'_, IoUring> {
        self.ring.lock()
    }

    /// SQPOLL thread main loop
    /// In SQPOLL mode, the kernel automatically polls the submission queue,
    /// so this thread mainly monitors the ring and processes completion events
    fn sqpoll_thread_loop(ring: Arc<Mutex<IoUring>>, stop: Arc<AtomicBool>) {
        // Statistics for monitoring
        let mut completion_count: u64 = 0;
        let mut empty_polls: u64 = 0;
        let mut last_stats_time = std::time::Instant::now();

        // Main loop: poll for completion events
        while !stop.load(Ordering::Acquire) {
            let mut ring_guard = ring.lock();
            
            // Process all available completion events
            let mut processed = 0;
            loop {
                match ring_guard.completion().next() {
                    Some(entry) => {
                        processed += 1;
                        completion_count += 1;
                        
                        // Extract completion information
                        let user_data = entry.user_data();
                        let result = entry.result();
                        
                        // Handle completion based on result
                        if result < 0 {
                            // Error occurred - result is negative errno
                            let errno = -result;
                            // In a full implementation, we would notify the waiting task
                            // about the error through a channel or waker
                            // For now, we just log it (in production, use proper logging)
                            if cfg!(debug_assertions) {
                                eprintln!(
                                    "SQPOLL: Completion error for user_data={}, errno={}",
                                    user_data, errno
                                );
                            }
                        } else {
                            // Success - result contains bytes transferred or fd
                            // In a full implementation, we would notify the waiting task
                            // about the success through a channel or waker
                            if cfg!(debug_assertions) && processed <= 1 {
                                // Only log first completion to avoid spam
                            }
                        }
                    }
                    None => {
                        // No more completions available
                        break;
                    }
                }
            }
            
            // Release lock before waiting
            drop(ring_guard);
            
            if processed == 0 {
                empty_polls += 1;
                
                // Use adaptive waiting strategy:
                // - If we've been getting many empty polls, sleep longer
                // - If we're getting completions, sleep shorter for responsiveness
                // 
                // Note: In SQPOLL mode, we could use io_uring_enter with IORING_ENTER_GETEVENTS
                // to wait for completions more efficiently, but that requires accessing the raw fd.
                // For now, we use adaptive sleep to balance CPU usage and latency.
                let sleep_duration = if empty_polls > 100 {
                    // Many empty polls - sleep longer to save CPU
                    std::time::Duration::from_micros(100)
                } else if empty_polls > 10 {
                    // Some empty polls - moderate sleep
                    std::time::Duration::from_micros(50)
                } else {
                    // Active - short sleep for low latency
                    std::time::Duration::from_micros(10)
                };
                
                thread::sleep(sleep_duration);
            } else {
                // Reset empty poll counter when we get completions
                empty_polls = 0;
                
                // If we processed events, yield briefly to allow other threads
                // but don't sleep long to maintain low latency
                thread::yield_now();
            }
            
            // Periodic statistics (every 5 seconds)
            if last_stats_time.elapsed().as_secs() >= 5 {
                if cfg!(debug_assertions) {
                    eprintln!(
                        "SQPOLL stats: {} completions processed, {} empty polls",
                        completion_count, empty_polls
                    );
                }
                last_stats_time = std::time::Instant::now();
                // Reset counters for next period
                completion_count = 0;
                empty_polls = 0;
            }
        }
        
        // Thread is stopping - process any remaining completions
        let mut ring_guard = ring.lock();
        while ring_guard.completion().next().is_some() {
            // Drain remaining completions
        }
    }
}

impl Drop for Ring {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.sqpoll_thread.take() {
            let _ = handle.join();
        }
    }
}

