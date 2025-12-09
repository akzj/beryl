//! Beryl engine thread - handles io_uring operations in dedicated threads

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;

use crossbeam_channel::{Receiver, Sender};

use crate::error::{BerylError, Result};
use crate::ring::Ring;

/// Engine configuration
#[derive(Clone, Debug)]
pub struct EngineConfig {
    /// Number of ring entries
    pub ring_entries: u32,
    /// Enable SQPOLL mode
    pub sqpoll: bool,
    /// CPU affinity for RX thread
    pub rx_cpu: Option<usize>,
    /// CPU affinity for TX thread
    pub tx_cpu: Option<usize>,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            ring_entries: 1024,
            sqpoll: true,
            rx_cpu: None,
            tx_cpu: None,
        }
    }
}

/// Engine message types
#[derive(Debug)]
pub enum EngineMessage {
    /// Accept operation request
    Accept {
        fd: i32,
        // TODO: Add address storage
    },
    /// Read operation request
    Read {
        fd: i32,
        buf_id: usize,
    },
    /// Write operation request
    Write {
        fd: i32,
        buf_id: usize,
        len: usize,
    },
}

/// Engine response types
#[derive(Debug)]
pub enum EngineResponse {
    /// Accept completed
    AcceptComplete {
        fd: i32,
        // TODO: Add address
    },
    /// Read completed
    ReadComplete {
        fd: i32,
        buf_id: usize,
        len: usize,
    },
    /// Write completed
    WriteComplete {
        fd: i32,
        buf_id: usize,
        len: usize,
    },
    /// Operation failed
    Error {
        fd: i32,
        error: BerylError,
    },
}

/// Beryl engine - manages io_uring operations
pub struct Engine {
    rx_sender: Sender<EngineMessage>,
    rx_receiver: Receiver<EngineResponse>,
    tx_sender: Sender<EngineMessage>,
    tx_receiver: Receiver<EngineResponse>,
    stop: Arc<AtomicBool>,
    rx_thread: Option<thread::JoinHandle<()>>,
    tx_thread: Option<thread::JoinHandle<()>>,
}

impl Engine {
    /// Create a new engine with the given configuration
    pub fn new(config: EngineConfig) -> Result<Self> {
        let (rx_sender, rx_receiver_msg) = crossbeam_channel::unbounded();
        let (tx_sender, tx_receiver_msg) = crossbeam_channel::unbounded();
        let (rx_sender_resp, rx_receiver) = crossbeam_channel::unbounded();
        let (tx_sender_resp, tx_receiver) = crossbeam_channel::unbounded();

        let stop = Arc::new(AtomicBool::new(false));

        // Start RX thread
        let rx_stop = stop.clone();
        let rx_config = config.clone();
        let rx_thread = thread::Builder::new()
            .name("beryl-rx".to_string())
            .spawn(move || {
                Self::rx_thread_loop(rx_receiver_msg, rx_sender_resp, rx_stop, &rx_config);
            })
            .map_err(|e| BerylError::RingSetup(format!("Failed to spawn RX thread: {}", e)))?;

        // Start TX thread
        let tx_stop = stop.clone();
        let tx_config = config.clone();
        let tx_thread = thread::Builder::new()
            .name("beryl-tx".to_string())
            .spawn(move || {
                Self::tx_thread_loop(tx_receiver_msg, tx_sender_resp, tx_stop, &tx_config);
            })
            .map_err(|e| BerylError::RingSetup(format!("Failed to spawn TX thread: {}", e)))?;

        Ok(Self {
            rx_sender,
            rx_receiver,
            tx_sender,
            tx_receiver,
            stop,
            rx_thread: Some(rx_thread),
            tx_thread: Some(tx_thread),
        })
    }

    /// RX thread main loop
    fn rx_thread_loop(
        receiver: Receiver<EngineMessage>,
        _sender: Sender<EngineResponse>,
        stop: Arc<AtomicBool>,
        config: &EngineConfig,
    ) {
        // Set CPU affinity if specified
        if let Some(cpu) = config.rx_cpu {
            // TODO: Implement CPU affinity setting
            let _ = cpu;
        }

        // Create io_uring ring for RX operations
        let _ring = match Ring::new(config.ring_entries, config.sqpoll) {
            Ok(r) => r,
            Err(e) => {
                eprintln!("Failed to create RX ring: {}", e);
                return;
            }
        };

        // Busy loop processing messages
        while !stop.load(Ordering::Acquire) {
            // Process incoming messages
            while let Ok(msg) = receiver.try_recv() {
                match msg {
                    EngineMessage::Accept { fd } => {
                        // TODO: Implement accept
                        let _ = fd;
                    }
                    EngineMessage::Read { fd, buf_id } => {
                        // TODO: Implement read
                        let _ = (fd, buf_id);
                    }
                    _ => {
                        // TX messages should not come here
                    }
                }
            }

            // Check for completions
            // TODO: Poll for completions and send responses

            // Small yield to prevent 100% CPU usage
            thread::yield_now();
        }
    }

    /// TX thread main loop
    fn tx_thread_loop(
        receiver: Receiver<EngineMessage>,
        _sender: Sender<EngineResponse>,
        stop: Arc<AtomicBool>,
        config: &EngineConfig,
    ) {
        // Set CPU affinity if specified
        if let Some(cpu) = config.tx_cpu {
            // TODO: Implement CPU affinity setting
            let _ = cpu;
        }

        // Create io_uring ring for TX operations
        let _ring = match Ring::new(config.ring_entries, config.sqpoll) {
            Ok(r) => r,
            Err(e) => {
                eprintln!("Failed to create TX ring: {}", e);
                return;
            }
        };

        // Busy loop processing messages
        while !stop.load(Ordering::Acquire) {
            // Process incoming messages
            while let Ok(msg) = receiver.try_recv() {
                match msg {
                    EngineMessage::Write { fd, buf_id, len } => {
                        // TODO: Implement write
                        let _ = (fd, buf_id, len);
                    }
                    _ => {
                        // RX messages should not come here
                    }
                }
            }

            // Check for completions
            // TODO: Poll for completions and send responses

            // Small yield to prevent 100% CPU usage
            thread::yield_now();
        }
    }

    /// Get RX message sender
    pub fn rx_sender(&self) -> &Sender<EngineMessage> {
        &self.rx_sender
    }

    /// Get RX response receiver
    pub fn rx_receiver(&self) -> &Receiver<EngineResponse> {
        &self.rx_receiver
    }

    /// Get TX message sender
    pub fn tx_sender(&self) -> &Sender<EngineMessage> {
        &self.tx_sender
    }

    /// Get TX response receiver
    pub fn tx_receiver(&self) -> &Receiver<EngineResponse> {
        &self.tx_receiver
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.rx_thread.take() {
            let _ = handle.join();
        }
        if let Some(handle) = self.tx_thread.take() {
            let _ = handle.join();
        }
    }
}

