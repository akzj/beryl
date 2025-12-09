//! Global ring manager for sharing AsyncRingV2 instances

use std::sync::Arc;
use std::sync::OnceLock;

use crate::error::{BerylError, Result};
use crate::ring_v2_async::{AsyncRingV2, RingConfig};

/// Global ring manager - provides shared AsyncRingV2 instances
pub struct RingManager {
    default_ring: Arc<AsyncRingV2>,
}

static GLOBAL_RING_MANAGER: OnceLock<Arc<RingManager>> = OnceLock::new();

impl RingManager {
    /// Get or create the global ring manager
    pub fn global() -> Result<Arc<Self>> {
        GLOBAL_RING_MANAGER
            .get_or_init(|| {
                // Disable SQPOLL mode - it requires root privileges
                let config = RingConfig {
                    sqpoll: false,
                    ..RingConfig::default()
                };
                let ring = AsyncRingV2::new(config)
                    .expect("Failed to create global ring - this should not happen");
                Arc::new(RingManager {
                    default_ring: Arc::new(ring),
                })
            });
        
        Ok(GLOBAL_RING_MANAGER
            .get()
            .ok_or_else(|| BerylError::RingSetup("Failed to get global ring manager".to_string()))?
            .clone())
    }

    /// Get the default ring
    pub fn default_ring(&self) -> &Arc<AsyncRingV2> {
        &self.default_ring
    }
}

