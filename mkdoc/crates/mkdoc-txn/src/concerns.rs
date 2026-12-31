//! Read/write concerns and their mapping to snapshots/durability/replication.

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReadConcern {
    /// Current committed data, no cross-node guarantee.
    #[default]
    Local,
    /// Data acknowledged by a majority of replicas.
    Majority,
    /// Point-in-time snapshot read at a timestamp.
    Snapshot,
    /// Linearizable: read from leader with read-index barrier.
    Linearizable,
}

#[derive(Debug, Clone, Copy)]
pub struct WriteConcern {
    /// 0 = fire-and-forget, 1 = primary ack, majority via `majority: true`.
    pub w: u32,
    pub majority: bool,
    /// Wait for journal durability (fsync).
    pub j: bool,
    pub wtimeout_ms: u32,
}

impl Default for WriteConcern {
    fn default() -> Self {
        WriteConcern {
            w: 1,
            majority: false,
            j: false,
            wtimeout_ms: 10_000,
        }
    }
}

impl WriteConcern {
    /// TODO(M7): map to DurabilityLevel + replication acknowledgement barrier.
    pub fn required_acks(&self) -> u32 {
        if self.majority {
            todo!("M7: majority ack requires replica set membership")
        } else {
            self.w
        }
    }
}
