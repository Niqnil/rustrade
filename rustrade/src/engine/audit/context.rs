use crate::Sequence;
use derive_more::Constructor;
use jiff::Timestamp;
use serde::{Deserialize, Serialize};

/// `Engine` context that an [`AuditTick`](super::AuditTick) was generated in.
#[derive(
    Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Constructor,
)]
pub struct EngineContext {
    pub sequence: Sequence,
    pub time: Timestamp,
}
