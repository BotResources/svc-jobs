use serde::{Deserialize, Serialize};

use crate::command_v3::CreateJobV3;
use crate::context::Context;

pub const CONTRACT_V4_SCHEMA_VERSION: u8 = 4;

/// The creation of a Job of schema version 4: every field of [`CreateJobV3`],
/// unchanged and at the same level of the payload, plus the context.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateJobV4 {
    #[serde(flatten)]
    pub declaration: CreateJobV3,
    /// The keys that this creator adds to the context. For a child, Jobs
    /// merges them into the context of its parent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<Context>,
}
