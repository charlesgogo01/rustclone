use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Endpoint {
    pub remote: Option<String>,
    pub root: String,
}

impl Endpoint {
    /// Reservations may name one object while the store remains rooted at its parent.
    pub fn scoped(&self, key: Option<&str>) -> Self {
        let mut scope = self.clone();
        if let Some(key) = key {
            scope.root = if self.root.is_empty() {
                key.into()
            } else {
                format!("{}/{key}", self.root.trim_end_matches('/'))
            };
        }
        scope
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Snapshot {
    pub key: String,
    pub size: u64,
    pub modified: String,
    pub etag: Option<String>,
    pub version: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    Copy,
    #[serde(rename = "copyto")]
    #[value(name = "copyto")]
    CopyTo,
    Move,
    #[serde(rename = "moveto")]
    #[value(name = "moveto")]
    MoveTo,
    Sync,
    Check,
}
impl Mode {
    pub fn is_move(self) -> bool {
        matches!(self, Self::Move | Self::MoveTo)
    }
    pub fn names_file(self) -> bool {
        matches!(self, Self::CopyTo | Self::MoveTo)
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Action {
    Copy,
    Check,
    #[serde(rename = "check_extra")]
    CheckExtra,
    #[serde(rename = "sum_check")]
    SumCheck,
    #[serde(rename = "sum_missing")]
    SumMissing,
    Delete,
    #[serde(rename = "move_copy")]
    MoveCopy,
    #[serde(rename = "rename_local")]
    RenameLocal,
    #[serde(rename = "remove_source")]
    RemoveSource,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CopyReceipt {
    pub size: u64,
    pub sha256: String,
}
impl CopyReceipt {
    pub fn validate(&self, size: u64) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.size == size
                && self.sha256.len() == 64
                && self
                    .sha256
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "invalid verified-copy receipt"
        );
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Task {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub sum_refresh: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_sum: Option<String>,
    #[serde(default, skip_serializing_if = "crate::comparison::Spec::inactive")]
    pub transfer: crate::comparison::Spec,
    pub config_digest: String,
    pub source: Endpoint,
    pub destination: Endpoint,
    /// Absent in v0.1 tasks: destination uses the source key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub destination_key: Option<String>,
    pub object: Snapshot,
    pub action: Action,
}

impl Task {
    pub fn target_key(&self) -> &str {
        self.destination_key.as_deref().unwrap_or(&self.object.key)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Plan {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inventory: Option<crate::inventory::Receipt>,
    #[serde(default, skip_serializing_if = "crate::comparison::Spec::inactive")]
    pub transfer: crate::comparison::Spec,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filters: Option<crate::filter::Spec>,
    pub config_digest: String,
    pub mode: Mode,
    pub source: Endpoint,
    pub destination: Endpoint,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub destination_key: Option<String>,
    pub tasks: Vec<Task>,
    pub bytes: u64,
}

impl Plan {
    pub(crate) fn object_task(&self, object: Snapshot, delete: bool) -> Task {
        Task {
            sum_refresh: false,
            expected_sum: None,
            transfer: self.transfer.clone(),
            config_digest: self.config_digest.clone(),
            source: self.source.clone(),
            destination: self.destination.clone(),
            destination_key: if !delete && self.mode.names_file() && self.source_key.is_some() {
                self.destination_key.clone()
            } else {
                None
            },
            object,
            action: if delete {
                Action::Delete
            } else if self.mode == Mode::Check {
                Action::Check
            } else if self.mode.is_move() {
                Action::MoveCopy
            } else {
                Action::Copy
            },
        }
    }

    pub fn source_scope(&self) -> Endpoint {
        self.source.scoped(self.source_key.as_deref())
    }
    pub fn destination_scope(&self) -> Endpoint {
        self.destination.scoped(self.destination_key.as_deref())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Lease {
    pub task_id: i64,
    pub job_id: String,
    pub token: String,
    pub attempt: u32,
    pub task: Task,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receipt: Option<CopyReceipt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comparison_receipt: Option<crate::comparison::Receipt>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobStatus {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency_limit: Option<usize>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub scanning: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scan_error: Option<String>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub skipped: u64,
    pub id: String,
    pub state: String,
    pub pending: u64,
    pub running: u64,
    pub done: u64,
    pub failed: u64,
    pub cancelled: u64,
    pub errors: Vec<String>,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}
