pub(crate) mod sqlite;

use crate::command::{CommandId, StoredCommand};

/// Queue scope: one user and one application schema version. Every row in
/// SQLite belongs to exactly one scope, so two users on the same device never
/// see or send each other's changes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Scope {
  pub user_id: String,
  pub schema_version: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EntryStatus {
  Pending,
  Acked,
  Dead,
}

impl EntryStatus {
  pub fn parse(value: &str) -> Option<Self> {
    match value {
      "pending" => Some(Self::Pending),
      "acked" => Some(Self::Acked),
      "dead" => Some(Self::Dead),
      _ => None,
    }
  }
}

/// One command row as loaded from SQLite. The log is the source of truth;
/// state is a fold over its non-dead entries.
#[derive(Debug, Clone)]
pub(crate) struct LogEntry {
  pub seq: u64,
  pub id: CommandId,
  pub command: StoredCommand,
  pub status: EntryStatus,
  pub server_position: Option<u64>,
  pub response: Option<Vec<u8>>,
  pub created_at_ms: u64,
}

/// Cached state at `seq`, valid only for `state_version`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SnapshotRecord {
  pub seq: u64,
  pub state_version: u32,
  pub state: Vec<u8>,
}

/// A newly dispatched command plus the optional snapshot to write with it.
#[derive(Debug, Clone)]
pub(crate) struct NewEntry {
  pub entry: LogEntry,
  pub snapshot: Option<SnapshotRecord>,
}

/// Acknowledgement to persist for one command.
#[derive(Debug, Clone)]
pub(crate) struct AckUpdate {
  pub seq: u64,
  pub server_position: Option<u64>,
  pub response: Option<Vec<u8>>,
}

/// Convert a server rejection into a dead letter ready to be stored.
pub(crate) fn dead_letter_for(
  entry: &LogEntry,
  reason: crate::command::RejectReason,
  failed_at_ms: u64,
) -> crate::DeadLetter {
  crate::DeadLetter {
    seq: entry.seq,
    id: entry.id.clone(),
    command: entry.command.clone(),
    reason,
    failed_at_ms,
  }
}
