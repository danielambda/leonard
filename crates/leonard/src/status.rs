use crate::command::{CommandId, RejectReason, StoredCommand};

/// What to do when the server permanently rejects a command.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FailurePolicy {
  /// Rewind state past the bad command, dead-letter it, and stop sending
  /// later commands until [`crate::Client::resume`] is called. The default.
  #[default]
  Halt,

  /// Rewind state past the bad command, dead-letter it, and keep sending the
  /// commands behind it.
  Continue,
}

/// Connectivity and queue state, exposed as plain data so the UI can render
/// "offline, 3 changes waiting" without doing any bookkeeping.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct SyncStatus {
  /// Set by the host with [`crate::Client::set_online`]. Network effects are
  /// deliberately separate from local state changes.
  pub online: bool,

  /// Commands waiting to be sent (not currently in flight).
  pub queued: usize,

  /// Commands currently being sent to the server.
  pub in_flight: usize,

  /// Commands permanently rejected by the server.
  pub dead_letters: usize,

  /// True when a rejection paused the queue under [`FailurePolicy::Halt`].
  pub halted: bool,

  /// Highest server position this client has recorded.
  pub server_cursor: u64,

  /// Consecutive transport failures since the last successful response.
  pub retry_attempt: u32,

  /// Last transport-level error, cleared after a successful response.
  pub last_error: Option<String>,

  /// Details of the most recent permanent rejection.
  pub last_rejection: Option<RejectionNotice>,
}

impl SyncStatus {
  /// Total number of commands not yet acknowledged (queued or in flight).
  pub fn pending(&self) -> usize {
    self.queued + self.in_flight
  }
}

/// Human-readable explanation of a server rejection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RejectionNotice {
  pub id: CommandId,
  pub seq: u64,
  pub command_name: String,
  pub reason: RejectReason,
  /// Whether this rejection paused the queue.
  pub queue_halted: bool,
}

/// A permanently rejected command, kept in SQLite with the server's reason.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeadLetter {
  pub seq: u64,
  pub id: CommandId,
  pub command: StoredCommand,
  pub reason: RejectReason,
  pub failed_at_ms: u64,
}

/// Notifications for the host application. Read them with
/// [`crate::Client::drain_events`]. The buffer is bounded; old events are
/// dropped first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientEvent {
  /// A command was acknowledged by the server.
  Accepted { id: CommandId, seq: u64, server_position: Option<u64> },

  /// The server permanently rejected a command. State has already been
  /// rewound and replayed without it by the time this event is visible.
  Rejected {
    id: CommandId,
    seq: u64,
    command_name: String,
    reason: RejectReason,
    queue_halted: bool,
  },

  /// A transport attempt failed; the same command ids will be retried.
  TransportFailed { message: String, attempt: u32 },

  /// The queue paused on a rejection and was resumed by the host.
  QueueResumed { after_command: CommandId },

  /// A persistence or replay failure stopped the engine. The queue is halted.
  EngineError { message: String },
}
