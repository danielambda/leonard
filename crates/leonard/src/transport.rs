use std::time::Duration;

use thiserror::Error;

use crate::command::{CommandId, RejectReason, StoredCommand};

/// Retry and batching knobs for the sync queue.
#[derive(Debug, Clone)]
pub struct RetryPolicy {
  /// Delay before the first retry. Doubles on each consecutive failure.
  pub base_delay: Duration,

  /// Upper bound for the retry delay.
  pub max_delay: Duration,

  /// Maximum commands sent in one batch.
  pub max_batch: usize,
}

impl Default for RetryPolicy {
  fn default() -> Self {
    Self {
      base_delay: Duration::from_millis(500),
      max_delay: Duration::from_secs(30),
      max_batch: 32,
    }
  }
}

impl RetryPolicy {
  /// Exponential backoff for a 1-based attempt number.
  pub fn delay_for_attempt(&self, attempt: u32) -> Duration {
    let shift = attempt.saturating_sub(1).min(31);
    let factor = 1u32.checked_shl(shift).unwrap_or(u32::MAX);
    self.base_delay.saturating_mul(factor).min(self.max_delay)
  }
}

/// A transport-level failure. The queue is unchanged and will retry with the
/// same command ids after a backoff.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{message}")]
pub struct TransportError {
  pub message: String,
}

impl TransportError {
  pub fn new(message: impl Into<String>) -> Self {
    Self { message: message.into() }
  }
}

/// One command inside a batch, with its wire fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboundCommand {
  pub id: CommandId,
  pub seq: u64,
  pub name: String,
  pub version: u32,
  pub payload: Vec<u8>,
  pub response_name: String,
}

impl OutboundCommand {
  pub fn from_stored(id: CommandId, seq: u64, command: &StoredCommand) -> Self {
    Self {
      id,
      seq,
      name: command.name.clone(),
      version: command.version,
      payload: command.payload.clone(),
      response_name: command.response_name.clone(),
    }
  }
}

/// Ordered batch handed to the transport.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchRequest {
  /// Queue scope.
  pub user_id: String,
  pub schema_version: u32,

  /// Highest server position the client knows about.
  pub client_cursor: u64,

  /// When true the server should stop processing at the first permanent
  /// rejection and leave later commands unapplied.
  pub halt_on_failure: bool,

  pub commands: Vec<OutboundCommand>,
}

/// A typed response encoded by the server. `name` must match the command's
/// declared `RESPONSE_NAME`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResponsePayload {
  pub name: String,
  pub payload: Vec<u8>,
}

/// What the server decided for one command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommandOutcome {
  /// The command was applied, or had already been applied earlier (dedupe).
  Accepted { server_position: Option<u64>, response: Option<ResponsePayload> },

  /// The command is permanently rejected. Transient failures belong in
  /// [`TransportError`], not here.
  Rejected { reason: RejectReason },
}

/// Result for one sent command id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandResult {
  pub id: CommandId,
  pub outcome: CommandOutcome,
}

/// Server answer to a [`BatchRequest`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BatchResponse {
  pub results: Vec<CommandResult>,
}

/// The network boundary. The host plugs in HTTP, gRPC, a test double, etc.
///
/// `send` is allowed to block; the engine runs it on its background thread.
/// Calls may be retried with the same [`BatchRequest::commands`] ids after an
/// error, so servers must deduplicate by command id.
pub trait Transport: Send {
  fn send(&mut self, batch: BatchRequest) -> Result<BatchResponse, TransportError>;
}
