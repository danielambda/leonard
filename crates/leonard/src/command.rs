use std::fmt;

use prost::Message;

use crate::error::CommandError;

/// Client-generated identifier for a dispatched command.
///
/// The same id is reused on every retry, so the server can deduplicate a
/// command that was applied even though its acknowledgement was lost.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CommandId(String);

impl CommandId {
  /// Generates a fresh UUID v4 command id.
  pub fn new() -> Self {
    Self(uuid::Uuid::new_v4().to_string())
  }

  pub fn as_str(&self) -> &str {
    &self.0
  }
}

impl Default for CommandId {
  fn default() -> Self {
    Self::new()
  }
}

impl fmt::Display for CommandId {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.0)
  }
}

impl From<String> for CommandId {
  fn from(value: String) -> Self {
    Self(value)
  }
}

impl From<&str> for CommandId {
  fn from(value: &str) -> Self {
    Self(value.to_owned())
  }
}

/// Why a command was rejected, either locally by [`App::apply`] or by the server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RejectReason {
  pub code: String,
  pub message: String,
}

impl RejectReason {
  pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
    Self { code: code.into(), message: message.into() }
  }
}

impl fmt::Display for RejectReason {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "{}: {}", self.code, self.message)
  }
}

impl std::error::Error for RejectReason {}

/// A concrete, typed command.
///
/// Every user action that must reach the server is its own struct implementing
/// this trait. The associated [`Command::Response`] type ties the request to
/// the response the server is expected to return for it.
///
/// # Versioning
///
/// [`Command::VERSION`] is the current version of the command's shape. When a
/// command's shape changes:
///
/// 1. Bump `VERSION`.
/// 2. Keep the old shape as a frozen struct (for example in a `v1` module).
/// 3. Override [`Command::upcast`] to decode old versions and convert them
///    into the current shape.
///
/// Stored bytes are never rewritten. `upcast` is called whenever a command is
/// read from storage, and old versions stay type-checked because they are real
/// Rust structs.
pub trait Command: Message + Default + Sized + 'static {
  /// Stable wire/storage name. Never rename this when a module is renamed;
  /// treat it as part of the data format.
  const NAME: &'static str;

  /// Current shape version of this command.
  const VERSION: u32 = 1;

  /// Stable wire name of the response type. Kept as a string so the erased
  /// queue can route an answer back to the right response decoder.
  const RESPONSE_NAME: &'static str;

  /// Typed answer the server returns when this command succeeds.
  type Response: Message + Default + 'static;

  /// Decodes `bytes` at `version` into the current command shape.
  ///
  /// The default accepts only the current version. Override this to chain
  /// upcasters for older versions.
  fn upcast(version: u32, bytes: &[u8]) -> Result<Self, CommandError> {
    if version != Self::VERSION {
      return Err(CommandError::UnsupportedVersion {
        name: Self::NAME,
        version,
        current: Self::VERSION,
      });
    }
    Self::decode(bytes).map_err(|source| CommandError::Decode { name: Self::NAME, version, source })
  }
}

/// Protobuf encoding of a concrete command, ready to be written to the log or
/// sent to the server. This is the shape the core treats as opaque.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedCommand {
  pub name: &'static str,
  pub version: u32,
  pub payload: Vec<u8>,
  pub response_name: &'static str,
}

impl EncodedCommand {
  pub fn into_stored(self) -> StoredCommand {
    StoredCommand {
      name: self.name.to_owned(),
      version: self.version,
      payload: self.payload,
      response_name: self.response_name.to_owned(),
    }
  }
}

/// Owned, versioned, serialized command as it lives in SQLite and in the queue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredCommand {
  pub name: String,
  pub version: u32,
  pub payload: Vec<u8>,
  pub response_name: String,
}

impl StoredCommand {
  /// Protobuf envelope used on the wire.
  pub fn envelope(&self, id: &CommandId) -> CommandEnvelope {
    CommandEnvelope {
      id: id.to_string(),
      name: self.name.clone(),
      version: self.version,
      payload: self.payload.clone(),
    }
  }
}

/// Wire envelope for one command. Payload stays opaque to the core.
#[derive(Clone, PartialEq, Message)]
pub struct CommandEnvelope {
  #[prost(string, tag = "1")]
  pub id: String,
  #[prost(string, tag = "2")]
  pub name: String,
  #[prost(uint32, tag = "3")]
  pub version: u32,
  #[prost(bytes = "vec", tag = "4")]
  pub payload: Vec<u8>,
}

/// Encodes a concrete command into the erased form used by storage and transport.
pub fn encode_command<C: Command>(command: &C) -> EncodedCommand {
  EncodedCommand {
    name: C::NAME,
    version: C::VERSION,
    payload: command.encode_to_vec(),
    response_name: C::RESPONSE_NAME,
  }
}

/// The application contract: a state type, a command type, and one
/// deterministic apply function.
///
/// `apply` must be a pure fold step: given the same state and command it must
/// always produce the same result. Replay-based rollback depends on this.
pub trait App: Send + Sync + 'static {
  /// Synced state. Must be protobuf-serializable so snapshots can be stored.
  type State: Clone + Default + Message + Send + Sync + 'static;

  /// Application command enum (or any owned command value).
  type Command: Send + 'static;

  /// Queue scope version. Bump this when command/state compatibility breaks:
  /// older and newer queues stay isolated instead of being mixed.
  const SCHEMA_VERSION: u32;

  /// Snapshot cache version. Bump this whenever `apply` semantics or the state
  /// shape change: older snapshots are dropped and state is rebuilt by
  /// replaying the command log through the command upcasters.
  const STATE_VERSION: u32 = 1;

  /// Applies one command to the state. Returning `Err` rejects it locally: it
  /// is neither queued nor persisted.
  fn apply(state: &mut Self::State, command: &Self::Command) -> Result<(), RejectReason>;

  /// Serializes a command into its versioned, named form.
  fn encode(command: &Self::Command) -> EncodedCommand;

  /// Decodes a stored command, dispatching on its stable name and running any
  /// version upcasters.
  fn decode(stored: &StoredCommand) -> Result<Self::Command, CommandError>;
}
