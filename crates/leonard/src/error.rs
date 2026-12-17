use thiserror::Error;

use crate::command::RejectReason;

/// Errors from opening or running the client core.
#[derive(Debug, Error)]
pub enum Error {
  #[error("sqlite error: {0}")]
  Sqlite(#[from] rusqlite::Error),

  #[error("i/o error: {0}")]
  Io(#[from] std::io::Error),

  #[error(
    "database uses Leonard schema version {found}, but this build only supports up to version {supported}"
  )]
  SchemaTooNew { found: i64, supported: i64 },

  #[error("invalid database contents: {0}")]
  Corrupt(String),

  #[error(transparent)]
  Command(#[from] CommandError),

  #[error("could not decode state snapshot: {0}")]
  Snapshot(prost::DecodeError),

  #[error("could not rebuild state at command #{seq} ({command}): {message}")]
  Replay { seq: u64, command: String, message: String },

  #[error("Leonard engine stopped unexpectedly: {0}")]
  EngineStopped(String),

  #[error("persistence failed: {0}")]
  Persistence(String),

  #[error("client configuration error: {0}")]
  Config(String),
}

/// Errors from decoding a stored or received command.
#[derive(Debug, Error)]
pub enum CommandError {
  #[error("unknown command name `{name}`")]
  UnknownCommand { name: String },

  #[error("command `{name}` version {version} is not supported (current version is {current})")]
  UnsupportedVersion { name: &'static str, version: u32, current: u32 },

  #[error("could not decode command `{name}` version {version}: {source}")]
  Decode {
    name: &'static str,
    version: u32,
    #[source]
    source: prost::DecodeError,
  },
}

/// Errors returned synchronously by [`crate::Client::dispatch`].
#[derive(Debug, Error)]
pub enum DispatchError {
  /// The application's `apply` function refused the command locally.
  #[error("command rejected locally: {0}")]
  Rejected(#[from] RejectReason),

  /// The background engine is no longer running.
  #[error("client engine is not running: {0}")]
  EngineStopped(String),
}
