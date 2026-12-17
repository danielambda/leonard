//! # Leonard
//!
//! Leonard is the client-side core of an offline-first state library. It keeps
//! synced state in memory, persists every command to SQLite, queues commands
//! for a server, and rolls back by snapshot-and-replay when the server rejects
//! a command.
//!
//! The application supplies three things:
//!
//! 1. A synced state type (a protobuf message).
//! 2. A typed command type, usually an enum of command structs implementing
//!    [`Command`].
//! 3. A deterministic apply function, wired up through [`App`].
//!
//! Everything else — sequencing, the durable queue, batching, retries,
//! snapshots, connectivity counters, dead letters, and replay — is handled
//! here.
//!
//! ```no_run
//! use leonard::{App, Client, Command, EncodedCommand, RejectReason, StoredCommand};
//! use leonard::prost::Message;
//!
//! #[derive(Clone, PartialEq, Message)]
//! struct Counter { #[prost(int64, tag = "1")] value: i64 }
//!
//! #[derive(Clone, PartialEq, Message)]
//! struct Add { #[prost(int64, tag = "1")] amount: i64 }
//!
//! #[derive(Clone, PartialEq, Message)]
//! struct Added {}
//!
//! impl Command for Add {
//!   const NAME: &'static str = "counter.add";
//!   const RESPONSE_NAME: &'static str = "counter.added";
//!   type Response = Added;
//! }
//!
//! enum CounterCommand { Add(Add) }
//!
//! struct CounterApp;
//! impl App for CounterApp {
//!   type State = Counter;
//!   type Command = CounterCommand;
//!   const SCHEMA_VERSION: u32 = 1;
//!   fn apply(state: &mut Counter, command: &CounterCommand) -> Result<(), RejectReason> {
//!     match command { CounterCommand::Add(add) => state.value += add.amount }
//!     Ok(())
//!   }
//!   fn encode(command: &CounterCommand) -> EncodedCommand {
//!     match command { CounterCommand::Add(add) => leonard::encode_command(add) }
//!   }
//!   fn decode(stored: &StoredCommand) -> Result<CounterCommand, leonard::CommandError> {
//!     match stored.name.as_str() {
//!       Add::NAME => Ok(CounterCommand::Add(Add::upcast(stored.version, &stored.payload)?)),
//!       name => Err(leonard::CommandError::UnknownCommand { name: name.to_owned() }),
//!     }
//!   }
//! }
//!
//! let client = Client::<CounterApp>::builder().user("alice").open()?;
//! client.dispatch(CounterCommand::Add(Add { amount: 3 })).unwrap();
//! assert_eq!(client.state().value, 3);
//! # Ok::<(), leonard::Error>(())
//! ```

mod client;
pub mod command;
mod engine;
mod error;
mod local;
pub mod status;
mod storage;
pub mod transport;

pub use client::{Client, ClientBuilder, Subscription};
pub use command::{
  App, Command, CommandEnvelope, CommandId, EncodedCommand, RejectReason, StoredCommand,
  encode_command,
};
pub use error::{CommandError, DispatchError, Error};
pub use local::{LocalState, LocalSubscription};
pub use prost;
pub use status::{ClientEvent, DeadLetter, FailurePolicy, RejectionNotice, SyncStatus};
pub use transport::{
  BatchRequest, BatchResponse, CommandOutcome, CommandResult, OutboundCommand, ResponsePayload,
  RetryPolicy, Transport, TransportError,
};
