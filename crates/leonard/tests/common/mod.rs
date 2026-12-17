#![allow(dead_code)]

use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use leonard::prost::Message;
use leonard::transport::{BatchRequest, BatchResponse, OutboundCommand};
use leonard::{
  App, Command, CommandError, CommandId, CommandOutcome, CommandResult, EncodedCommand,
  RejectReason, RetryPolicy, StoredCommand, Transport, TransportError, encode_command,
};

/// A tiny key/value state used to exercise the core without the to-do domain.
#[derive(Clone, PartialEq, Message)]
pub struct TestState {
  #[prost(message, repeated, tag = "1")]
  pub entries: Vec<TestEntry>,
}

impl TestState {
  pub fn get(&self, key: &str) -> Option<i64> {
    self.entries.iter().find(|entry| entry.key == key).map(|entry| entry.value)
  }

  pub fn set(&mut self, key: &str, value: i64) {
    if let Some(entry) = self.entries.iter_mut().find(|entry| entry.key == key) {
      entry.value = value;
    } else {
      self.entries.push(TestEntry { key: key.to_owned(), value });
    }
  }
}

#[derive(Clone, PartialEq, Message)]
pub struct TestEntry {
  #[prost(string, tag = "1")]
  pub key: String,
  #[prost(int64, tag = "2")]
  pub value: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct Put {
  #[prost(string, tag = "1")]
  pub key: String,
  #[prost(int64, tag = "2")]
  pub value: i64,
}

impl Command for Put {
  const NAME: &'static str = "test.put";
  const RESPONSE_NAME: &'static str = "test.put_ok";
  type Response = ValueResponse;
}

#[derive(Clone, PartialEq, Message)]
pub struct Add {
  #[prost(string, tag = "1")]
  pub key: String,
  #[prost(int64, tag = "2")]
  pub delta: i64,
}

impl Command for Add {
  const NAME: &'static str = "test.add";
  const RESPONSE_NAME: &'static str = "test.add_ok";
  type Response = ValueResponse;
}

#[derive(Clone, PartialEq, Message)]
pub struct Remove {
  #[prost(string, tag = "1")]
  pub key: String,
}

impl Command for Remove {
  const NAME: &'static str = "test.remove";
  const RESPONSE_NAME: &'static str = "test.remove_ok";
  type Response = KeyResponse;
}

#[derive(Clone, PartialEq, Message)]
pub struct ValueResponse {
  #[prost(string, tag = "1")]
  pub key: String,
  #[prost(int64, tag = "2")]
  pub value: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct KeyResponse {
  #[prost(string, tag = "1")]
  pub key: String,
}

#[derive(Debug, Clone, PartialEq)]
pub enum TestCommand {
  Put(Put),
  Add(Add),
  Remove(Remove),
}

pub struct TestApp;

impl App for TestApp {
  type State = TestState;
  type Command = TestCommand;
  const SCHEMA_VERSION: u32 = 1;
  const STATE_VERSION: u32 = 1;

  fn apply(state: &mut TestState, command: &TestCommand) -> Result<(), RejectReason> {
    apply_test(state, command)
  }

  fn encode(command: &TestCommand) -> EncodedCommand {
    encode_test(command)
  }

  fn decode(stored: &StoredCommand) -> Result<TestCommand, CommandError> {
    decode_test(stored)
  }
}

/// Same data model, next queue schema. Used to prove scopes are isolated.
pub struct TestAppSchema2;

impl App for TestAppSchema2 {
  type State = TestState;
  type Command = TestCommand;
  const SCHEMA_VERSION: u32 = 2;
  const STATE_VERSION: u32 = 1;

  fn apply(state: &mut TestState, command: &TestCommand) -> Result<(), RejectReason> {
    apply_test(state, command)
  }

  fn encode(command: &TestCommand) -> EncodedCommand {
    encode_test(command)
  }

  fn decode(stored: &StoredCommand) -> Result<TestCommand, CommandError> {
    decode_test(stored)
  }
}

pub fn apply_test(state: &mut TestState, command: &TestCommand) -> Result<(), RejectReason> {
  match command {
    TestCommand::Put(cmd) => {
      if cmd.key.is_empty() {
        return Err(RejectReason::new("test.empty_key", "key must not be empty"));
      }
      state.set(&cmd.key, cmd.value);
    }
    TestCommand::Add(cmd) => {
      if cmd.key.is_empty() {
        return Err(RejectReason::new("test.empty_key", "key must not be empty"));
      }
      if cmd.delta == 0 {
        return Err(RejectReason::new("test.zero_delta", "delta must not be zero"));
      }
      let current = state.get(&cmd.key).unwrap_or(0);
      state.set(&cmd.key, current + cmd.delta);
    }
    TestCommand::Remove(cmd) => {
      let before = state.entries.len();
      state.entries.retain(|entry| entry.key != cmd.key);
      if state.entries.len() == before {
        return Err(RejectReason::new("test.missing_key", "key does not exist"));
      }
    }
  }
  Ok(())
}

pub fn encode_test(command: &TestCommand) -> EncodedCommand {
  match command {
    TestCommand::Put(cmd) => encode_command(cmd),
    TestCommand::Add(cmd) => encode_command(cmd),
    TestCommand::Remove(cmd) => encode_command(cmd),
  }
}

pub fn decode_test(stored: &StoredCommand) -> Result<TestCommand, CommandError> {
  match stored.name.as_str() {
    Put::NAME => Ok(TestCommand::Put(Put::upcast(stored.version, &stored.payload)?)),
    Add::NAME => Ok(TestCommand::Add(Add::upcast(stored.version, &stored.payload)?)),
    Remove::NAME => Ok(TestCommand::Remove(Remove::upcast(stored.version, &stored.payload)?)),
    other => Err(CommandError::UnknownCommand { name: other.to_owned() }),
  }
}

pub fn put(key: &str, value: i64) -> TestCommand {
  TestCommand::Put(Put { key: key.to_owned(), value })
}

pub fn add(key: &str, delta: i64) -> TestCommand {
  TestCommand::Add(Add { key: key.to_owned(), delta })
}

pub fn command_from_outbound(outbound: &OutboundCommand) -> TestCommand {
  decode_test(&StoredCommand {
    name: outbound.name.clone(),
    version: outbound.version,
    payload: outbound.payload.clone(),
    response_name: outbound.response_name.clone(),
  })
  .expect("test transport received a command it could decode")
}

type Handler = Box<dyn FnMut(&BatchRequest, usize) -> Result<BatchResponse, TransportError> + Send>;

/// Test transport that records every request (including failed attempts) and
/// notifies a probe for each attempt.
pub struct RecordingTransport {
  handler: Handler,
  requests: Arc<Mutex<Vec<BatchRequest>>>,
  seen_tx: Sender<BatchRequest>,
}

pub struct TransportProbe {
  pub requests: Arc<Mutex<Vec<BatchRequest>>>,
  pub seen_rx: Receiver<BatchRequest>,
}

impl TransportProbe {
  pub fn requests(&self) -> Vec<BatchRequest> {
    self.requests.lock().expect("requests lock poisoned").clone()
  }

  pub fn next_request(&self, timeout: Duration) -> BatchRequest {
    self.seen_rx.recv_timeout(timeout).expect("timed out waiting for transport attempt")
  }
}

pub fn recording_transport(
  handler: impl FnMut(&BatchRequest, usize) -> Result<BatchResponse, TransportError> + Send + 'static,
) -> (RecordingTransport, TransportProbe) {
  let requests = Arc::new(Mutex::new(Vec::new()));
  let (seen_tx, seen_rx) = mpsc::channel();
  (
    RecordingTransport { handler: Box::new(handler), requests: Arc::clone(&requests), seen_tx },
    TransportProbe { requests, seen_rx },
  )
}

impl Transport for RecordingTransport {
  fn send(&mut self, batch: BatchRequest) -> Result<BatchResponse, TransportError> {
    let call_index = {
      let mut requests = self.requests.lock().expect("requests lock poisoned");
      requests.push(batch.clone());
      requests.len() - 1
    };
    let _ = self.seen_tx.send(batch.clone());
    (self.handler)(&batch, call_index)
  }
}

/// Fake server: accepts everything, assigning increasing positions.
pub fn accept_all(
  batch: &BatchRequest,
  call_index: usize,
) -> Result<BatchResponse, TransportError> {
  let mut position = call_index as u64 * 1000;
  let results = batch
    .commands
    .iter()
    .map(|command| {
      position += 1;
      CommandResult {
        id: command.id.clone(),
        outcome: CommandOutcome::Accepted { server_position: Some(position), response: None },
      }
    })
    .collect();
  Ok(BatchResponse { results })
}

/// Fake server that rejects any `Add` for one of `bad_keys`. When the client
/// asks to halt on failure it stops at the first rejection and omits later
/// commands, matching the server contract described in
/// `leonard-server/README.md`.
pub fn reject_keys(batch: &BatchRequest, call_index: usize, bad_keys: &[&str]) -> BatchResponse {
  let mut position = call_index as u64 * 1000;
  let mut results = Vec::new();
  for command in &batch.commands {
    let decoded = command_from_outbound(command);
    if let TestCommand::Add(add) = &decoded
      && bad_keys.contains(&add.key.as_str())
    {
      results.push(CommandResult {
        id: command.id.clone(),
        outcome: CommandOutcome::Rejected {
          reason: RejectReason::new("test.rejected", format!("server rejects key `{}`", add.key)),
        },
      });
      if batch.halt_on_failure {
        break;
      }
      continue;
    }
    position += 1;
    results.push(CommandResult {
      id: command.id.clone(),
      outcome: CommandOutcome::Accepted { server_position: Some(position), response: None },
    });
  }
  BatchResponse { results }
}

pub fn reject_key(batch: &BatchRequest, call_index: usize, bad_key: &str) -> BatchResponse {
  reject_keys(batch, call_index, &[bad_key])
}

pub fn accept_with_responses(
  batch: &BatchRequest,
  call_index: usize,
) -> Result<BatchResponse, TransportError> {
  let mut position = call_index as u64 * 1000;
  let results = batch
    .commands
    .iter()
    .map(|command| {
      position += 1;
      let payload = match command_from_outbound(command) {
        TestCommand::Put(cmd) => Some(leonard::ResponsePayload {
          name: Put::RESPONSE_NAME.to_owned(),
          payload: ValueResponse { key: cmd.key, value: cmd.value }.encode_to_vec(),
        }),
        TestCommand::Add(cmd) => Some(leonard::ResponsePayload {
          name: Add::RESPONSE_NAME.to_owned(),
          payload: ValueResponse { key: cmd.key, value: cmd.delta }.encode_to_vec(),
        }),
        TestCommand::Remove(cmd) => Some(leonard::ResponsePayload {
          name: Remove::RESPONSE_NAME.to_owned(),
          payload: KeyResponse { key: cmd.key }.encode_to_vec(),
        }),
      };
      CommandResult {
        id: command.id.clone(),
        outcome: CommandOutcome::Accepted { server_position: Some(position), response: payload },
      }
    })
    .collect();
  Ok(BatchResponse { results })
}

pub fn wait_until(mut predicate: impl FnMut() -> bool, timeout: Duration) -> bool {
  let deadline = Instant::now() + timeout;
  loop {
    if predicate() {
      return true;
    }
    if Instant::now() >= deadline {
      return false;
    }
    thread::sleep(Duration::from_millis(5));
  }
}

pub fn fast_retry() -> RetryPolicy {
  RetryPolicy {
    base_delay: Duration::from_millis(10),
    max_delay: Duration::from_millis(40),
    max_batch: 32,
  }
}

pub fn command_id(prefix: &str) -> CommandId {
  CommandId::from(prefix.to_owned())
}
