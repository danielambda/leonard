mod common;

use std::time::Duration;

use leonard::prost::Message;
use leonard::{
  App, Client, Command, CommandError, EncodedCommand, RejectReason, StoredCommand, encode_command,
};
use rusqlite::Connection;

mod v1 {
  use leonard::prost::Message;
  use leonard::{Command, CommandError};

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
    type Response = super::ValueResponse;
  }

  pub fn decode(bytes: &[u8]) -> Result<Put, CommandError> {
    Put::decode(bytes).map_err(|source| CommandError::Decode {
      name: Put::NAME,
      version: Put::VERSION,
      source,
    })
  }
}

#[derive(Clone, PartialEq, Message)]
pub struct V1State {
  #[prost(message, repeated, tag = "1")]
  pub entries: Vec<V1Entry>,
}

#[derive(Clone, PartialEq, Message)]
pub struct V1Entry {
  #[prost(string, tag = "1")]
  pub key: String,
  #[prost(int64, tag = "2")]
  pub value: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct ValueResponse {
  #[prost(string, tag = "1")]
  pub key: String,
}

struct V1App;

impl App for V1App {
  type State = V1State;
  type Command = v1::Put;
  const SCHEMA_VERSION: u32 = 1;
  const STATE_VERSION: u32 = 1;

  fn apply(state: &mut V1State, command: &v1::Put) -> Result<(), RejectReason> {
    state.entries.push(V1Entry { key: command.key.clone(), value: command.value });
    Ok(())
  }

  fn encode(command: &v1::Put) -> EncodedCommand {
    encode_command(command)
  }

  fn decode(stored: &StoredCommand) -> Result<v1::Put, CommandError> {
    if stored.name != v1::Put::NAME {
      return Err(CommandError::UnknownCommand { name: stored.name.clone() });
    }
    v1::decode(&stored.payload)
  }
}

// ---------------------------------------------------------------------------
// Version 2: the command grows a `note` field and the state grows a matching
// `note`. Old commands are upcast on read; old snapshots are dropped because
// STATE_VERSION changed and state is rebuilt from the log.
// ---------------------------------------------------------------------------

#[derive(Clone, PartialEq, Message)]
pub struct V2State {
  #[prost(message, repeated, tag = "1")]
  pub entries: Vec<V2Entry>,
}

#[derive(Clone, PartialEq, Message)]
pub struct V2Entry {
  #[prost(string, tag = "1")]
  pub key: String,
  #[prost(int64, tag = "2")]
  pub value: i64,
  #[prost(string, tag = "3")]
  pub note: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct V2Put {
  #[prost(string, tag = "1")]
  pub key: String,
  #[prost(int64, tag = "2")]
  pub value: i64,
  #[prost(string, tag = "3")]
  pub note: String,
}

impl Command for V2Put {
  const NAME: &'static str = "test.put";
  const VERSION: u32 = 2;
  const RESPONSE_NAME: &'static str = "test.put_ok";
  type Response = ValueResponse;

  fn upcast(version: u32, bytes: &[u8]) -> Result<Self, CommandError> {
    match version {
      1 => {
        let old = v1::decode(bytes)?;
        Ok(V2Put { key: old.key, value: old.value, note: "migrated".to_owned() })
      }
      version if version == Self::VERSION => V2Put::decode(bytes)
        .map_err(|source| CommandError::Decode { name: Self::NAME, version, source }),
      version => {
        Err(CommandError::UnsupportedVersion { name: Self::NAME, version, current: Self::VERSION })
      }
    }
  }
}

struct V2App;

impl App for V2App {
  type State = V2State;
  type Command = V2Put;
  const SCHEMA_VERSION: u32 = 1;
  const STATE_VERSION: u32 = 2;

  fn apply(state: &mut V2State, command: &V2Put) -> Result<(), RejectReason> {
    state.entries.push(V2Entry {
      key: command.key.clone(),
      value: command.value,
      note: command.note.clone(),
    });
    Ok(())
  }

  fn encode(command: &V2Put) -> EncodedCommand {
    encode_command(command)
  }

  fn decode(stored: &StoredCommand) -> Result<V2Put, CommandError> {
    if stored.name != V2Put::NAME {
      return Err(CommandError::UnknownCommand { name: stored.name.clone() });
    }
    V2Put::upcast(stored.version, &stored.payload)
  }
}

#[test]
fn old_command_versions_are_upcast_on_read_and_stored_bytes_are_never_rewritten() {
  let dir = tempfile::tempdir().unwrap();
  let database = dir.path().join("upgrade.sqlite");
  let old_payload = v1::Put { key: "a".to_owned(), value: 1 }.encode_to_vec();

  {
    let client = Client::<V1App>::builder()
      .database(&database)
      .user("alice")
      .snapshot_interval(1)
      .batch_linger(Duration::from_millis(5))
      .open()
      .unwrap();
    client.dispatch(v1::Put { key: "a".to_owned(), value: 1 }).unwrap();
    client.flush().unwrap();
  }

  // Check the v1 snapshot really exists before the upgrade.
  {
    let conn = Connection::open(&database).unwrap();
    let versions: Vec<i64> = conn
      .prepare("SELECT state_version FROM snapshots WHERE user_id = 'alice' AND schema_version = 1")
      .unwrap()
      .query_map([], |row| row.get(0))
      .unwrap()
      .map(Result::unwrap)
      .collect();
    assert_eq!(versions, vec![1]);
  }

  {
    let client = Client::<V2App>::builder().database(&database).user("alice").open().unwrap();
    let state = client.state();
    assert_eq!(state.entries.len(), 1);
    assert_eq!(
      state.entries[0],
      V2Entry { key: "a".to_owned(), value: 1, note: "migrated".to_owned() }
    );

    // The state was rebuilt through the upcaster, and the stale snapshot was
    // replaced with a v2 snapshot at the same sequence.
    let conn = Connection::open(&database).unwrap();
    let snapshots: Vec<(i64, i64)> = conn
      .prepare("SELECT seq, state_version FROM snapshots WHERE user_id = 'alice' AND schema_version = 1 ORDER BY seq")
      .unwrap()
      .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
      .unwrap()
      .map(Result::unwrap)
      .collect();
    assert_eq!(snapshots, vec![(1, 2)]);

    // New commands use the new version.
    client.dispatch(V2Put { key: "b".to_owned(), value: 2, note: "fresh".to_owned() }).unwrap();
    client.flush().unwrap();
  }

  let conn = Connection::open(&database).unwrap();
  let rows: Vec<(i64, i64, Vec<u8>)> = conn
    .prepare("SELECT seq, version, payload FROM commands WHERE user_id = 'alice' AND schema_version = 1 ORDER BY seq")
    .unwrap()
    .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
    .unwrap()
    .map(Result::unwrap)
    .collect();
  assert_eq!(rows.len(), 2);
  assert_eq!(rows[0].0, 1);
  assert_eq!(rows[0].1, 1, "old command stays stored at version 1");
  assert_eq!(rows[0].2, old_payload, "old payload bytes are untouched");
  assert_eq!(rows[1].1, 2, "new command is stored at version 2");

  // Full reopen reads both versions through the upcaster.
  let client = Client::<V2App>::builder().database(&database).user("alice").open().unwrap();
  assert_eq!(
    client.state().entries,
    vec![
      V2Entry { key: "a".to_owned(), value: 1, note: "migrated".to_owned() },
      V2Entry { key: "b".to_owned(), value: 2, note: "fresh".to_owned() },
    ]
  );
}
