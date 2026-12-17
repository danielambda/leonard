use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, OptionalExtension, Transaction, params};

use super::{AckUpdate, EntryStatus, LogEntry, NewEntry, Scope, SnapshotRecord};
use crate::DeadLetter;
use crate::command::{CommandId, RejectReason, StoredCommand};
use crate::error::Error;

/// Version of Leonard's own SQLite layout. Bump when adding a migration.
/// A newer library can read older files, never the reverse.
pub(crate) const LIBRARY_SCHEMA_VERSION: i64 = 1;

const META_CURSOR: &str = "server_cursor";
const META_HALTED_BY: &str = "halted_by";

const SCHEMA_V1: &str = r#"
CREATE TABLE commands (
  user_id          TEXT    NOT NULL,
  schema_version   INTEGER NOT NULL,
  seq              INTEGER NOT NULL,
  id               TEXT    NOT NULL,
  name             TEXT    NOT NULL,
  version          INTEGER NOT NULL,
  payload          BLOB    NOT NULL,
  response_name    TEXT    NOT NULL,
  status           TEXT    NOT NULL CHECK (status IN ('pending', 'acked', 'dead')),
  server_position  INTEGER,
  response         BLOB,
  created_at_ms    INTEGER NOT NULL,
  PRIMARY KEY (user_id, schema_version, seq),
  UNIQUE (user_id, schema_version, id)
);

CREATE INDEX commands_scope_status
  ON commands (user_id, schema_version, status, seq);

CREATE TABLE snapshots (
  user_id        TEXT    NOT NULL,
  schema_version INTEGER NOT NULL,
  seq            INTEGER NOT NULL,
  state_version  INTEGER NOT NULL,
  state          BLOB    NOT NULL,
  created_at_ms  INTEGER NOT NULL,
  PRIMARY KEY (user_id, schema_version, seq)
);

CREATE TABLE dead_letters (
  user_id        TEXT    NOT NULL,
  schema_version INTEGER NOT NULL,
  seq            INTEGER NOT NULL,
  id             TEXT    NOT NULL,
  name           TEXT    NOT NULL,
  version        INTEGER NOT NULL,
  payload        BLOB    NOT NULL,
  response_name  TEXT    NOT NULL,
  reason_code    TEXT    NOT NULL,
  reason_message TEXT    NOT NULL,
  failed_at_ms   INTEGER NOT NULL,
  PRIMARY KEY (user_id, schema_version, seq)
);

CREATE TABLE scope_meta (
  user_id        TEXT    NOT NULL,
  schema_version INTEGER NOT NULL,
  key            TEXT    NOT NULL,
  value          TEXT    NOT NULL,
  PRIMARY KEY (user_id, schema_version, key)
);
"#;

pub(crate) fn now_ms() -> u64 {
  SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

fn u64_to_i64(value: u64, what: &str) -> Result<i64, Error> {
  i64::try_from(value)
    .map_err(|_| Error::Corrupt(format!("{what} does not fit in SQLite INTEGER: {value}")))
}

fn i64_to_u64(value: i64, what: &str) -> Result<u64, Error> {
  u64::try_from(value).map_err(|_| Error::Corrupt(format!("{what} is negative: {value}")))
}

fn parse_status(value: &str, seq: u64) -> Result<EntryStatus, Error> {
  EntryStatus::parse(value)
    .ok_or_else(|| Error::Corrupt(format!("unknown command status `{value}` at seq {seq}")))
}

/// SQLite-backed durable log. The sync engine owns one `Store` on its
/// background thread after startup loading has finished.
pub(crate) struct Store {
  conn: Connection,
}

impl Store {
  pub fn open(path: &Path) -> Result<Self, Error> {
    let mut conn = Connection::open(path)?;
    conn.busy_timeout(std::time::Duration::from_secs(5))?;
    conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;")?;
    migrate(&mut conn)?;
    Ok(Self { conn })
  }

  pub fn load_entries(&self, scope: &Scope) -> Result<Vec<LogEntry>, Error> {
    let mut stmt = self.conn.prepare_cached(
      "SELECT seq, id, name, version, payload, response_name, status, server_position, response, created_at_ms
       FROM commands
       WHERE user_id = ?1 AND schema_version = ?2
       ORDER BY seq ASC",
    )?;
    let schema = i64::from(scope.schema_version);
    let rows = stmt.query_map(params![scope.user_id, schema], |row| {
      Ok((
        row.get::<_, i64>(0)?,
        row.get::<_, String>(1)?,
        row.get::<_, String>(2)?,
        row.get::<_, i64>(3)?,
        row.get::<_, Vec<u8>>(4)?,
        row.get::<_, String>(5)?,
        row.get::<_, String>(6)?,
        row.get::<_, Option<i64>>(7)?,
        row.get::<_, Option<Vec<u8>>>(8)?,
        row.get::<_, i64>(9)?,
      ))
    })?;

    let mut entries = Vec::new();
    for row in rows {
      let (
        seq,
        id,
        name,
        version,
        payload,
        response_name,
        status,
        server_position,
        response,
        created,
      ) = row?;
      let seq = i64_to_u64(seq, "command seq")?;
      let version = u32::try_from(version)
        .map_err(|_| Error::Corrupt(format!("invalid command version {version} at seq {seq}")))?;
      let status = parse_status(&status, seq)?;
      let server_position =
        server_position.map(|p| i64_to_u64(p, "server position")).transpose()?;
      entries.push(LogEntry {
        seq,
        id: CommandId::from(id),
        command: StoredCommand { name, version, payload, response_name },
        status,
        server_position,
        response,
        created_at_ms: i64_to_u64(created, "created_at_ms")?,
      });
    }
    Ok(entries)
  }

  pub fn load_dead_letters(&self, scope: &Scope) -> Result<Vec<DeadLetter>, Error> {
    let mut stmt = self.conn.prepare_cached(
      "SELECT seq, id, name, version, payload, response_name, reason_code, reason_message, failed_at_ms
       FROM dead_letters
       WHERE user_id = ?1 AND schema_version = ?2
       ORDER BY seq ASC",
    )?;
    let schema = i64::from(scope.schema_version);
    let rows = stmt.query_map(params![scope.user_id, schema], |row| {
      Ok((
        row.get::<_, i64>(0)?,
        row.get::<_, String>(1)?,
        row.get::<_, String>(2)?,
        row.get::<_, i64>(3)?,
        row.get::<_, Vec<u8>>(4)?,
        row.get::<_, String>(5)?,
        row.get::<_, String>(6)?,
        row.get::<_, String>(7)?,
        row.get::<_, i64>(8)?,
      ))
    })?;

    let mut letters = Vec::new();
    for row in rows {
      let (seq, id, name, version, payload, response_name, code, message, failed_at) = row?;
      let seq = i64_to_u64(seq, "dead letter seq")?;
      let version = u32::try_from(version).map_err(|_| {
        Error::Corrupt(format!("invalid dead letter version {version} at seq {seq}"))
      })?;
      letters.push(DeadLetter {
        seq,
        id: CommandId::from(id),
        command: StoredCommand { name, version, payload, response_name },
        reason: RejectReason::new(code, message),
        failed_at_ms: i64_to_u64(failed_at, "failed_at_ms")?,
      });
    }
    Ok(letters)
  }

  pub fn get_cursor(&self, scope: &Scope) -> Result<u64, Error> {
    let raw: Option<String> = self
      .conn
      .prepare_cached(
        "SELECT value FROM scope_meta WHERE user_id = ?1 AND schema_version = ?2 AND key = ?3",
      )?
      .query_row(params![scope.user_id, i64::from(scope.schema_version), META_CURSOR], |row| {
        row.get(0)
      })
      .optional()?;
    match raw {
      None => Ok(0),
      Some(value) => {
        value.parse::<u64>().map_err(|_| Error::Corrupt(format!("invalid server cursor `{value}`")))
      }
    }
  }

  /// Command id that paused the queue under `FailurePolicy::Halt`, if any.
  pub fn get_halted_by(&self, scope: &Scope) -> Result<Option<CommandId>, Error> {
    let raw: Option<String> = self
      .conn
      .prepare_cached(
        "SELECT value FROM scope_meta WHERE user_id = ?1 AND schema_version = ?2 AND key = ?3",
      )?
      .query_row(params![scope.user_id, i64::from(scope.schema_version), META_HALTED_BY], |row| {
        row.get(0)
      })
      .optional()?;
    Ok(raw.map(CommandId::from))
  }

  /// Clears a persisted queue halt. Used when the host resumes the queue.
  pub fn clear_halted_by(&mut self, scope: &Scope) -> Result<(), Error> {
    self.conn.execute(
      "DELETE FROM scope_meta WHERE user_id = ?1 AND schema_version = ?2 AND key = ?3",
      params![scope.user_id, i64::from(scope.schema_version), META_HALTED_BY],
    )?;
    Ok(())
  }

  /// Latest snapshot for `state_version` with `seq < before_seq` (or any seq
  /// when `before_seq` is `None`).
  pub fn load_latest_snapshot(
    &self,
    scope: &Scope,
    state_version: u32,
    before_seq: Option<u64>,
  ) -> Result<Option<SnapshotRecord>, Error> {
    let before = before_seq.map(|seq| u64_to_i64(seq, "snapshot boundary")).transpose()?;
    let row = self
      .conn
      .prepare_cached(
        "SELECT seq, state_version, state
         FROM snapshots
         WHERE user_id = ?1 AND schema_version = ?2 AND state_version = ?3
           AND (?4 IS NULL OR seq < ?4)
         ORDER BY seq DESC
         LIMIT 1",
      )?
      .query_row(
        params![scope.user_id, i64::from(scope.schema_version), i64::from(state_version), before],
        |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, Vec<u8>>(2)?)),
      )
      .optional()?;
    let Some((seq, version, state)) = row else {
      return Ok(None);
    };
    let seq = i64_to_u64(seq, "snapshot seq")?;
    let version = u32::try_from(version)
      .map_err(|_| Error::Corrupt(format!("invalid snapshot state version {version}")))?;
    Ok(Some(SnapshotRecord { seq, state_version: version, state }))
  }

  pub fn has_stale_snapshots(&self, scope: &Scope, state_version: u32) -> Result<bool, Error> {
    let exists: i64 = self
      .conn
      .prepare_cached(
        "SELECT EXISTS(
         SELECT 1 FROM snapshots
         WHERE user_id = ?1 AND schema_version = ?2 AND state_version != ?3
       )",
      )?
      .query_row(
        params![scope.user_id, i64::from(scope.schema_version), i64::from(state_version)],
        |row| row.get(0),
      )?;
    Ok(exists != 0)
  }

  /// Replaces every snapshot in the scope with `snapshot`, if any. Used after
  /// dropping stale snapshots on an app update.
  pub fn reset_snapshots(
    &mut self,
    scope: &Scope,
    snapshot: Option<&SnapshotRecord>,
  ) -> Result<(), Error> {
    let tx = self.conn.transaction()?;
    delete_all_snapshots(&tx, scope)?;
    if let Some(snapshot) = snapshot {
      insert_snapshot(&tx, scope, snapshot, now_ms())?;
    }
    tx.commit()?;
    Ok(())
  }

  /// Persists a batch of freshly dispatched commands and their attached
  /// snapshots in one transaction.
  pub fn persist_commands(&mut self, scope: &Scope, batch: &[NewEntry]) -> Result<(), Error> {
    if batch.is_empty() {
      return Ok(());
    }
    let tx = self.conn.transaction()?;
    let schema = i64::from(scope.schema_version);
    {
      let mut insert_command = tx.prepare_cached(
        "INSERT INTO commands
           (user_id, schema_version, seq, id, name, version, payload, response_name, status, created_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'pending', ?9)",
      )?;
      for item in batch {
        let e = &item.entry;
        insert_command.execute(params![
          scope.user_id,
          schema,
          u64_to_i64(e.seq, "command seq")?,
          e.id.as_str(),
          e.command.name,
          i64::from(e.command.version),
          e.command.payload,
          e.command.response_name,
          u64_to_i64(e.created_at_ms, "created_at_ms")?,
        ])?;
        if let Some(snapshot) = &item.snapshot {
          insert_snapshot(&tx, scope, snapshot, e.created_at_ms)?;
        }
      }
    }
    tx.commit()?;
    Ok(())
  }

  /// Marks commands acknowledged and advances the stored server cursor.
  pub fn persist_acked(
    &mut self,
    scope: &Scope,
    acks: &[AckUpdate],
    cursor: u64,
  ) -> Result<(), Error> {
    let tx = self.conn.transaction()?;
    {
      let mut update = tx.prepare_cached(
        "UPDATE commands
         SET status = 'acked', server_position = ?4, response = ?5
         WHERE user_id = ?1 AND schema_version = ?2 AND seq = ?3",
      )?;
      for ack in acks {
        update.execute(params![
          scope.user_id,
          i64::from(scope.schema_version),
          u64_to_i64(ack.seq, "command seq")?,
          ack.server_position.map(|p| u64_to_i64(p, "server position")).transpose()?,
          ack.response,
        ])?;
      }
    }
    set_cursor(&tx, scope, cursor)?;
    tx.commit()?;
    Ok(())
  }

  /// Persists a rejection atomically: marks commands dead, writes dead
  /// letters, drops every snapshot at or after the earliest rejected command,
  /// writes the replayed snapshot, advances the server cursor, and records a
  /// queue halt when `halted_by` is set.
  ///
  /// `rebuilt_snapshot.seq` is the highest log sequence after replay, so it may
  /// be `>= deleted_snapshots_from`; it is inserted after the delete.
  pub fn persist_rejections(
    &mut self,
    scope: &Scope,
    dead: &[DeadLetter],
    rebuilt_snapshot: Option<&SnapshotRecord>,
    deleted_snapshots_from: u64,
    cursor: u64,
    halted_by: Option<&CommandId>,
  ) -> Result<(), Error> {
    let tx = self.conn.transaction()?;
    let schema = i64::from(scope.schema_version);
    {
      let mut mark_dead = tx.prepare_cached(
        "UPDATE commands SET status = 'dead'
         WHERE user_id = ?1 AND schema_version = ?2 AND seq = ?3",
      )?;
      let mut insert_dead = tx.prepare_cached(
        "INSERT OR REPLACE INTO dead_letters
           (user_id, schema_version, seq, id, name, version, payload, response_name,
            reason_code, reason_message, failed_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
      )?;
      for letter in dead {
        mark_dead.execute(params![
          scope.user_id,
          schema,
          u64_to_i64(letter.seq, "dead letter seq")?,
        ])?;
        insert_dead.execute(params![
          scope.user_id,
          schema,
          u64_to_i64(letter.seq, "dead letter seq")?,
          letter.id.as_str(),
          letter.command.name,
          i64::from(letter.command.version),
          letter.command.payload,
          letter.command.response_name,
          letter.reason.code,
          letter.reason.message,
          u64_to_i64(letter.failed_at_ms, "failed_at_ms")?,
        ])?;
      }
    }
    tx.execute(
      "DELETE FROM snapshots WHERE user_id = ?1 AND schema_version = ?2 AND seq >= ?3",
      params![
        scope.user_id,
        schema,
        u64_to_i64(deleted_snapshots_from, "snapshot delete boundary")?
      ],
    )?;
    if let Some(snapshot) = rebuilt_snapshot {
      insert_snapshot(&tx, scope, snapshot, now_ms())?;
    }
    set_cursor(&tx, scope, cursor)?;
    if let Some(command_id) = halted_by {
      set_meta(&tx, scope, META_HALTED_BY, command_id.as_str())?;
    }
    tx.commit()?;
    Ok(())
  }
}

fn migrate(conn: &mut Connection) -> Result<(), Error> {
  let version: i64 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
  if version > LIBRARY_SCHEMA_VERSION {
    return Err(Error::SchemaTooNew { found: version, supported: LIBRARY_SCHEMA_VERSION });
  }
  if version < 1 {
    let tx = conn.transaction()?;
    tx.execute_batch(SCHEMA_V1)?;
    tx.pragma_update(None, "user_version", 1)?;
    tx.commit()?;
  }
  // Future migrations: `for next in (version + 1)..=LIBRARY_SCHEMA_VERSION { ... }`.
  Ok(())
}

fn insert_snapshot(
  tx: &Transaction<'_>,
  scope: &Scope,
  snapshot: &SnapshotRecord,
  created_at_ms: u64,
) -> Result<(), Error> {
  tx.prepare_cached(
    "INSERT OR REPLACE INTO snapshots
       (user_id, schema_version, seq, state_version, state, created_at_ms)
     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
  )?
  .execute(params![
    scope.user_id,
    i64::from(scope.schema_version),
    u64_to_i64(snapshot.seq, "snapshot seq")?,
    i64::from(snapshot.state_version),
    snapshot.state,
    u64_to_i64(created_at_ms, "created_at_ms")?,
  ])?;
  Ok(())
}

fn delete_all_snapshots(tx: &Transaction<'_>, scope: &Scope) -> Result<(), Error> {
  tx.execute(
    "DELETE FROM snapshots WHERE user_id = ?1 AND schema_version = ?2",
    params![scope.user_id, i64::from(scope.schema_version)],
  )?;
  Ok(())
}

fn set_cursor(tx: &Transaction<'_>, scope: &Scope, cursor: u64) -> Result<(), Error> {
  set_meta(tx, scope, META_CURSOR, &cursor.to_string())
}

fn set_meta(tx: &Transaction<'_>, scope: &Scope, key: &str, value: &str) -> Result<(), Error> {
  tx.prepare_cached(
    "INSERT INTO scope_meta (user_id, schema_version, key, value)
     VALUES (?1, ?2, ?3, ?4)
     ON CONFLICT(user_id, schema_version, key) DO UPDATE SET value = excluded.value",
  )?
  .execute(params![scope.user_id, i64::from(scope.schema_version), key, value])?;
  Ok(())
}
