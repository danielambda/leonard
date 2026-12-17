use std::collections::VecDeque;
use std::marker::PhantomData;
use std::path::PathBuf;
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex, Weak};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use prost::Message;

use crate::command::{App, CommandId};
use crate::engine::{Engine, EngineMsg, replay};
use crate::error::{DispatchError, Error};
use crate::status::{ClientEvent, DeadLetter, FailurePolicy, RejectionNotice, SyncStatus};
use crate::storage::sqlite::{Store, now_ms};
use crate::storage::{EntryStatus, LogEntry, NewEntry, Scope, SnapshotRecord};
use crate::transport::{RetryPolicy, Transport};

pub(crate) type Subscriber<A> = Arc<dyn Fn(&<A as App>::State, &SyncStatus) + Send + Sync>;

const MAX_EVENT_BUFFER: usize = 256;

/// State guarded by the client mutex. The state itself is behind an `Arc`, so
/// reads clone a pointer and never wait for storage or the network.
pub(crate) struct Shared<A: App> {
  pub state: Arc<A::State>,
  pub status: SyncStatus,
  pub subscribers: Vec<(u64, Subscriber<A>)>,
  pub next_subscriber_id: u64,
  pub next_seq: u64,
  pub dead_letters: Vec<DeadLetter>,
  pub events: VecDeque<ClientEvent>,
}

impl<A: App> Shared<A> {
  pub fn push_event(&mut self, event: ClientEvent) {
    if self.events.len() >= MAX_EVENT_BUFFER {
      self.events.pop_front();
    }
    self.events.push_back(event);
  }
}

pub(crate) struct Inner<A: App> {
  pub shared: Mutex<Shared<A>>,
  pub tx: Sender<EngineMsg>,
}

/// Clones the current state and status, releases the lock, then invokes every
/// subscriber.
///
/// Callbacks run on the thread that triggered the change: the caller's thread
/// for `dispatch`/`set_online`, and the engine thread for acks, rejections,
/// rollbacks, and fatal errors. Because the client lock is not held, reads and
/// `dispatch` are safe from any callback. Callbacks running on the engine
/// thread must not call blocking engine methods (`flush`, `resume`) or drop
/// the last handle to the client; doing so waits for the thread they are
/// running on. Post that work to the UI loop instead.
pub(crate) fn notify<A: App>(inner: &Arc<Inner<A>>) {
  let (state, status, subscribers) = {
    let guard = inner.shared.lock().expect("client state lock poisoned");
    let subscribers: Vec<Subscriber<A>> =
      guard.subscribers.iter().map(|(_, callback)| Arc::clone(callback)).collect();
    (Arc::clone(&guard.state), guard.status.clone(), subscribers)
  };
  for callback in subscribers {
    callback(&state, &status);
  }
}

pub(crate) fn adjust_count(value: &mut usize, delta: isize) {
  if delta >= 0 {
    *value = value.saturating_add(delta as usize);
  } else {
    *value = value.saturating_sub(delta.unsigned_abs());
  }
}

/// Builds a [`Client`]. Defaults are an in-memory database, user `"default"`,
/// no transport (so commands queue up), [`FailurePolicy::Halt`], and the
/// standard retry policy.
pub struct ClientBuilder<A: App> {
  database: PathBuf,
  user_id: String,
  transport: Option<Box<dyn Transport>>,
  failure_policy: FailurePolicy,
  retry: RetryPolicy,
  snapshot_interval: u64,
  batch_linger: Duration,
  _app: PhantomData<fn() -> A>,
}

impl<A: App> Default for ClientBuilder<A> {
  fn default() -> Self {
    Self {
      database: PathBuf::from(":memory:"),
      user_id: "default".to_owned(),
      transport: None,
      failure_policy: FailurePolicy::Halt,
      retry: RetryPolicy::default(),
      snapshot_interval: 32,
      batch_linger: Duration::from_millis(5),
      _app: PhantomData,
    }
  }
}

impl<A: App> ClientBuilder<A> {
  /// Path to the SQLite file. Use `:memory:` (the default) for ephemeral use.
  pub fn database(mut self, path: impl Into<PathBuf>) -> Self {
    self.database = path.into();
    self
  }

  /// User scope. A second user on the same device never sees the first user's
  /// commands, snapshots, dead letters, or server cursor.
  pub fn user(mut self, user_id: impl Into<String>) -> Self {
    self.user_id = user_id.into();
    self
  }

  /// Installs the network transport. Without one the client stays local and
  /// queues commands indefinitely.
  pub fn transport(mut self, transport: impl Transport + 'static) -> Self {
    self.transport = Some(Box::new(transport));
    self
  }

  pub fn failure_policy(mut self, policy: FailurePolicy) -> Self {
    self.failure_policy = policy;
    self
  }

  pub fn retry_policy(mut self, retry: RetryPolicy) -> Self {
    self.retry = retry;
    self
  }

  /// Writes a state snapshot every N commands. Must be at least 1.
  pub fn snapshot_interval(mut self, commands: u64) -> Self {
    self.snapshot_interval = commands;
    self
  }

  /// How long the background writer may batch commands before committing.
  pub fn batch_linger(mut self, linger: Duration) -> Self {
    self.batch_linger = linger;
    self
  }

  pub fn open(self) -> Result<Client<A>, Error> {
    Client::open_with(self)
  }
}

/// Handle to a running offline-first client.
///
/// Cheap reads come from memory. Commands are dispatched optimistically, then
/// persisted and sent in the background. Dropping the client flushes pending
/// writes and stops the engine thread; use [`Client::flush`] to wait for
/// durability without shutting down.
pub struct Client<A: App> {
  pub(crate) inner: Arc<Inner<A>>,
  engine: Mutex<Option<JoinHandle<()>>>,
  snapshot_interval: u64,
}

impl<A: App> Client<A> {
  pub fn builder() -> ClientBuilder<A> {
    ClientBuilder::default()
  }

  fn open_with(builder: ClientBuilder<A>) -> Result<Self, Error> {
    if builder.user_id.is_empty() {
      return Err(Error::Config("user id must not be empty".to_owned()));
    }
    if builder.snapshot_interval == 0 {
      return Err(Error::Config("snapshot interval must be at least 1".to_owned()));
    }
    if builder.retry.max_batch == 0 {
      return Err(Error::Config("retry policy max_batch must be at least 1".to_owned()));
    }
    if builder.retry.base_delay.is_zero() {
      return Err(Error::Config("retry base delay must be greater than zero".to_owned()));
    }

    let scope = Scope { user_id: builder.user_id, schema_version: A::SCHEMA_VERSION };
    let mut store = Store::open(&builder.database)?;

    let entries = store.load_entries(&scope)?;
    let valid_snapshot = store.load_latest_snapshot(&scope, A::STATE_VERSION, None)?;
    let state = replay::<A>(valid_snapshot.as_ref(), &entries, None)?;

    let last_seq = entries.last().map(|entry| entry.seq).unwrap_or(0);
    let has_stale_snapshots = store.has_stale_snapshots(&scope, A::STATE_VERSION)?;
    if (valid_snapshot.is_none() && last_seq > 0) || has_stale_snapshots {
      // State is a fold over commands, so snapshots are only a cache. On an
      // app update we drop stale caches and replace them with one rebuilt from
      // the log through the command upcasters.
      let snapshot = if last_seq > 0 {
        Some(SnapshotRecord {
          seq: last_seq,
          state_version: A::STATE_VERSION,
          state: state.encode_to_vec(),
        })
      } else {
        None
      };
      store.reset_snapshots(&scope, snapshot.as_ref())?;
    }

    let dead_letters = store.load_dead_letters(&scope)?;
    let cursor = store.get_cursor(&scope)?;
    let halted_by = store.get_halted_by(&scope)?;
    let queued = entries.iter().filter(|entry| entry.status == EntryStatus::Pending).count();
    let last_rejection = halted_by.as_ref().and_then(|id| {
      dead_letters.iter().find(|letter| &letter.id == id).map(|letter| RejectionNotice {
        id: letter.id.clone(),
        seq: letter.seq,
        command_name: letter.command.name.clone(),
        reason: letter.reason.clone(),
        queue_halted: true,
      })
    });

    let (tx, rx) = mpsc::channel();
    let shared = Shared {
      state: Arc::new(state),
      status: SyncStatus {
        online: false,
        queued,
        in_flight: 0,
        dead_letters: dead_letters.len(),
        halted: halted_by.is_some(),
        server_cursor: cursor,
        retry_attempt: 0,
        last_error: None,
        last_rejection,
      },
      subscribers: Vec::new(),
      next_subscriber_id: 1,
      next_seq: last_seq,
      dead_letters,
      events: VecDeque::new(),
    };
    let inner = Arc::new(Inner { shared: Mutex::new(shared), tx });

    let engine = Engine::new(
      store,
      scope,
      entries,
      builder.transport,
      builder.failure_policy,
      builder.retry,
      cursor,
      halted_by,
      Arc::clone(&inner),
    );
    let batch_linger = builder.batch_linger;
    let handle = thread::Builder::new()
      .name("leonard-engine".to_owned())
      .spawn(move || engine.run(rx, batch_linger))?;

    Ok(Self {
      inner,
      engine: Mutex::new(Some(handle)),
      snapshot_interval: builder.snapshot_interval,
    })
  }

  /// Returns the current synced state. This is a pointer clone; no I/O, no
  /// network, no waiting for the engine.
  pub fn state(&self) -> Arc<A::State> {
    Arc::clone(&self.inner.shared.lock().expect("client state lock poisoned").state)
  }

  /// Returns a snapshot of connectivity and queue counters.
  pub fn status(&self) -> SyncStatus {
    self.inner.shared.lock().expect("client state lock poisoned").status.clone()
  }

  /// Subscribes to state and status changes. The callback runs after the
  /// in-memory state has changed, outside the client lock, on whichever thread
  /// triggered the change (caller for `dispatch`, engine thread for sync
  /// outcomes and rollbacks). Keep callbacks quick and do not call `flush` or
  /// `resume` from one that may be running on the engine thread. Drop the
  /// returned handle to unsubscribe.
  pub fn subscribe(
    &self,
    callback: impl Fn(&A::State, &SyncStatus) + Send + Sync + 'static,
  ) -> Subscription<A> {
    let mut shared = self.inner.shared.lock().expect("client state lock poisoned");
    let id = shared.next_subscriber_id;
    shared.next_subscriber_id += 1;
    shared.subscribers.push((id, Arc::new(callback)));
    drop(shared);
    Subscription { inner: Arc::downgrade(&self.inner), id }
  }

  /// Optimistically applies a command in memory and queues it for persistence
  /// and sync. Returns as soon as memory is updated; durability is background
  /// work. Call [`Client::flush`] when the write must be on disk before
  /// returning.
  ///
  /// If `apply` rejects the command locally, state is unchanged and nothing
  /// is queued.
  pub fn dispatch(&self, command: A::Command) -> Result<CommandId, DispatchError> {
    let stored = A::encode(&command).into_stored();
    let id = CommandId::new();

    let mut shared = self.inner.shared.lock().expect("client state lock poisoned");
    let old_state = Arc::clone(&shared.state);
    let mut next_state = (*old_state).clone();
    A::apply(&mut next_state, &command)?;

    let seq = shared
      .next_seq
      .checked_add(1)
      .ok_or_else(|| DispatchError::EngineStopped("command sequence overflow".to_owned()))?;
    let snapshot = if seq % self.snapshot_interval == 0 {
      Some(SnapshotRecord {
        seq,
        state_version: A::STATE_VERSION,
        state: next_state.encode_to_vec(),
      })
    } else {
      None
    };
    let entry = LogEntry {
      seq,
      id: id.clone(),
      command: stored,
      status: EntryStatus::Pending,
      server_position: None,
      response: None,
      created_at_ms: now_ms(),
    };

    shared.next_seq = seq;
    shared.state = Arc::new(next_state);
    shared.status.queued = shared.status.queued.saturating_add(1);

    if let Err(send_error) =
      self.inner.tx.send(EngineMsg::Command(Box::new(NewEntry { entry, snapshot })))
    {
      shared.next_seq = seq - 1;
      shared.state = old_state;
      shared.status.queued = shared.status.queued.saturating_sub(1);
      return Err(DispatchError::EngineStopped(send_error.to_string()));
    }
    drop(shared);

    notify(&self.inner);
    Ok(id)
  }

  /// Blocks until every command dispatched before this call has been
  /// committed to SQLite. This is the "flush now" call for important changes.
  pub fn flush(&self) -> Result<(), Error> {
    let (reply_tx, reply_rx) = mpsc::channel();
    self
      .inner
      .tx
      .send(EngineMsg::Flush(reply_tx))
      .map_err(|err| Error::EngineStopped(err.to_string()))?;
    match reply_rx.recv() {
      Ok(Ok(())) => Ok(()),
      Ok(Err(message)) => Err(Error::Persistence(message)),
      Err(err) => Err(Error::EngineStopped(err.to_string())),
    }
  }

  /// Tells the core whether the network is available. This only affects
  /// sending; dispatch works the same offline. Turning connectivity back on
  /// wakes the queue and resets retry backoff.
  pub fn set_online(&self, online: bool) {
    let changed = {
      let mut shared = self.inner.shared.lock().expect("client state lock poisoned");
      let changed = shared.status.online != online;
      shared.status.online = online;
      changed
    };
    if changed {
      let _ = self.inner.tx.send(EngineMsg::Wake);
      notify(&self.inner);
    }
  }

  /// Resumes a queue paused by [`FailurePolicy::Halt`]. The rejected command
  /// has already been skipped in state and moved to the dead letter store;
  /// later commands now continue sending. Returns the id of the command that
  /// caused the halt, if the queue was halted.
  ///
  /// The halt is persisted, so it survives a restart until this method is
  /// called. This call blocks briefly while SQLite clears the halt marker.
  pub fn resume(&self) -> Result<Option<CommandId>, Error> {
    let (reply_tx, reply_rx) = mpsc::channel();
    self
      .inner
      .tx
      .send(EngineMsg::Resume(reply_tx))
      .map_err(|err| Error::EngineStopped(err.to_string()))?;
    match reply_rx.recv() {
      Ok(Ok(after_command)) => Ok(after_command),
      Ok(Err(message)) => Err(Error::Persistence(message)),
      Err(err) => Err(Error::EngineStopped(err.to_string())),
    }
  }

  /// Dead-lettered commands with the server's reasons, oldest first.
  pub fn dead_letters(&self) -> Vec<DeadLetter> {
    self.inner.shared.lock().expect("client state lock poisoned").dead_letters.clone()
  }

  /// Drains buffered events (acknowledgements, rejections, transport failures,
  /// fatal engine errors).
  pub fn drain_events(&self) -> Vec<ClientEvent> {
    let mut shared = self.inner.shared.lock().expect("client state lock poisoned");
    shared.events.drain(..).collect()
  }
}

impl<A: App> Drop for Client<A> {
  fn drop(&mut self) {
    let (reply_tx, reply_rx) = mpsc::channel();
    if self.inner.tx.send(EngineMsg::Shutdown(reply_tx)).is_ok() {
      let _ = reply_rx.recv();
    }
    if let Ok(mut guard) = self.engine.lock()
      && let Some(handle) = guard.take()
    {
      let _ = handle.join();
    }
  }
}

/// Unsubscribes from a [`Client`] when dropped.
pub struct Subscription<A: App> {
  inner: Weak<Inner<A>>,
  id: u64,
}

impl<A: App> Drop for Subscription<A> {
  fn drop(&mut self) {
    if let Some(inner) = self.inner.upgrade()
      && let Ok(mut shared) = inner.shared.lock()
    {
      shared.subscribers.retain(|(id, _)| *id != self.id);
    }
  }
}
