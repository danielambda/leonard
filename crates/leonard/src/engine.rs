use std::collections::{HashMap, HashSet};
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, TryRecvError};
use std::time::{Duration, Instant};

use prost::Message;

use crate::client::{self, Inner, adjust_count};
use crate::command::{App, CommandId, RejectReason};
use crate::error::Error;
use crate::status::{ClientEvent, DeadLetter, FailurePolicy, RejectionNotice};
use crate::storage::sqlite::{Store, now_ms};
use crate::storage::{
  AckUpdate, EntryStatus, LogEntry, NewEntry, Scope, SnapshotRecord, dead_letter_for,
};
use crate::transport::{
  BatchRequest, BatchResponse, CommandOutcome, OutboundCommand, RetryPolicy, Transport,
};

/// Messages from the client handle to its background engine.
pub(crate) enum EngineMsg {
  /// A freshly applied command that must be persisted before it can be sent.
  Command(Box<NewEntry>),
  /// Commit everything queued before this message, then answer.
  Flush(Sender<Result<(), String>>),
  /// Something changed (connectivity): re-evaluate sending.
  Wake,
  /// Clear a persisted queue halt, then answer with the command that caused it.
  Resume(Sender<Result<Option<CommandId>, String>>),
  /// Commit, stop, and answer.
  Shutdown(Sender<()>),
}

/// Folds the command log onto a base state.
///
/// Dead commands (and any sequences in `skipping`) are skipped. This is the
/// single replay path used both at startup and after a server rejection.
pub(crate) fn replay<A: App>(
  base: Option<&SnapshotRecord>,
  entries: &[LogEntry],
  skipping: Option<&HashSet<u64>>,
) -> Result<A::State, Error> {
  let mut state = match base {
    Some(snapshot) => A::State::decode(snapshot.state.as_slice()).map_err(Error::Snapshot)?,
    None => A::State::default(),
  };
  let base_seq = base.map(|snapshot| snapshot.seq).unwrap_or(0);

  for entry in entries {
    if entry.seq <= base_seq || entry.status == EntryStatus::Dead {
      continue;
    }
    if skipping.is_some_and(|seqs| seqs.contains(&entry.seq)) {
      continue;
    }
    let command = A::decode(&entry.command)?;
    A::apply(&mut state, &command).map_err(|reason| Error::Replay {
      seq: entry.seq,
      command: entry.command.name.clone(),
      message: reason.to_string(),
    })?;
  }
  Ok(state)
}

/// Background worker. It owns the SQLite connection and the transport, so the
/// host thread never waits for disk or network.
pub(crate) struct Engine<A: App> {
  store: Store,
  scope: Scope,
  log: Vec<LogEntry>,
  transport: Option<Box<dyn Transport>>,
  failure_policy: FailurePolicy,
  retry: RetryPolicy,
  shared: Arc<Inner<A>>,
  cursor: u64,
  halted_by: Option<CommandId>,
  retry_attempt: u32,
  next_retry_at: Option<Instant>,
  last_online_seen: bool,
  fatal_error: Option<String>,
  _app: PhantomData<A>,
}

impl<A: App> Engine<A> {
  #[allow(clippy::too_many_arguments)]
  pub(crate) fn new(
    store: Store,
    scope: Scope,
    log: Vec<LogEntry>,
    transport: Option<Box<dyn Transport>>,
    failure_policy: FailurePolicy,
    retry: RetryPolicy,
    cursor: u64,
    halted_by: Option<CommandId>,
    shared: Arc<Inner<A>>,
  ) -> Self {
    Self {
      store,
      scope,
      log,
      transport,
      failure_policy,
      retry,
      shared,
      cursor,
      halted_by,
      retry_attempt: 0,
      next_retry_at: None,
      last_online_seen: false,
      fatal_error: None,
      _app: PhantomData,
    }
  }

  pub(crate) fn run(mut self, rx: Receiver<EngineMsg>, batch_linger: Duration) {
    // Persistence batches are independent from the network batch size; keep
    // writer transactions reasonably large even when the transport sends one
    // command at a time.
    let max_persist_batch = self.retry.max_batch.max(64);
    let mut batch: Vec<NewEntry> = Vec::new();
    let mut batch_deadline: Option<Instant> = None;

    'outer: loop {
      if batch.is_empty() {
        batch_deadline = None;
      }
      let timeout = self.next_wait(batch_deadline);
      let first = match rx.recv_timeout(timeout) {
        Ok(message) => message,
        Err(RecvTimeoutError::Timeout) => {
          if !batch.is_empty() {
            let _ = self.commit_batch(&mut batch);
            batch_deadline = None;
          }
          self.sync_step();
          continue;
        }
        Err(RecvTimeoutError::Disconnected) => {
          let _ = self.commit_batch(&mut batch);
          break;
        }
      };

      let mut next = Some(first);
      let mut disconnected = false;
      loop {
        let message = match next.take() {
          Some(message) => message,
          None => match rx.try_recv() {
            Ok(message) => message,
            Err(TryRecvError::Empty) => break,
            Err(TryRecvError::Disconnected) => {
              disconnected = true;
              break;
            }
          },
        };

        let mut shutdown_reply = None;
        match message {
          EngineMsg::Command(item) => {
            if batch.is_empty() {
              batch_deadline = Some(Instant::now() + batch_linger);
            }
            batch.push(*item);
          }
          EngineMsg::Flush(reply) => {
            let result = self
              .commit_batch(&mut batch)
              .and_then(|()| self.fatal_error.clone().map_or(Ok(()), Err));
            batch_deadline = None;
            let _ = reply.send(result);
          }
          EngineMsg::Wake => {}
          EngineMsg::Resume(reply) => {
            let result = self.resume_queue();
            let _ = reply.send(result);
          }
          EngineMsg::Shutdown(reply) => {
            shutdown_reply = Some(reply);
          }
        }

        if let Some(reply) = shutdown_reply {
          let _ = self.commit_batch(&mut batch);
          let _ = reply.send(());
          break 'outer;
        }
        if batch.len() >= max_persist_batch {
          break;
        }
      }

      if disconnected {
        let _ = self.commit_batch(&mut batch);
        break;
      }

      if !batch.is_empty()
        && (batch.len() >= max_persist_batch
          || batch_deadline.is_some_and(|deadline| Instant::now() >= deadline))
      {
        let _ = self.commit_batch(&mut batch);
        batch_deadline = None;
      }

      self.sync_step();
    }
  }

  /// How long the engine may sleep before it has something to do: the batch
  /// linger deadline, a retry deadline, or immediately if a send is due.
  fn next_wait(&self, batch_deadline: Option<Instant>) -> Duration {
    const IDLE_WAIT: Duration = Duration::from_secs(24 * 60 * 60);
    let now = Instant::now();
    let mut wait = batch_deadline.map(|deadline| deadline.saturating_duration_since(now));

    if self.fatal_error.is_none() && self.transport.is_some() {
      let (online, halted) = {
        let shared = self.shared.shared.lock().expect("client state lock poisoned");
        (shared.status.online, shared.status.halted)
      };
      if online && !halted && self.has_pending() {
        let retry_wait =
          self.next_retry_at.map(|at| at.saturating_duration_since(now)).unwrap_or(Duration::ZERO);
        wait = Some(wait.map_or(retry_wait, |current| current.min(retry_wait)));
      }
    }

    wait.unwrap_or(IDLE_WAIT)
  }

  fn has_pending(&self) -> bool {
    self.log.iter().any(|entry| entry.status == EntryStatus::Pending)
  }

  /// Writes a batch of new commands. On failure the engine is marked fatal:
  /// optimistic memory already changed, so we refuse to keep syncing and
  /// report the persistence error through `flush` and status.
  fn commit_batch(&mut self, batch: &mut Vec<NewEntry>) -> Result<(), String> {
    if batch.is_empty() {
      return Ok(());
    }
    let items = std::mem::take(batch);
    match self.store.persist_commands(&self.scope, &items) {
      Ok(()) => {
        self.log.extend(items.into_iter().map(|item| item.entry));
        Ok(())
      }
      Err(error) => {
        let message = format!("failed to persist commands: {error}");
        self.log.extend(items.into_iter().map(|item| item.entry));
        self.set_fatal(message.clone());
        Err(message)
      }
    }
  }

  /// Clears a halt in memory and on disk, then lets the queue continue.
  fn resume_queue(&mut self) -> Result<Option<CommandId>, String> {
    let (shared_halted, notice_id) = {
      let shared = self.shared.shared.lock().expect("client state lock poisoned");
      (shared.status.halted, shared.status.last_rejection.as_ref().map(|notice| notice.id.clone()))
    };
    if !shared_halted && self.halted_by.is_none() {
      return Ok(None);
    }

    let after_command = self.halted_by.clone().or(notice_id);
    self
      .store
      .clear_halted_by(&self.scope)
      .map_err(|error| format!("failed to clear persisted queue halt: {error}"))?;
    self.halted_by = None;

    {
      let mut shared = self.shared.shared.lock().expect("client state lock poisoned");
      shared.status.halted = false;
      if let Some(notice) = shared.status.last_rejection.as_mut() {
        notice.queue_halted = false;
      }
      if let Some(id) = &after_command {
        shared.push_event(ClientEvent::QueueResumed { after_command: id.clone() });
      }
    }
    client::notify(&self.shared);
    Ok(after_command)
  }

  fn set_fatal(&mut self, message: String) {
    self.fatal_error = Some(message.clone());
    {
      let mut shared = self.shared.shared.lock().expect("client state lock poisoned");
      shared.status.halted = true;
      shared.status.last_error = Some(message.clone());
      shared.status.in_flight = 0;
      shared.status.queued =
        self.log.iter().filter(|entry| entry.status == EntryStatus::Pending).count();
      shared.push_event(ClientEvent::EngineError { message });
    }
    client::notify(&self.shared);
  }

  /// Detects an offline -> online transition and clears the retry backoff.
  fn refresh_connectivity(&mut self) {
    let online = {
      let shared = self.shared.shared.lock().expect("client state lock poisoned");
      shared.status.online
    };
    if online && !self.last_online_seen {
      self.retry_attempt = 0;
      self.next_retry_at = None;
      let changed = {
        let mut shared = self.shared.shared.lock().expect("client state lock poisoned");
        shared.status.retry_attempt = 0;
        shared.status.last_error.take().is_some()
      };
      if changed {
        client::notify(&self.shared);
      }
    }
    self.last_online_seen = online;
  }

  /// One sync attempt: send at most one batch, if online and allowed.
  fn sync_step(&mut self) {
    self.refresh_connectivity();
    if self.fatal_error.is_some() || self.transport.is_none() {
      return;
    }

    let (online, halted) = {
      let shared = self.shared.shared.lock().expect("client state lock poisoned");
      (shared.status.online, shared.status.halted)
    };
    if !online || halted {
      return;
    }
    if self.next_retry_at.is_some_and(|at| Instant::now() < at) {
      return;
    }

    let indices: Vec<usize> = self
      .log
      .iter()
      .enumerate()
      .filter(|(_, entry)| entry.status == EntryStatus::Pending)
      .take(self.retry.max_batch)
      .map(|(index, _)| index)
      .collect();
    if indices.is_empty() {
      return;
    }

    let commands: Vec<OutboundCommand> = indices
      .iter()
      .map(|&index| {
        let entry = &self.log[index];
        OutboundCommand::from_stored(entry.id.clone(), entry.seq, &entry.command)
      })
      .collect();
    let sent_count = commands.len();
    let request = BatchRequest {
      user_id: self.scope.user_id.clone(),
      schema_version: self.scope.schema_version,
      client_cursor: self.cursor,
      halt_on_failure: self.failure_policy == FailurePolicy::Halt,
      commands,
    };

    {
      let mut shared = self.shared.shared.lock().expect("client state lock poisoned");
      adjust_count(&mut shared.status.queued, -(sent_count as isize));
      shared.status.in_flight = shared.status.in_flight.saturating_add(sent_count);
    }
    client::notify(&self.shared);

    let Some(transport) = self.transport.as_mut() else {
      return;
    };
    let result = transport.send(request);
    match result {
      Ok(response) => self.on_batch_response(&indices, response),
      Err(error) => self.fail_batch_attempt(sent_count, error.message),
    }
  }

  /// Transport failed (or the server's response was malformed): put the whole
  /// batch back in the queue, keep the same ids, and back off.
  fn fail_batch_attempt(&mut self, sent_count: usize, message: String) {
    let attempt = self.retry_attempt.saturating_add(1);
    self.retry_attempt = attempt;
    let delay = self.retry.delay_for_attempt(attempt);
    self.next_retry_at = Some(Instant::now() + delay);

    {
      let mut shared = self.shared.shared.lock().expect("client state lock poisoned");
      shared.status.in_flight = shared.status.in_flight.saturating_sub(sent_count);
      shared.status.queued = shared.status.queued.saturating_add(sent_count);
      shared.status.retry_attempt = attempt;
      shared.status.last_error = Some(message.clone());
      shared.push_event(ClientEvent::TransportFailed { message, attempt });
    }
    client::notify(&self.shared);
  }

  /// Applies server answers: acks are persisted, rejections are persisted and
  /// trigger snapshot-based replay. Unresolved commands go back to the queue.
  fn on_batch_response(&mut self, sent: &[usize], response: BatchResponse) {
    let sent_count = sent.len();
    let mut by_id: HashMap<CommandId, usize> = HashMap::with_capacity(sent_count);
    for &index in sent {
      by_id.insert(self.log[index].id.clone(), index);
    }

    // Actions are collected before touching state or SQLite, so a malformed
    // server response can be rejected as a whole and retried safely.
    let mut accepted: Vec<(usize, Option<u64>, Option<Vec<u8>>)> = Vec::new();
    let mut rejected: Vec<(usize, RejectReason)> = Vec::new();
    let mut resolved: HashSet<usize> = HashSet::new();
    let halt_policy = self.failure_policy == FailurePolicy::Halt;

    'results: for result in response.results {
      let Some(&index) = by_id.get(&result.id) else {
        continue;
      };
      if !resolved.insert(index) {
        continue;
      }
      match result.outcome {
        CommandOutcome::Accepted { server_position, response } => {
          if let Some(payload) = &response {
            let expected = &self.log[index].command.response_name;
            if payload.name != *expected {
              self.fail_batch_attempt(
                sent_count,
                format!(
                  "server answered command `{}` with response `{}`, expected `{expected}`",
                  self.log[index].command.name, payload.name
                ),
              );
              return;
            }
          }
          accepted.push((index, server_position, response.map(|payload| payload.payload)));
        }
        CommandOutcome::Rejected { reason } => {
          rejected.push((index, reason));
          if halt_policy {
            // The server was asked to stop at the first rejection; ignore any
            // later results in this batch. Those commands stay pending.
            break 'results;
          }
        }
      }
    }

    let resolved_count = resolved.len();
    let unresolved = sent_count.saturating_sub(resolved_count);

    // 1. Persist acknowledgements.
    let mut new_cursor = self.cursor;
    let mut ack_updates = Vec::with_capacity(accepted.len());
    for (index, server_position, payload) in &accepted {
      if let Some(position) = server_position {
        new_cursor = new_cursor.max(*position);
      }
      ack_updates.push(AckUpdate {
        seq: self.log[*index].seq,
        server_position: *server_position,
        response: payload.clone(),
      });
    }
    if !ack_updates.is_empty() {
      if let Err(error) = self.store.persist_acked(&self.scope, &ack_updates, new_cursor) {
        self.set_fatal(format!("failed to persist acknowledgements: {error}"));
        return;
      }
      self.cursor = new_cursor;
      for (index, server_position, payload) in &accepted {
        let entry = &mut self.log[*index];
        entry.status = EntryStatus::Acked;
        entry.server_position = *server_position;
        entry.response = payload.clone();
      }
    }

    // 2. Rewind to the newest snapshot before the earliest rejected command,
    //    replay the log skipping every command rejected in this batch, and
    //    atomically replace the invalidated snapshots.
    let halt = halt_policy && !rejected.is_empty();
    let mut new_state: Option<A::State> = None;
    let mut dead_letters: Vec<DeadLetter> = Vec::new();
    if !rejected.is_empty() {
      let halted_by: Option<CommandId> =
        if halt { rejected.first().map(|(index, _)| self.log[*index].id.clone()) } else { None };
      let failed_at_ms = now_ms();
      let mut skipping = HashSet::with_capacity(rejected.len());
      for (index, reason) in &rejected {
        let entry = &self.log[*index];
        skipping.insert(entry.seq);
        dead_letters.push(dead_letter_for(entry, reason.clone(), failed_at_ms));
      }
      let Some(min_seq) = dead_letters.iter().map(|letter| letter.seq).min() else {
        return;
      };

      let base = match self.store.load_latest_snapshot(&self.scope, A::STATE_VERSION, Some(min_seq))
      {
        Ok(snapshot) => snapshot,
        Err(error) => {
          self.set_fatal(format!("failed to load a snapshot for replay: {error}"));
          return;
        }
      };
      let state = match replay::<A>(base.as_ref(), &self.log, Some(&skipping)) {
        Ok(state) => state,
        Err(error) => {
          self.set_fatal(format!("could not rebuild state after rejection: {error}"));
          return;
        }
      };

      let last_seq = self.log.last().map(|entry| entry.seq).unwrap_or(min_seq);
      let rebuilt_snapshot = SnapshotRecord {
        seq: last_seq,
        state_version: A::STATE_VERSION,
        state: state.encode_to_vec(),
      };
      if let Err(error) = self.store.persist_rejections(
        &self.scope,
        &dead_letters,
        Some(&rebuilt_snapshot),
        min_seq,
        self.cursor,
        halted_by.as_ref(),
      ) {
        self.set_fatal(format!("failed to persist rejections: {error}"));
        return;
      }

      for (index, _) in &rejected {
        self.log[*index].status = EntryStatus::Dead;
      }
      if halt {
        self.halted_by = halted_by;
      }
      new_state = Some(state);
    }

    // 3. Publish the new state, counters, and notices in one lock scope.
    let had_progress = resolved_count > 0;
    let no_progress_message =
      format!("server response did not resolve any of the {sent_count} sent commands");
    let (attempt, next_retry_at) = if had_progress {
      (0u32, None)
    } else {
      let attempt = self.retry_attempt.saturating_add(1);
      (attempt, Some(Instant::now() + self.retry.delay_for_attempt(attempt)))
    };

    let accepted_events: Vec<ClientEvent> = accepted
      .iter()
      .map(|(index, server_position, _)| {
        let entry = &self.log[*index];
        ClientEvent::Accepted {
          id: entry.id.clone(),
          seq: entry.seq,
          server_position: *server_position,
        }
      })
      .collect();
    let rejected_events: Vec<ClientEvent> = rejected
      .iter()
      .map(|(index, reason)| {
        let entry = &self.log[*index];
        ClientEvent::Rejected {
          id: entry.id.clone(),
          seq: entry.seq,
          command_name: entry.command.name.clone(),
          reason: reason.clone(),
          queue_halted: halt,
        }
      })
      .collect();
    let last_notice = rejected.last().map(|(index, reason)| {
      let entry = &self.log[*index];
      RejectionNotice {
        id: entry.id.clone(),
        seq: entry.seq,
        command_name: entry.command.name.clone(),
        reason: reason.clone(),
        queue_halted: halt,
      }
    });

    {
      let mut shared = self.shared.shared.lock().expect("client state lock poisoned");
      shared.status.in_flight = shared.status.in_flight.saturating_sub(sent_count);
      shared.status.queued = shared.status.queued.saturating_add(unresolved);
      shared.status.server_cursor = self.cursor;
      if let Some(state) = new_state {
        shared.state = Arc::new(state);
      }
      if !dead_letters.is_empty() {
        shared.status.dead_letters = shared.status.dead_letters.saturating_add(dead_letters.len());
        shared.status.last_rejection = last_notice;
        shared.dead_letters.extend(dead_letters);
      }
      if halt {
        shared.status.halted = true;
      }
      for event in accepted_events.into_iter().chain(rejected_events) {
        shared.push_event(event);
      }
      if had_progress {
        shared.status.retry_attempt = 0;
        shared.status.last_error = None;
      } else {
        shared.status.retry_attempt = attempt;
        shared.status.last_error = Some(no_progress_message.clone());
        shared.push_event(ClientEvent::TransportFailed { message: no_progress_message, attempt });
      }
    }

    self.retry_attempt = attempt;
    self.next_retry_at = next_retry_at;
    client::notify(&self.shared);
  }
}
