mod common;

use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use common::{
  Put, TestApp, TestAppSchema2, ValueResponse, accept_all, accept_with_responses, add, fast_retry,
  put, recording_transport, wait_until,
};
use leonard::prost::Message;
use leonard::{
  Client, ClientEvent, Command, DispatchError, Error, LocalState, RetryPolicy, TransportError,
};
use rusqlite::Connection;

#[test]
fn offline_dispatch_is_immediate_durable_and_rebuilt_on_restart() {
  let dir = tempfile::tempdir().unwrap();
  let database = dir.path().join("todo.sqlite");

  {
    let client = Client::<TestApp>::builder()
      .database(&database)
      .user("alice")
      .batch_linger(Duration::from_millis(20))
      .open()
      .unwrap();

    assert!(!client.status().online);
    assert_eq!(client.status().pending(), 0);

    let first = client.dispatch(put("a", 1)).unwrap();
    let second = client.dispatch(add("a", 2)).unwrap();
    assert_ne!(first, second);

    // Optimistic: memory already reflects both commands, before flush.
    assert_eq!(client.state().get("a"), Some(3));
    let status = client.status();
    assert_eq!(status.queued, 2);
    assert_eq!(status.pending(), 2);
    assert!(!status.online);
    assert!(!status.halted);

    client.flush().unwrap();

    let conn = Connection::open(&database).unwrap();
    let (rows, statuses): (i64, String) = conn
      .query_row(
        "SELECT COUNT(*), GROUP_CONCAT(status, ',') FROM commands
         WHERE user_id = 'alice' AND schema_version = 1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
      )
      .unwrap();
    assert_eq!(rows, 2);
    assert_eq!(statuses, "pending,pending");
  }

  // Reopen: state is a fold over the persisted log; pending commands are
  // still waiting because this client has no transport and never went online.
  let client = Client::<TestApp>::builder().database(&database).user("alice").open().unwrap();
  assert_eq!(client.state().get("a"), Some(3));
  let status = client.status();
  assert_eq!(status.queued, 2);
  assert_eq!(status.pending(), 2);
  assert!(!status.online);
  assert_eq!(status.dead_letters, 0);
}

#[test]
fn local_rejection_changes_nothing() {
  let client = Client::<TestApp>::builder().user("alice").open().unwrap();
  let error = client.dispatch(add("a", 0)).unwrap_err();
  match error {
    DispatchError::Rejected(reason) => {
      assert_eq!(reason.code, "test.zero_delta");
    }
    other => panic!("expected local rejection, got {other:?}"),
  }
  assert_eq!(client.state().get("a"), None);
  assert_eq!(client.status().queued, 0);
  client.flush().unwrap();
}

#[test]
fn subscriptions_fire_and_can_unsubscribe() {
  let client = Client::<TestApp>::builder().user("alice").open().unwrap();
  let (tx, rx) = mpsc::channel();
  let subscription = client.subscribe(move |state, status| {
    let _ = tx.send((state.get("a"), status.queued));
  });

  client.dispatch(put("a", 1)).unwrap();
  assert_eq!(rx.recv_timeout(Duration::from_secs(1)).unwrap(), (Some(1), 1));

  drop(subscription);
  client.dispatch(put("a", 2)).unwrap();
  assert_eq!(client.state().get("a"), Some(2));
  assert!(rx.recv_timeout(Duration::from_millis(50)).is_err());
}

#[test]
fn queues_are_scoped_by_user_and_schema_version() {
  let dir = tempfile::tempdir().unwrap();
  let database = dir.path().join("scoped.sqlite");

  {
    let client = Client::<TestApp>::builder().database(&database).user("alice").open().unwrap();
    client.dispatch(put("a", 1)).unwrap();
    client.flush().unwrap();
  }
  {
    // Same file, same schema, different user: nothing visible.
    let client = Client::<TestApp>::builder().database(&database).user("bob").open().unwrap();
    assert_eq!(client.state().get("a"), None);
    assert_eq!(client.status().queued, 0);
    assert_eq!(client.status().dead_letters, 0);
    client.dispatch(put("b", 9)).unwrap();
    client.flush().unwrap();
  }
  {
    // Same user, new application schema scope: again nothing visible.
    let client =
      Client::<TestAppSchema2>::builder().database(&database).user("alice").open().unwrap();
    assert_eq!(client.state().get("a"), None);
    assert_eq!(client.status().queued, 0);
    client.dispatch(put("a", 100)).unwrap();
    client.flush().unwrap();
  }
  {
    let client = Client::<TestApp>::builder().database(&database).user("alice").open().unwrap();
    assert_eq!(client.state().get("a"), Some(1));
    assert_eq!(client.status().queued, 1);
  }

  let conn = Connection::open(&database).unwrap();
  let count: i64 = conn
    .query_row(
      "SELECT COUNT(*) FROM commands WHERE user_id = 'alice' AND schema_version = 2",
      [],
      |row| row.get(0),
    )
    .unwrap();
  assert_eq!(count, 1);
}

#[test]
fn transport_retries_same_ids_with_backoff_and_accepts() {
  let (transport, probe) = recording_transport(|batch, call_index| {
    if call_index == 0 { Err(TransportError::new("tunnel")) } else { accept_all(batch, call_index) }
  });

  let client = Client::<TestApp>::builder()
    .database(":memory:")
    .user("alice")
    .transport(transport)
    .retry_policy(fast_retry())
    .open()
    .unwrap();

  let first_id = client.dispatch(put("a", 1)).unwrap();
  let second_id = client.dispatch(add("a", 2)).unwrap();
  // Offline: nothing is sent, even though a transport is installed.
  client.flush().unwrap();
  assert!(probe.requests().is_empty());
  assert_eq!(client.status().queued, 2);

  client.set_online(true);
  let first_attempt = probe.next_request(Duration::from_secs(2));
  let second_attempt = probe.next_request(Duration::from_secs(2));

  assert_eq!(first_attempt.commands.len(), 2);
  assert_eq!(
    first_attempt.commands.iter().map(|c| c.id.clone()).collect::<Vec<_>>(),
    vec![first_id.clone(), second_id.clone()]
  );
  assert_eq!(
    first_attempt.commands.iter().map(|c| c.id.clone()).collect::<Vec<_>>(),
    second_attempt.commands.iter().map(|c| c.id.clone()).collect::<Vec<_>>()
  );
  assert!(first_attempt.halt_on_failure, "default failure policy is halt");
  assert_eq!(probe.requests().len(), 2, "the accepted retry must not be sent again");

  assert!(wait_until(|| client.status().pending() == 0, Duration::from_secs(2)));
  let status = client.status();
  assert_eq!(status.queued, 0);
  assert_eq!(status.in_flight, 0);
  assert_eq!(status.retry_attempt, 0);
  assert_eq!(status.last_error, None);
  assert_eq!(status.server_cursor, 1002);
  assert_eq!(client.state().get("a"), Some(3));

  let events = client.drain_events();
  assert_eq!(events.len(), 3, "one failed attempt then two accepted commands: {events:?}");
  assert!(matches!(
    &events[0],
    ClientEvent::TransportFailed { message, attempt: 1 } if message == "tunnel"
  ));
  assert!(events[1..].iter().all(|event| matches!(event, ClientEvent::Accepted { .. })));
}

#[test]
fn deep_queue_is_drained_in_bounded_ordered_batches() {
  let (transport, probe) = recording_transport(accept_all);
  let client = Client::<TestApp>::builder()
    .database(":memory:")
    .user("alice")
    .transport(transport)
    .retry_policy(RetryPolicy {
      base_delay: Duration::from_millis(10),
      max_delay: Duration::from_millis(40),
      max_batch: 7,
    })
    .batch_linger(Duration::from_millis(5))
    .open()
    .unwrap();

  let mut dispatched = Vec::new();
  for _ in 0..30 {
    dispatched.push(client.dispatch(add("x", 1)).unwrap());
  }
  client.flush().unwrap();
  assert!(probe.requests().is_empty(), "still offline");

  client.set_online(true);
  assert!(wait_until(|| client.status().pending() == 0, Duration::from_secs(2)));

  let requests = probe.requests();
  let sizes: Vec<usize> = requests.iter().map(|batch| batch.commands.len()).collect();
  assert_eq!(sizes, vec![7, 7, 7, 7, 2]);
  let sent_ids: Vec<_> = requests
    .iter()
    .flat_map(|batch| batch.commands.iter().map(|command| command.id.clone()))
    .collect();
  assert_eq!(sent_ids, dispatched);
  // Each batch carries the cursor produced by the previous batch.
  assert_eq!(requests[0].client_cursor, 0);
  assert_eq!(requests[1].client_cursor, 7);
  assert_eq!(requests[4].client_cursor, 3007);

  assert_eq!(client.state().get("x"), Some(30));
  let status = client.status();
  assert_eq!(status.queued, 0);
  assert_eq!(status.in_flight, 0);
  assert_eq!(status.server_cursor, 4002);
  assert_eq!(
    client
      .drain_events()
      .iter()
      .filter(|event| matches!(event, ClientEvent::Accepted { .. }))
      .count(),
    30
  );
}

#[test]
fn typed_response_payloads_are_validated_and_persisted() {
  let dir = tempfile::tempdir().unwrap();
  let database = dir.path().join("typed.sqlite");
  let (transport, _probe) = recording_transport(accept_with_responses);

  {
    let client = Client::<TestApp>::builder()
      .database(&database)
      .user("alice")
      .transport(transport)
      .retry_policy(fast_retry())
      .open()
      .unwrap();
    client.dispatch(put("a", 7)).unwrap();
    client.set_online(true);
    assert!(wait_until(|| client.status().pending() == 0, Duration::from_secs(2)));
    client.flush().unwrap();
    assert_eq!(client.status().server_cursor, 1);
  }

  // The ack response is recorded alongside the command, so replay and future
  // typed-ack handling have the bytes available.
  let conn = Connection::open(&database).unwrap();
  let (response_name, response): (String, Option<Vec<u8>>) = conn
    .query_row(
      "SELECT response_name, response FROM commands WHERE user_id = 'alice' AND schema_version = 1",
      [],
      |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .unwrap();
  assert_eq!(response_name, Put::RESPONSE_NAME);
  let decoded =
    ValueResponse::decode(response.expect("response payload stored").as_slice()).unwrap();
  assert_eq!(decoded, ValueResponse { key: "a".to_owned(), value: 7 });

  // Reopen: acked commands are still folded, cursor is restored, nothing queued.
  let client = Client::<TestApp>::builder().database(&database).user("alice").open().unwrap();
  assert_eq!(client.state().get("a"), Some(7));
  let status = client.status();
  assert_eq!(status.pending(), 0);
  assert_eq!(status.server_cursor, 1);
}

#[test]
fn local_lane_is_direct_and_never_queued() {
  #[derive(Clone, Debug, PartialEq)]
  struct UiState {
    tab: &'static str,
    draft: String,
  }

  let local = LocalState::new(UiState { tab: "today", draft: String::new() });
  let seen = Arc::new(Mutex::new(Vec::new()));
  let seen_clone = Arc::clone(&seen);
  let _subscription = local.subscribe(move |value: &UiState| {
    seen_clone.lock().unwrap().push(value.clone());
  });

  let client = Client::<TestApp>::builder().user("alice").open().unwrap();
  client.dispatch(put("a", 1)).unwrap();
  assert_eq!(client.status().queued, 1, "only synced commands enter the queue");

  local.update(|ui| ui.draft.push_str("buy milk"));
  local.set(UiState { tab: "later", draft: "buy milk".to_owned() });
  assert_eq!(local.get().tab, "later");
  assert_eq!(local.get().draft, "buy milk");
  assert_eq!(
    *seen.lock().unwrap(),
    vec![
      UiState { tab: "today", draft: "buy milk".to_owned() },
      UiState { tab: "later", draft: "buy milk".to_owned() },
    ]
  );
  assert_eq!(client.status().queued, 1, "local UI changes never touch the synced queue");
}

#[test]
fn concurrent_dispatch_is_serialized_and_persisted_in_order() {
  let dir = tempfile::tempdir().unwrap();
  let database = dir.path().join("concurrent.sqlite");

  {
    let client = Arc::new(
      Client::<TestApp>::builder()
        .database(&database)
        .user("alice")
        .batch_linger(Duration::from_millis(5))
        .open()
        .unwrap(),
    );
    let mut handles = Vec::new();
    for _ in 0..4 {
      let client = Arc::clone(&client);
      handles.push(std::thread::spawn(move || {
        for _ in 0..25 {
          client.dispatch(add("counter", 1)).unwrap();
        }
      }));
    }
    for handle in handles {
      handle.join().unwrap();
    }

    assert_eq!(client.state().get("counter"), Some(100));
    assert_eq!(client.status().queued, 100);
    client.flush().unwrap();
    let conn = Connection::open(&database).unwrap();
    let (rows, distinct_ids, max_seq): (i64, i64, i64) = conn
      .query_row(
        "SELECT COUNT(*), COUNT(DISTINCT id), MAX(seq) FROM commands
         WHERE user_id = 'alice' AND schema_version = 1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
      )
      .unwrap();
    assert_eq!((rows, distinct_ids, max_seq), (100, 100, 100));
  }

  let client = Client::<TestApp>::builder().database(&database).user("alice").open().unwrap();
  assert_eq!(client.state().get("counter"), Some(100));
  assert_eq!(client.status().queued, 100);
}

#[test]
fn newer_library_schema_is_refused_instead_of_misread() {
  let dir = tempfile::tempdir().unwrap();
  let database = dir.path().join("future.sqlite");
  {
    let conn = Connection::open(&database).unwrap();
    conn.execute_batch("PRAGMA user_version = 999;").unwrap();
  }
  let error = Client::<TestApp>::builder()
    .database(&database)
    .user("alice")
    .open()
    .err()
    .expect("a newer schema must not open");
  match error {
    Error::SchemaTooNew { found, supported } => {
      assert_eq!(found, 999);
      assert_eq!(supported, 1);
    }
    other => panic!("expected SchemaTooNew, got {other:?}"),
  }
}

#[test]
fn retry_policy_backoff_is_bounded() {
  let policy = RetryPolicy {
    base_delay: Duration::from_millis(100),
    max_delay: Duration::from_millis(350),
    max_batch: 4,
  };
  assert_eq!(policy.delay_for_attempt(1), Duration::from_millis(100));
  assert_eq!(policy.delay_for_attempt(2), Duration::from_millis(200));
  assert_eq!(policy.delay_for_attempt(3), Duration::from_millis(350));
  assert_eq!(policy.delay_for_attempt(50), Duration::from_millis(350));
  let defaults = RetryPolicy::default();
  assert!(defaults.max_batch > 1);
}
