mod common;

use std::time::Duration;

use common::{
  Add, TestApp, accept_all, add, fast_retry, recording_transport, reject_key, reject_keys,
  wait_until,
};
use leonard::{Client, ClientEvent, Command, FailurePolicy, LocalState};
use rusqlite::Connection;

fn snapshot_seqs(database: &std::path::Path) -> Vec<i64> {
  let conn = Connection::open(database).unwrap();
  let mut stmt = conn
    .prepare(
      "SELECT seq FROM snapshots WHERE user_id = 'alice' AND schema_version = 1 ORDER BY seq",
    )
    .unwrap();
  let rows = stmt.query_map([], |row| row.get::<_, i64>(0)).unwrap();
  rows.map(Result::unwrap).collect()
}

#[test]
fn halt_policy_rewinds_replays_keeps_local_lane_and_waits_for_resume() {
  let dir = tempfile::tempdir().unwrap();
  let database = dir.path().join("halt.sqlite");
  let local = LocalState::new(String::from("typing a draft"));
  let (transport, probe) =
    recording_transport(|batch, call_index| Ok(reject_key(batch, call_index, "bad")));

  let client = Client::<TestApp>::builder()
    .database(&database)
    .user("alice")
    .transport(transport)
    .failure_policy(FailurePolicy::Halt)
    .retry_policy(fast_retry())
    .snapshot_interval(1)
    .open()
    .unwrap();

  let id_a = client.dispatch(add("a", 1)).unwrap();
  let id_b = client.dispatch(add("b", 2)).unwrap();
  let id_bad = client.dispatch(add("bad", 3)).unwrap();
  let id_c = client.dispatch(add("c", 4)).unwrap();
  assert_eq!(client.state().get("bad"), Some(3));
  assert_eq!(client.state().get("c"), Some(4));

  client.set_online(true);
  let first_batch = probe.next_request(Duration::from_secs(2));
  assert!(first_batch.halt_on_failure);
  assert_eq!(
    first_batch.commands.iter().map(|command| command.id.clone()).collect::<Vec<_>>(),
    vec![id_a.clone(), id_b.clone(), id_bad.clone(), id_c.clone()]
  );
  assert_eq!(first_batch.client_cursor, 0);

  assert!(
    wait_until(|| client.status().halted, Duration::from_secs(2)),
    "queue should pause on the server rejection"
  );

  // State was rewound to the snapshot before `bad` and replayed after it,
  // skipping only the rejected command. `c` is still optimistically applied.
  let state = client.state();
  assert_eq!(state.get("a"), Some(1));
  assert_eq!(state.get("b"), Some(2));
  assert_eq!(state.get("bad"), None);
  assert_eq!(state.get("c"), Some(4));

  // The local lane is not part of the replay and keeps the user's draft.
  assert_eq!(*local.get(), "typing a draft");

  let status = client.status();
  assert!(status.halted);
  assert_eq!(status.queued, 1, "only c remains to be sent after resume");
  assert_eq!(status.in_flight, 0);
  assert_eq!(status.pending(), 1);
  assert_eq!(status.dead_letters, 1);
  assert_eq!(status.server_cursor, 2, "a and b got positions 1 and 2");
  let notice = status.last_rejection.expect("rejection notice");
  assert_eq!(notice.id, id_bad);
  assert_eq!(notice.seq, 3);
  assert_eq!(notice.command_name, Add::NAME);
  assert_eq!(notice.reason.code, "test.rejected");
  assert!(notice.queue_halted);

  let letters = client.dead_letters();
  assert_eq!(letters.len(), 1);
  assert_eq!(letters[0].id, id_bad);
  assert_eq!(letters[0].seq, 3);
  assert_eq!(letters[0].command.name, Add::NAME);
  assert!(letters[0].reason.message.contains("bad"));

  let events = client.drain_events();
  assert!(
    matches!(&events[0], ClientEvent::Accepted { id, server_position: Some(1), .. } if *id == id_a)
  );
  assert!(
    matches!(&events[1], ClientEvent::Accepted { id, server_position: Some(2), .. } if *id == id_b)
  );
  assert!(matches!(
    &events[2],
    ClientEvent::Rejected { id, seq: 3, queue_halted: true, .. } if *id == id_bad
  ));

  // Halt means halt: no second batch while paused.
  assert!(
    probe.seen_rx.recv_timeout(Duration::from_millis(80)).is_err(),
    "queue must not send while halted"
  );

  let resumed = client.resume().unwrap();
  assert_eq!(resumed, Some(id_bad.clone()));
  assert!(!client.status().halted);
  assert!(!client.status().last_rejection.as_ref().unwrap().queue_halted);

  let second_batch = probe.next_request(Duration::from_secs(2));
  assert_eq!(second_batch.commands.len(), 1);
  assert_eq!(second_batch.commands[0].id, id_c);
  assert_eq!(second_batch.client_cursor, 2);

  assert!(wait_until(|| client.status().pending() == 0, Duration::from_secs(2)));
  let final_state = client.state();
  assert_eq!(final_state.get("a"), Some(1));
  assert_eq!(final_state.get("b"), Some(2));
  assert_eq!(final_state.get("bad"), None);
  assert_eq!(final_state.get("c"), Some(4));
  assert_eq!(client.status().dead_letters, 1);
  assert_eq!(client.status().server_cursor, 1001);
  assert_eq!(*local.get(), "typing a draft");

  let events = client.drain_events();
  assert!(matches!(events[0], ClientEvent::QueueResumed { .. }));
  assert!(matches!(&events[1], ClientEvent::Accepted { id, .. } if *id == id_c));

  client.flush().unwrap();
}

#[test]
fn halted_queue_stays_halted_across_restart_until_resumed() {
  let dir = tempfile::tempdir().unwrap();
  let database = dir.path().join("halt-restart.sqlite");

  {
    let (transport, _probe) =
      recording_transport(|batch, call_index| Ok(reject_key(batch, call_index, "bad")));
    let client = Client::<TestApp>::builder()
      .database(&database)
      .user("alice")
      .transport(transport)
      .retry_policy(fast_retry())
      .open()
      .unwrap();
    client.dispatch(add("a", 1)).unwrap();
    client.dispatch(add("bad", 9)).unwrap();
    client.dispatch(add("z", 26)).unwrap();
    client.set_online(true);
    assert!(wait_until(|| client.status().halted, Duration::from_secs(2)));
    assert_eq!(client.state().get("bad"), None);
    assert_eq!(client.status().queued, 1);
    client.flush().unwrap();
  }

  // Restart with a healthy server. The halt was persisted with the rejection,
  // so the pending command must not be sent until the host resumes.
  let (transport, probe) = recording_transport(accept_all);
  {
    let client = Client::<TestApp>::builder()
      .database(&database)
      .user("alice")
      .transport(transport)
      .retry_policy(fast_retry())
      .open()
      .unwrap();

    let status = client.status();
    assert!(status.halted, "queue halt survives restart");
    assert_eq!(status.queued, 1);
    assert_eq!(status.dead_letters, 1);
    assert_eq!(status.last_rejection.as_ref().unwrap().command_name, Add::NAME);
    assert_eq!(client.state().get("a"), Some(1));
    assert_eq!(client.state().get("bad"), None);
    assert_eq!(client.state().get("z"), Some(26));

    client.set_online(true);
    assert!(
      probe.seen_rx.recv_timeout(Duration::from_millis(80)).is_err(),
      "restarted queue must stay paused while halted"
    );

    assert!(client.resume().unwrap().is_some());
    let batch = probe.next_request(Duration::from_secs(2));
    assert_eq!(batch.commands.len(), 1);
    assert!(
      matches!(
        common::command_from_outbound(&batch.commands[0]),
        common::TestCommand::Add(add) if add.key == "z" && add.delta == 26
      ),
      "only z should be sent"
    );
    assert!(wait_until(|| client.status().pending() == 0, Duration::from_secs(2)));
    assert!(!client.status().halted);
    client.flush().unwrap();
  }

  // Clearing the halt is durable too.
  let client = Client::<TestApp>::builder().database(&database).user("alice").open().unwrap();
  assert!(!client.status().halted);
  assert_eq!(client.status().pending(), 0);
  assert_eq!(client.status().dead_letters, 1);
  assert_eq!(client.state().get("a"), Some(1));
  assert_eq!(client.state().get("bad"), None);
  assert_eq!(client.state().get("z"), Some(26));
}

#[test]
fn continue_policy_drops_bad_commands_and_replaces_invalidated_snapshots() {
  let dir = tempfile::tempdir().unwrap();
  let database = dir.path().join("continue.sqlite");
  let (transport, probe) =
    recording_transport(|batch, call_index| Ok(reject_keys(batch, call_index, &["bad", "worse"])));

  {
    let client = Client::<TestApp>::builder()
      .database(&database)
      .user("alice")
      .transport(transport)
      .failure_policy(FailurePolicy::Continue)
      .retry_policy(fast_retry())
      .snapshot_interval(1)
      .open()
      .unwrap();

    client.dispatch(add("a", 1)).unwrap();
    client.dispatch(add("b", 2)).unwrap();
    let id_bad = client.dispatch(add("bad", 3)).unwrap();
    client.dispatch(add("c", 4)).unwrap();
    let id_worse = client.dispatch(add("worse", 5)).unwrap();
    client.dispatch(add("d", 6)).unwrap();

    client.set_online(true);
    let batch = probe.next_request(Duration::from_secs(2));
    assert!(!batch.halt_on_failure);
    assert_eq!(batch.commands.len(), 6);

    assert!(
      wait_until(|| client.status().pending() == 0, Duration::from_secs(2)),
      "continue policy must finish the batch"
    );

    let state = client.state();
    assert_eq!(state.get("a"), Some(1));
    assert_eq!(state.get("b"), Some(2));
    assert_eq!(state.get("bad"), None);
    assert_eq!(state.get("c"), Some(4));
    assert_eq!(state.get("worse"), None);
    assert_eq!(state.get("d"), Some(6));

    let status = client.status();
    assert!(!status.halted);
    assert_eq!(status.queued, 0);
    assert_eq!(status.in_flight, 0);
    assert_eq!(status.dead_letters, 2);
    assert_eq!(status.server_cursor, 4, "positions for a, b, c, d");
    let notice = status.last_rejection.expect("rejection notice");
    assert_eq!(notice.id, id_worse);
    assert!(!notice.queue_halted);

    let letters = client.dead_letters();
    assert_eq!(letters.iter().map(|letter| letter.seq).collect::<Vec<_>>(), vec![3, 5]);
    assert_eq!(letters[0].id, id_bad);
    assert_eq!(letters[1].id, id_worse);

    let events = client.drain_events();
    assert_eq!(
      events.iter().filter(|event| matches!(event, ClientEvent::Accepted { .. })).count(),
      4
    );
    assert_eq!(
      events.iter().filter(|event| matches!(event, ClientEvent::Rejected { .. })).count(),
      2
    );

    client.flush().unwrap();
    assert_eq!(snapshot_seqs(&database), vec![1, 2, 6]);
    assert_eq!(client.resume().unwrap(), None, "continue policy never halts");
    assert!(probe.seen_rx.recv_timeout(Duration::from_millis(80)).is_err());
  }

  // Reopen: dead commands stay dead and excluded from state; dead letters and
  // cursor persist.
  let client = Client::<TestApp>::builder().database(&database).user("alice").open().unwrap();
  let state = client.state();
  assert_eq!(state.get("a"), Some(1));
  assert_eq!(state.get("b"), Some(2));
  assert_eq!(state.get("bad"), None);
  assert_eq!(state.get("c"), Some(4));
  assert_eq!(state.get("worse"), None);
  assert_eq!(state.get("d"), Some(6));
  let status = client.status();
  assert_eq!(status.pending(), 0);
  assert_eq!(status.dead_letters, 2);
  assert_eq!(status.server_cursor, 4);
  assert!(!status.halted);
}
