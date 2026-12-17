use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use leonard::Client;
use leonard_todo::TodoApp;

/// Stage 1 crash test. A real child process dispatches a folder and three
/// tasks, calls `flush()`, prints READY, and then sleeps. The parent kills it
/// abruptly (SIGKILL on Unix, TerminateProcess on Windows): no destructor, no
/// graceful engine shutdown, no SQLite close. Reopening the database must
/// rebuild the full state and still show all four commands queued.
#[test]
fn flushed_commands_survive_an_abrupt_process_kill() {
  let dir = tempfile::tempdir().unwrap();
  let database = dir.path().join("todo.sqlite");

  let mut child = Command::new(env!("CARGO_BIN_EXE_leonard-todo"))
    .arg("crash-child")
    .arg(&database)
    .stdout(Stdio::piped())
    .spawn()
    .expect("spawn crash-child");

  let stdout = child.stdout.take().expect("child stdout");
  let (line_tx, line_rx) = mpsc::channel();
  let reader = thread::spawn(move || {
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    while reader.read_line(&mut line).unwrap_or(0) > 0 {
      if line_tx.send(line.trim().to_owned()).is_err() {
        break;
      }
      line.clear();
    }
  });

  let deadline = Duration::from_secs(20);
  match line_rx.recv_timeout(deadline) {
    Ok(line) if line == "READY" => {}
    Ok(line) => panic!("unexpected child output before READY: {line}"),
    Err(error) => panic!("child did not become READY: {error}"),
  }

  // Abrupt death: do not let the child flush, close SQLite, or join threads.
  child.kill().expect("kill crash-child");
  let exit = child.wait().expect("wait for crash-child");
  assert!(!exit.success(), "child must not have exited gracefully");
  let _ = reader.join();

  // Fresh process, fresh SQLite connection, fresh engine.
  let client = Client::<TodoApp>::builder()
    .database(&database)
    .user("demo-user")
    .open()
    .expect("reopen after kill");

  let state = client.state();
  assert_eq!(state.folders.len(), 1);
  assert_eq!(state.folders[0].title, "Crash test");
  assert_eq!(state.tasks.len(), 3);
  for index in 0..3 {
    assert!(
      state.tasks.iter().any(|task| task.title == format!("Survives kill {index}")),
      "missing task {index} after crash recovery"
    );
  }

  let status = client.status();
  assert_eq!(status.queued, 4, "folder + three tasks are still pending");
  assert_eq!(status.pending(), 4);
  assert_eq!(status.in_flight, 0);
  assert_eq!(status.dead_letters, 0);
  assert!(!status.online);
  assert!(!status.halted);
}
