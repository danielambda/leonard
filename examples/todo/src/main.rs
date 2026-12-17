use std::io::Write;
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use leonard::Client;
use leonard_todo::{CreateFolder, CreateTask, TodoApp, TodoCommand, describe, new_entity_id};

const USER: &str = "demo-user";

fn open_client(database: &str) -> Result<Client<TodoApp>> {
  Ok(
    Client::<TodoApp>::builder()
      .database(database)
      .user(USER)
      .batch_linger(Duration::from_millis(2))
      .open()?,
  )
}

fn main() -> Result<()> {
  let args: Vec<String> = std::env::args().skip(1).collect();
  let Some(command) = args.first().map(String::as_str) else {
    print_usage();
    return Ok(());
  };

  match command {
    "seed" => {
      let database = args.get(1).context("usage: leonard-todo seed <database>")?;
      let client = open_client(database)?;
      let folder_id = new_entity_id();
      client.dispatch(TodoCommand::CreateFolder(CreateFolder {
        id: folder_id.clone(),
        title: "Inbox".to_owned(),
      }))?;
      for (title, description) in [
        ("Buy milk", "Two litres, oat"),
        ("Send invoice", "Attach the signed timesheet"),
        ("Book dentist", ""),
      ] {
        client.dispatch(TodoCommand::CreateTask(CreateTask {
          id: new_entity_id(),
          folder_id: folder_id.clone(),
          title: title.to_owned(),
          description: description.to_owned(),
          deadline_unix_ms: None,
        }))?;
      }
      client.flush()?;
      print!("{}", describe(&client.state(), &client.status()));
    }
    "status" => {
      let database = args.get(1).context("usage: leonard-todo status <database>")?;
      let client = open_client(database)?;
      print!("{}", describe(&client.state(), &client.status()));
    }
    "crash-child" => {
      // Test helper: queue some work, make it durable, announce READY, then
      // stay alive until the parent test kills this process abruptly. There is
      // no graceful shutdown and no destructor; recovery must come from SQLite.
      let database = args.get(1).context("usage: leonard-todo crash-child <database>")?;
      let client = open_client(database)?;
      let folder_id = new_entity_id();
      client.dispatch(TodoCommand::CreateFolder(CreateFolder {
        id: folder_id.clone(),
        title: "Crash test".to_owned(),
      }))?;
      for index in 0..3 {
        client.dispatch(TodoCommand::CreateTask(CreateTask {
          id: new_entity_id(),
          folder_id: folder_id.clone(),
          title: format!("Survives kill {index}"),
          description: "written before SIGKILL".to_owned(),
          deadline_unix_ms: None,
        }))?;
      }
      client.flush()?;
      println!("READY");
      std::io::stdout().flush()?;
      loop {
        thread::sleep(Duration::from_secs(60));
      }
    }
    "help" | "--help" | "-h" => print_usage(),
    other => bail!("unknown command `{other}`\n\n{}", usage_text()),
  }
  Ok(())
}

fn print_usage() {
  print!("{}", usage_text());
}

fn usage_text() -> &'static str {
  "leonard-todo — offline-first to-do client prototype\n\n\
   USAGE:\n\
     leonard-todo seed <database>         queue sample data offline, flush, print state\n\
     leonard-todo status <database>       reopen the database and print state + queue\n\
     leonard-todo crash-child <database>  test helper: write, flush, print READY, sleep\n\n\
   The example has no network transport, so every command stays queued; reopen\n\
   the same database to see state rebuilt from the persisted command log.\n"
}
