//! To-do domain shared by the client example and, later, the server
//! companion. The state, commands, and deterministic apply function live here
//! so both sides fold the same log into the same state.

use leonard::prost::Message;
use leonard::{
  App, Command, CommandError, EncodedCommand, RejectReason, StoredCommand, encode_command,
};

/// Synced state for the to-do app.
#[derive(Clone, PartialEq, Message)]
pub struct TodoState {
  #[prost(message, repeated, tag = "1")]
  pub folders: Vec<Folder>,
  #[prost(message, repeated, tag = "2")]
  pub tasks: Vec<Task>,
}

impl TodoState {
  pub fn folder(&self, id: &str) -> Option<&Folder> {
    self.folders.iter().find(|folder| folder.id == id)
  }

  pub fn task(&self, id: &str) -> Option<&Task> {
    self.tasks.iter().find(|task| task.id == id)
  }

  pub fn tasks_in_folder<'a>(&'a self, folder_id: &'a str) -> impl Iterator<Item = &'a Task> {
    self.tasks.iter().filter(move |task| task.folder_id == folder_id)
  }
}

#[derive(Clone, PartialEq, Message)]
pub struct Folder {
  #[prost(string, tag = "1")]
  pub id: String,
  #[prost(string, tag = "2")]
  pub title: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct Task {
  #[prost(string, tag = "1")]
  pub id: String,
  #[prost(string, tag = "2")]
  pub folder_id: String,
  #[prost(string, tag = "3")]
  pub title: String,
  #[prost(string, tag = "4")]
  pub description: String,
  #[prost(int64, optional, tag = "5")]
  pub deadline_unix_ms: Option<i64>,
  #[prost(bool, tag = "6")]
  pub done: bool,
}

// ---------------------------------------------------------------------------
// Responses (typed through each command's `Command::Response`).
// ---------------------------------------------------------------------------

#[derive(Clone, PartialEq, Message)]
pub struct FolderSaved {
  #[prost(string, tag = "1")]
  pub id: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct TaskSaved {
  #[prost(string, tag = "1")]
  pub id: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct TaskDeleted {
  #[prost(string, tag = "1")]
  pub id: String,
}

// ---------------------------------------------------------------------------
// Commands. Names are stable data-format identifiers: do not rename them when
// Rust modules or types are renamed.
// ---------------------------------------------------------------------------

#[derive(Clone, PartialEq, Message)]
pub struct CreateFolder {
  #[prost(string, tag = "1")]
  pub id: String,
  #[prost(string, tag = "2")]
  pub title: String,
}

impl Command for CreateFolder {
  const NAME: &'static str = "todo.create_folder";
  const RESPONSE_NAME: &'static str = "todo.folder_saved";
  type Response = FolderSaved;
}

#[derive(Clone, PartialEq, Message)]
pub struct RenameFolder {
  #[prost(string, tag = "1")]
  pub id: String,
  #[prost(string, tag = "2")]
  pub title: String,
}

impl Command for RenameFolder {
  const NAME: &'static str = "todo.rename_folder";
  const RESPONSE_NAME: &'static str = "todo.folder_saved";
  type Response = FolderSaved;
}

#[derive(Clone, PartialEq, Message)]
pub struct CreateTask {
  #[prost(string, tag = "1")]
  pub id: String,
  #[prost(string, tag = "2")]
  pub folder_id: String,
  #[prost(string, tag = "3")]
  pub title: String,
  #[prost(string, tag = "4")]
  pub description: String,
  #[prost(int64, optional, tag = "5")]
  pub deadline_unix_ms: Option<i64>,
}

impl Command for CreateTask {
  const NAME: &'static str = "todo.create_task";
  const RESPONSE_NAME: &'static str = "todo.task_saved";
  type Response = TaskSaved;
}

#[derive(Clone, PartialEq, Message)]
pub struct EditTask {
  #[prost(string, tag = "1")]
  pub id: String,
  #[prost(string, tag = "2")]
  pub title: String,
  #[prost(string, tag = "3")]
  pub description: String,
  #[prost(int64, optional, tag = "4")]
  pub deadline_unix_ms: Option<i64>,
}

impl Command for EditTask {
  const NAME: &'static str = "todo.edit_task";
  const RESPONSE_NAME: &'static str = "todo.task_saved";
  type Response = TaskSaved;
}

#[derive(Clone, PartialEq, Message)]
pub struct SetTaskDone {
  #[prost(string, tag = "1")]
  pub id: String,
  #[prost(bool, tag = "2")]
  pub done: bool,
}

impl Command for SetTaskDone {
  const NAME: &'static str = "todo.set_task_done";
  const RESPONSE_NAME: &'static str = "todo.task_saved";
  type Response = TaskSaved;
}

#[derive(Clone, PartialEq, Message)]
pub struct DeleteTask {
  #[prost(string, tag = "1")]
  pub id: String,
}

impl Command for DeleteTask {
  const NAME: &'static str = "todo.delete_task";
  const RESPONSE_NAME: &'static str = "todo.task_deleted";
  type Response = TaskDeleted;
}

// ---------------------------------------------------------------------------
// Command set and App implementation.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub enum TodoCommand {
  CreateFolder(CreateFolder),
  RenameFolder(RenameFolder),
  CreateTask(CreateTask),
  EditTask(EditTask),
  SetTaskDone(SetTaskDone),
  DeleteTask(DeleteTask),
}

/// Zero-sized handle implementing Leonard's [`App`] contract.
pub struct TodoApp;

impl App for TodoApp {
  type State = TodoState;
  type Command = TodoCommand;

  const SCHEMA_VERSION: u32 = 1;
  const STATE_VERSION: u32 = 1;

  fn apply(state: &mut TodoState, command: &TodoCommand) -> Result<(), RejectReason> {
    match command {
      TodoCommand::CreateFolder(cmd) => {
        let title = cmd.title.trim();
        if cmd.id.is_empty() {
          return Err(RejectReason::new("todo.missing_id", "folder id must not be empty"));
        }
        if title.is_empty() {
          return Err(RejectReason::new("todo.empty_title", "folder title must not be empty"));
        }
        if state.folder(&cmd.id).is_some() {
          return Err(RejectReason::new("todo.duplicate_folder", "folder already exists"));
        }
        state.folders.push(Folder { id: cmd.id.clone(), title: title.to_owned() });
      }
      TodoCommand::RenameFolder(cmd) => {
        let title = cmd.title.trim();
        if title.is_empty() {
          return Err(RejectReason::new("todo.empty_title", "folder title must not be empty"));
        }
        let folder = state
          .folders
          .iter_mut()
          .find(|folder| folder.id == cmd.id)
          .ok_or_else(|| RejectReason::new("todo.folder_not_found", "folder does not exist"))?;
        folder.title = title.to_owned();
      }
      TodoCommand::CreateTask(cmd) => {
        let title = cmd.title.trim();
        if cmd.id.is_empty() {
          return Err(RejectReason::new("todo.missing_id", "task id must not be empty"));
        }
        if title.is_empty() {
          return Err(RejectReason::new("todo.empty_title", "task title must not be empty"));
        }
        if state.folder(&cmd.folder_id).is_none() {
          return Err(RejectReason::new("todo.folder_not_found", "folder does not exist"));
        }
        if state.task(&cmd.id).is_some() {
          return Err(RejectReason::new("todo.duplicate_task", "task already exists"));
        }
        state.tasks.push(Task {
          id: cmd.id.clone(),
          folder_id: cmd.folder_id.clone(),
          title: title.to_owned(),
          description: cmd.description.clone(),
          deadline_unix_ms: cmd.deadline_unix_ms,
          done: false,
        });
      }
      TodoCommand::EditTask(cmd) => {
        let title = cmd.title.trim();
        if title.is_empty() {
          return Err(RejectReason::new("todo.empty_title", "task title must not be empty"));
        }
        let task = state
          .tasks
          .iter_mut()
          .find(|task| task.id == cmd.id)
          .ok_or_else(|| RejectReason::new("todo.task_not_found", "task does not exist"))?;
        task.title = title.to_owned();
        task.description = cmd.description.clone();
        task.deadline_unix_ms = cmd.deadline_unix_ms;
      }
      TodoCommand::SetTaskDone(cmd) => {
        let task = state
          .tasks
          .iter_mut()
          .find(|task| task.id == cmd.id)
          .ok_or_else(|| RejectReason::new("todo.task_not_found", "task does not exist"))?;
        task.done = cmd.done;
      }
      TodoCommand::DeleteTask(cmd) => {
        let before = state.tasks.len();
        state.tasks.retain(|task| task.id != cmd.id);
        if state.tasks.len() == before {
          return Err(RejectReason::new("todo.task_not_found", "task does not exist"));
        }
      }
    }
    Ok(())
  }

  fn encode(command: &TodoCommand) -> EncodedCommand {
    match command {
      TodoCommand::CreateFolder(cmd) => encode_command(cmd),
      TodoCommand::RenameFolder(cmd) => encode_command(cmd),
      TodoCommand::CreateTask(cmd) => encode_command(cmd),
      TodoCommand::EditTask(cmd) => encode_command(cmd),
      TodoCommand::SetTaskDone(cmd) => encode_command(cmd),
      TodoCommand::DeleteTask(cmd) => encode_command(cmd),
    }
  }

  fn decode(stored: &StoredCommand) -> Result<TodoCommand, CommandError> {
    match stored.name.as_str() {
      CreateFolder::NAME => {
        Ok(TodoCommand::CreateFolder(CreateFolder::upcast(stored.version, &stored.payload)?))
      }
      RenameFolder::NAME => {
        Ok(TodoCommand::RenameFolder(RenameFolder::upcast(stored.version, &stored.payload)?))
      }
      CreateTask::NAME => {
        Ok(TodoCommand::CreateTask(CreateTask::upcast(stored.version, &stored.payload)?))
      }
      EditTask::NAME => {
        Ok(TodoCommand::EditTask(EditTask::upcast(stored.version, &stored.payload)?))
      }
      SetTaskDone::NAME => {
        Ok(TodoCommand::SetTaskDone(SetTaskDone::upcast(stored.version, &stored.payload)?))
      }
      DeleteTask::NAME => {
        Ok(TodoCommand::DeleteTask(DeleteTask::upcast(stored.version, &stored.payload)?))
      }
      other => Err(CommandError::UnknownCommand { name: other.to_owned() }),
    }
  }
}

/// Client-side generated id for a folder or task.
pub fn new_entity_id() -> String {
  uuid::Uuid::new_v4().to_string()
}

/// Renders state and sync counters for the CLI example.
pub fn describe(state: &TodoState, status: &leonard::SyncStatus) -> String {
  use std::fmt::Write as _;

  let mut out = String::new();
  let _ = writeln!(
    out,
    "sync: online={} pending={} (queued={}, in_flight={}) dead_letters={} halted={} cursor={}",
    status.online,
    status.pending(),
    status.queued,
    status.in_flight,
    status.dead_letters,
    status.halted,
    status.server_cursor
  );
  if let Some(error) = &status.last_error {
    let _ = writeln!(out, "last_error: {error}");
  }
  if let Some(notice) = &status.last_rejection {
    let _ = writeln!(
      out,
      "last_rejection: #{} {} `{}` ({})",
      notice.seq, notice.id, notice.command_name, notice.reason
    );
  }
  for folder in &state.folders {
    let _ = writeln!(out, "folder [{}] {}", folder.id, folder.title);
    for task in state.tasks_in_folder(&folder.id) {
      let done = if task.done { "x" } else { " " };
      let deadline = task.deadline_unix_ms.map(|ms| format!(" deadline={ms}")).unwrap_or_default();
      let _ =
        writeln!(out, "  [{done}] [{}] {}{} — {}", task.id, task.title, deadline, task.description);
    }
  }
  out
}
