# Leonard — offline-first state library (first prototype)

Leonard is the client-side core described in
[`offline-first-state-library-the-idea.md`](offline-first-state-library-the-idea.md):
synced state lives in memory, every synced change is a command that is
persisted to SQLite and queued for the server, and a server rejection rewinds
state to the last snapshot and replays the log without the bad command.

This repository implements the **first prototype** of the client:

- Stage 1 — queue plus SQLite persistence, with a real process-kill crash test.
- Stage 2 — snapshot-and-replay rollback for both failure policies.
- Versioned commands and upcasters on read, queue scoping, typed command
  metadata, retry with stable ids, dead letters, and persisted queue halts.

The server companion and composition macros are present as compiling scaffolds
with their responsibilities and future folder layout written down. Nothing in
the client depends on them yet.

## Workspace layout

```text
.
├── Cargo.toml                     # workspace
├── flake.nix                      # Rust toolchain, clippy, rustfmt, sqlite CLI
├── crates/
│   ├── leonard/                   # the client library
│   │   ├── src/
│   │   │   ├── lib.rs             # public API + crate docs
│   │   │   ├── command.rs         # Command trait, StoredCommand, App contract
│   │   │   ├── client.rs          # Client, builder, subscriptions, LocalState hooks
│   │   │   ├── engine.rs          # background persistence + sync worker, replay
│   │   │   ├── local.rs           # LocalState<T>: direct-mutation UI lane
│   │   │   ├── status.rs          # SyncStatus, FailurePolicy, events, dead letters
│   │   │   ├── transport.rs       # Transport trait, batch/result types, RetryPolicy
│   │   │   ├── error.rs
│   │   │   └── storage/
│   │   │       ├── mod.rs         # log/snapshot/new-entry records
│   │   │       └── sqlite.rs      # schema, migrations, scoped queries, transactions
│   │   └── tests/
│   │       ├── common/mod.rs      # test app + recording fake server
│   │       ├── client_core.rs     # persistence, scoping, retries, responses, local lane
│   │       ├── rollback.rs        # halt/continue replay, halted restart, snapshots
│   │       └── versioning.rs      # v1 -> v2 upcaster, stale snapshot rebuild
│   ├── leonard-server/            # PLACEHOLDER: planned server companion
│   │   ├── README.md              # batch/dedupe/positions/snapshots contract
│   │   └── src/{lib,batch,dedupe,positions,snapshots,catchup,dead_letters}.rs
│   └── leonard-macros/            # PLACEHOLDER: planned composition macros
│       ├── README.md
│       └── src/lib.rs
└── examples/
    └── todo/                      # shared to-do domain + offline CLI + crash test
        ├── src/lib.rs             # TodoState, command structs, TodoApp::apply
        ├── src/main.rs            # `leonard-todo seed|status|crash-child <db>`
        └── tests/crash.rs         # kills a child process with SIGKILL and reopens
```

## Quick start

With Nix:

```sh
nix develop
cargo test --workspace
cargo run -p leonard-todo -- seed /tmp/leonard-todo.sqlite
cargo run -p leonard-todo -- status /tmp/leonard-todo.sqlite
sqlite3 /tmp/leonard-todo.sqlite \
  'select seq, name, version, status from commands order by seq;'
```

`seed` queues one folder and three tasks while offline, calls `flush()`, and
prints the optimistic state plus queue counters. `status` opens a new process
on the same database and shows the state rebuilt from SQLite, with all four
commands still pending. The example has no network transport, so commands stay
queued until a transport accepts them.

`flake.nix` uses [rust-flake](https://github.com/juspay/rust-flake) (Crane) to
expose every workspace crate as a package and a clippy check, plus `cargo test`
and `cargo fmt` flake checks. The pinned toolchain comes from
`rust-toolchain.toml`, and the devShell adds `mold`, `jujutsu`, `nixd`, and the
`sqlite` CLI. SQLite itself is compiled in through `rusqlite`'s `bundled`
feature, so the build does not depend on a system SQLite library.

`nix flake check` runs the whole suite, and `nix build .#leonard-todo` builds a
single crate.

## What the developer writes

The to-do example in [`examples/todo/src/lib.rs`](examples/todo/src/lib.rs) is
the complete reference:

1. A protobuf state type (`TodoState`).
2. Command structs implementing `leonard::Command`; each declares a stable
   `NAME`, a `VERSION`, a `RESPONSE_NAME`, and a typed `Response` message.
3. A `TodoCommand` enum and a `TodoApp` type implementing `leonard::App`:
   `apply`, `encode`, and `decode`. `decode` dispatches on the stable name and
   calls each command's `upcast(version, bytes)`.
4. Call `Client::<TodoApp>::builder()...open()`, then `dispatch`, `state`,
   `subscribe`, `flush`, `set_online`, `resume`, `status`, `dead_letters`.

The core never interprets a payload. It only sees a stable name, version,
protobuf bytes, the expected response name, and a log sequence.

## How the prototype works

### Two lanes

- **Synced state** changes only through `Client::dispatch`. It is applied
  optimistically in memory before `dispatch` returns, then queued.
- **Local UI state** is `LocalState<T>`: `get`, `set`, `update`, `subscribe`.
  It has no command, queue, persistence, or replay. A rollback rebuilds only
  the synced state and never touches `LocalState<T>`. Disk persistence for the
  local lane is left to the host in this prototype.

### Background engine

Each client has one `leonard-engine` thread that owns the SQLite connection and
the transport. `dispatch` sends a message to it and returns immediately.

- The writer batches commands for a short linger window (5 ms by default, or 64
  commands), then commits them in one SQLite transaction with
  `synchronous = FULL`. `flush()` inserts a barrier message; the engine commits
  everything before it and answers once the transaction is durable.
- The engine sends only persisted commands, in log order, respecting
  `RetryPolicy::max_batch`.
- A transport error leaves memory untouched, keeps the same command ids,
  requeues the batch, and retries with capped exponential backoff. A server
  that sees a resent id must deduplicate it.
- No transport (or `online == false`) simply leaves commands queued. The host
  reports connectivity with `set_online(bool)`; `SyncStatus` exposes `online`,
  `queued`, `in_flight`, `pending()`, `dead_letters`, `halted`,
  `server_cursor`, `retry_attempt`, `last_error`, and `last_rejection`.
- `subscribe` callbacks receive `(&State, &SyncStatus)` after memory changes,
  outside the client lock. Dropping the returned `Subscription` unsubscribes.
  Callbacks run on whichever thread triggered the change (caller for
  `dispatch`, engine thread for acks/rejections/rollbacks). Reads and
  `dispatch` are safe inside a callback; blocking calls such as `flush` or
  `resume` must not be made from a callback running on the engine thread, so
  hand work back to the UI loop instead.
- A crash before the linger window commits, or before `flush()` returns, can
  lose the last few commands. That is the deliberate optimistic trade-off;
  `flush()` is the durability barrier and the crash test uses it.

### SQLite layout and scoping

`schema_version` is Leonard's own SQLite layout version (`PRAGMA user_version`,
currently 1). Every application table is keyed by `(user_id, schema_version)`
where `schema_version` is `App::SCHEMA_VERSION`. A second user, or the same
user after an incompatible app schema bump, sees a completely separate queue,
snapshots, dead letters, server cursor, and halt marker.

| Table | Purpose |
| --- | --- |
| `commands` | Append-only command log: seq, id, name, version, payload, response name, status (`pending`/`acked`/`dead`), server position, response bytes, timestamp |
| `snapshots` | Cached state protobuf at a log seq, tagged with `App::STATE_VERSION` |
| `dead_letters` | Permanently rejected commands with code, message, and time |
| `scope_meta` | Per-scope `server_cursor` and persisted `halted_by` marker |

Commands, snapshots, and local UI state are protobuf; the queue envelope and
batch types are plain Rust structures intended to be carried over protobuf
transport later. The response payload for an accepted command is validated
against the command's `RESPONSE_NAME` and stored on the command row.

### Failure, rollback, and replay

`FailurePolicy` is chosen per client (default `Halt`):

- **Halt**: stop processing the batch at the first rejection. Any later
  results in that batch are ignored and those commands remain queued. State is
  rewound, the bad command is dead-lettered, the queue is paused, and a
  `Halted` marker is persisted. `resume()` clears the marker durably and lets
  later commands continue.
- **Continue**: process the whole batch. Every rejected command is
  dead-lettered and skipped; accepted commands behind it stay accepted.

Rollback is always the same operation:

1. Find the newest snapshot with the current `STATE_VERSION` strictly before
   the earliest rejected command.
2. Decode it (or start from `Default`) and replay every log entry after it that
   is neither already dead nor rejected in this batch.
3. In one SQLite transaction: mark rejected rows `dead`, insert dead letters,
   delete every snapshot at or after the earliest rejected command, insert the
   rebuilt snapshot at the latest log sequence, and leave the cursor at the
   last accepted server position.

Snapshots are also written every `snapshot_interval` commands on dispatch. If
the process dies after a rejection was persisted, the rebuilt snapshot and dead
rows make the next startup produce the same state. A replay failure stops the
engine (`halted`, `last_error`, `ClientEvent::EngineError`) rather than
publishing corrupt state.

The application's `apply` must be deterministic and total for accepted
commands; replay correctness depends on it.

### Versioning

- **Library schema**: `PRAGMA user_version`, migrations on open. A newer file is
  refused with `Error::SchemaTooNew`.
- **Command version**: stored with every command row. `Command::upcast` decodes
  old shapes (kept as frozen structs) into the current one; stored bytes are
  never rewritten. The versioning test asserts the v1 payload in SQLite is
  byte-for-byte unchanged after a v2 app reads and extends the log.
- **State version**: `App::STATE_VERSION`. When it changes, snapshots from the
  old version are dropped and state is rebuilt by replaying through the
  upcasters.

## Status against the design note

Implemented in this prototype:

- [x] In-memory synced state with instant reads and subscriptions.
- [x] SQLite log, background batched writes, `flush()`, WAL + `synchronous=FULL`.
- [x] Ordered queue, client-generated UUID command ids, capped exponential retry.
- [x] Connectivity and queue exposed as plain `SyncStatus`.
- [x] Halt and Continue failure policies, dead letters, persisted halt, `resume`.
- [x] Snapshot-and-replay rollback with snapshot invalidation and rebuild.
- [x] Local UI lane (`LocalState<T>`) untouched by rollback.
- [x] Scoping by user and app schema version.
- [x] Library schema migrations guard; command versions, upcasters, state
      version snapshot rebuild; stable wire names.
- [x] Typed command structs with associated response types; expected response
      name validation and response byte storage.
- [x] To-do domain and CLI example; abrupt-kill crash test.

Scaffolded or explicitly deferred to later stages:

- [ ] `leonard-server`: only module docs and the batch/dedupe/positions/catchup
      contract exist. No database, HTTP endpoint, or dedupe logic yet.
- [ ] `leonard-macros`: composition macros are documented as the future home
      for per-module command enums and parent forwarding.
- [ ] Ack-as-command state effects and a response registry: response bytes are
      validated and persisted, but there is not yet an `apply_ack` pass that
      updates typed state wrappers (Ready/Waiting/Failed) during replay.
- [ ] Dependent commands and typed handles for future server results.
- [ ] Fresh-install snapshot download and reconnect catch-up (server side).
- [ ] Compaction/pruning of old in-memory log entries; the log grows for the
      lifetime of the process (SQLite rows are never deleted).
- [ ] Mobile shells, async transport splitting, request timeouts, and local
      lane disk persistence.

## Tests

`cargo test --workspace` runs all of the following:

| Test | What it proves |
| --- | --- |
| `client_core::offline_dispatch_is_immediate_durable_and_rebuilt_on_restart` | Optimistic memory, batched SQLite write, `flush`, pending queue and state rebuilt in a new process |
| `client_core::local_rejection_changes_nothing` | Local `apply` errors do not bump seq, change state, or enqueue |
| `client_core::subscriptions_fire_and_can_unsubscribe` | Subscriber delivery and drop-to-unsubscribe |
| `client_core::queues_are_scoped_by_user_and_schema_version` | Two users and two app schema versions share one file without leaking |
| `client_core::transport_retries_same_ids_with_backoff_and_accepts` | Offline queueing, identical ids across retries, cursor, events, backoff reset |
| `client_core::typed_response_payloads_are_validated_and_persisted` | Response name check, response bytes stored, cursor survives restart |
| `client_core::local_lane_is_direct_and_never_queued` | UI lane mutates directly, notifies, never enters the queue |
| `client_core::deep_queue_is_drained_in_bounded_ordered_batches` | 30 offline commands go out as batches of 7, 7, 7, 7, 2 in id order, each with the previous cursor |
| `client_core::concurrent_dispatch_is_serialized_and_persisted_in_order` | Four threads dispatching at once produce one ordered 100-row log, one state fold, and 100 distinct ids |
| `client_core::newer_library_schema_is_refused_instead_of_misread` | `SchemaTooNew` guard |
| `rollback::halt_policy_rewinds_replays_keeps_local_lane_and_waits_for_resume` | Snapshot base, replay skipping bad command, dead letter/event, local lane intact, pause, resume sends only the rest |
| `rollback::halted_queue_stays_halted_across_restart_until_resumed` | Halt marker persists across restart; no send until `resume`; resume persists too |
| `rollback::continue_policy_drops_bad_commands_and_replaces_invalidated_snapshots` | Multiple rejections in one batch, later commands accepted, snapshot seqs and dead state survive restart |
| `versioning::old_command_versions_are_upcast_on_read_and_stored_bytes_are_never_rewritten` | Frozen v1 struct, v2 upcaster, stale snapshot replacement, new v2 commands, untouched v1 bytes |
| `todo::crash::flushed_commands_survive_an_abrupt_process_kill` | Real child process is SIGKILLed after `flush`; reopened database has full state and four pending commands |

## Known prototype limits

- The engine uses one thread for persistence and transport. A slow transport
  delays disk commits; a transport that never returns makes `flush` and client
  drop wait. Real transports should set timeouts; splitting the workers is a
  follow-up.
- Subscriber callbacks triggered by sync/rollback run on the engine thread.
  Calling `flush()` or `resume()` from such a callback waits on the engine
  thread and deadlocks; reads and `dispatch()` are fine.
- A persistence failure after optimistic state changed is fatal for that
  process: the engine halts and reports `Error::Persistence` from `flush`.
- In-memory log entries are not compacted after snapshots.
- `halted` state is restored only for scoped pending commands; there is no
  dead-letter deletion/requeue API beyond observing letters and calling
  `resume`.
- The client uses blocking `std` threads, `rusqlite` with bundled SQLite, and
  `prost` message derives. It is not yet audited for wasm or mobile targets.
