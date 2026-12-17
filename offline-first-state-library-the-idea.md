# Offline-first state library: the idea

## Why it exists

Most apps assume the network is always there. Phones are offline all the time: planes, tunnels, bad signal. Every app team ends up rebuilding the same machinery: a local copy of the data, a queue of changes waiting for the server, retries, and a way to recover when the server says no. This library is that machinery, built once, in Rust, so it is fast and runs on every platform.

It is for single-user apps. One user, no real-time collaboration, no merge conflicts between people.

## What “state” means here

The app has two kinds of state, and the library treats them differently.

- **Synced state** is the data the user cares about and the server must know: folders, tasks, titles, descriptions, deadlines, done flags. It lives in memory, changes only through commands, and is persisted and sent to the server.
- **Local UI state** is everything the server never needs: which tab is open, what is typed in a text box, scroll position. It is changed directly, with no command, no queue and no replay. It can optionally be saved to disk so it survives a restart.

Rollback only rewinds synced state. A failed command never wipes out what the user typed in the meantime.

## What it does

1. **Holds the state in memory.** Reads are instant. The UI subscribes to changes.
2. **Persists every synced change in SQLite**, hidden from the developer. The app survives being killed or the phone restarting.
3. **Queues changes for the server.** When the network returns, it sends them in order, with retries. Each command has a client-generated id, so a resend is never applied twice.
4. **Exposes connectivity as plain state.** The app can say “offline, three changes waiting” with no extra work.
5. **Handles failure by replay.** If the server rejects a command, the core rewinds to the last snapshot and replays everything after it, skipping the bad one. The app is told why.

## What the developer writes

- A state type (a plain Rust struct).
- A command type (an enum, one variant per user action that must reach the server).
- One deterministic apply function: state plus command gives new state.

Then they call dispatch and subscribe. Snapshots, the queue, SQLite and retries are the library’s job.

## Key design decisions

- **Commands are opaque data.** The framework never needs to understand what a command means, which keeps it independent of any one app.
- **Two lanes.** Local-only UI state (which tab is open, text in a box) is mutated directly. Only data that must sync goes through commands.
- **Optimistic updates.** Memory changes immediately, the database write happens in the background and is batched. Speed over the last few milliseconds of durability, with a flush-now call for important changes.
- **Failure policy is the developer’s choice.** Halt the queue at a failure, or continue and drop just the bad command. Default: halt.
- **Network effects are separate from local effects**, so the app always knows if it is offline.
- **Composable.** Modules each have their own small command type, and a macro builds the parent enum and the forwarding, as a compile-time tree.
- **Versioned from day one.** Every stored command carries a version number, so queues on users’ phones stay readable after updates, and dependent commands can be added later.

## Server companion

A small Rust piece that receives batches, deduplicates by command id, validates, applies, and reports which commands succeeded. It shares the command types and apply function with the client.

## Staged plan

1. Queue plus SQLite persistence in one app, with a crash test.
2. Replay and rollback.
3. Server companion.
4. Mobile shells (iOS and Android).
5. Composition macros.
6. Dependent commands, with results of earlier commands feeding later ones.

## Open questions

- What happens when a user edits something that is still a placeholder: block the edit, or queue it?
- How do stored command names stay stable when a module is renamed? Upcasters cover shape changes, not names.
- How big can the in-memory state get before it needs a different approach?

## First test app

A to-do list: folders, tasks, titles, descriptions, deadlines, done flags.

## Typed commands and responses

Each command is its own struct and implements a trait with an associated response type, so request and response are tied together by the compiler. The queue erases this to a command name plus serialized bytes, and a registry decodes the response back into the right type. The server’s answer returns as an ack command, so it is recorded in the log and replay still works.

When a field depends on a server answer, it is typed as a wrapper: ready with data, waiting, or failed. Waiting carries a reason (request in flight, or offline), so the screen can draw a skeleton and say “will load when you’re back online”. Only state that waits on the network gets the wrapper.

## Dependent commands

A later command can reference “the result of command N”. A typed handle stands for the future value and the core swaps in the real value when the server answers. Programs are stored as rows of data, never closures, so branching on a result becomes a new command dispatched when the result lands. Staged after the flat version, with client-generated ids covering most cases.

## Versioning

- **Library version:** a schema number in SQLite and migrations on startup. A newer library reads older files, never the reverse.
- **Command version:** every stored command carries a version. Each change ships an upcaster from version N to N+1, chained, run on read in memory. Stored bytes are never rewritten. Old versions stay as real Rust structs, frozen in a module, so every step is type-checked.
- **State version:** state is a fold over commands, so snapshots are only a cache. On an app update, drop them and rebuild by replaying through the upcasters.
- **Risk:** a new field with no sensible value for old commands. Test upcasters with real old samples.

## Wire format and storage

Protobuf, for both the wire and SQLite. It is compact, has a schema, and old data stays readable when fields are added. Rust enums map to oneof, which needs a small wrapper message per variant and can arrive with nothing set, so that case must be handled. Alternatives considered: Flatbuffers and Cap’n Proto (faster reads, clunkier in Rust), postcard and bincode (no built-in evolution).

## Backend and sync

- The server is the durable archive; the phone is where the app lives.
- Thin server crate: one endpoint takes a batch, skips command ids it has seen, runs the shared apply logic, and reports per command. The developer still writes validation and permissions.
- Every command gets a server position number. Snapshots record the position they include.
- A fresh install downloads the newest snapshot, then the commands after it. A reconnecting client asks for everything since its last position.
- Permanently rejected commands go to a dead letter store with the reason, so they are visible and not lost.
- Queues are scoped by user and schema version, so a second user on the same phone never sees or sends the first user’s changes.

## Prior art

- [frontbox](https://github.com/NicolasMartino/frontbox): a durable outbox for Rust frontends, with SQLite and IndexedDB storage, dead letters, scoped queues, and a to-do app as its trial. It queues HTTP requests, not commands, and has no snapshot-and-replay rollback. Nothing is published yet.
- Syncular, SQLSync and similar engines sync database tables, often for collaboration.
- Axon and other event sourcing frameworks use upcasters on read: a revision number is stored with each event, and chained one-step functions transform old events without touching stored data.
- Not found, on a limited search: a pure command-and-apply core with snapshots, rollback by replay, and shared server logic.

## Name shortlist

Homer (homing pigeon), Ariadne (the thread back out of the labyrinth), Shelby or Leonard (Memento: state rebuilt from notes), Penelope, Sisyphus, Scheherazade, Ledger, Outbox, Keel, Harbor. Crates.io availability is unchecked.
