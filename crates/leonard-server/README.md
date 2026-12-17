# leonard-server (planned)

The server is the durable archive. This crate is intentionally a stub in the
first prototype; the client library does not depend on it.

Planned shape:

```text
crates/leonard-server/
  src/
    lib.rs          # public server API and wiring
    batch.rs        # one endpoint: receive an ordered batch, return per-command results
    dedupe.rs       # skip command ids already applied (idempotent resends)
    positions.rs    # assign every accepted command a monotonic server position
    snapshots.rs    # store and serve snapshots tagged with the position they include
    catchup.rs      # fresh install: newest snapshot + commands after it;
                    # reconnecting client: everything since client_cursor
    dead_letters.rs # record permanently rejected commands with reasons
  migrations/       # server-side SQLite/Postgres schema (to be chosen)
```

Contract already fixed by the client prototype (`leonard::transport`):

- `BatchRequest` carries `user_id`, `schema_version`, `client_cursor`,
  `halt_on_failure`, and ordered commands each with a stable `id`, `name`,
  `version`, and protobuf payload.
- Commands are deduplicated by `id` per user/schema scope. A resend of an
  already-applied command returns `Accepted` with the original position.
- If `halt_on_failure` is true, processing stops at the first `Rejected`
  command; later commands are left unapplied and may be omitted from the
  response.
- Each `Accepted` result carries the server position; typed responses use the
  command's declared `response_name`.
- The server will reuse the application's `App::apply`, `App::decode`, and
  command upcasters, so validation and apply semantics match the client.

Still to build: HTTP/transport binding, authentication, per-user persistence,
shared application-logic packaging, and a server-side replay test suite.
