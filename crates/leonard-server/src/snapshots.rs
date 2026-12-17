//! Server snapshots (planned).
//!
//! The server is the durable archive. It periodically serializes the folded
//! application state and stores it with:
//! - the user/schema scope,
//! - the server position the snapshot includes,
//! - the application `STATE_VERSION`.
//!
//! Snapshots are a cache: the command log after the snapshot's position is
//! still the source of truth.
