//! Server positions (planned).
//!
//! Every accepted command gets a monotonically increasing position within its
//! user/schema scope. Positions are what clients store as `server_cursor` and
//! what snapshots record as the point they include.
//!
//! Planned invariant: position assignment, command application, and the
//! dedupe record commit in the same transaction.
