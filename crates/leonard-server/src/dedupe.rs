//! Idempotency (planned).
//!
//! The server remembers applied command ids per user/schema scope. Resending
//! an id that was already applied returns the original `Accepted` result and
//! its server position without running `apply` again.
//!
//! This is the server half of the client's at-least-once retry model: command
//! ids are generated on the client and reused on every retry.
