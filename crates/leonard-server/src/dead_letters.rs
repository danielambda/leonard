//! Server-side dead letters (planned).
//!
//! Permanently rejected commands are recorded with their reason so they stay
//! visible and are not silently lost. Clients already keep their own dead
//! letter copy and halt or continue according to their failure policy; the
//! server-side record is the durable audit trail.
