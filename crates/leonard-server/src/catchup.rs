//! Client catch-up (planned).
//!
//! Two read paths:
//! - Fresh install: newest snapshot, then every accepted command after the
//!   snapshot's position.
//! - Reconnecting client: every accepted command after `client_cursor`.
//!
//! The client applies downloaded commands through the same `App::decode` and
//! `App::apply` fold, including command version upcasters.
