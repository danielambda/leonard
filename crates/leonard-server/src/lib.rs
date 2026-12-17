//! Placeholder for the Leonard server companion.
//!
//! Nothing is implemented here yet. The modules below sketch where each
//! planned responsibility will live; see `README.md` for the contract the
//! client prototype already expects.
//!
//! Planned flow for one batch:
//!
//! 1. [`batch`] authenticates the caller and receives an ordered batch.
//! 2. [`dedupe`] skips command ids already applied for this user/schema scope.
//! 3. [`positions`] assigns a monotonic server position to each new command.
//! 4. The shared application `App::decode` / `App::apply` validates and folds
//!    each command; failures go to [`dead_letters`].
//! 5. [`snapshots`] periodically stores state tagged with the position it
//!    includes; [`catchup`] serves fresh installs and reconnecting clients.

pub mod batch;
pub mod catchup;
pub mod dead_letters;
pub mod dedupe;
pub mod positions;
pub mod snapshots;

/// Reserved marker so the workspace has a compiling server crate to grow into.
pub const PLANNED: bool = true;
