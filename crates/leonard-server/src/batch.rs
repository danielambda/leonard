//! Batch endpoint (planned).
//!
//! Receives `leonard::BatchRequest`, validates the caller's permission for the
//! user/schema scope, and returns `leonard::BatchResponse`.
//!
//! Contract with the client:
//! - Commands are processed in order.
//! - If `halt_on_failure` is true, stop at the first permanent rejection and
//!   omit results for commands not processed; the client keeps them pending.
//! - A transport failure means "nothing was acknowledged"; the client will
//!   resend the same ids and rely on deduplication.
//! - Each accepted command returns its server position and optionally a typed
//!   response payload whose `name` matches the command's `RESPONSE_NAME`.
