//! Kioto synchronization primitives.
//!
//! Provides async-compatible synchronization primitives for Kioto's
//! single-threaded, busy-poll runtime model.

pub mod oneshot;

pub use oneshot::{channel as oneshot_channel, Receiver, RecvError, SendError, Sender};
