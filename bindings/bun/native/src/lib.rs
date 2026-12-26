//! The Node-API module for `bindings/bun/src`, which is its only user. `src/native.ts` describes it there.
//!
//! A call through Node-API takes over 0.1 µs, about as long as several messages. So one call, `exchange`, moves
//! many: it takes what JavaScript has written to an [`Outbox`](mailbox::Outbox), and fills an
//! [`Inbox`](mailbox::Inbox) that JavaScript reads. Both are memory that the two sides share.
//!
//! JavaScript's event loop does the sleeping. It watches a duplicate of each connection's socket, whose bytes
//! mean nothing by themselves.

#![cfg_attr(test, allow(dead_code, reason = "only the module for JavaScript has the functions for it"))]

mod client;
mod listener;
mod mailbox;
mod server;

use napi_derive::napi;
use shm_transport::Error;
use std::os::fd::{AsFd, IntoRawFd};
use std::time::{Duration, Instant};

/// What a negative result of `exchange` means. `src/status.ts` has the same numbers.
mod status {
    /// The peer closed the connection or died.
    pub const DISCONNECTED: i32 = -1;
    /// The message is longer than the connection allows.
    pub const TOO_LARGE: i32 = -2;
    /// The peer broke the protocol.
    pub const CORRUPTED: i32 = -3;
    /// Linux refused a call.
    pub const FAILED: i32 = -4;
    /// This end is closed.
    pub const CLOSED: i32 = -5;
}

fn status_of(error: &Error) -> i32 {
    match error {
        Error::Disconnected => status::DISCONNECTED,
        Error::MessageTooLarge => status::TOO_LARGE,
        Error::Corrupted => status::CORRUPTED,
        _ => status::FAILED,
    }
}

/// An error for JavaScript to throw.
fn to_throw(error: impl std::fmt::Display) -> napi::Error {
    napi::Error::from_reason(error.to_string())
}

/// A duplicate of a socket, which belongs to the caller.
fn duplicate(socket: &impl AsFd) -> napi::Result<i32> {
    socket.as_fd().try_clone_to_owned().map(IntoRawFd::into_raw_fd).map_err(to_throw)
}

/// How often a polling loop looks at the clock.
const POLLS_PER_CLOCK: u32 = 64;

/// Runs `step`, which looks for the message with this index of an exchange. For the first one, it goes on until
/// there is one or the time is up. The others are only taken if they are there, since waiting a little for them
/// made nothing faster.
fn poll<T>(index: usize, spin: Duration, mut step: impl FnMut() -> Option<T>) -> Option<T> {
    if let Some(value) = step() {
        return Some(value);
    }
    if index > 0 || spin.is_zero() {
        return None;
    }
    let start = Instant::now();
    while start.elapsed() < spin {
        for _ in 0..POLLS_PER_CLOCK {
            std::hint::spin_loop();
            if let Some(value) = step() {
                return Some(value);
            }
        }
    }
    None
}

/// Keeps this thread on one processor, and gives whether it may use that one.
#[napi]
pub fn pin(processor: u32) -> bool {
    shm_transport::pin_current_thread(processor as usize).is_ok()
}
