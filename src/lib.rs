//! Request/response messaging over shared memory, between processes or containers on one host.
//!
//! ```no_run
//! use shm_transport::{Connection, Server, ServerConfig};
//!
//! # fn server() -> shm_transport::Result<()> {
//! // In one process
//! let server = Server::bind("/run/app/echo.sock", ServerConfig::default())?;
//! server.run(|request, response| response.extend_from_slice(request))?;
//! # Ok(())
//! # }
//!
//! # fn client() -> shm_transport::Result<()> {
//! // In another one
//! let mut connection = Connection::connect("/run/app/echo.sock")?;
//! let mut response = Vec::new();
//! connection.call(b"hello", &mut response)?;
//! # Ok(())
//! # }
//! ```
//!
//! The crate has two layers:
//!
//! - **The protocol** ([`ring`], [`wake`]) moves messages through memory. It makes no system calls and uses
//!   only atomics and raw pointers.
//! - **The platform** ([`Connection`], [`Server`]) gets two processes to share that memory, puts them to
//!   sleep and wakes them, and notices when one dies. It is specific to Linux.
//!
//! The peer isn't trusted: everything it writes is checked before use, and a peer that breaks the protocol
//! loses its connection.

#[cfg(all(not(loom), not(target_os = "linux")))]
compile_error!("shm-transport needs Linux");

pub mod ring;
pub mod wake;

#[cfg(not(loom))]
mod acceptor;
#[cfg(not(loom))]
mod affinity;
#[cfg(not(loom))]
mod connection;
#[cfg(not(loom))]
mod error;
#[cfg(not(loom))]
mod listener;
#[cfg(not(loom))]
mod segment;
#[cfg(not(loom))]
mod server;
#[cfg(not(loom))]
mod sessions;
#[cfg(not(loom))]
mod sys;

#[cfg(not(loom))]
pub use acceptor::Arrivals;
#[cfg(not(loom))]
pub use affinity::pin_current_thread;
#[cfg(not(loom))]
pub use connection::{Connection, DEFAULT_CONNECT_TIMEOUT, DEFAULT_SPIN, Side};
#[cfg(not(loom))]
pub use error::{Error, Result};
#[cfg(not(loom))]
pub use listener::Listener;
#[cfg(not(loom))]
pub use server::{Server, ServerConfig, ShutdownHandle};
#[cfg(not(loom))]
pub use sessions::{ClientId, Event, RequestId, Sessions};

/// The atomics that the protocol uses, which loom replaces to explore every interleaving.
mod atomic {
    #[cfg(loom)]
    pub(crate) use loom::sync::atomic::{AtomicU32, AtomicU64, Ordering, fence};
    #[cfg(not(loom))]
    pub(crate) use std::sync::atomic::{AtomicU32, AtomicU64, Ordering, fence};
}
