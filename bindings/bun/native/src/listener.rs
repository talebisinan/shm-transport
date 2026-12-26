//! Sockets that listen.

use crate::server::Part;
use crate::to_throw;
use napi::bindgen_prelude::Result;
use napi_derive::napi;
use shm_transport::{Listener, ServerConfig};
use std::os::fd::{AsFd, AsRawFd, BorrowedFd};

/// A listening socket, until `close` or `listen`.
#[napi]
pub struct NativeListener(Option<Listener>);

#[napi]
impl NativeListener {
    /// Listens at a path.
    #[napi(factory)]
    pub fn bind(path: String) -> Result<Self> {
        Listener::bind(path).map(|listener| NativeListener(Some(listener))).map_err(to_throw)
    }

    /// Shares a socket that another process listens on. The descriptor stays with the caller.
    #[napi(factory)]
    pub fn inherit(descriptor: i32) -> Result<Self> {
        if descriptor < 0 {
            return Err(to_throw("this isn't a descriptor"));
        }
        // SAFETY: the descriptor isn't -1, and Linux refuses to duplicate one that isn't open. JavaScript, which
        // could close it, doesn't run meanwhile.
        let socket = unsafe { BorrowedFd::borrow_raw(descriptor) }.try_clone_to_owned().map_err(to_throw)?;
        Listener::inherit(socket).map(|listener| NativeListener(Some(listener))).map_err(to_throw)
    }

    /// The socket's descriptor, which is open until `close`.
    #[napi]
    pub fn socket(&self) -> Result<i32> {
        let listener = self.0.as_ref().ok_or_else(|| to_throw("the listener is closed"))?;
        Ok(listener.as_fd().as_raw_fd())
    }

    /// Accepts clients for this many threads, and gives each one's number for `NativeServer.open`. This uses up
    /// the listener, even if it fails.
    ///
    /// The capacity has to be valid, and the other numbers at least 1, which `src/server.ts` checks.
    #[napi]
    pub fn listen(
        &mut self,
        threads: u32,
        capacity: u32,
        max_clients: u32,
        concurrency: u32,
    ) -> Result<Vec<u32>> {
        let listener = self.0.take().ok_or_else(|| to_throw("the listener is closed"))?;
        let mut config = ServerConfig::default();
        config.capacity = capacity as usize;
        config.max_clients = max_clients as usize;
        let arrivals = listener.deal(&config, threads as usize).map_err(to_throw)?;
        Ok(arrivals
            .into_iter()
            .map(|arrivals| Part::register(arrivals, concurrency as usize, config.capacity))
            .collect())
    }

    /// Closes the socket.
    #[napi]
    pub fn close(&mut self) {
        self.0 = None;
    }
}
