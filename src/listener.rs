use crate::acceptor::{Arrivals, start_acceptor};
use crate::{Result, ServerConfig, sys};
use std::io;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};

/// A socket that clients connect to, each of which gets memory of its own.
///
/// [`Server`](crate::Server) has one inside. It is for programs that bring their own event loops, and for
/// servers that consist of several processes:
///
/// 1. One process calls [`Listener::bind`] and keeps the result, but accepts no clients.
/// 2. It passes the socket, from [`Listener::as_fd`](AsFd::as_fd), to the processes that it starts.
/// 3. Each of those calls [`Listener::inherit`] and serves. When one ends, new clients go to the others. While
///    there are none, clients wait.
#[derive(Debug)]
pub struct Listener {
    socket: UnixListener,
    /// The file that goes away with this, unless it belongs to another process.
    path: Option<PathBuf>,
}

impl Listener {
    /// Listens at this path, which has to be free or left over from a server that died. The path is free again
    /// once this is dropped.
    pub fn bind(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_owned();
        let listener = Listener { socket: listen(&path)?, path: Some(path) };
        listener.socket.set_nonblocking(true)?;
        Ok(listener)
    }

    /// Shares a socket that another process listens on. Nothing that happens to this end affects the others.
    pub fn inherit(socket: OwnedFd) -> Result<Self> {
        if !sys::is_listening(socket.as_fd())? {
            return Err(
                io::Error::new(io::ErrorKind::InvalidInput, "this isn't a listening Unix socket").into()
            );
        }
        let socket = UnixListener::from(socket);
        socket.set_nonblocking(true)?;
        Ok(Listener { socket, path: None })
    }

    /// Accepts clients from now on, and deals them out to this many event loops. The `spin` of the
    /// configuration is up to those.
    ///
    /// It stops once all of the [`Arrivals`] are dropped, or by [`Arrivals::stop_accepting`].
    ///
    /// # Panics
    /// If `event_loops` is 0 or the capacity isn't valid.
    pub fn deal(self, config: &ServerConfig, event_loops: usize) -> Result<Vec<Arrivals>> {
        start_acceptor(self, config, event_loops)
    }

    /// Whether other processes may accept clients from the same socket.
    pub(crate) fn is_shared(&self) -> bool {
        self.path.is_none()
    }

    /// The next client, if there is one.
    pub(crate) fn accept(&self) -> io::Result<Option<UnixStream>> {
        loop {
            match self.socket.accept() {
                Ok((socket, _)) => return Ok(Some(socket)),
                Err(error) => match error.kind() {
                    io::ErrorKind::WouldBlock => return Ok(None),
                    io::ErrorKind::Interrupted | io::ErrorKind::ConnectionAborted => {}
                    _ => return Err(error),
                },
            }
        }
    }
}

impl AsFd for Listener {
    /// The listening socket, for another process to [inherit](Listener::inherit).
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.socket.as_fd()
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        if let Some(path) = &self.path {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// Binds the path, and replaces a socket there that nobody listens to.
fn listen(path: &Path) -> io::Result<UnixListener> {
    match UnixListener::bind(path) {
        Err(error) if error.kind() == io::ErrorKind::AddrInUse => match UnixStream::connect(path) {
            Err(refused) if refused.kind() == io::ErrorKind::ConnectionRefused => {
                std::fs::remove_file(path)?;
                UnixListener::bind(path)
            }
            _ => Err(error),
        },
        result => result,
    }
}
