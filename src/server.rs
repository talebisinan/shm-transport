use crate::connection::DEFAULT_SPIN;
use crate::ring::{is_valid_capacity, max_message};
use crate::sys::{self, Doorbell, Epoll};
use crate::{Arrivals, ClientId, Event, Listener, Result, Sessions};
use std::net::Shutdown;
use std::os::fd::AsFd;
use std::os::unix::net::UnixStream;
use std::panic;
use std::path::Path;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

const ARRIVALS: u64 = 0;
const SHUTDOWN: u64 = 1;
const FIRST_CLIENT: u64 = 2;

/// How many rounds a busy server makes before it looks for new, closed or shut down sockets.
const ROUNDS_PER_CHECK: u32 = 256;

/// How a server treats its clients.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ServerConfig {
    /// The bytes of buffer in each direction of each connection, a power of two from 4 KiB to 1 GiB. Linux
    /// only provides the pages that get used, and counts them against the container that first uses them.
    pub capacity: usize,
    /// How long the server polls after its last request before it sleeps.
    pub spin: Duration,
    /// How many clients may be connected at once. Any more are turned away.
    pub max_clients: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        ServerConfig { capacity: 1 << 20, spin: DEFAULT_SPIN, max_clients: 256 }
    }
}

impl ServerConfig {
    /// # Panics
    /// If the capacity isn't valid.
    pub(crate) fn check(&self) {
        assert!(is_valid_capacity(self.capacity), "invalid capacity {}", self.capacity);
    }
}

/// A server that answers each request with one response.
///
/// Each of its threads is an event loop, which polls the rings of its own clients while there is work, and
/// sleeps in `epoll` otherwise.
#[derive(Debug)]
pub struct Server {
    listener: Listener,
    config: ServerConfig,
    /// It has something to read, namely its end, once the server is shut down.
    shutdown: UnixStream,
    shutdown_handle: ShutdownHandle,
}

/// Stops a server from another thread.
#[derive(Debug, Clone)]
pub struct ShutdownHandle(Arc<UnixStream>);

impl ShutdownHandle {
    /// Makes [`Server::run`] return soon. Requests that it hasn't read yet stay unanswered.
    pub fn shut_down(&self) {
        // This can only fail if it was done before, or if the server is gone.
        let _ = self.0.shutdown(Shutdown::Both);
    }
}

impl Server {
    /// Listens at this path, which has to be free or left over from a server that died.
    ///
    /// Any process that can write to the socket's file can connect, so the folder's permissions decide who may.
    ///
    /// # Panics
    /// If the capacity isn't valid.
    pub fn bind(path: impl AsRef<Path>, config: ServerConfig) -> Result<Self> {
        config.check();
        Self::on(Listener::bind(path)?, config)
    }

    /// Serves the clients of this socket, which other processes may share. See [`Listener`].
    ///
    /// # Panics
    /// If the capacity isn't valid.
    pub fn on(listener: Listener, config: ServerConfig) -> Result<Self> {
        config.check();
        let (shutdown, shutdown_handle) = UnixStream::pair()?;
        Ok(Server { listener, config, shutdown, shutdown_handle: ShutdownHandle(Arc::new(shutdown_handle)) })
    }

    /// A handle that stops this server.
    pub fn shutdown_handle(&self) -> ShutdownHandle {
        self.shutdown_handle.clone()
    }

    /// Serves all clients on this thread until [`ShutdownHandle::shut_down`] is called.
    ///
    /// `handler` gets a request and an empty buffer for the response. A slow one holds up every client. A
    /// client loses its connection if it breaks the protocol, or if the response to it is too large.
    pub fn run(self, handler: impl FnMut(&[u8], &mut Vec<u8>)) -> Result<()> {
        let arrivals = self.listener.deal(&self.config, 1)?;
        let arrivals = arrivals.into_iter().next().expect("there is one event loop");
        EventLoop::new(arrivals, &self.shutdown, &self.config)?.run(handler)
    }

    /// As [`Server::run`], but on this many threads. Each has its share of the clients, by their number.
    ///
    /// `new_handler` runs once on each thread, with the thread's index, and gives that thread's handler. The
    /// handlers share nothing unless `new_handler` lends them something. A slow one holds up the clients of its
    /// thread. While there is work, each thread keeps a processor busy, so more threads than processors are
    /// slower than fewer.
    ///
    /// An error or a panic on one thread stops them all, and is passed on.
    ///
    /// # Panics
    /// If `threads` is 0.
    pub fn run_on_threads<H: FnMut(&[u8], &mut Vec<u8>)>(
        self,
        threads: usize,
        new_handler: impl Fn(usize) -> H + Sync,
    ) -> Result<()> {
        let Server { listener, config, shutdown, shutdown_handle } = self;
        let arrivals = listener.deal(&config, threads)?;
        thread::scope(|scope| {
            let threads: Vec<_> = arrivals
                .into_iter()
                .enumerate()
                .map(|(index, arrivals)| {
                    let (config, shutdown, new_handler) = (&config, &shutdown, &new_handler);
                    let stop_others = StopOnDrop(shutdown_handle.clone());
                    scope.spawn(move || {
                        let _stop_others = stop_others;
                        EventLoop::new(arrivals, shutdown, config)?.run(new_handler(index))
                    })
                })
                .collect();
            // All of them are joined, and then the first failure counts.
            let results: Vec<_> = threads.into_iter().map(|thread| thread.join()).collect();
            results
                .into_iter()
                .try_for_each(|result| result.unwrap_or_else(|panic| panic::resume_unwind(panic)))
        })
    }
}

/// Shuts a server down when a thread of it ends, however that happens.
struct StopOnDrop(ShutdownHandle);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.shut_down();
    }
}

/// What one thread of a server does.
struct EventLoop {
    sessions: Sessions,
    arrivals: Arrivals,
    epoll: Epoll,
    spin: Duration,
    max_message: usize,
}

impl EventLoop {
    fn new(arrivals: Arrivals, shutdown: &UnixStream, config: &ServerConfig) -> Result<Self> {
        let epoll = Epoll::new()?;
        epoll.add(arrivals.as_fd(), ARRIVALS)?;
        epoll.add(shutdown.as_fd(), SHUTDOWN)?;
        Ok(EventLoop {
            // The handler answers each request before the next one is taken.
            sessions: Sessions::new(1),
            arrivals,
            epoll,
            spin: config.spin,
            max_message: max_message(config.capacity),
        })
    }

    fn run(mut self, mut handler: impl FnMut(&[u8], &mut Vec<u8>)) -> Result<()> {
        let mut request = vec![0; self.max_message];
        let mut response = Vec::new();
        let mut ready = Vec::new();
        let mut rounds = 0_u32;
        let mut idle_since = None;
        loop {
            rounds = rounds.wrapping_add(1);
            let is_idle = match self.sessions.next(&mut request) {
                Some(Event::Request(id, length)) => {
                    response.clear();
                    handler(&request[..length], &mut response);
                    self.sessions.answer(id, &response);
                    idle_since = None;
                    false
                }
                Some(Event::Dropped(client)) => {
                    // This also closes the socket, which leaves the `epoll` set.
                    debug_assert!(!self.sessions.contains(client));
                    false
                }
                None => {
                    std::hint::spin_loop();
                    self.is_spin_over(&mut idle_since, rounds)
                }
            };
            if is_idle {
                ready.clear();
                if self.sessions.prepare_to_sleep() {
                    self.epoll.wait(true, &mut ready)?;
                }
                self.sessions.wake();
                idle_since = None;
            } else if rounds.is_multiple_of(ROUNDS_PER_CHECK) {
                self.epoll.wait(false, &mut ready)?;
            } else {
                continue;
            }
            for &token in &ready {
                match token {
                    SHUTDOWN => return Ok(()),
                    ARRIVALS => self.accept()?,
                    client => self.answer_doorbell((client - FIRST_CLIENT) as ClientId),
                }
            }
        }
    }

    /// Whether the server has been idle for the spin time. It only looks at the clock now and then.
    fn is_spin_over(&self, idle_since: &mut Option<Instant>, rounds: u32) -> bool {
        if self.spin.is_zero() || self.sessions.is_empty() {
            return true;
        }
        match idle_since {
            None => {
                *idle_since = Some(Instant::now());
                false
            }
            Some(since) => rounds.is_multiple_of(32) && since.elapsed() >= self.spin,
        }
    }

    /// Takes every client that the acceptor has dealt to this thread.
    fn accept(&mut self) -> Result<()> {
        if sys::answer_doorbell(self.arrivals.as_fd(), false)? == Doorbell::Closed {
            // Nobody else will arrive, and the end would wake this thread again and again.
            self.epoll.remove(self.arrivals.as_fd())?;
        }
        while let Some(connection) = self.arrivals.try_next() {
            let client = self.sessions.add(connection);
            let socket = self.sessions.socket(client).expect("the client was just added");
            if self.epoll.add(socket, FIRST_CLIENT + u64::from(client)).is_err() {
                self.sessions.remove(client);
            }
        }
        Ok(())
    }

    /// Handles a client whose socket has something to say.
    fn answer_doorbell(&mut self, client: ClientId) {
        let Some(socket) = self.sessions.socket(client) else { return };
        if !matches!(sys::answer_doorbell(socket, false), Ok(Doorbell::Rung | Doorbell::Silent)) {
            self.sessions.leave(client);
        }
    }
}
