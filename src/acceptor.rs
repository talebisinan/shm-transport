//! Accepts clients on a thread of its own, and deals them out to the event loops of a server.
//!
//! The thread sleeps until a client connects, so it costs next to nothing. With it, a client can connect even
//! while every event loop is busy.

use crate::{Connection, Listener, Result, ServerConfig, sys};
use std::io::{self, Write};
use std::net::Shutdown;
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::Duration;

/// How long to wait after an error that may pass, such as too many open files.
const RETRY_DELAY: Duration = Duration::from_millis(50);

/// How long a process leaves a new client to the others that share its socket, for each client that it has.
/// They can't see each other's load, but this way the one with the fewest is the first to accept.
const DELAY_PER_CLIENT: Duration = Duration::from_micros(200);

/// The most that [`DELAY_PER_CLIENT`] may add up to, for a process that isn't full.
const LONGEST_DELAY: Duration = Duration::from_millis(20);

/// The clients that are dealt to one event loop of a server, from [`Listener::deal`].
///
/// A new client goes to the event loop that has the fewest, and stays there. No two event loops share anything
/// that a message passes through, so they don't slow each other down.
#[derive(Debug)]
pub struct Arrivals {
    connections: Receiver<Connection>,
    doorbell: UnixStream,
    /// The last one to go ends the thread.
    acceptor: Arc<Acceptor>,
}

impl Arrivals {
    /// The next client that has connected, if there is one.
    pub fn try_next(&mut self) -> Option<Connection> {
        self.connections.try_recv().ok()
    }

    /// Accepts no more clients, for all of the server's event loops. Those that it has already accepted still
    /// arrive. Then the socket of [`Arrivals::as_fd`] ends.
    ///
    /// If the socket is shared, other processes still accept clients from it. Otherwise the path is free again.
    pub fn stop_accepting(&self) {
        self.acceptor.stop();
    }
}

impl AsFd for Arrivals {
    /// A socket that has something to read when a client arrives, for an event loop to watch. The loop has to
    /// read and ignore the bytes, and then call [`Arrivals::try_next`] until it gives `None`.
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.doorbell.as_fd()
    }
}

/// A client's place in an event loop, which is free again once this is dropped.
#[derive(Debug)]
pub(crate) struct Seat(Arc<AtomicUsize>);

impl Seat {
    fn take(taken: &Arc<AtomicUsize>) -> Self {
        taken.fetch_add(1, Ordering::Relaxed);
        Seat(taken.clone())
    }
}

impl Drop for Seat {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// The thread that accepts clients. It ends when this is dropped.
#[derive(Debug)]
struct Acceptor {
    /// The thread's end of this has something to read, namely its end, once it has to stop.
    stopper: UnixStream,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl Acceptor {
    /// Ends the thread, and returns once it has ended.
    fn stop(&self) {
        let _ = self.stopper.shutdown(Shutdown::Both);
        let mut thread = self.thread.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(thread) = thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for Acceptor {
    fn drop(&mut self) {
        self.stop();
    }
}

/// The acceptor's side of one event loop's [`Arrivals`].
struct EventLoop {
    connections: Sender<Connection>,
    doorbell: UnixStream,
    /// How many clients it has. Only the acceptor adds to it, so it can't pass the limit.
    taken: Arc<AtomicUsize>,
}

impl EventLoop {
    fn clients(&self) -> usize {
        self.taken.load(Ordering::Relaxed)
    }

    /// Gives it a client, or returns the client if the event loop has ended.
    fn hand_over(&mut self, connection: Connection) -> Option<Connection> {
        let refused = self.connections.send(connection).err().map(|refused| refused.0);
        // If the socket is full, the event loop already has bytes that will wake it.
        let _ = self.doorbell.write(&[1]);
        refused
    }
}

/// See [`Listener::deal`].
pub(crate) fn start_acceptor(
    listener: Listener,
    config: &ServerConfig,
    event_loops: usize,
) -> Result<Vec<Arrivals>> {
    assert!(event_loops > 0, "a server needs at least one event loop");
    config.check();
    let (mut inner, mut outer) = (Vec::new(), Vec::new());
    for _ in 0..event_loops {
        let (sender, receiver) = channel();
        let (ringer, doorbell) = UnixStream::pair()?;
        ringer.set_nonblocking(true)?;
        doorbell.set_nonblocking(true)?;
        inner.push(EventLoop { connections: sender, doorbell: ringer, taken: Arc::default() });
        outer.push((receiver, doorbell));
    }
    let (stopper, stopped) = UnixStream::pair()?;
    let accepting = Accepting {
        listener,
        stopped,
        capacity: config.capacity,
        max_clients: config.max_clients,
        event_loops: inner,
    };
    let thread = thread::Builder::new().name("shm-accept".to_owned()).spawn(move || accepting.run())?;
    let acceptor = Arc::new(Acceptor { stopper, thread: Mutex::new(Some(thread)) });
    let arrivals = outer.into_iter().map(|(connections, doorbell)| Arrivals {
        connections,
        doorbell,
        acceptor: acceptor.clone(),
    });
    Ok(arrivals.collect())
}

/// What the thread does.
struct Accepting {
    listener: Listener,
    stopped: UnixStream,
    capacity: usize,
    max_clients: usize,
    event_loops: Vec<EventLoop>,
}

impl Accepting {
    fn run(mut self) {
        while let Ok(true) = self.wait_for_client() {
            let clients = self.clients();
            let is_full = clients >= self.max_clients;
            if self.listener.is_shared() && self.is_stopped_within(delay(clients, is_full)) {
                return;
            }
            match self.listener.accept() {
                // A client that is turned away learns it from the end of its connection.
                Ok(Some(socket)) if !is_full => self.deal(socket),
                Ok(_) => {}
                // Someone shut the socket down.
                Err(error) if error.kind() == io::ErrorKind::InvalidInput => return,
                Err(_) if self.is_stopped_within(RETRY_DELAY) => return,
                Err(_) => {}
            }
        }
    }

    /// How many clients the server has.
    fn clients(&self) -> usize {
        self.event_loops.iter().map(EventLoop::clients).sum()
    }

    /// Sleeps until there may be a client, or gives `false` if the thread has to stop.
    fn wait_for_client(&self) -> io::Result<bool> {
        let [is_stopped, _] = sys::wait_to_read([self.stopped.as_fd(), self.listener.as_fd()], None)?;
        Ok(!is_stopped)
    }

    /// Sleeps for this long, or gives `true` as soon as the thread has to stop.
    fn is_stopped_within(&self, delay: Duration) -> bool {
        !delay.is_zero()
            && sys::wait_to_read([self.stopped.as_fd()], Some(delay)).is_ok_and(|[is_stopped]| is_stopped)
    }

    /// Greets a client for the event loop that has the fewest, and forgets event loops that have ended.
    fn deal(&mut self, socket: UnixStream) {
        // A failure here, such as a client that already left, is that client's problem.
        let Ok(mut connection) = Connection::accept(socket, self.capacity) else { return };
        while let Some((index, event_loop)) =
            self.event_loops.iter_mut().enumerate().min_by_key(|(_, event_loop)| event_loop.clients())
        {
            connection.take_seat(Seat::take(&event_loop.taken));
            match event_loop.hand_over(connection) {
                None => return,
                Some(refused) => connection = refused,
            }
            self.event_loops.swap_remove(index);
        }
    }
}

/// How long a process with this many clients leaves a new one to the others.
fn delay(clients: usize, is_full: bool) -> Duration {
    if is_full {
        return RETRY_DELAY;
    }
    let clients = u32::try_from(clients).unwrap_or(u32::MAX);
    DELAY_PER_CLIENT.saturating_mul(clients).min(LONGEST_DELAY)
}
