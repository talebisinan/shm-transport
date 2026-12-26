use crate::acceptor::Seat;
use crate::error::pushed;
use crate::ring::{Tag, max_message};
use crate::segment::Segment;
use crate::sys::{self, Doorbell};
use crate::wake::Fenced;
use crate::{Error, Result};
use std::net::Shutdown;
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::{Duration, Instant};

/// How long a side polls before it sleeps, unless it is told otherwise.
pub const DEFAULT_SPIN: Duration = Duration::from_micros(50);

/// How long [`Connection::connect`] waits for the server.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// The first bytes that a server sends. The digits are the version of the protocol.
const MAGIC: [u8; 8] = *b"SHMTRN03";
const HELLO_SIZE: usize = 16;

/// How many bytes of messages wait for a flush at most. Past that, the peer could already be at work on the
/// first ones. This gave the most messages per second in the benchmark, both in a stream and in short bursts.
const LARGEST_BATCH: u64 = 4096;

/// How often a polling loop looks at the clock, which costs more than looking at the ring.
const POLLS_PER_CLOCK: u32 = 64;

/// One end of a connection, which sends and receives whole messages.
///
/// Each message has a tag of its sender's choice, and a response has that of its request. A server may answer
/// the requests of one client in any order, so a client that has several under way tells them apart by tag.
///
/// A Unix socket joins the two ends. It carries the shared memory's descriptor at the start. After that, one
/// byte wakes a sleeping peer, and its end shows that the peer closed the connection or died.
///
/// One thread at a time uses an end, since both directions share that socket.
#[derive(Debug)]
pub struct Connection {
    // Fields drop in order, so the place is free once the client can see that it is disconnected.
    seat: Option<Seat>,
    socket: UnixStream,
    segment: Segment,
    max_message: usize,
    spin: Duration,
}

impl Connection {
    /// Connects to the server that listens at this path. Containers can share one through a common volume.
    ///
    /// It waits for up to [`DEFAULT_CONNECT_TIMEOUT`] if the server is there but doesn't accept clients.
    pub fn connect(path: impl AsRef<Path>) -> Result<Self> {
        Self::connect_timeout(path, DEFAULT_CONNECT_TIMEOUT)
    }

    /// As [`Connection::connect`], with a time limit of at least a microsecond. It applies to each of the two
    /// steps, which are to reach the server and to get its answer.
    pub fn connect_timeout(path: impl AsRef<Path>, timeout: Duration) -> Result<Self> {
        let socket = sys::connect(path.as_ref(), timeout)?;
        let mut hello = [0; HELLO_SIZE];
        let (received, file) = sys::receive_with_fd(socket.as_fd(), &mut hello)?;
        if received != HELLO_SIZE {
            return Err(Error::Disconnected);
        }
        let (magic, capacity) = hello.split_at(MAGIC.len());
        if magic != MAGIC {
            return Err(Error::Handshake("this isn't a server of the same version"));
        }
        let file = file.ok_or(Error::Handshake("the server sent no memory"))?;
        let capacity = u64::from_le_bytes(capacity.try_into().expect("the hello has 8 more bytes"));
        let capacity = usize::try_from(capacity)
            .map_err(|_| Error::Handshake("the server chose an invalid capacity"))?;
        Ok(Self::new(socket, Segment::open(file.as_fd(), capacity)?, capacity))
    }

    /// Greets a client that just connected. It never waits for the client.
    pub(crate) fn accept(socket: UnixStream, capacity: usize) -> Result<Self> {
        let (segment, file) = Segment::create(capacity)?;
        let mut hello = [0; HELLO_SIZE];
        hello[..MAGIC.len()].copy_from_slice(&MAGIC);
        hello[MAGIC.len()..].copy_from_slice(&(capacity as u64).to_le_bytes());
        sys::send_with_fd(socket.as_fd(), &hello, file.as_fd())?;
        Ok(Self::new(socket, segment, capacity))
    }

    fn new(socket: UnixStream, segment: Segment, capacity: usize) -> Self {
        Connection { seat: None, socket, segment, max_message: max_message(capacity), spin: DEFAULT_SPIN }
    }

    /// Counts this connection as one of an event loop's clients until it is dropped.
    pub(crate) fn take_seat(&mut self, seat: Seat) {
        self.seat = Some(seat);
    }

    /// Sets how long this end polls before it sleeps. Polling avoids a system call and a wake-up, which take
    /// several microseconds, but it keeps a processor busy. Zero always sleeps.
    pub fn set_spin(&mut self, spin: Duration) {
        self.spin = spin;
    }

    /// The longest message that this connection can carry.
    pub fn max_message(&self) -> usize {
        self.max_message
    }

    /// Sends a request and waits for the next message, which replaces what `response` holds.
    ///
    /// There has to be no other request under way.
    pub fn call(&mut self, request: &[u8], response: &mut Vec<u8>) -> Result<()> {
        self.send(0, request)?;
        self.receive(response).map(drop)
    }

    /// Sends a message, and waits for room if there is none.
    ///
    /// If both ends only send, both end up waiting for the other, as with any socket.
    pub fn send(&mut self, tag: Tag, message: &[u8]) -> Result<()> {
        self.wait_until(Side::Outgoing, |connection| connection.try_send(tag, message))
    }

    /// As [`Connection::send`], but the peer may not see the message until [`Connection::flush`] or until this
    /// end waits for something. Sending several messages this way costs much less than one at a time.
    pub fn queue(&mut self, tag: Tag, message: &[u8]) -> Result<()> {
        self.wait_until(Side::Outgoing, |connection| connection.try_queue(tag, message))
    }

    /// Waits for a message, which replaces what `into` holds, and gives its tag. Messages that the peer sent
    /// before it left still arrive.
    pub fn receive(&mut self, into: &mut Vec<u8>) -> Result<Tag> {
        let mut received = 0;
        self.wait_until(Side::Incoming, |connection| {
            let tag = connection.try_receive(into)?;
            received = tag.unwrap_or(received);
            Ok(tag.is_some())
        })?;
        Ok(received)
    }

    /// Sends a message if there is room, and gives whether there was.
    ///
    /// The peer may still leave before it reads the message, as with any socket. A later wait then fails with
    /// [`Error::Disconnected`].
    pub fn try_send(&mut self, tag: Tag, message: &[u8]) -> Result<bool> {
        let is_queued = self.try_queue(tag, message)?;
        self.flush();
        Ok(is_queued)
    }

    /// Queues a message if there is room, as [`Connection::queue`] does, and gives whether there was.
    ///
    /// Anything that finds nothing to do or has to wait also flushes, so the two ends never wait for each
    /// other because of a message that is only queued.
    pub fn try_queue(&mut self, tag: Tag, message: &[u8]) -> Result<bool> {
        let is_queued = pushed(self.segment.outgoing().try_push(tag, message))?;
        if !is_queued || self.segment.outgoing().unpublished() >= LARGEST_BATCH {
            self.flush();
        }
        Ok(is_queued)
    }

    /// Shows the peer everything that this end has done, and wakes it if it waits for that.
    #[inline]
    pub fn flush(&mut self) {
        let has_sent = self.segment.outgoing().publish();
        let has_made_room = self.segment.incoming().release();
        if !has_sent && !has_made_room {
            return;
        }
        let fenced = Fenced::new();
        let is_awaited = has_sent && self.segment.outgoing().peer_flag().take(&fenced);
        let is_room_awaited = has_made_room && self.segment.incoming().peer_flag().take(&fenced);
        if is_awaited || is_room_awaited {
            sys::ring_doorbell(self.socket.as_fd());
        }
    }

    /// Receives a message if there is one, and gives its tag. It replaces what `into` holds.
    ///
    /// The peer may only get the message's room back when this end next sends, flushes or finds no message.
    pub fn try_receive(&mut self, into: &mut Vec<u8>) -> Result<Option<Tag>> {
        self.flush_if_drained();
        Ok(self.segment.incoming().try_pop(into)?)
    }

    /// As [`Connection::try_receive`], but writes the message to the start of `into` and gives its tag and
    /// length.
    ///
    /// # Panics
    /// If `into` is shorter than the message, which never happens if it has [`Connection::max_message`] bytes.
    pub fn try_receive_into(&mut self, into: &mut [u8]) -> Result<Option<(Tag, usize)>> {
        self.flush_if_drained();
        Ok(self.segment.incoming().try_pop_into(into)?)
    }

    /// Whether there is a message to receive. This never waits, and doesn't flush.
    pub fn has_message(&mut self) -> bool {
        self.segment.incoming().has_message()
    }

    /// Flushes if there is no message, or once the peer may be short of room.
    fn flush_if_drained(&mut self) {
        let incoming = self.segment.incoming();
        if !incoming.has_message() || incoming.holds_much() {
            self.flush();
        }
    }

    /// Asks the peer to ring when it does what this end waits for, and gives whether to sleep. If not, a
    /// message or some room may already be there.
    ///
    /// This is for an event loop that watches the connection's socket. It has to read and ignore the bytes that
    /// arrive there, and call [`Connection::wake`] before it tries again.
    pub fn prepare_to_sleep(&mut self, side: Side) -> bool {
        self.flush();
        self.raise(side);
        // Looking again after raising the flag is what keeps a wake-up from getting lost.
        !match side {
            Side::Incoming => self.segment.incoming().has_message(),
            Side::Outgoing => self.segment.outgoing().has_changed(),
        }
    }

    /// Ends what [`Connection::prepare_to_sleep`] began.
    pub fn wake(&mut self, side: Side) {
        self.lower(side);
    }

    /// Runs `step` until it gives `true`: first in a loop for the spin time, and then after each wake-up.
    fn wait_until(&mut self, side: Side, mut step: impl FnMut(&mut Self) -> Result<bool>) -> Result<()> {
        if step(self)? || self.poll(&mut step)? {
            return Ok(());
        }
        loop {
            self.raise(side);
            // Looking again after raising the flag is what keeps a wake-up from getting lost.
            let outcome = step(self).and_then(|done| match done {
                true => Ok(Wait::Done),
                false => Ok(Wait::Woken(sys::answer_doorbell(self.socket.as_fd(), true)?)),
            });
            self.lower(side);
            match outcome? {
                Wait::Done => return Ok(()),
                // The peer may have done its part just before it left.
                Wait::Woken(Doorbell::Closed) => {
                    return if step(self)? { Ok(()) } else { Err(Error::Disconnected) };
                }
                Wait::Woken(_) if step(self)? => return Ok(()),
                Wait::Woken(_) => {}
            }
        }
    }

    fn poll(&mut self, step: &mut impl FnMut(&mut Self) -> Result<bool>) -> Result<bool> {
        if self.spin.is_zero() {
            return Ok(false);
        }
        let start = Instant::now();
        while start.elapsed() < self.spin {
            for _ in 0..POLLS_PER_CLOCK {
                std::hint::spin_loop();
                if step(self)? {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    pub(crate) fn raise(&mut self, side: Side) {
        match side {
            Side::Outgoing => self.segment.outgoing().own_flag().raise(),
            Side::Incoming => self.segment.incoming().own_flag().raise(),
        }
    }

    pub(crate) fn lower(&mut self, side: Side) {
        match side {
            Side::Outgoing => self.segment.outgoing().own_flag().lower(),
            Side::Incoming => self.segment.incoming().own_flag().lower(),
        }
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        // What it has sent still counts.
        self.flush();
        // Closing it wouldn't be enough for the peer to notice if an event loop still has a duplicate.
        let _ = self.socket.shutdown(Shutdown::Both);
    }
}

impl AsFd for Connection {
    /// The socket, for an event loop to watch. Only its end means anything by itself.
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.socket.as_fd()
    }
}

/// What an end waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    /// Room to send.
    Outgoing,
    /// A message to receive.
    Incoming,
}

enum Wait {
    Done,
    Woken(Doorbell),
}
