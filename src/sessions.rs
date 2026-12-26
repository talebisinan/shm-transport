//! The server's side of its connections, apart from how it waits for them.

use crate::connection::Side;
use crate::ring::{SMALLEST_RECORD, Tag};
use crate::{Connection, Result};
use std::collections::VecDeque;
use std::os::fd::{AsFd, BorrowedFd};
use std::time::{Duration, Instant};

/// How many requests one client gets served before the next one's turn.
const REQUESTS_PER_TURN: usize = 64;

/// The most answers that wait for each other before the client sees them.
const LARGEST_BATCH: u32 = 64;

/// How long a batch of answers should take at most, counting the time to work them out.
const LONGEST_BATCH: Duration = Duration::from_micros(5);

/// The name of a client in one [`Sessions`]. It is never used again for another client.
pub type ClientId = u32;

/// A request, by its client and the tag that the client gave it. Nothing stops a client from using a tag for
/// several requests at once, which only confuses that client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestId {
    /// Who sent it.
    pub client: ClientId,
    /// Which of the client's requests it is.
    pub tag: Tag,
}

/// What [`Sessions::next`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    /// A request of this length, which needs one [`Sessions::answer`].
    Request(RequestId, usize),
    /// This client is gone, because it left, broke the protocol or got too large a response.
    Dropped(ClientId),
}

/// All clients of a server. It gives their requests one at a time and takes the answers, in any order.
///
/// It never waits. An event loop calls [`Sessions::next`] while there is work, and otherwise sleeps between
/// [`Sessions::prepare_to_sleep`] and [`Sessions::wake`] until a client's socket has something to read.
#[derive(Debug)]
pub struct Sessions {
    /// In the order of their ids, since new ones go at the end.
    sessions: Vec<Session>,
    next_id: ClientId,
    /// The client whose turn it is, and how many requests it has had.
    turn: usize,
    served: usize,
    batch: Batch,
    concurrency: usize,
}

impl Sessions {
    /// No clients yet. Of each one, up to `concurrency` requests are given before they are answered, so that a
    /// slow one doesn't hold up the others.
    ///
    /// # Panics
    /// If `concurrency` is 0.
    pub fn new(concurrency: usize) -> Self {
        assert!(concurrency > 0, "a server has to take at least one request at a time");
        Sessions {
            sessions: Vec::new(),
            next_id: 0,
            turn: 0,
            served: 0,
            batch: Batch::default(),
            concurrency,
        }
    }

    /// Adds a client.
    pub fn add(&mut self, connection: Connection) -> ClientId {
        let id = self.next_id;
        self.next_id = id.checked_add(1).expect("four billion clients have come and gone");
        self.sessions.push(Session::new(id, connection, self.concurrency));
        id
    }

    /// How many clients there are.
    pub fn len(&self) -> usize {
        self.sessions.len()
    }

    /// Whether there are no clients.
    pub fn is_empty(&self) -> bool {
        self.sessions.is_empty()
    }

    /// Whether this client is still there.
    pub fn contains(&self, id: ClientId) -> bool {
        self.position(id).is_some()
    }

    /// The socket of this client, for an event loop to watch. The loop has to read and ignore the bytes that
    /// arrive, and call [`Sessions::leave`] when the socket ends.
    pub fn socket(&self, id: ClientId) -> Option<BorrowedFd<'_>> {
        self.position(id).map(|position| self.sessions[position].connection.as_fd())
    }

    /// Writes the next request to the start of `request`, which has to have room for the longest message.
    /// Gives `None` if no client has one. Clients take turns.
    pub fn next(&mut self, request: &mut [u8]) -> Option<Event> {
        for _ in 0..=self.sessions.len() {
            if self.served >= REQUESTS_PER_TURN {
                self.end_turn();
            }
            if self.turn >= self.sessions.len() {
                self.turn = 0;
            }
            let session = self.sessions.get_mut(self.turn)?;
            let id = session.id;
            match session.take_request(request) {
                Ok(Some((tag, length))) => {
                    self.served += 1;
                    return Some(Event::Request(RequestId { client: id, tag }, length));
                }
                Ok(None) if session.is_finished() => {}
                Ok(None) => {
                    self.end_turn();
                    continue;
                }
                Err(_) => {}
            }
            self.sessions.remove(self.turn);
            self.served = 0;
            return Some(Event::Dropped(id));
        }
        None
    }

    /// Answers a request. If the client's ring is full, a copy waits here until the client reads.
    ///
    /// If the client's next request is already there, the answer may wait for that one's, so that one update
    /// shows the client both. [`Sessions::next`] shows them as soon as there is no such request, and before
    /// that if the answers take long. Call [`Sessions::flush`] if the next call of it isn't soon.
    ///
    /// It does nothing if the client is gone. If the response is too large, the client is dropped, which
    /// [`Sessions::next`] reports.
    pub fn answer(&mut self, request: RequestId, response: &[u8]) {
        if let Some(position) = self.position(request.client) {
            let session = &mut self.sessions[position];
            session.answer(request.tag, response);
            // Only the client whose turn it is has a batch, since the others aren't looked at soon.
            if position != self.turn || !self.batch.goes_on_after_answer(session.connection.has_message()) {
                session.connection.flush();
            }
        }
    }

    /// Answers several requests, as [`Sessions::answer`] does, but shows the clients all of them right away. This
    /// is for event loops that collect answers anyway, which saves updates if one client's are next to each other.
    pub fn answer_all<'a>(&mut self, answers: impl IntoIterator<Item = (RequestId, &'a [u8])>) {
        let mut current: Option<(ClientId, usize)> = None;
        for (request, response) in answers {
            let position = match current {
                Some((client, position)) if client == request.client => position,
                _ => {
                    self.flush_at(current);
                    current = None;
                    let Some(position) = self.position(request.client) else { continue };
                    current = Some((request.client, position));
                    position
                }
            };
            self.sessions[position].answer(request.tag, response);
        }
        self.flush_at(current);
    }

    fn flush_at(&mut self, client: Option<(ClientId, usize)>) {
        if let Some((_, position)) = client {
            self.sessions[position].connection.flush();
        }
    }

    /// Shows the clients all answers so far.
    pub fn flush(&mut self) {
        if let Some(session) = self.sessions.get_mut(self.turn) {
            session.connection.flush();
            self.batch.end();
        }
    }

    /// Says that a client closed its socket. Requests that it sent before still count.
    pub fn leave(&mut self, id: ClientId) {
        if let Some(position) = self.position(id) {
            let session = &mut self.sessions[position];
            // That is as many as its ring can hold. A hostile client could go on writing to it for ever.
            session.requests_left.get_or_insert(session.connection.max_message() / SMALLEST_RECORD + 1);
        }
    }

    /// Drops a client at once.
    pub fn remove(&mut self, id: ClientId) {
        if let Some(position) = self.position(id) {
            self.sessions.remove(position);
            self.served = 0;
        }
    }

    /// Asks the clients to ring when they next do something, and gives whether to sleep. If not, there is
    /// already something to do. Either way, [`Sessions::wake`] has to come next.
    pub fn prepare_to_sleep(&mut self) -> bool {
        for session in &mut self.sessions {
            session.connection.flush();
            session.raise();
        }
        // Looking again after raising the flags is what keeps a wake-up from getting lost.
        !self.sessions.iter_mut().any(Session::has_work)
    }

    /// Ends what [`Sessions::prepare_to_sleep`] began.
    pub fn wake(&mut self) {
        for session in &mut self.sessions {
            session.lower();
        }
    }

    fn end_turn(&mut self) {
        self.flush();
        self.turn += 1;
        self.served = 0;
    }

    #[inline]
    fn position(&self, id: ClientId) -> Option<usize> {
        if self.sessions.get(self.turn).is_some_and(|session| session.id == id) {
            return Some(self.turn);
        }
        self.sessions.binary_search_by_key(&id, |session| session.id).ok()
    }
}

/// How many answers to one client to show it at once.
///
/// An answer that waits for the next one is late by the time that the next takes. So an answer with no other
/// request behind it never waits, and batches only grow while they are quick.
#[derive(Debug)]
struct Batch {
    size: u32,
    limit: u32,
    /// When the work on this batch began, or nearly so for the first in a row.
    start: Option<Instant>,
}

impl Default for Batch {
    fn default() -> Self {
        Batch { size: 0, limit: 1, start: None }
    }
}

impl Batch {
    /// Counts an answer, and gives whether it may wait for the next one.
    #[inline]
    fn goes_on_after_answer(&mut self, is_next_there: bool) -> bool {
        self.size += 1;
        if !is_next_there {
            self.end();
            return false;
        }
        // Looking at the clock takes about as long as a small message, so a batch does it only a few times.
        if self.size >= self.limit || self.size.is_power_of_two() && self.is_late() {
            self.end();
            self.start = Some(Instant::now());
            return false;
        }
        true
    }

    fn is_late(&mut self) -> bool {
        self.start.get_or_insert_with(Instant::now).elapsed() > LONGEST_BATCH
    }

    /// Ends a batch, and sets the limit of the next by how long it took.
    fn end(&mut self) {
        if let Some(start) = self.start.take() {
            let is_late = start.elapsed() > LONGEST_BATCH;
            self.limit = if is_late { 1 } else { (self.limit * 2).min(LARGEST_BATCH) };
        }
        self.size = 0;
    }
}

#[derive(Debug)]
struct Session {
    id: ClientId,
    connection: Connection,
    /// How many of its requests may be under way, and how many are.
    concurrency: usize,
    running: usize,
    /// Responses that found no room. Until they are sent, the client's requests wait. So one that doesn't read
    /// its responses only holds up itself, and this never holds more than `concurrency` of them.
    outbox: VecDeque<(Tag, Vec<u8>)>,
    /// A response can't be sent, so the connection has to end.
    has_failed: bool,
    /// How many more requests to take, for a client that has left.
    requests_left: Option<usize>,
}

impl Session {
    fn new(id: ClientId, connection: Connection, concurrency: usize) -> Self {
        Session {
            id,
            connection,
            concurrency,
            running: 0,
            outbox: VecDeque::new(),
            has_failed: false,
            requests_left: None,
        }
    }

    fn take_request(&mut self, into: &mut [u8]) -> Result<Option<(Tag, usize)>> {
        if self.has_failed {
            return Err(crate::Error::MessageTooLarge);
        }
        if !self.send_outbox()? || !self.has_capacity() {
            return Ok(None);
        }
        if let Some(left) = &mut self.requests_left {
            if *left == 0 {
                return Ok(None);
            }
            *left -= 1;
        }
        let request = self.connection.try_receive_into(into)?;
        if request.is_some() {
            self.running += 1;
        } else if let Some(left) = &mut self.requests_left {
            *left = 0;
        }
        Ok(request)
    }

    fn answer(&mut self, tag: Tag, response: &[u8]) {
        debug_assert!(self.running > 0, "an answer without a request");
        self.running -= 1;
        let is_sent = self.outbox.is_empty()
            && self.connection.try_queue(tag, response).unwrap_or_else(|_| {
                self.has_failed = true;
                true
            });
        if !is_sent {
            self.outbox.push_back((tag, response.to_vec()));
        }
    }

    /// Sends as much of the outbox as fits, and gives whether that is all of it.
    #[inline]
    fn send_outbox(&mut self) -> Result<bool> {
        while let Some((tag, response)) = self.outbox.front() {
            if !self.connection.try_send(*tag, response)? {
                return Ok(false);
            }
            self.outbox.pop_front();
        }
        Ok(true)
    }

    /// Whether another request may be under way.
    fn has_capacity(&self) -> bool {
        self.running < self.concurrency
    }

    /// Whether the client has left and nothing more will come of it.
    fn is_finished(&self) -> bool {
        // Nobody will read what is still in the outbox.
        self.requests_left.is_some_and(|left| !self.outbox.is_empty() || left == 0 && self.running == 0)
    }

    fn raise(&mut self) {
        if !self.outbox.is_empty() {
            self.connection.raise(Side::Outgoing);
        } else if self.has_capacity() {
            self.connection.raise(Side::Incoming);
        }
    }

    fn lower(&mut self) {
        self.connection.lower(Side::Outgoing);
        self.connection.lower(Side::Incoming);
    }

    /// Whether taking a request would get anything done. An error counts, since it ends the connection.
    fn has_work(&mut self) -> bool {
        if self.has_failed {
            return true;
        }
        if let Some(left) = self.requests_left {
            return self.is_finished() || left > 0 && self.has_capacity();
        }
        if !self.outbox.is_empty() {
            return self.send_outbox().unwrap_or(true);
        }
        self.has_capacity() && self.connection.has_message()
    }
}
