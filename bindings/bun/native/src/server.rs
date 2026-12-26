//! A server, of which each thread has a part. JavaScript can't send objects of this module to another thread,
//! so a part has a number until its thread opens it.

use crate::mailbox::{Header, Inbox, Outbox};
use crate::{duplicate, poll, status, to_throw};
use napi::Env;
use napi::bindgen_prelude::{ArrayBuffer, Function, Result};
use napi_derive::napi;
use shm_transport::ring::max_message;
use shm_transport::{Arrivals, Event, RequestId, Sessions};
use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};

/// One thread's part of a server.
pub struct Part {
    sessions: Sessions,
    arrivals: Arrivals,
    capacity: usize,
}

/// A part, unless it is closed. Only one thread uses it at a time, so nobody ever waits for the lock.
type SharedPart = Arc<Mutex<Option<Part>>>;

/// All parts that aren't closed, by their numbers.
#[derive(Default)]
struct Parts {
    next: u32,
    open: HashMap<u32, SharedPart>,
}

static PARTS: LazyLock<Mutex<Parts>> = LazyLock::new(Mutex::default);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Part {
    /// Gives the number of a new part.
    pub fn register(arrivals: Arrivals, concurrency: usize, capacity: usize) -> u32 {
        let part = Part { sessions: Sessions::new(concurrency), arrivals, capacity };
        let mut parts = lock(&PARTS);
        let number = parts.next;
        parts.next += 1;
        parts.open.insert(number, Arc::new(Mutex::new(Some(part))));
        number
    }
}

/// Closes a part and all of its connections. New clients go to the other parts, and the last one frees the path.
/// It does nothing if the part is closed. Another thread may only do this once the part's own has ended.
#[napi]
pub fn close_part(number: u32) {
    let part = lock(&PARTS).open.remove(&number);
    if let Some(part) = part {
        lock(&part).take();
    }
}

/// A client that arrived.
#[napi(object)]
pub struct Arrival {
    /// The client's number.
    pub client: u32,
    /// A new descriptor of its socket, which the caller closes.
    pub socket: i32,
}

/// One thread's part of a server, until `closePart`.
#[napi]
pub struct NativeServer {
    part: SharedPart,
    outbox: Outbox,
    inbox: Inbox,
}

#[napi]
impl NativeServer {
    /// Opens the part with this number, for the thread that calls this.
    #[napi(factory)]
    pub fn open(number: u32) -> Result<Self> {
        let part = lock(&PARTS).open.get(&number).cloned().ok_or_else(closed)?;
        let max_message = lock(&part).as_ref().map(|part| max_message(part.capacity)).ok_or_else(closed)?;
        Ok(NativeServer { part, outbox: Outbox::new(max_message), inbox: Inbox::new(max_message) })
    }

    /// A function that sends the answers in the outbox, all of them, and fills the inbox with requests and the
    /// ends of clients. It gives the number of these, or a status. Answers to clients that are gone are ignored.
    ///
    /// It is a function because calling a method takes twice as long.
    #[napi]
    pub fn exchange<'env>(&self, env: &'env Env) -> Result<Function<'env, (), i32>> {
        let (part, outbox, inbox) = (self.part.clone(), self.outbox.clone(), self.inbox.clone());
        env.create_function_from_closure("exchange", move |_| {
            Ok(match &mut *lock(&part) {
                Some(part) => exchange(part, &outbox, &inbox),
                None => status::CLOSED,
            })
        })
    }

    #[napi]
    pub fn outbox<'env>(&self, env: &'env Env) -> Result<ArrayBuffer<'env>> {
        self.outbox.share(env)
    }

    #[napi]
    pub fn inbox<'env>(&self, env: &'env Env) -> Result<ArrayBuffer<'env>> {
        self.inbox.share(env)
    }

    /// A new descriptor of a socket that has something to read when a client arrives, and that ends once no more
    /// will. The caller closes it.
    #[napi]
    pub fn arrivals(&self) -> Result<i32> {
        self.with(|part| duplicate(&part.arrivals))?
    }

    /// Takes a client that arrived, if there is one.
    #[napi]
    pub fn accept(&self) -> Result<Option<Arrival>> {
        self.with(|part| {
            while let Some(connection) = part.arrivals.try_next() {
                if let Ok(socket) = duplicate(&connection) {
                    return Some(Arrival { client: part.sessions.add(connection), socket });
                }
            }
            None
        })
    }

    /// Accepts no more clients, on any thread. `accept` still gives those that were accepted before.
    #[napi]
    pub fn stop_accepting(&self) -> Result<()> {
        self.with(|part| part.arrivals.stop_accepting())
    }

    /// Says that a client's socket ended. Once its last requests are answered, the inbox gets its end.
    #[napi]
    pub fn leave(&self, client: u32) -> Result<()> {
        self.with(|part| part.sessions.leave(client))
    }

    /// Drops a client at once.
    #[napi]
    pub fn drop_client(&self, client: u32) -> Result<()> {
        self.with(|part| part.sessions.remove(client))
    }

    /// Gives whether the event loop may sleep until a socket has something to read. If not, there is already
    /// something to do. `wake` has to come next.
    #[napi]
    pub fn prepare_to_sleep(&self) -> Result<bool> {
        self.with(|part| part.sessions.prepare_to_sleep())
    }

    /// Ends what `prepareToSleep` began.
    #[napi]
    pub fn wake(&self) -> Result<()> {
        self.with(|part| part.sessions.wake())
    }

    fn with<T>(&self, run: impl FnOnce(&mut Part) -> T) -> Result<T> {
        lock(&self.part).as_mut().map(run).ok_or_else(closed)
    }
}

fn closed() -> napi::Error {
    to_throw("the server is closed")
}

fn exchange(Part { sessions, .. }: &mut Part, outbox: &Outbox, inbox: &Inbox) -> i32 {
    let mut records = outbox.records();
    sessions.answer_all(
        records.by_ref().map(|(Header { client, tag, .. }, response)| (RequestId { client, tag }, response)),
    );
    outbox.remove(records.at());
    let (limit, spin) = outbox.wanted();
    let count = inbox.fill(limit, |index, into| {
        Some(match poll(index, spin, || sessions.next(into))? {
            Event::Request(RequestId { client, tag }, length) => {
                Header { length: length as u32, tag, client, is_end: 0 }
            }
            Event::Dropped(client) => Header { length: 0, tag: 0, client, is_end: 1 },
        })
    });
    count as i32
}
