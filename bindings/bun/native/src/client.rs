//! One client's end of a connection.

use crate::mailbox::{Header, Inbox, Outbox};
use crate::{duplicate, poll, status, status_of, to_throw};
use napi::Env;
use napi::bindgen_prelude::{ArrayBuffer, Function, Object, Result};
use napi_derive::napi;
use shm_transport::{Connection, Error, Side};
use std::cell::RefCell;
use std::rc::Rc;
use std::thread;
use std::time::Duration;

/// Connects to a server on a thread of its own, since that can take long. `timeout` is in milliseconds, and at
/// least 1.
#[napi(ts_return_type = "Promise<NativeConnection>")]
pub fn connect(env: &Env, path: String, timeout: u32) -> Result<Object<'_>> {
    let (deferred, promise) = env.create_deferred()?;
    let timeout = Duration::from_millis(timeout.into());
    thread::Builder::new()
        .name("shm-connect".to_owned())
        .spawn(move || match Connection::connect_timeout(path, timeout) {
            Ok(connection) => deferred.resolve(move |_| Ok(NativeConnection::new(connection))),
            Err(error) => deferred.reject(to_throw(error)),
        })
        .map_err(to_throw)?;
    Ok(promise)
}

/// A connection, until `close`.
#[napi]
pub struct NativeConnection(Rc<RefCell<End>>);

struct End {
    connection: Option<Connection>,
    outbox: Outbox,
    inbox: Inbox,
    /// Why the connection can't be used, once the messages before that are given.
    failure: Option<i32>,
}

#[napi]
impl NativeConnection {
    fn new(connection: Connection) -> Self {
        let max_message = connection.max_message();
        NativeConnection(Rc::new(RefCell::new(End {
            connection: Some(connection),
            outbox: Outbox::new(max_message),
            inbox: Inbox::new(max_message),
            failure: None,
        })))
    }

    /// A function that sends the outbox and fills the inbox. It gives the number of messages, or a status.
    /// Requests for which there is no room stay in the outbox.
    ///
    /// It is a function because calling a method takes twice as long.
    #[napi]
    pub fn exchange<'env>(&self, env: &'env Env) -> Result<Function<'env, (), i32>> {
        let end = self.0.clone();
        env.create_function_from_closure("exchange", move |_| Ok(end.borrow_mut().exchange()))
    }

    #[napi]
    pub fn outbox<'env>(&self, env: &'env Env) -> Result<ArrayBuffer<'env>> {
        self.0.borrow().outbox.share(env)
    }

    #[napi]
    pub fn inbox<'env>(&self, env: &'env Env) -> Result<ArrayBuffer<'env>> {
        self.0.borrow().inbox.share(env)
    }

    /// The longest message that the connection can carry.
    #[napi]
    pub fn max_message(&self) -> Result<u32> {
        self.with(|connection| connection.max_message() as u32)
    }

    /// A new descriptor of the connection's socket, which the caller closes.
    #[napi]
    pub fn socket(&self) -> Result<i32> {
        self.with(|connection| duplicate(connection))?
    }

    /// Gives whether the event loop may sleep until the socket has something to read. If not, there may already
    /// be a message, or room if `needs_room`. `wake` has to come next.
    #[napi]
    pub fn prepare_to_sleep(&self, needs_room: bool) -> Result<bool> {
        self.with(|connection| {
            connection.prepare_to_sleep(Side::Incoming)
                && (!needs_room || connection.prepare_to_sleep(Side::Outgoing))
        })
    }

    /// Ends what `prepareToSleep` began.
    #[napi]
    pub fn wake(&self) -> Result<()> {
        self.with(|connection| {
            connection.wake(Side::Incoming);
            connection.wake(Side::Outgoing);
        })
    }

    /// Closes the connection. Everything but this fails from now on.
    #[napi]
    pub fn close(&self) {
        self.0.borrow_mut().connection = None;
    }

    fn with<T>(&self, run: impl FnOnce(&mut Connection) -> T) -> Result<T> {
        self.0.borrow_mut().connection.as_mut().map(run).ok_or_else(|| to_throw("the connection is closed"))
    }
}

impl End {
    fn exchange(&mut self) -> i32 {
        let Some(connection) = &mut self.connection else { return status::CLOSED };
        if self.failure.is_none() {
            self.failure = send(connection, &self.outbox).err().map(|error| status_of(&error));
        }
        if let Some(failure) = self.failure {
            return failure;
        }
        let (limit, spin) = self.outbox.wanted();
        let count = self.inbox.fill(limit, |index, into| {
            match poll(index, spin, || connection.try_receive_into(into).transpose())? {
                Ok((tag, length)) => Some(Header { length: length as u32, tag, client: 0, is_end: 0 }),
                Err(error) => {
                    self.failure = Some(status_of(&error));
                    None
                }
            }
        });
        match self.failure {
            Some(failure) if count == 0 => failure,
            _ => count as i32,
        }
    }
}

/// Sends as much of the outbox as fits.
fn send(connection: &mut Connection, outbox: &Outbox) -> std::result::Result<(), Error> {
    let mut records = outbox.records();
    let start = records.at();
    while let Some((header, message)) = records.peek() {
        if !connection.try_queue(header.tag, message)? {
            break;
        }
        records.advance();
    }
    if records.at() != start {
        outbox.remove(records.at());
        connection.flush();
    }
    Ok(())
}
