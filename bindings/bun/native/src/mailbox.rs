//! Messages on their way between Rust and JavaScript, in memory that both can reach. `src/mailbox.ts` is the
//! other half.
//!
//! A record is a [`Header`] and the message's bytes, and takes a multiple of 8 bytes. All numbers are `u32`s.
//!
//! JavaScript only touches the memory while no function of this module runs, since both are on one thread.

use napi::Env;
use napi::bindgen_prelude::{ArrayBuffer, Result};
use std::alloc::{Layout, alloc_zeroed, dealloc, handle_alloc_error};
use std::ptr::NonNull;
use std::slice;
use std::sync::Arc;
use std::time::Duration;

/// What comes before each message's bytes.
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct Header {
    /// The length of the message.
    pub length: u32,
    /// The tag of the request that this is or answers.
    pub tag: u32,
    /// The client that this comes from or goes to, if this end is a server.
    pub client: u32,
    /// 1 if this says that the client is gone, instead of a message. Otherwise 0.
    pub is_end: u32,
}

const HEADER_SIZE: usize = size_of::<Header>();

/// The start of an outbox. JavaScript writes it, except for `start` and `end` after an exchange.
#[repr(C)]
#[derive(Debug, Clone, Copy)]
struct Order {
    /// Where the records begin and end that wait to be sent.
    start: u32,
    end: u32,
    /// How long to poll if there is no message yet, in nanoseconds.
    spin: u32,
    /// The most messages to receive.
    limit: u32,
}

const ORDER_SIZE: usize = size_of::<Order>();

/// Once an inbox has this many bytes, the rest waits for the next exchange.
const INBOX_BYTES: usize = 64 * 1024;

/// How many bytes a record with a message of this length takes.
fn record_size(length: usize) -> usize {
    (HEADER_SIZE + length).next_multiple_of(8)
}

/// Zeroed memory, of which Linux only provides what gets used.
#[derive(Debug)]
struct Memory {
    start: NonNull<u8>,
    layout: Layout,
}

// SAFETY: this owns the memory, which isn't bound to a thread. Only one thread uses it at a time.
unsafe impl Send for Memory {}
// SAFETY: as above.
unsafe impl Sync for Memory {}

impl Memory {
    fn new(size: usize) -> Arc<Self> {
        let layout =
            Layout::from_size_align(size.next_multiple_of(8), 8).expect("a mailbox has at most 2 GiB");
        // SAFETY: the size isn't 0, since each mailbox has room for a header.
        let start = unsafe { alloc_zeroed(layout) };
        let start = NonNull::new(start).unwrap_or_else(|| handle_alloc_error(layout));
        Arc::new(Memory { start, layout })
    }

    /// The memory for JavaScript, which keeps it for as long as it has the result.
    fn share<'env>(self: &Arc<Self>, env: &'env Env) -> Result<ArrayBuffer<'env>> {
        let start = self.start.as_ptr();
        // SAFETY: the memory lives until the last `Arc` is gone, of which the buffer has one.
        unsafe {
            ArrayBuffer::from_external(env, start, self.layout.size(), self.clone(), |_, memory| drop(memory))
        }
    }

    /// Only one slice of it may exist at a time, which each method of a mailbox makes sure of.
    #[expect(clippy::mut_from_ref, reason = "the memory is shared with JavaScript, so this can't own it")]
    fn bytes(&self) -> &mut [u8] {
        // SAFETY: the memory is initialized. JavaScript doesn't run now, and nobody else has a slice of it.
        unsafe { slice::from_raw_parts_mut(self.start.as_ptr(), self.layout.size()) }
    }
}

impl Drop for Memory {
    fn drop(&mut self) {
        // SAFETY: this is what `new` allocated.
        unsafe { dealloc(self.start.as_ptr(), self.layout) };
    }
}

/// Reads four numbers.
fn read_words(bytes: &[u8], at: usize) -> [u32; 4] {
    let word = |i: usize| u32::from_ne_bytes(bytes[at + 4 * i..][..4].try_into().expect("four bytes"));
    [word(0), word(1), word(2), word(3)]
}

fn write_words(bytes: &mut [u8], at: usize, words: [u32; 4]) {
    for (to, word) in bytes[at..at + 16].chunks_exact_mut(4).zip(words) {
        to.copy_from_slice(&word.to_ne_bytes());
    }
}

/// Messages from JavaScript. A clone has the same memory.
#[derive(Debug, Clone)]
pub struct Outbox(Arc<Memory>);

impl Outbox {
    /// Has room for at least one message of the longest kind.
    pub fn new(max_message: usize) -> Self {
        let outbox = Outbox(Memory::new(ORDER_SIZE + INBOX_BYTES + record_size(max_message)));
        outbox.set_order(Order { start: ORDER_SIZE as u32, end: ORDER_SIZE as u32, spin: 0, limit: 0 });
        outbox
    }

    pub fn share<'env>(&self, env: &'env Env) -> Result<ArrayBuffer<'env>> {
        self.0.share(env)
    }

    fn order(&self) -> Order {
        let [start, end, spin, limit] = read_words(self.0.bytes(), 0);
        Order { start, end, spin, limit }
    }

    fn set_order(&self, Order { start, end, spin, limit }: Order) {
        write_words(self.0.bytes(), 0, [start, end, spin, limit]);
    }

    /// The most messages to receive, and how long to poll for the first.
    pub fn wanted(&self) -> (usize, Duration) {
        let Order { spin, limit, .. } = self.order();
        (limit as usize, Duration::from_nanos(spin.into()))
    }

    /// The messages that wait. They stay until [`Outbox::remove`].
    pub fn records(&self) -> Records<'_> {
        let Order { start, end, .. } = self.order();
        Records { bytes: &self.0.bytes()[..end as usize], at: start as usize }
    }

    /// Forgets the messages before `at`, which [`Records::at`] gave.
    pub fn remove(&self, at: usize) {
        let mut order = self.order();
        if at == order.end as usize {
            (order.start, order.end) = (ORDER_SIZE as u32, ORDER_SIZE as u32);
        } else {
            order.start = at as u32;
        }
        self.set_order(order);
    }
}

/// Goes through the messages of an [`Outbox`].
pub struct Records<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Records<'a> {
    /// The next message, which stays the next one until [`Records::advance`].
    pub fn peek(&self) -> Option<(Header, &'a [u8])> {
        if self.at >= self.bytes.len() {
            return None;
        }
        let [length, tag, client, is_end] = read_words(self.bytes, self.at);
        let message = &self.bytes[self.at + HEADER_SIZE..][..length as usize];
        Some((Header { length, tag, client, is_end }, message))
    }

    pub fn advance(&mut self) {
        if let Some((_, message)) = self.peek() {
            self.at += record_size(message.len());
        }
    }

    /// Where the next message starts.
    pub fn at(&self) -> usize {
        self.at
    }
}

impl<'a> Iterator for Records<'a> {
    type Item = (Header, &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        let record = self.peek();
        self.advance();
        record
    }
}

/// Messages for JavaScript. A clone has the same memory.
#[derive(Debug, Clone)]
pub struct Inbox(Arc<Memory>);

impl Inbox {
    pub fn new(max_message: usize) -> Self {
        Inbox(Memory::new(INBOX_BYTES + record_size(max_message)))
    }

    pub fn share<'env>(&self, env: &'env Env) -> Result<ArrayBuffer<'env>> {
        self.0.share(env)
    }

    /// Replaces its messages, and gives how many there are now. For each one, `receive` gets room for a message
    /// of the longest kind, and gives its header. This goes on until it gives none or there are `limit`.
    pub fn fill(&self, limit: usize, mut receive: impl FnMut(usize, &mut [u8]) -> Option<Header>) -> usize {
        let bytes = self.0.bytes();
        let (mut count, mut at) = (0, 0);
        while count < limit && at <= INBOX_BYTES {
            let Some(header) = receive(count, &mut bytes[at + HEADER_SIZE..]) else { break };
            write_words(bytes, at, [header.length, header.tag, header.client, header.is_end]);
            at += record_size(header.length as usize);
            count += 1;
        }
        count
    }
}
