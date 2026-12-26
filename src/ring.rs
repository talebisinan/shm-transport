//! A ring buffer of messages, with one producer and one consumer that may be in different processes.
//!
//! A record is a label of 8 bytes, then the message's bytes, padded to a multiple of 8. It may run past the
//! end of the buffer and go on at the start, but its label never does. After the last record, there is always a
//! label of 0. The consumer waits for that one to change, so a small message and the news of it arrive in the
//! same cache line. Passing a line between processors is what takes most of a small message's time.
//!
//! `head` and `tail` count the bytes of all records since the start and never wrap in practice. The producer
//! only looks at `head` once it seems to be out of room.
//!
//! A side can add or take several messages before it shows the other what it did, with [`Producer::publish`]
//! or [`Consumer::release`]. That saves passing a cache line back and forth for each one.
//!
//! Each side keeps its own cursor in private memory and never reads it back. It checks the consumer's
//! cursor and every length, so a hostile peer can garble messages but can't cause an access outside the
//! buffer.

use crate::atomic::{AtomicU64, Ordering};
use crate::wake::WaitFlag;
use std::fmt;
use std::marker::PhantomData;
use std::ptr;

/// A number that travels with a message. The ring gives it no meaning. A response has the tag of its request.
pub type Tag = u32;

/// The bytes that a record needs besides its payload and padding.
const LABEL_SIZE: u64 = 8;

/// The least capacity of a ring, in bytes.
pub const MIN_CAPACITY: usize = 4096;

/// The greatest capacity of a ring, in bytes.
pub const MAX_CAPACITY: usize = 1 << 30;

/// The bytes that an empty message takes, which no record is shorter than.
#[cfg(not(loom))]
pub(crate) const SMALLEST_RECORD: usize = LABEL_SIZE as usize;

/// Keeps a value on cache lines of its own. It takes two, since Intel's processors fetch lines in pairs.
#[repr(C, align(128))]
#[derive(Debug, Default)]
struct Isolated<T>(T);

/// The shared state of a ring, besides its buffer. All zeros is a valid, empty ring.
#[repr(C)]
#[derive(Debug, Default)]
pub struct RingHeader {
    head: Isolated<AtomicU64>,
    consumer_waits: Isolated<WaitFlag>,
    producer_waits: Isolated<WaitFlag>,
    #[cfg(loom)]
    labels: loom_labels::Labels,
}

/// The peer wrote something that the protocol doesn't allow.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Corrupted;

/// Why a message wasn't added to a ring.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PushError {
    /// There is no room until the consumer takes something.
    Full,
    /// The message is longer than [`max_message`], so it will never fit.
    TooLarge,
    /// The consumer broke the protocol.
    Corrupted,
}

/// Whether a ring can have this capacity: a power of two in the allowed range.
pub fn is_valid_capacity(capacity: usize) -> bool {
    capacity.is_power_of_two() && (MIN_CAPACITY..=MAX_CAPACITY).contains(&capacity)
}

/// The longest message that fits a ring of this capacity, with its own label and the one after it.
pub const fn max_message(capacity: usize) -> usize {
    capacity - 2 * LABEL_SIZE as usize
}

/// The bytes that a record takes. `length` must be at most [`max_message`] of a valid capacity.
const fn record_size(length: u64) -> u64 {
    LABEL_SIZE + length.next_multiple_of(LABEL_SIZE)
}

/// What a record starts with. As a number, it is never 0, which stands for no record.
#[derive(Clone, Copy)]
struct Label {
    tag: Tag,
    /// It is far from needing all bits, by [`MAX_CAPACITY`].
    length: u32,
}

impl Label {
    const IS_PRESENT: u64 = 1 << 31;

    const fn to_bits(self) -> u64 {
        (self.tag as u64) << 32 | Self::IS_PRESENT | self.length as u64
    }

    const fn from_bits(bits: u64) -> Self {
        Label { tag: (bits >> 32) as Tag, length: (bits & !Self::IS_PRESENT) as u32 }
    }
}

/// Where a ring is. This is the only place that turns offsets into pointers.
#[derive(Clone, Copy)]
struct Memory<'a> {
    header: &'a RingHeader,
    buffer: *mut u8,
    capacity: u64,
    lifetime: PhantomData<&'a [u8]>,
}

impl Memory<'_> {
    /// # Safety
    /// As for [`Producer::new`].
    unsafe fn new(header: &RingHeader, buffer: *mut u8, capacity: usize) -> Memory<'_> {
        assert!(is_valid_capacity(capacity), "invalid ring capacity {capacity}");
        assert!(buffer.cast::<u64>().is_aligned(), "misaligned ring buffer");
        Memory { header, buffer, capacity: capacity as u64, lifetime: PhantomData }
    }

    fn offset(&self, position: u64) -> usize {
        (position & (self.capacity - 1)) as usize
    }

    /// The [`Label`] at the start of a record, or 0. It is atomic since the consumer watches it, and so that a
    /// peer that changes it can't make one read give two values.
    #[cfg(not(loom))]
    fn label_at(&self, position: u64) -> &AtomicU64 {
        // SAFETY: `position` is a multiple of 8, as each cursor is. So are the capacity and the buffer's
        // address, so these 8 bytes are aligned and inside the buffer.
        unsafe { &*self.buffer.add(self.offset(position)).cast() }
    }

    /// Loom's atomics take more than 8 bytes, so they can't be in the buffer.
    #[cfg(loom)]
    fn label_at(&self, position: u64) -> &AtomicU64 {
        self.header.labels.at(self.offset(position))
    }

    /// How a run of bytes splits at the end of the buffer: its offset, and the length of its first part.
    fn split(&self, position: u64, length: usize) -> (usize, usize) {
        let offset = self.offset(position);
        (offset, length.min(self.capacity as usize - offset))
    }

    /// # Safety
    /// `bytes` is no longer than the buffer, and no correct peer uses that part of it meanwhile.
    unsafe fn write(&self, position: u64, bytes: &[u8]) {
        let (offset, first) = self.split(position, bytes.len());
        // SAFETY: both parts are inside the buffer, by `split`, and nobody else uses them.
        unsafe {
            ptr::copy_nonoverlapping(bytes.as_ptr(), self.buffer.add(offset), first);
            ptr::copy_nonoverlapping(bytes.as_ptr().add(first), self.buffer, bytes.len() - first);
        }
    }

    /// # Safety
    /// `length` is at most the capacity, `into` has room for it outside the buffer, and no correct peer writes
    /// that part of the buffer meanwhile.
    unsafe fn read(&self, position: u64, length: usize, into: *mut u8) {
        let (offset, first) = self.split(position, length);
        // SAFETY: both parts are inside the buffer, by `split`, and `into` has room for them.
        unsafe {
            ptr::copy_nonoverlapping(self.buffer.add(offset), into, first);
            ptr::copy_nonoverlapping(self.buffer, into.add(first), length - first);
        }
    }
}

/// The side of a ring that adds messages.
pub struct Producer<'a> {
    memory: Memory<'a>,
    tail: u64,
    /// Where the first record starts that the consumer can't see, or `tail` if there is none.
    published_tail: u64,
    /// The label of that record. It isn't in the ring yet, which hides that record and all after it.
    held_label: u64,
    /// The last `head` that was read, which is at most the current one.
    known_head: u64,
}

/// The side of a ring that takes messages.
pub struct Consumer<'a> {
    memory: Memory<'a>,
    head: u64,
    /// The `head` that the producer can see.
    released_head: u64,
}

// SAFETY: a side owns its half of the protocol, and nothing in it is tied to a thread.
unsafe impl Send for Producer<'_> {}
// SAFETY: as above.
unsafe impl Send for Consumer<'_> {}

impl<'a> Producer<'a> {
    /// The producer of a new ring.
    ///
    /// # Safety
    /// - The header and the `capacity` bytes at `buffer` start as zeros, and both stay valid for `'a`.
    /// - This is the ring's only producer, and nothing but it and one [`Consumer`] uses that memory.
    ///
    /// Another process can break the second rule at any time. Every value that it can change is checked, so
    /// the effect is limited to garbled messages or an error. The payload's copy then races with its writes,
    /// which Rust doesn't define, as for any memory shared with an untrusted process.
    ///
    /// # Panics
    /// If the capacity isn't valid or the buffer isn't aligned to 8 bytes.
    pub unsafe fn new(header: &'a RingHeader, buffer: *mut u8, capacity: usize) -> Self {
        // SAFETY: the caller promises the same.
        let memory = unsafe { Memory::new(header, buffer, capacity) };
        Producer { memory, tail: 0, published_tail: 0, held_label: 0, known_head: 0 }
    }

    /// Adds a message with its tag, or changes nothing and says why not. The consumer only sees it after
    /// [`Producer::publish`].
    pub fn try_push(&mut self, tag: Tag, message: &[u8]) -> Result<(), PushError> {
        if message.len() > max_message(self.memory.capacity as usize) {
            return Err(PushError::TooLarge);
        }
        let label = Label { tag, length: message.len() as u32 };
        let size = record_size(label.length.into());
        let needed = size + LABEL_SIZE;
        if needed > self.free()? {
            self.known_head = self.memory.header.head.0.load(Ordering::Acquire);
            if needed > self.free()? {
                return Err(PushError::Full);
            }
        }
        // SAFETY: the record fits the free part, which the consumer leaves alone.
        unsafe { self.memory.write(self.tail + LABEL_SIZE, message) };
        // The place of the next label has old bytes, which the consumer must not take for one.
        self.memory.label_at(self.tail + size).store(0, Ordering::Relaxed);
        if self.tail == self.published_tail {
            self.held_label = label.to_bits();
        } else {
            self.memory.label_at(self.tail).store(label.to_bits(), Ordering::Relaxed);
        }
        self.tail += size;
        Ok(())
    }

    /// Shows the consumer all messages so far, and gives whether any were new.
    pub fn publish(&mut self) -> bool {
        let is_new = self.published_tail != self.tail;
        if is_new {
            self.memory.label_at(self.published_tail).store(self.held_label, Ordering::Release);
            self.published_tail = self.tail;
        }
        is_new
    }

    /// Whether the consumer has taken anything since the last [`Producer::try_push`] that found no room.
    pub fn has_changed(&self) -> bool {
        self.memory.header.head.0.load(Ordering::Acquire) != self.known_head
    }

    /// How many bytes of messages wait for [`Producer::publish`].
    pub fn unpublished(&self) -> u64 {
        self.tail - self.published_tail
    }

    fn free(&self) -> Result<u64, PushError> {
        let used = self.tail.wrapping_sub(self.known_head);
        if used <= self.memory.capacity && used.is_multiple_of(LABEL_SIZE) {
            Ok(self.memory.capacity - used)
        } else {
            Err(PushError::Corrupted)
        }
    }

    /// Raised while this side sleeps until there is room.
    pub fn own_flag(&self) -> &WaitFlag {
        &self.memory.header.producer_waits.0
    }

    /// Raised while the consumer sleeps until there is a message.
    pub fn peer_flag(&self) -> &WaitFlag {
        &self.memory.header.consumer_waits.0
    }
}

impl<'a> Consumer<'a> {
    /// The consumer of a new ring.
    ///
    /// # Safety
    /// As for [`Producer::new`], with the sides swapped.
    ///
    /// # Panics
    /// If the capacity isn't valid or the buffer isn't aligned to 8 bytes.
    pub unsafe fn new(header: &'a RingHeader, buffer: *mut u8, capacity: usize) -> Self {
        // SAFETY: the caller promises the same.
        let memory = unsafe { Memory::new(header, buffer, capacity) };
        Consumer { memory, head: 0, released_head: 0 }
    }

    /// Moves the oldest message into `into`, replacing what it holds, and gives its tag. Gives `None`, and
    /// leaves `into` alone, if there is none. The producer only gets the room back after [`Consumer::release`].
    pub fn try_pop(&mut self, into: &mut Vec<u8>) -> Result<Option<Tag>, Corrupted> {
        let Some((tag, length)) = self.next_label()? else { return Ok(None) };
        into.clear();
        into.reserve(length);
        // SAFETY: `into` has room, and the bytes up to `length` are written before they count.
        unsafe {
            self.take(length, into.as_mut_ptr());
            into.set_len(length);
        }
        Ok(Some(tag))
    }

    /// Moves the oldest message to the start of `into`, and gives its tag and length, or `None` if
    /// there is none.
    ///
    /// # Panics
    /// If `into` is shorter than the message, which never happens if it has room for [`max_message`].
    pub fn try_pop_into(&mut self, into: &mut [u8]) -> Result<Option<(Tag, usize)>, Corrupted> {
        let Some((tag, length)) = self.next_label()? else { return Ok(None) };
        assert!(length <= into.len(), "a message of {length} bytes for a buffer of {}", into.len());
        // SAFETY: `into` has room.
        unsafe { self.take(length, into.as_mut_ptr()) };
        Ok(Some((tag, length)))
    }

    /// The tag and length of the oldest message, whose length is checked to be possible.
    fn next_label(&mut self) -> Result<Option<(Tag, usize)>, Corrupted> {
        // This also shows the records after it that were published with it.
        let bits = self.memory.label_at(self.head).load(Ordering::Acquire);
        if bits == 0 {
            return Ok(None);
        }
        let Label { tag, length } = Label::from_bits(bits);
        let length = length as usize;
        if length <= max_message(self.memory.capacity as usize) {
            Ok(Some((tag, length)))
        } else {
            Err(Corrupted)
        }
    }

    /// Copies the oldest message, and frees its part of the ring.
    ///
    /// # Safety
    /// `length` is what [`Consumer::next_label`] just gave, and `into` has room for as many bytes.
    unsafe fn take(&mut self, length: usize, into: *mut u8) {
        // SAFETY: the length is less than the capacity, and a correct producer leaves the record alone.
        unsafe { self.memory.read(self.head + LABEL_SIZE, length, into) };
        self.head += record_size(length as u64);
    }

    /// Gives the producer the room of all messages that were taken, and gives whether there were any.
    pub fn release(&mut self) -> bool {
        let is_new = self.released_head != self.head;
        if is_new {
            self.memory.header.head.0.store(self.head, Ordering::Release);
            self.released_head = self.head;
        }
        is_new
    }

    /// Whether enough room waits for [`Consumer::release`] that the producer may well need it.
    pub fn holds_much(&self) -> bool {
        self.head - self.released_head >= self.memory.capacity / 4
    }

    /// Whether the next [`Consumer::try_pop`] has something to take.
    pub fn has_message(&self) -> bool {
        self.memory.label_at(self.head).load(Ordering::Acquire) != 0
    }

    /// Raised while this side sleeps until there is a message.
    pub fn own_flag(&self) -> &WaitFlag {
        &self.memory.header.consumer_waits.0
    }

    /// Raised while the producer sleeps until there is room.
    pub fn peer_flag(&self) -> &WaitFlag {
        &self.memory.header.producer_waits.0
    }
}

impl fmt::Debug for Producer<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Producer").field("tail", &self.tail).finish_non_exhaustive()
    }
}

impl fmt::Debug for Consumer<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Consumer").field("head", &self.head).finish_non_exhaustive()
    }
}

/// A place for each label that a ring of the least capacity can have.
#[cfg(loom)]
mod loom_labels {
    use super::{AtomicU64, LABEL_SIZE, MIN_CAPACITY};

    #[derive(Debug)]
    pub struct Labels(Box<[AtomicU64]>);

    impl Default for Labels {
        fn default() -> Self {
            Labels((0..MIN_CAPACITY / LABEL_SIZE as usize).map(|_| AtomicU64::new(0)).collect())
        }
    }

    impl Labels {
        pub fn at(&self, offset: usize) -> &AtomicU64 {
            &self.0[offset / LABEL_SIZE as usize]
        }
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering::Relaxed;

    /// Memory for a ring, as zeroed words so that it is aligned.
    struct Storage {
        header: RingHeader,
        buffer: Box<[std::cell::UnsafeCell<u64>]>,
    }

    // SAFETY: only the two sides of the ring touch the buffer.
    unsafe impl Sync for Storage {}

    impl Storage {
        fn new() -> Self {
            Storage {
                header: RingHeader::default(),
                buffer: (0..MIN_CAPACITY / 8).map(|_| 0.into()).collect(),
            }
        }

        fn sides(&self) -> (Producer<'_>, Consumer<'_>) {
            let buffer = self.buffer.as_ptr().cast_mut().cast();
            // SAFETY: the storage is zeroed and big enough, and each test makes one pair of sides.
            unsafe {
                (
                    Producer::new(&self.header, buffer, MIN_CAPACITY),
                    Consumer::new(&self.header, buffer, MIN_CAPACITY),
                )
            }
        }
    }

    fn message(seed: usize, length: usize) -> Vec<u8> {
        (0..length).map(|i| (seed * 31 + i) as u8).collect()
    }

    #[test]
    fn gives_messages_back_in_order_at_every_length_and_offset() {
        let storage = Storage::new();
        let (mut producer, mut consumer) = storage.sides();
        let mut received = Vec::new();
        for (seed, length) in (0..600).chain([max_message(MIN_CAPACITY), 0, 1]).enumerate() {
            let tag = Tag::MAX - seed as Tag;
            producer.try_push(tag, &message(seed, length)).unwrap();
            assert_eq!(consumer.try_pop(&mut received), Ok(None));
            assert!(producer.publish());
            assert_eq!(consumer.try_pop(&mut received), Ok(Some(tag)));
            assert_eq!(received, message(seed, length));
            assert!(consumer.release());
        }
        assert!(!producer.publish() && !consumer.release());
        assert_eq!(consumer.try_pop(&mut received), Ok(None));
    }

    #[test]
    fn refuses_what_does_not_fit() {
        let storage = Storage::new();
        let (mut producer, mut consumer) = storage.sides();
        assert_eq!(producer.try_push(0, &vec![0; max_message(MIN_CAPACITY) + 1]), Err(PushError::TooLarge));

        // One label has to stay free, which leaves room for an empty message at the end.
        for _ in 1..MIN_CAPACITY / 16 {
            producer.try_push(0, b"12345678").unwrap();
        }
        assert_eq!(producer.try_push(0, b"12345678"), Err(PushError::Full));
        producer.try_push(0, b"").unwrap();
        assert_eq!(producer.try_push(0, b""), Err(PushError::Full));
        producer.publish();
        assert_eq!(consumer.try_pop(&mut Vec::new()), Ok(Some(0)));
        assert_eq!(producer.try_push(0, b"12345678"), Err(PushError::Full));
        consumer.release();
        assert_eq!(producer.try_push(0, b"12345678"), Ok(()));
        assert_eq!(producer.try_push(0, b""), Err(PushError::Full));
    }

    #[test]
    fn detects_an_impossible_cursor() {
        for head in [8, 3, u64::MAX] {
            let mut storage = Storage::new();
            storage.header.head.0 = AtomicU64::new(head);
            let (mut producer, _) = storage.sides();
            // The first message fits what the producer already knows is free, and the second has to look.
            assert_eq!(producer.try_push(0, &[0; 4000]), Ok(()));
            let expected = if head == 8 { PushError::Full } else { PushError::Corrupted };
            assert_eq!(producer.try_push(0, &[0; 4000]), Err(expected), "head {head}");
        }
    }

    #[test]
    fn detects_impossible_lengths() {
        for bits in [1, MIN_CAPACITY as u64 - 15, u32::MAX.into(), u64::MAX, u64::MAX - 7] {
            let storage = Storage::new();
            let (mut producer, mut consumer) = storage.sides();
            producer.try_push(0, &[0; 16]).unwrap();
            producer.publish();
            producer.memory.label_at(0).store(bits, Relaxed);
            // A label of 1 lacks a bit, but its length is fine, so the message is only garbled.
            let expected = if bits == 1 { Ok(Some(0)) } else { Err(Corrupted) };
            assert_eq!(consumer.try_pop(&mut Vec::new()), expected, "label {bits:#x}");
        }
    }

    #[test]
    fn survives_arbitrary_shared_memory() {
        // A small xorshift generator, so that a failure repeats.
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let mut random = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for _ in 0..if cfg!(miri) { 50 } else { 20_000 } {
            let storage = Storage::new();
            let header = &storage.header;
            let (mut producer, mut consumer) = storage.sides();
            for _ in 0..8 {
                let value = if random() % 2 == 0 { (random() % 8192) & !7 } else { random() };
                match random() % 2 {
                    0 => header.head.0.store(value, Relaxed),
                    _ => producer.memory.label_at(value & !7).store(random() % 5000, Relaxed),
                }
                let _ = producer.try_push(0, &vec![7; (random() % 4096) as usize]);
                let _ = random() % 2 == 0 && producer.publish();
                let _ = consumer.try_pop(&mut Vec::new());
                let _ = random() % 2 == 0 && consumer.release();
            }
        }
    }

    #[test]
    fn carries_messages_between_threads() {
        let count = if cfg!(miri) { 300 } else { 200_000 };
        let storage = Storage::new();
        let (mut producer, mut consumer) = storage.sides();
        std::thread::scope(|scope| {
            scope.spawn(move || {
                for i in 0..count {
                    let next = message(i, i % 700);
                    while let Err(error) = producer.try_push(0, &next) {
                        assert_eq!(error, PushError::Full);
                        producer.publish();
                        std::thread::yield_now();
                    }
                    let _ = i % 5 == 0 && producer.publish();
                }
                producer.publish();
            });
            let mut received = Vec::new();
            for i in 0..count {
                while consumer.try_pop(&mut received).unwrap().is_none() {
                    consumer.release();
                    std::thread::yield_now();
                }
                assert_eq!(received, message(i, i % 700));
            }
        });
    }
}
