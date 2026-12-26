//! Explores the interleavings that the memory model allows, for the wake-up protocol with a real ring.
//! Run it with `RUSTFLAGS="--cfg loom" cargo test --release --test loom`.
#![cfg(loom)]

use loom::sync::{Arc, Condvar, Mutex};
use loom::thread;
use shm_transport::ring::{Consumer, MIN_CAPACITY, Producer, PushError, RingHeader, max_message};
use shm_transport::wake::{Fenced, WaitFlag};
use std::cell::UnsafeCell;

/// Stands in for the socket: a wake-up that arrives before the sleep isn't lost.
#[derive(Default)]
struct Doorbell {
    rung: Mutex<bool>,
    changed: Condvar,
}

impl Doorbell {
    fn ring(&self) {
        *self.rung.lock().unwrap() = true;
        self.changed.notify_one();
    }

    fn wait(&self) {
        let mut rung = self.rung.lock().unwrap();
        while !*rung {
            rung = self.changed.wait(rung).unwrap();
        }
        *rung = false;
    }
}

/// Runs `step` until it gives `true`, and sleeps in between as `Connection` does.
/// Loom reports a deadlock if a wake-up can get lost.
fn sleep_until<S>(
    bell: &Doorbell,
    side: &mut S,
    flag: fn(&S) -> &WaitFlag,
    mut step: impl FnMut(&mut S) -> bool,
) {
    while !step(side) {
        flag(side).raise();
        let done = step(side);
        if !done {
            bell.wait();
        }
        flag(side).lower();
        if done {
            return;
        }
    }
}

/// Memory for a ring, which is freed after each run, since there are very many.
struct Storage {
    header: RingHeader,
    buffer: Box<[UnsafeCell<u64>]>,
    producer_bell: Doorbell,
    consumer_bell: Doorbell,
}

// SAFETY: only the two sides of the ring touch the buffer.
unsafe impl Send for Storage {}
// SAFETY: as above.
unsafe impl Sync for Storage {}

impl Storage {
    fn new() -> Arc<Self> {
        Arc::new(Storage {
            header: RingHeader::default(),
            buffer: (0..MIN_CAPACITY / 8).map(|_| UnsafeCell::new(0)).collect(),
            producer_bell: Doorbell::default(),
            consumer_bell: Doorbell::default(),
        })
    }

    fn start(&self) -> *mut u8 {
        self.buffer.as_ptr().cast_mut().cast()
    }
}

/// Sends the messages, and only shows them once there are `batch` of them.
fn produce(storage: &Storage, messages: &[&[u8]], batch: usize) {
    // SAFETY: the storage is zeroed, and this is its only producer.
    let mut producer = unsafe { Producer::new(&storage.header, storage.start(), MIN_CAPACITY) };
    for (i, message) in messages.iter().enumerate() {
        sleep_until(&storage.producer_bell, &mut producer, Producer::own_flag, |producer| {
            match producer.try_push(1, message) {
                Ok(()) => true,
                Err(PushError::Full) => false,
                Err(error) => panic!("{error:?}"),
            }
        });
        if (i + 1).is_multiple_of(batch) && producer.publish() && producer.peer_flag().take(&Fenced::new()) {
            storage.consumer_bell.ring();
        }
    }
}

fn consume(storage: &Storage, messages: &[&[u8]]) {
    // SAFETY: the storage is zeroed, and this is its only consumer.
    let mut consumer = unsafe { Consumer::new(&storage.header, storage.start(), MIN_CAPACITY) };
    let mut received = Vec::new();
    for message in messages {
        sleep_until(&storage.consumer_bell, &mut consumer, Consumer::own_flag, |consumer| {
            consumer.try_pop(&mut received).unwrap().is_some()
        });
        assert_eq!(&received, message);
        if consumer.release() && consumer.peer_flag().take(&Fenced::new()) {
            storage.producer_bell.ring();
        }
    }
}

fn run(messages: &'static [&'static [u8]], batch: usize) {
    let mut model = loom::model::Builder::new();
    // All interleavings with up to this many forced switches, which LOOM_MAX_PREEMPTIONS can change.
    model.preemption_bound.get_or_insert(5);
    model.check(move || {
        let storage = Storage::new();
        let sender = thread::spawn({
            let storage = storage.clone();
            move || produce(&storage, messages, batch)
        });
        consume(&storage, messages);
        sender.join().unwrap();
    });
}

#[test]
fn no_wake_up_is_lost_when_the_consumer_sleeps() {
    run(&[b"one"], 1);
}

#[test]
fn no_wake_up_is_lost_when_the_producer_sleeps() {
    static WHOLE: [u8; max_message(MIN_CAPACITY)] = [7; max_message(MIN_CAPACITY)];
    static MESSAGES: [&[u8]; 2] = [&WHOLE, b"two"];
    run(&MESSAGES, 1);
}

#[test]
fn no_wake_up_is_lost_between_batches() {
    run(&[b"one", b"two", b"three", b"four"], 2);
}
