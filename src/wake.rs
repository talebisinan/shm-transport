//! The flag that decides whether a side has to be woken.
//!
//! Waking a process takes a system call, so a side only does that if the other has said that it is asleep.
//! The danger is a lost wake-up: one side sees no message and goes to sleep, just as the other adds one and
//! sees nobody asleep. Each side therefore writes first, then has a `SeqCst` fence, and then reads:
//!
//! | Sleeper | Waker |
//! |---|---|
//! | [`WaitFlag::raise`] | Publish messages, or make room |
//! | Look again for a message, or for room | [`Fenced::new`], and then [`WaitFlag::take`] |
//! | Sleep if there is still none | Wake the sleeper if that gave `true` |
//!
//! The fences rule out that both miss the other's write.

use crate::atomic::{AtomicU32, Ordering, fence};

/// Shows that a fence came after what a sleeper may be waiting for. The fence is the dearest step of sending, so
/// one serves for everything that was written before it.
#[derive(Debug)]
pub struct Fenced(());

impl Fenced {
    /// Has the fence.
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        fence(Ordering::SeqCst);
        Fenced(())
    }
}

/// Whether one side of a ring sleeps, or is about to.
///
/// The peer can set it to anything. A false `true` costs a needless wake-up, and a false `false` only hurts
/// the peer that wrote it.
#[repr(transparent)]
#[derive(Debug, Default)]
pub struct WaitFlag(AtomicU32);

impl WaitFlag {
    /// Says that this side is about to sleep. It has to check once more for what it waits for after this.
    pub fn raise(&self) {
        self.0.store(1, Ordering::Release);
        fence(Ordering::SeqCst);
    }

    /// Says that this side is awake.
    pub fn lower(&self) {
        self.0.store(0, Ordering::Release);
    }

    /// Whether to wake the other side. The fence has to come after the write that the other side waits for.
    /// This lowers the flag, so that one sleep gets one wake-up.
    pub fn take(&self, _: &Fenced) -> bool {
        // The flag is nearly always down, and a load is much cheaper than the exchange. The exchange writes only
        // if the flag is still up, so a waker never overwrites a sleeper's own change.
        self.0.load(Ordering::Acquire) == 1
            && self.0.compare_exchange(1, 0, Ordering::AcqRel, Ordering::Acquire).is_ok()
    }
}
