//! The memory of one connection: two rings, one for each direction.

use crate::ring::{Consumer, Producer, RingHeader, is_valid_capacity};
use crate::sys::{self, Mapping};
use crate::{Error, Result};
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};

const HEADER_SIZE: usize = size_of::<RingHeader>();

/// Which end of a connection this process is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Role {
    Client,
    Server,
}

/// This process's end of both rings. The rings' lifetimes are really that of `mapping`, so they never leave
/// this module except behind a borrow of the segment.
#[derive(Debug)]
pub(crate) struct Segment {
    // Fields drop in order, so the rings go before the memory that they point to.
    outgoing: Producer<'static>,
    incoming: Consumer<'static>,
    _mapping: Mapping,
}

/// The size of a segment. The capacity has to be valid.
fn segment_size(capacity: usize) -> usize {
    2 * (HEADER_SIZE + capacity)
}

impl Segment {
    /// Makes the memory for a new connection, and gives the file to send to the client.
    pub(crate) fn create(capacity: usize) -> Result<(Self, OwnedFd)> {
        let file = sys::sealed_memory(segment_size(capacity))?;
        let segment = Self::map(file.as_fd(), capacity, Role::Server)?;
        Ok((segment, file))
    }

    /// Opens the memory that a server sent. None of it is trusted.
    pub(crate) fn open(file: BorrowedFd<'_>, capacity: usize) -> Result<Self> {
        if !is_valid_capacity(capacity) {
            return Err(Error::Handshake("the server chose an invalid capacity"));
        }
        if !sys::has_fixed_size(file, segment_size(capacity))? {
            return Err(Error::Handshake("the server's memory has the wrong size, or one that can change"));
        }
        Self::map(file, capacity, Role::Client)
    }

    fn map(file: BorrowedFd<'_>, capacity: usize, role: Role) -> Result<Self> {
        let mapping = Mapping::new(file, segment_size(capacity))?;
        // SAFETY: the file is new, so it is all zeros, and it can't shrink. Each ring lies within it, at an
        // offset that is a multiple of 128. `mapping` moves into the segment, which keeps it for as long as
        // the rings. Each role takes the other side of each ring, and is used once per process.
        let (outgoing, incoming) = unsafe {
            let ring_at = |index: usize| {
                let start = mapping.start().add(index * (HEADER_SIZE + capacity));
                (&*start.cast::<RingHeader>(), start.add(HEADER_SIZE))
            };
            let (requests, responses) = (ring_at(0), ring_at(1));
            let (outgoing, incoming) = match role {
                Role::Client => (requests, responses),
                Role::Server => (responses, requests),
            };
            (Producer::new(outgoing.0, outgoing.1, capacity), Consumer::new(incoming.0, incoming.1, capacity))
        };
        Ok(Segment { outgoing, incoming, _mapping: mapping })
    }

    pub(crate) fn outgoing(&mut self) -> &mut Producer<'static> {
        &mut self.outgoing
    }

    pub(crate) fn incoming(&mut self) -> &mut Consumer<'static> {
        &mut self.incoming
    }
}
