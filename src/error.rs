use crate::ring::{Corrupted, PushError};
use std::{fmt, io};

/// A result of this crate.
pub type Result<T> = std::result::Result<T, Error>;

/// Why an operation on a connection or a server failed.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The peer closed the connection or died.
    Disconnected,
    /// The message is longer than [`Connection::max_message`](crate::Connection::max_message).
    MessageTooLarge,
    /// The peer broke the protocol, so the connection can't be used any more.
    Corrupted,
    /// The other end isn't a compatible server.
    Handshake(&'static str),
    /// Linux refused a call.
    Io(io::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Disconnected => f.write_str("the peer disconnected"),
            Error::MessageTooLarge => f.write_str("the message is too large for the connection"),
            Error::Corrupted => f.write_str("the peer broke the protocol"),
            Error::Handshake(reason) => write!(f, "the handshake failed: {reason}"),
            Error::Io(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        if let Error::Io(error) = self { Some(error) } else { None }
    }
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Error::Io(error)
    }
}

impl From<Corrupted> for Error {
    fn from(Corrupted: Corrupted) -> Self {
        Error::Corrupted
    }
}

/// `Ok(false)` means that the ring is full.
pub(crate) fn pushed(result: std::result::Result<(), PushError>) -> Result<bool> {
    match result {
        Ok(()) => Ok(true),
        Err(PushError::Full) => Ok(false),
        Err(PushError::TooLarge) => Err(Error::MessageTooLarge),
        Err(PushError::Corrupted) => Err(Error::Corrupted),
    }
}
