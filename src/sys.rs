//! Safe wrappers for the few system calls that std lacks.

use std::io;
use std::mem::{self, MaybeUninit};
use std::os::fd::{AsRawFd, BorrowedFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::ptr;
use std::time::Duration;

fn check(result: libc::c_int) -> io::Result<libc::c_int> {
    if result < 0 { Err(io::Error::last_os_error()) } else { Ok(result) }
}

fn check_size(result: libc::ssize_t) -> io::Result<usize> {
    usize::try_from(result).map_err(|_| io::Error::last_os_error())
}

/// Takes ownership of a descriptor that a call just made.
fn own(result: libc::c_int) -> io::Result<OwnedFd> {
    // SAFETY: the call succeeded, so the descriptor is open and nobody else has it.
    check(result).map(|fd| unsafe { OwnedFd::from_raw_fd(fd) })
}

/// Makes a blocking call again if a signal came, and gives a clearer error if its time limit passed.
fn waiting<T>(mut call: impl FnMut() -> io::Result<T>) -> io::Result<T> {
    loop {
        match call() {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                return Err(io::Error::new(io::ErrorKind::TimedOut, "the server didn't answer in time"));
            }
            result => return result,
        }
    }
}

const SEALS: libc::c_int = libc::F_SEAL_SHRINK | libc::F_SEAL_GROW | libc::F_SEAL_SEAL;

/// Makes an anonymous file whose size can never change again, not even for a process that it is sent to.
pub(crate) fn sealed_memory(size: usize) -> io::Result<OwnedFd> {
    // SAFETY: the name is a C string.
    let file = own(unsafe {
        libc::memfd_create(c"shm-transport".as_ptr(), libc::MFD_CLOEXEC | libc::MFD_ALLOW_SEALING)
    })?;
    let length = libc::off_t::try_from(size).map_err(io::Error::other)?;
    // SAFETY: these only take numbers.
    unsafe {
        check(libc::ftruncate(file.as_raw_fd(), length))?;
        check(libc::fcntl(file.as_raw_fd(), libc::F_ADD_SEALS, SEALS))?;
    }
    Ok(file)
}

/// Whether the file has exactly this size, now and for ever. Without that, a peer could cut it short, and
/// touching the lost part would kill this process.
pub(crate) fn has_fixed_size(file: BorrowedFd<'_>, size: usize) -> io::Result<bool> {
    let mut status = MaybeUninit::<libc::stat>::uninit();
    // SAFETY: `status` has room for the result, which a successful call fills in.
    let (seals, status) = unsafe {
        let seals = libc::fcntl(file.as_raw_fd(), libc::F_GET_SEALS);
        check(libc::fstat(file.as_raw_fd(), status.as_mut_ptr()))?;
        (seals, status.assume_init())
    };
    // Reading the seals fails for a file that can't have any.
    Ok(seals >= 0 && seals & SEALS == SEALS && usize::try_from(status.st_size) == Ok(size))
}

/// A shared, writable mapping of a whole file.
#[derive(Debug)]
pub(crate) struct Mapping {
    start: ptr::NonNull<u8>,
    size: usize,
}

// SAFETY: a mapping belongs to the process, not to a thread.
unsafe impl Send for Mapping {}

impl Mapping {
    pub(crate) fn new(file: BorrowedFd<'_>, size: usize) -> io::Result<Self> {
        let access = libc::PROT_READ | libc::PROT_WRITE;
        // SAFETY: a new mapping at an address of Linux's choice affects no other memory.
        let start =
            unsafe { libc::mmap(ptr::null_mut(), size, access, libc::MAP_SHARED, file.as_raw_fd(), 0) };
        if start == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        let start = ptr::NonNull::new(start.cast()).ok_or_else(|| io::Error::other("mapped at address 0"))?;
        Ok(Mapping { start, size })
    }

    pub(crate) fn start(&self) -> *mut u8 {
        self.start.as_ptr()
    }
}

impl Drop for Mapping {
    fn drop(&mut self) {
        // SAFETY: this is exactly what `new` mapped, and its owner keeps no pointer into it.
        unsafe { libc::munmap(self.start.as_ptr().cast(), self.size) };
    }
}

/// Room for one descriptor in a control message, aligned as its header needs.
#[repr(C)]
union Control {
    header: libc::cmsghdr,
    bytes: [u8; 64],
}

const FD_SIZE: u32 = mem::size_of::<RawFd>() as u32;

/// Sends a short message with a descriptor, without blocking.
pub(crate) fn send_with_fd(socket: BorrowedFd<'_>, bytes: &[u8], file: BorrowedFd<'_>) -> io::Result<()> {
    let mut part = libc::iovec { iov_base: bytes.as_ptr().cast_mut().cast(), iov_len: bytes.len() };
    let mut control = Control { bytes: [0; 64] };
    // SAFETY: `message` points to `part` and `control`, which outlive the call. `control` has room for a
    // header and one descriptor, so `CMSG_FIRSTHDR` isn't null and its data is in bounds.
    let sent = unsafe {
        let mut message: libc::msghdr = mem::zeroed();
        message.msg_iov = &raw mut part;
        message.msg_iovlen = 1;
        message.msg_control = (&raw mut control).cast();
        message.msg_controllen = libc::CMSG_SPACE(FD_SIZE) as _;
        let header = libc::CMSG_FIRSTHDR(&raw const message);
        (*header).cmsg_level = libc::SOL_SOCKET;
        (*header).cmsg_type = libc::SCM_RIGHTS;
        (*header).cmsg_len = libc::CMSG_LEN(FD_SIZE) as _;
        ptr::write_unaligned(libc::CMSG_DATA(header).cast::<RawFd>(), file.as_raw_fd());
        check_size(libc::sendmsg(
            socket.as_raw_fd(),
            &raw const message,
            libc::MSG_NOSIGNAL | libc::MSG_DONTWAIT,
        ))?
    };
    if sent == bytes.len() { Ok(()) } else { Err(io::ErrorKind::WriteZero.into()) }
}

/// Receives a message that fills `bytes`, with at most one descriptor.
pub(crate) fn receive_with_fd(
    socket: BorrowedFd<'_>,
    bytes: &mut [u8],
) -> io::Result<(usize, Option<OwnedFd>)> {
    let mut part = libc::iovec { iov_base: bytes.as_mut_ptr().cast(), iov_len: bytes.len() };
    let mut control = Control { bytes: [0; 64] };
    // SAFETY: `message` points to `part` and `control`, which outlive the call. Linux keeps `msg_controllen`
    // in bounds, which `CMSG_FIRSTHDR` relies on. The length is that of one descriptor before it is read, and
    // it belongs to this process alone.
    unsafe {
        let mut message: libc::msghdr = mem::zeroed();
        message.msg_iov = &raw mut part;
        message.msg_iovlen = 1;
        message.msg_control = (&raw mut control).cast();
        // Linux drops what doesn't fit, so this is what limits the message to one descriptor.
        message.msg_controllen = libc::CMSG_LEN(FD_SIZE) as _;
        let flags = libc::MSG_CMSG_CLOEXEC | libc::MSG_WAITALL;
        let received = waiting(|| check_size(libc::recvmsg(socket.as_raw_fd(), &raw mut message, flags)))?;
        let header = libc::CMSG_FIRSTHDR(&raw const message);
        let has_fd = !header.is_null()
            && (*header).cmsg_level == libc::SOL_SOCKET
            && (*header).cmsg_type == libc::SCM_RIGHTS
            && (*header).cmsg_len as usize == libc::CMSG_LEN(FD_SIZE) as usize;
        let file = has_fd
            .then(|| OwnedFd::from_raw_fd(ptr::read_unaligned(libc::CMSG_DATA(header).cast::<RawFd>())));
        Ok((received, file))
    }
}

/// Sends one byte without blocking. A full socket already has bytes that will wake the peer, and a closed one
/// is noticed by the next wait, so neither matters here.
pub(crate) fn ring_doorbell(socket: BorrowedFd<'_>) {
    // SAFETY: the byte outlives the call.
    unsafe {
        libc::send(socket.as_raw_fd(), [1_u8].as_ptr().cast(), 1, libc::MSG_NOSIGNAL | libc::MSG_DONTWAIT)
    };
}

/// What a socket that serves as a doorbell had to say.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Doorbell {
    Rung,
    Silent,
    Closed,
}

/// Takes the bytes that have arrived. If there are none, it sleeps until there are, or gives `Silent`.
pub(crate) fn answer_doorbell(socket: BorrowedFd<'_>, may_sleep: bool) -> io::Result<Doorbell> {
    let mut bytes = [0_u8; 64];
    loop {
        // SAFETY: the buffer has room for what is asked.
        let result = check_size(unsafe {
            libc::recv(socket.as_raw_fd(), bytes.as_mut_ptr().cast(), bytes.len(), libc::MSG_DONTWAIT)
        });
        return match result {
            Ok(0) => Ok(Doorbell::Closed),
            Ok(_) => Ok(Doorbell::Rung),
            Err(error) => match error.kind() {
                io::ErrorKind::Interrupted => continue,
                io::ErrorKind::WouldBlock if may_sleep => {
                    wait_to_read([socket], None)?;
                    continue;
                }
                io::ErrorKind::WouldBlock => Ok(Doorbell::Silent),
                io::ErrorKind::ConnectionReset => Ok(Doorbell::Closed),
                _ => Err(error),
            },
        };
    }
}

/// Sleeps until one of the sockets may have something to read, has ended or has a client to accept, and gives
/// which of them. After `timeout`, or if a signal came, that may be none.
///
/// Unlike a blocking read, this also works if someone else, such as an event loop that has a duplicate, made the
/// socket nonblocking.
pub(crate) fn wait_to_read<const N: usize>(
    sockets: [BorrowedFd<'_>; N],
    timeout: Option<Duration>,
) -> io::Result<[bool; N]> {
    let mut entries =
        sockets.map(|socket| libc::pollfd { fd: socket.as_raw_fd(), events: libc::POLLIN, revents: 0 });
    let timeout = timeout.map(|timeout| libc::timespec {
        tv_sec: timeout.as_secs() as _,
        tv_nsec: timeout.subsec_nanos() as _,
    });
    let timeout = timeout.as_ref().map_or(ptr::null(), ptr::from_ref);
    // SAFETY: the entries and the timeout outlive the call, and the timeout and the mask may be null.
    match check(unsafe { libc::ppoll(entries.as_mut_ptr(), N as libc::nfds_t, timeout, ptr::null()) }) {
        Err(error) if error.kind() != io::ErrorKind::Interrupted => Err(error),
        Err(_) => Ok([false; N]),
        Ok(_) => Ok(entries.map(|entry| entry.revents != 0)),
    }
}

/// Whether this is a Unix socket that listens for clients.
pub(crate) fn is_listening(socket: BorrowedFd<'_>) -> io::Result<bool> {
    Ok(socket_option(socket, libc::SO_DOMAIN)? == libc::AF_UNIX
        && socket_option(socket, libc::SO_ACCEPTCONN)? != 0)
}

fn socket_option(socket: BorrowedFd<'_>, option: libc::c_int) -> io::Result<libc::c_int> {
    let mut value: libc::c_int = 0;
    let mut size = size_of::<libc::c_int>() as libc::socklen_t;
    // SAFETY: `value` has room for as many bytes as `size` says, and both outlive the call.
    check(unsafe {
        libc::getsockopt(socket.as_raw_fd(), libc::SOL_SOCKET, option, (&raw mut value).cast(), &raw mut size)
    })?;
    Ok(value)
}

/// Connects to a Unix socket. This waits for `timeout` at most, and so does each blocking read of the result.
pub(crate) fn connect(path: &Path, timeout: Duration) -> io::Result<UnixStream> {
    // SAFETY: this only takes numbers.
    let socket = own(unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0) })?;
    let socket = UnixStream::from(socket);
    // Linux applies the first to connecting.
    socket.set_write_timeout(Some(timeout))?;
    socket.set_read_timeout(Some(timeout))?;
    // SAFETY: all zeros is a valid address.
    let mut address: libc::sockaddr_un = unsafe { mem::zeroed() };
    address.sun_family = libc::AF_UNIX as _;
    let path = path.as_os_str().as_bytes();
    // The path ends with a zero byte.
    if path.len() >= address.sun_path.len() || path.contains(&0) {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "the path is too long or has a zero byte"));
    }
    for (to, from) in address.sun_path.iter_mut().zip(path) {
        *to = *from as libc::c_char;
    }
    let size = size_of::<libc::sockaddr_un>() as libc::socklen_t;
    // SAFETY: the address outlives the call, which gets its size.
    waiting(|| check(unsafe { libc::connect(socket.as_raw_fd(), (&raw const address).cast(), size) }))?;
    Ok(socket)
}

/// Keeps the current thread on one processor.
pub(crate) fn pin_current_thread(processor: usize) -> io::Result<()> {
    if processor >= libc::CPU_SETSIZE as usize {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    // SAFETY: all zeros is an empty set, the processor's number is in range, and the set outlives the call.
    let result = unsafe {
        let mut set: libc::cpu_set_t = mem::zeroed();
        libc::CPU_SET(processor, &mut set);
        libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &raw const set)
    };
    check(result).map(drop)
}

/// A set of descriptors to wait for. Each has a number of the caller's choice.
#[derive(Debug)]
pub(crate) struct Epoll(OwnedFd);

impl Epoll {
    pub(crate) fn new() -> io::Result<Self> {
        // SAFETY: this only takes a number.
        own(unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) }).map(Epoll)
    }

    /// Watches a descriptor until it is closed.
    pub(crate) fn add(&self, file: BorrowedFd<'_>, token: u64) -> io::Result<()> {
        let mut event = libc::epoll_event { events: libc::EPOLLIN as u32, u64: token };
        // SAFETY: the event outlives the call.
        check(unsafe {
            libc::epoll_ctl(self.0.as_raw_fd(), libc::EPOLL_CTL_ADD, file.as_raw_fd(), &raw mut event)
        })?;
        Ok(())
    }

    /// Stops watching a descriptor.
    pub(crate) fn remove(&self, file: BorrowedFd<'_>) -> io::Result<()> {
        // SAFETY: this only takes numbers, and Linux ignores the event.
        check(unsafe {
            libc::epoll_ctl(self.0.as_raw_fd(), libc::EPOLL_CTL_DEL, file.as_raw_fd(), ptr::null_mut())
        })
        .map(drop)
    }

    /// Replaces `ready` with the tokens of descriptors that have something to read or are closed.
    pub(crate) fn wait(&self, may_sleep: bool, ready: &mut Vec<u64>) -> io::Result<()> {
        let mut events = [libc::epoll_event { events: 0, u64: 0 }; 64];
        let timeout = if may_sleep { -1 } else { 0 };
        ready.clear();
        // SAFETY: the array has room for as many events as is asked.
        let result = check(unsafe { libc::epoll_wait(self.0.as_raw_fd(), events.as_mut_ptr(), 64, timeout) });
        match result {
            Ok(count) => ready.extend(events[..count as usize].iter().map(|event| event.u64)),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
        Ok(())
    }
}
