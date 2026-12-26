//! Clients and servers over the real platform layer, in one process and in several.
#![cfg(not(loom))]

use shm_transport::{
    Arrivals, Connection, Error, Event, Listener, RequestId, Server, ServerConfig, Sessions, ShutdownHandle,
};
use std::io::{BufRead, BufReader, ErrorKind, Write};
use std::os::fd::{AsFd, AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const SPINS: [Duration; 2] = [Duration::ZERO, Duration::from_micros(50)];

fn socket_path() -> PathBuf {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!("shm-transport-{}-{id}.sock", std::process::id()))
}

fn config(capacity: usize, spin: Duration) -> ServerConfig {
    let mut config = ServerConfig::default();
    config.capacity = capacity;
    config.spin = spin;
    config
}

/// A server on its own thread, which answers with the request in reverse.
struct Running {
    path: PathBuf,
    handle: ShutdownHandle,
    thread: Option<JoinHandle<()>>,
}

impl Running {
    fn start(config: ServerConfig) -> Self {
        Self::start_with(config, |server| server.run(reverse).unwrap())
    }

    fn start_with(config: ServerConfig, run: impl FnOnce(Server) + Send + 'static) -> Self {
        let path = socket_path();
        let server = Server::bind(&path, config).unwrap();
        let handle = server.shutdown_handle();
        let thread = thread::spawn(move || run(server));
        Running { path, handle, thread: Some(thread) }
    }

    fn connect(&self, spin: Duration) -> Connection {
        let mut connection = Connection::connect(&self.path).unwrap();
        connection.set_spin(spin);
        connection
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.handle.shut_down();
        let result = self.thread.take().unwrap().join();
        if !thread::panicking() {
            result.unwrap();
        }
    }
}

fn reverse(request: &[u8], response: &mut Vec<u8>) {
    response.extend(request.iter().rev());
}

fn message(seed: usize, length: usize) -> Vec<u8> {
    (0..length).map(|i| (seed * 31 + i * 7) as u8).collect()
}

fn check_calls(connection: &mut Connection, count: usize, longest: usize) {
    let (mut response, mut expected) = (Vec::new(), Vec::new());
    for i in 0..count {
        let request = message(i, i * 37 % (longest + 1));
        connection.call(&request, &mut response).unwrap();
        expected.clear();
        reverse(&request, &mut expected);
        assert_eq!(response, expected);
    }
}

#[test]
fn many_clients_get_their_own_answers() {
    for spin in SPINS {
        let server = Running::start(config(4096, spin));
        thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    let mut connection = server.connect(spin);
                    let longest = connection.max_message();
                    check_calls(&mut connection, 3000, longest);
                });
            }
        });
    }
}

#[test]
fn requests_can_be_pipelined_through_full_rings() {
    for spin in SPINS {
        let server = Running::start(config(4096, spin));
        let mut connection = server.connect(spin);
        let (mut sent, mut received, mut response) = (0, 0, Vec::new());
        // It sends until nothing fits, so both rings fill up and the server has to wait for room.
        while received < 20_000 {
            while sent < 20_000 && connection.try_send(sent as u32, &message(sent, sent % 900)).unwrap() {
                sent += 1;
            }
            assert_eq!(connection.receive(&mut response).unwrap(), received as u32);
            response.reverse();
            assert_eq!(response, message(received, received % 900));
            received += 1;
        }
    }
}

#[test]
fn slow_answers_do_not_wait_for_each_other() {
    let path = socket_path();
    let server = Server::bind(&path, config(1 << 16, Duration::from_micros(50))).unwrap();
    let handle = server.shutdown_handle();
    let thread = thread::spawn(move || {
        server.run(|request, response| {
            if request == b"slow" {
                thread::sleep(Duration::from_millis(20));
            }
            response.extend_from_slice(request);
        })
    });
    let mut connection = Connection::connect(&path).unwrap();
    let mut response = Vec::new();
    // Quick answers make the server's batches grow, so that a slow one meets the largest.
    for _ in 0..200 {
        for _ in 0..30 {
            connection.queue(0, b"fast").unwrap();
        }
        for _ in 0..30 {
            connection.receive(&mut response).unwrap();
        }
    }
    for _ in 0..20 {
        connection.queue(0, b"slow").unwrap();
    }
    let start = Instant::now();
    connection.receive(&mut response).unwrap();
    // It may wait for the second one, but not for all 20, which take 400 ms.
    assert!(start.elapsed() < Duration::from_millis(150), "{:?}", start.elapsed());
    for _ in 1..20 {
        connection.receive(&mut response).unwrap();
    }
    handle.shut_down();
    thread.join().unwrap().unwrap();
}

#[test]
fn queued_messages_arrive_without_a_flush_once_the_sender_waits() {
    let server = Running::start(config(4096, Duration::ZERO));
    let mut connection = server.connect(Duration::ZERO);
    let mut response = Vec::new();
    for _ in 0..500 {
        connection.queue(0, b"ab").unwrap();
        connection.queue(0, b"cd").unwrap();
        connection.receive(&mut response).unwrap();
        assert_eq!(response, b"ba");
        connection.receive(&mut response).unwrap();
        assert_eq!(response, b"dc");
    }
}

#[test]
fn a_stalled_client_does_not_hold_up_others() {
    let server = Running::start(config(4096, Duration::ZERO));
    let mut stalled = server.connect(Duration::ZERO);
    while stalled.try_send(0, &[1; 1000]).unwrap() {
        thread::sleep(Duration::from_millis(5));
    }
    check_calls(&mut server.connect(Duration::ZERO), 1000, 4000);
}

#[test]
fn sizes_are_checked() {
    let server = Running::start(config(4096, Duration::ZERO));
    let mut connection = server.connect(Duration::ZERO);
    let too_long = vec![0; connection.max_message() + 1];
    assert!(matches!(connection.send(0, &too_long), Err(Error::MessageTooLarge)));
    check_calls(&mut connection, 100, 4080);
}

#[test]
fn clients_beyond_the_limit_are_turned_away() {
    let mut config = config(4096, Duration::ZERO);
    config.max_clients = 1;
    let server = Running::start(config);
    let mut first = server.connect(Duration::ZERO);
    check_calls(&mut first, 1, 10);
    assert!(Connection::connect(&server.path).is_err());
    check_calls(&mut first, 10, 10);
}

#[test]
fn a_path_is_reused_only_if_its_server_is_gone() {
    let path = socket_path();
    drop(UnixListener::bind(&path).unwrap());
    let server = Server::bind(&path, ServerConfig::default()).unwrap();
    assert!(matches!(Server::bind(&path, ServerConfig::default()), Err(Error::Io(_))));
    drop(server);
    assert!(!path.exists());
}

// ---- Several threads

/// Answers with the index of its thread, after a while if the request says so.
fn start_threads(threads: usize, spin: Duration) -> Running {
    Running::start_with(config(4096, spin), move |server| {
        let new_handler = |index: usize| {
            move |request: &[u8], response: &mut Vec<u8>| {
                assert_ne!(request, b"panic");
                if request == b"slow" {
                    thread::sleep(Duration::from_millis(300));
                }
                response.push(index as u8);
            }
        };
        server.run_on_threads(threads, new_handler).unwrap();
    })
}

fn thread_of(connection: &mut Connection) -> u8 {
    let mut response = Vec::new();
    connection.call(b"", &mut response).unwrap();
    response[0]
}

#[test]
fn clients_are_dealt_to_the_thread_with_the_fewest() {
    for spin in SPINS {
        let server = start_threads(3, spin);
        let mut clients: Vec<_> = (0..9).map(|_| server.connect(spin)).collect();
        let mut threads: Vec<_> = clients.iter_mut().map(thread_of).collect();
        // Each one stays where it is.
        assert_eq!(clients.iter_mut().map(thread_of).collect::<Vec<_>>(), threads);
        threads.sort_unstable();
        assert_eq!(threads, [0, 0, 0, 1, 1, 1, 2, 2, 2]);

        // The next ones take the places of those that leave.
        clients.retain_mut(|client| thread_of(client) != 1);
        thread::sleep(Duration::from_millis(100));
        for _ in 0..3 {
            let mut client = server.connect(spin);
            assert_eq!(thread_of(&mut client), 1);
            clients.push(client);
        }
    }
}

#[test]
fn a_slow_handler_holds_up_only_its_own_thread() {
    let server = start_threads(2, Duration::ZERO);
    let (mut slow, mut quick) = (server.connect(Duration::ZERO), server.connect(Duration::ZERO));
    assert_ne!(thread_of(&mut slow), thread_of(&mut quick));
    let start = Instant::now();
    slow.send(0, b"slow").unwrap();
    for _ in 0..100 {
        thread_of(&mut quick);
    }
    assert!(start.elapsed() < Duration::from_millis(250), "{:?}", start.elapsed());
    slow.receive(&mut Vec::new()).unwrap();
}

#[test]
fn a_panic_on_one_thread_stops_the_server_and_is_passed_on() {
    let mut server = start_threads(3, Duration::ZERO);
    let mut clients: Vec<_> = (0..3).map(|_| server.connect(Duration::ZERO)).collect();
    assert_eq!(clients.iter_mut().map(thread_of).count(), 3);
    clients[1].send(0, b"panic").unwrap();
    assert!(server.thread.take().unwrap().join().is_err());
    for client in &mut clients {
        assert!(matches!(client.call(b"", &mut Vec::new()), Err(Error::Disconnected | Error::Io(_))));
    }
    server.thread = Some(thread::spawn(|| {}));
}

// ---- Answers in another order

fn deal(listener: Listener) -> Arrivals {
    listener.deal(&config(4096, Duration::ZERO), 1).unwrap().remove(0)
}

/// The parts of a server, for a test that is its own event loop.
struct ByHand {
    path: PathBuf,
    arrivals: Arrivals,
    sessions: Sessions,
}

impl ByHand {
    fn new(concurrency: usize) -> Self {
        let path = socket_path();
        let arrivals = deal(Listener::bind(&path).unwrap());
        ByHand { path, arrivals, sessions: Sessions::new(concurrency) }
    }

    fn connect(&mut self) -> Connection {
        let connection = Connection::connect(&self.path).unwrap();
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(5) {
            if let Some(arrived) = self.arrivals.try_next() {
                self.sessions.add(arrived);
                return connection;
            }
        }
        panic!("the client never arrived");
    }

    /// Takes all requests that it can get.
    fn take(&mut self) -> Vec<RequestId> {
        let mut requests = Vec::new();
        while let Some(event) = self.sessions.next(&mut [0; 4096]) {
            let Event::Request(id, _) = event else { panic!("{event:?}") };
            requests.push(id);
        }
        requests
    }
}

#[test]
fn requests_of_one_client_can_be_answered_in_any_order() {
    let mut server = ByHand::new(3);
    let mut client = server.connect();
    for tag in [40, 30, 20, u32::MAX] {
        client.send(tag, b"request").unwrap();
    }
    let requests = server.take();
    // The fourth has to wait, since three are under way.
    assert_eq!(requests.iter().map(|id| id.tag).collect::<Vec<_>>(), [40, 30, 20]);
    assert!(server.sessions.prepare_to_sleep());
    server.sessions.wake();

    let mut response = Vec::new();
    for id in requests.into_iter().rev() {
        server.sessions.answer(id, &id.tag.to_le_bytes());
        server.sessions.flush();
        assert_eq!(client.receive(&mut response).unwrap(), id.tag);
        assert_eq!(response, id.tag.to_le_bytes());
    }
    assert!(!server.sessions.prepare_to_sleep());
    server.sessions.wake();
    assert_eq!(server.take().iter().map(|id| id.tag).collect::<Vec<_>>(), [u32::MAX]);
}

#[test]
fn answers_that_find_no_room_wait_with_their_tags() {
    let mut server = ByHand::new(8);
    let mut client = server.connect();
    for tag in 0..8 {
        client.send(tag, b"").unwrap();
    }
    // Two of these fit at a time.
    for id in server.take() {
        server.sessions.answer(id, &[id.tag as u8; 1500]);
    }
    client.send(8, b"").unwrap();
    let mut response = Vec::new();
    for tag in 0..8 {
        assert_eq!(client.receive(&mut response).unwrap(), tag);
        assert_eq!(response, [tag as u8; 1500]);
        client.flush();
        // New requests are only taken once the old answers are out.
        assert_eq!(server.take().len(), usize::from(tag == 5));
    }
}

#[test]
fn a_client_that_left_is_dropped_once_its_requests_are_answered() {
    let mut server = ByHand::new(4);
    let mut client = server.connect();
    client.send(1, b"").unwrap();
    client.send(2, b"").unwrap();
    let requests = server.take();
    drop(client);
    server.sessions.leave(requests[0].client);
    assert!(server.take().is_empty());
    server.sessions.answer(requests[1], b"");
    assert!(server.take().is_empty());
    server.sessions.answer(requests[0], b"");
    assert_eq!(server.sessions.next(&mut [0; 4096]), Some(Event::Dropped(requests[0].client)));
    // An answer that comes too late does nothing.
    server.sessions.answer(requests[0], b"");
}

// ---- Several servers on one socket, and the end of accepting

/// What another process would get.
fn share(listener: &Listener) -> Listener {
    Listener::inherit(listener.as_fd().try_clone_to_owned().unwrap()).unwrap()
}

/// A server on the socket of another, which answers with `name`.
fn start_on(listener: &Listener, name: u8, max_clients: usize) -> Running {
    let mut config = config(4096, Duration::ZERO);
    config.max_clients = max_clients;
    let server = Server::on(share(listener), config).unwrap();
    let handle = server.shutdown_handle();
    let run = move || server.run(|_, response| response.push(name)).unwrap();
    Running { path: PathBuf::new(), handle, thread: Some(thread::spawn(run)) }
}

fn count_by_server(clients: &mut [Connection]) -> [usize; 3] {
    let mut counts = [0; 3];
    clients.iter_mut().for_each(|client| counts[usize::from(thread_of(client))] += 1);
    counts
}

#[test]
fn servers_can_share_a_socket() {
    let path = socket_path();
    let listener = Listener::bind(&path).unwrap();
    // This one waits until there is a server.
    let early = thread::spawn({
        let path = path.clone();
        move || Connection::connect(path).unwrap()
    });
    thread::sleep(Duration::from_millis(50));
    let mut servers: Vec<_> = (0..3).map(|name| start_on(&listener, name, 100)).collect();
    let mut clients = vec![early.join().unwrap()];
    clients.extend((0..29).map(|_| Connection::connect(&path).unwrap()));
    let counts = count_by_server(&mut clients);
    assert!(counts.iter().all(|count| (5..=15).contains(count)), "{counts:?}");

    // One that stops takes only its own clients along.
    drop(servers.remove(1));
    clients.retain_mut(|client| client.call(b"", &mut Vec::new()).is_ok());
    assert_eq!(count_by_server(&mut clients), [counts[0], 0, counts[2]]);
    let mut others: Vec<_> = (0..20).map(|_| Connection::connect(&path).unwrap()).collect();
    assert_eq!(count_by_server(&mut others)[1], 0);

    // The path belongs to the one that bound it.
    drop(servers);
    assert!(path.exists());
    drop(listener);
    assert!(!path.exists());
}

#[test]
fn a_full_server_leaves_clients_to_the_others() {
    let path = socket_path();
    let listener = Listener::bind(&path).unwrap();
    let _servers = [start_on(&listener, 0, 2), start_on(&listener, 1, 2), start_on(&listener, 2, 2)];
    let mut clients: Vec<_> = (0..6).map(|_| Connection::connect(&path).unwrap()).collect();
    assert_eq!(count_by_server(&mut clients), [2, 2, 2]);
    assert!(Connection::connect(&path).is_err());
}

#[test]
fn a_server_can_stop_accepting_and_keep_its_clients() {
    for is_shared in [false, true] {
        let path = socket_path();
        let bound = Listener::bind(&path).unwrap();
        let (arrivals, _bound) =
            if is_shared { (deal(share(&bound)), Some(bound)) } else { (deal(bound), None) };
        let mut server = ByHand { path: path.clone(), arrivals, sessions: Sessions::new(1) };
        let mut client = server.connect();
        let waiting = Connection::connect(&path).unwrap();
        server.arrivals.stop_accepting();
        server.arrivals.stop_accepting();
        // One that was accepted before still arrives.
        assert!(server.arrivals.try_next().is_some());
        drop(waiting);

        assert_eq!(path.exists(), is_shared);
        assert!(Connection::connect_timeout(&path, Duration::from_millis(50)).is_err());
        assert!(server.arrivals.try_next().is_none());
        client.send(7, b"").unwrap();
        assert_eq!(server.take().len(), 1);
    }
}

#[test]
fn connecting_has_a_time_limit() {
    let path = socket_path();
    let listener = Listener::bind(&path).unwrap();
    let limit = Duration::from_millis(5);
    // SAFETY: this only takes numbers. It makes the queue so short that the later ones can't even get into it.
    assert_eq!(unsafe { libc::listen(listener.as_fd().as_raw_fd(), 1) }, 0);
    for _ in 0..5 {
        let start = Instant::now();
        let error = Connection::connect_timeout(&path, limit).unwrap_err();
        assert!(matches!(&error, Error::Io(error) if error.kind() == ErrorKind::TimedOut), "{error}");
        assert!(start.elapsed() >= limit);
    }
}

#[test]
fn only_a_listening_unix_socket_can_be_inherited() {
    let (socket, _other) = UnixStream::pair().unwrap();
    assert!(Listener::inherit(socket.into()).is_err());
    assert!(Listener::inherit(std::net::TcpListener::bind("127.0.0.1:0").unwrap().into()).is_err());
    assert!(Listener::inherit(std::fs::File::open("/dev/null").unwrap().into()).is_err());
}

// ---- Hostile peers

/// Connects by hand, and gives the socket and the memory that a client gets.
fn connect_by_hand(path: &Path) -> (UnixStream, *mut u8, usize) {
    let socket = UnixStream::connect(path).unwrap();
    let mut hello = [0_u8; 16];
    let mut control = [0_u64; 8];
    // SAFETY: the pointers are to locals that are big enough, and the server sends exactly one descriptor.
    unsafe {
        let mut part = libc::iovec { iov_base: hello.as_mut_ptr().cast(), iov_len: 16 };
        let mut message: libc::msghdr = std::mem::zeroed();
        message.msg_iov = &raw mut part;
        message.msg_iovlen = 1;
        message.msg_control = control.as_mut_ptr().cast();
        message.msg_controllen = 64;
        assert_eq!(libc::recvmsg(socket.as_raw_fd(), &raw mut message, 0), 16);
        let data = libc::CMSG_DATA(libc::CMSG_FIRSTHDR(&raw const message)).cast::<i32>();
        let file = OwnedFd::from_raw_fd(data.read_unaligned());
        assert_eq!(libc::ftruncate(file.as_raw_fd(), 0), -1, "the client could cut the memory short");
        let size = libc::lseek(file.as_raw_fd(), 0, libc::SEEK_END) as usize;
        let access = libc::PROT_READ | libc::PROT_WRITE;
        let start = libc::mmap(std::ptr::null_mut(), size, access, libc::MAP_SHARED, file.as_raw_fd(), 0);
        assert_ne!(start, libc::MAP_FAILED);
        (socket, start.cast(), size)
    }
}

#[test]
fn a_client_that_breaks_the_protocol_loses_only_its_own_connection() {
    for spin in SPINS {
        let server = Running::start(config(4096, spin));
        let mut honest = server.connect(spin);
        for value in [0xFF_u8, 0x80, 0x08, 0x01] {
            let (mut socket, start, size) = connect_by_hand(&server.path);
            // SAFETY: the mapping has this size, and is never unmapped.
            unsafe { std::slice::from_raw_parts_mut(start, size) }.fill(value);
            // The server may have hung up already.
            let _ = socket.write_all(&[1; 10]);
            check_calls(&mut honest, 200, 4000);
        }
    }
}

#[test]
fn memory_that_can_shrink_is_refused() {
    let path = socket_path();
    let listener = UnixListener::bind(&path).unwrap();
    let client = thread::spawn({
        let path = path.clone();
        move || Connection::connect(path).map(drop)
    });
    let (socket, _) = listener.accept().unwrap();
    // SAFETY: the pointers are to locals that outlive the calls.
    unsafe {
        let file = libc::memfd_create(c"test".as_ptr(), 0);
        assert_eq!(libc::ftruncate(file, 2 * (384 + 4096)), 0);
        let mut hello = *b"SHMTRN03\0\x10\0\0\0\0\0\0";
        let mut part = libc::iovec { iov_base: hello.as_mut_ptr().cast(), iov_len: 16 };
        let mut control = [0_u64; 8];
        let mut message: libc::msghdr = std::mem::zeroed();
        message.msg_iov = &raw mut part;
        message.msg_iovlen = 1;
        message.msg_control = control.as_mut_ptr().cast();
        message.msg_controllen = libc::CMSG_SPACE(4) as _;
        let header = libc::CMSG_FIRSTHDR(&raw const message);
        (*header).cmsg_level = libc::SOL_SOCKET;
        (*header).cmsg_type = libc::SCM_RIGHTS;
        (*header).cmsg_len = libc::CMSG_LEN(4) as _;
        libc::CMSG_DATA(header).cast::<i32>().write_unaligned(file);
        assert_eq!(libc::sendmsg(socket.as_raw_fd(), &raw const message, 0), 16);
    }
    assert!(matches!(client.join().unwrap(), Err(Error::Handshake(_))));
    std::fs::remove_file(path).unwrap();
}

#[test]
fn a_server_of_another_version_is_refused() {
    let path = socket_path();
    let listener = UnixListener::bind(&path).unwrap();
    let client = thread::spawn({
        let path = path.clone();
        move || Connection::connect(path).map(drop)
    });
    listener.accept().unwrap().0.write_all(b"HTTP/1.1 400 Bad").unwrap();
    assert!(matches!(client.join().unwrap(), Err(Error::Handshake(_))));
    std::fs::remove_file(path).unwrap();
}

// ---- Processes that die

/// Runs one of the ignored tests below in a process of its own, and waits until it says that it is ready.
fn spawn_peer(test: &str, path: &Path) -> Child {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([test, "--exact", "--ignored", "--nocapture"])
        .env("PEER_SOCKET", path)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let output = BufReader::new(child.stdout.as_mut().unwrap());
    assert!(output.lines().any(|line| line.unwrap().contains("READY")), "{test} ended early");
    child
}

fn kill(mut child: Child) {
    child.kill().unwrap();
    child.wait().unwrap();
}

#[test]
#[ignore = "a helper process for the tests below"]
fn peer_server() {
    let path = std::env::var_os("PEER_SOCKET").unwrap();
    let server = Server::bind(path, config(4096, Duration::ZERO)).unwrap();
    println!("READY");
    server
        .run(|request, response| {
            if request == b"hang" {
                thread::sleep(Duration::from_secs(60));
            }
            reverse(request, response);
        })
        .unwrap();
}

#[test]
#[ignore = "a helper process for the tests below"]
fn peer_client() {
    let mut connection = Connection::connect(std::env::var_os("PEER_SOCKET").unwrap()).unwrap();
    check_calls(&mut connection, 10, 100);
    println!("READY");
    loop {
        check_calls(&mut connection, 1000, 4000);
    }
}

#[test]
fn a_waiting_client_notices_that_its_server_was_killed() {
    let path = socket_path();
    let server = spawn_peer("peer_server", &path);
    let mut connection = Connection::connect(&path).unwrap();
    check_calls(&mut connection, 1000, 4000);
    connection.send(0, b"hang").unwrap();
    let waiting = thread::spawn(move || connection.receive(&mut Vec::new()).map(drop));
    thread::sleep(Duration::from_millis(100));
    assert!(!waiting.is_finished());
    kill(server);
    assert!(matches!(waiting.join().unwrap(), Err(Error::Disconnected)));

    // The path is left over, and a new server can take it.
    let server = spawn_peer("peer_server", &path);
    check_calls(&mut Connection::connect(&path).unwrap(), 100, 100);
    kill(server);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn a_server_goes_on_when_busy_clients_are_killed() {
    let mut config = config(4096, Duration::from_micros(50));
    // With one place for a killed client, each new one can only connect if the last was cleaned up.
    config.max_clients = 2;
    let server = Running::start(config);
    let mut honest = server.connect(Duration::ZERO);
    for _ in 0..5 {
        let client = spawn_peer("peer_client", &server.path);
        check_calls(&mut honest, 500, 4000);
        kill(client);
        thread::sleep(Duration::from_millis(20));
    }
    check_calls(&mut honest, 500, 4000);
}
