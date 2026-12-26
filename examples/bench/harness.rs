//! What the benchmark measures, whatever the messages go over. `comparison/` measures other libraries with it.

use shm_transport::pin_current_thread;
use std::error::Error;
use std::process::Child;
use std::sync::Barrier;
use std::thread;
use std::time::{Duration, Instant};

pub type Result<T> = std::result::Result<T, Box<dyn Error>>;

const SIZES: &str = "64,1024,16384";
const WARM_UP: usize = 5_000;
const ROUND_TRIPS: usize = 100_000;
const BATCH: usize = 32;
const THROUGHPUT_TIME: Duration = Duration::from_secs(1);
const LARGEST_WINDOW: usize = 256;
/// Less than a socket's buffer, since a client that only writes and a server that only answers would block each other.
const LARGEST_WINDOW_BYTES: usize = 128 * 1024;
/// Connects to the server at an address.
pub type Connect = fn(&str) -> Result<Box<dyn Echo>>;

/// A client that this benchmark can measure.
pub trait Echo {
    /// Sends `batch` copies of a request, and waits for all the responses.
    fn exchange(&mut self, request: &[u8], batch: usize) -> Result<()>;

    /// Sends requests for a while with up to `window` of them under way, and gives how many were answered.
    fn stream(&mut self, request: &[u8], window: usize, time: Duration) -> Result<usize>;
}

/// The steps of [`Echo::stream`], which are the same for every client.
pub fn stream<C>(
    client: &mut C,
    window: usize,
    time: Duration,
    mut queue: impl FnMut(&mut C) -> Result<bool>,
    mut receive: impl FnMut(&mut C) -> Result<()>,
    mut has_more: impl FnMut(&mut C) -> Result<bool>,
) -> Result<usize> {
    let (start, mut sent, mut received) = (Instant::now(), 0, 0);
    loop {
        // Looking at the clock takes a while, so it is done once per round.
        let is_over = start.elapsed() >= time;
        while !is_over && sent - received < window && queue(client)? {
            sent += 1;
        }
        if sent == received {
            return Ok(received);
        }
        receive(client)?;
        received += 1;
        while sent > received && has_more(client)? {
            received += 1;
        }
    }
}

/// The number in a variable, if it is set.
pub fn number(variable: &str) -> Option<usize> {
    let value = std::env::var(variable).ok()?;
    Some(value.parse().unwrap_or_else(|_| panic!("{variable} has to be a number, not {value}")))
}

/// Keeps this thread on the processor that a variable names, or this many after it, if it is set.
pub fn pin(variable: &str, index: usize) {
    if let Some(first) = number(variable) {
        pin_current_thread(first + index).expect("a processor that this thread may use");
    }
}

/// Stands in for a handler that computes something.
pub fn work(time: Duration) {
    if !time.is_zero() {
        let start = Instant::now();
        while start.elapsed() < time {
            std::hint::spin_loop();
        }
    }
}

/// Connects, and tries again for a while in case the server is only starting.
fn connect_soon(address: &str, connect: Connect) -> Result<Box<dyn Echo>> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match connect(address) {
            Ok(client) => return Ok(client),
            Err(error) if Instant::now() > deadline => return Err(error),
            Err(_) => thread::sleep(Duration::from_millis(20)),
        }
    }
}

/// What one client measured.
struct Measured {
    times: Vec<Duration>,
    burst_rate: f64,
    stream_rate: f64,
}

/// Runs each measurement at the same time as the other clients do.
fn measure_client(
    connect: Connect,
    address: &str,
    index: usize,
    size: usize,
    together: &Barrier,
) -> Result<Measured> {
    pin("BENCH_CLIENT_CORE", index);
    let mut client = connect_soon(address, connect)?;
    let request = vec![7; size];
    for _ in 0..WARM_UP {
        client.exchange(&request, 1)?;
    }
    together.wait();
    let mut times = Vec::with_capacity(ROUND_TRIPS);
    for _ in 0..ROUND_TRIPS {
        let start = Instant::now();
        client.exchange(&request, 1)?;
        times.push(start.elapsed());
    }

    together.wait();
    let (start, mut messages) = (Instant::now(), 0);
    while start.elapsed() < THROUGHPUT_TIME {
        client.exchange(&request, BATCH)?;
        messages += BATCH;
    }
    let burst_rate = messages as f64 / start.elapsed().as_secs_f64();

    together.wait();
    let window = (LARGEST_WINDOW_BYTES / size).min(LARGEST_WINDOW);
    let start = Instant::now();
    let streamed = client.stream(&request, window, THROUGHPUT_TIME)?;
    Ok(Measured { times, burst_rate, stream_rate: streamed as f64 / start.elapsed().as_secs_f64() })
}

/// Measures the server at an address, and prints a row for each size.
pub fn measure(connect: Connect, name: &str, address: &str) -> Result<()> {
    let clients = number("BENCH_CLIENTS").unwrap_or(1);
    let sizes = std::env::var("BENCH_SIZES");
    for size in sizes.as_deref().unwrap_or(SIZES).split(',') {
        let (size, together) = (size.parse()?, Barrier::new(clients));
        let measured: Vec<Measured> = thread::scope(|scope| {
            let run = |index| {
                let together = &together;
                // One client that failed would leave the others waiting for it.
                move || {
                    measure_client(connect, address, index, size, together).unwrap_or_else(|error| {
                        eprintln!("{address}: {error}");
                        std::process::exit(1)
                    })
                }
            };
            let threads: Vec<_> = (0..clients).map(|index| scope.spawn(run(index))).collect();
            threads.into_iter().map(|thread| thread.join().expect("a client panicked")).collect()
        });
        let mut times: Vec<_> = measured.iter().flat_map(|client| &client.times).collect();
        times.sort_unstable();
        let at = |share: f64| times[((times.len() - 1) as f64 * share) as usize].as_nanos() as f64 / 1000.0;
        println!(
            "{name:<12} {size:>6} {:>9.2} {:>9.2} {:>9.2} {:>9.2} {:>10.0} {:>10.0}",
            at(0.5),
            at(0.9),
            at(0.99),
            at(0.999),
            measured.iter().map(|client| client.burst_rate).sum::<f64>() / 1000.0,
            measured.iter().map(|client| client.stream_rate).sum::<f64>() / 1000.0
        );
    }
    Ok(())
}

pub fn print_header() {
    println!(
        "{:<12} {:>6} {:>9} {:>9} {:>9} {:>9} {:>10} {:>10}",
        "", "bytes", "p50 us", "p90 us", "p99 us", "p99.9 us", "batched k/s", "stream k/s"
    );
}

/// Ends the servers however the benchmark ends.
pub struct Servers(pub Vec<Child>);

impl Drop for Servers {
    fn drop(&mut self) {
        for server in &mut self.0 {
            let _ = server.kill();
            let _ = server.wait();
        }
    }
}
