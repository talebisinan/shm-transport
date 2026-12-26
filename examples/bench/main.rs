//! Compares this crate with TCP and Unix sockets, as an echo between two processes.
//!
//! ```text
//! bench serve ADDRESS             answers on one address until it is killed
//! bench measure NAME=ADDRESS...   measures each of these servers in turn
//! bench                           starts all the servers itself, and measures them
//! ```
//!
//! An address is `tcp:HOST:PORT`, `unix:PATH`, `shm:PATH`, which polls, or `shm-sleep:PATH`, which always
//! sleeps. Sockets carry a 4-byte length before each message, and block. Nothing parses HTTP or JSON.
//!
//! These variables change what is measured:
//!
//! - `BENCH_SIZES` lists the messages' sizes, such as `64,1024`.
//! - `BENCH_CLIENTS` is how many clients there are, each on a thread. Latency is over all of their round trips,
//!   and throughput is their sum.
//! - `BENCH_THREADS` is how many threads a shared-memory server has. The others have one for each client.
//! - `BENCH_WORK_NS` is how long the handler computes for each request.
//! - `BENCH_SERVER_CORE` and `BENCH_CLIENT_CORE` keep the first thread of each side on that processor, and the
//!   others on the ones after it.

mod harness;
mod shared;

use harness::{Echo, Result, Servers, measure, number, print_header, stream, work};
use shm_transport::DEFAULT_SPIN;
use std::io::{BufReader, BufWriter, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::net::{UnixListener, UnixStream};
use std::process::Command;
use std::thread;
use std::time::Duration;

const SOCKET_BUFFER: usize = 1 << 20;

struct Stream<R: Read, W: Write> {
    reader: BufReader<R>,
    writer: BufWriter<W>,
    response: Vec<u8>,
}

impl<R: Read, W: Write> Stream<R, W> {
    fn new(reader: R, writer: W) -> Self {
        Stream {
            reader: BufReader::with_capacity(SOCKET_BUFFER, reader),
            writer: BufWriter::with_capacity(SOCKET_BUFFER, writer),
            response: Vec::new(),
        }
    }

    fn receive(&mut self) -> std::io::Result<()> {
        let mut length = [0; 4];
        self.reader.read_exact(&mut length)?;
        self.response.resize(u32::from_le_bytes(length) as usize, 0);
        self.reader.read_exact(&mut self.response)
    }

    fn send(writer: &mut BufWriter<W>, message: &[u8]) -> std::io::Result<()> {
        writer.write_all(&(message.len() as u32).to_le_bytes())?;
        writer.write_all(message)
    }

    /// Echoes, and only flushes once it has answered all that has arrived.
    fn serve(mut self, work_time: Duration) -> std::io::Result<()> {
        loop {
            self.receive()?;
            work(work_time);
            Self::send(&mut self.writer, &self.response)?;
            if self.reader.buffer().is_empty() {
                self.writer.flush()?;
            }
        }
    }
}

impl<R: Read, W: Write> Echo for Stream<R, W> {
    fn exchange(&mut self, request: &[u8], batch: usize) -> Result<()> {
        for _ in 0..batch {
            Self::send(&mut self.writer, request)?;
        }
        self.writer.flush()?;
        for _ in 0..batch {
            self.receive()?;
            assert_eq!(self.response.len(), request.len());
        }
        Ok(())
    }

    fn stream(&mut self, request: &[u8], window: usize, time: Duration) -> Result<usize> {
        stream(
            self,
            window,
            time,
            |client| Ok(Self::send(&mut client.writer, request).map(|()| true)?),
            |client| {
                client.writer.flush()?;
                Ok(client.receive()?)
            },
            |client| {
                let has_more = client.reader.buffer().len() >= 4 + request.len();
                if has_more {
                    client.receive()?;
                }
                Ok(has_more)
            },
        )
    }
}

fn split(address: &str) -> Result<(&str, &str)> {
    Ok(address.split_once(':').ok_or("an address needs a scheme")?)
}

fn spin_of(scheme: &str) -> Duration {
    if scheme == "shm" { DEFAULT_SPIN } else { Duration::ZERO }
}

fn serve(address: &str) -> Result<()> {
    let work_time = Duration::from_nanos(number("BENCH_WORK_NS").unwrap_or(0) as u64);
    let (scheme, place) = split(address)?;
    match scheme {
        "tcp" => {
            for stream in TcpListener::bind(place)?.incoming() {
                let stream = stream?;
                stream.set_nodelay(true)?;
                thread::spawn(move || Stream::new(&stream, &stream).serve(work_time));
            }
        }
        "unix" => {
            for stream in UnixListener::bind(place)?.incoming() {
                let stream = stream?;
                thread::spawn(move || Stream::new(&stream, &stream).serve(work_time));
            }
        }
        "shm" | "shm-sleep" => shared::serve(place, spin_of(scheme), work_time)?,
        _ => return Err(format!("unknown scheme {scheme}").into()),
    }
    Ok(())
}

fn connect(address: &str) -> Result<Box<dyn Echo>> {
    let (scheme, place) = split(address)?;
    Ok(match scheme {
        "tcp" => {
            let stream = TcpStream::connect(place)?;
            stream.set_nodelay(true)?;
            Box::new(Stream::new(stream.try_clone()?, stream))
        }
        "unix" => {
            let stream = UnixStream::connect(place)?;
            Box::new(Stream::new(stream.try_clone()?, stream))
        }
        "shm" | "shm-sleep" => shared::connect(place, spin_of(scheme))?,
        _ => return Err(format!("unknown scheme {scheme}").into()),
    })
}

fn main() -> Result<()> {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let arguments: Vec<&str> = arguments.iter().map(String::as_str).collect();
    match arguments.as_slice() {
        ["serve", address] => serve(address),
        ["measure", servers @ ..] => {
            print_header();
            for server in servers {
                let (name, address) = server.split_once('=').ok_or("a server needs a name")?;
                measure(connect, name, address)?;
            }
            Ok(())
        }
        [] => {
            let folder = std::env::temp_dir().join(format!("shm-bench-{}", std::process::id()));
            std::fs::create_dir(&folder)?;
            let at = |scheme: &str| format!("{scheme}:{}", folder.join(scheme).display());
            let addresses = ["tcp:127.0.0.1:7411".to_owned(), at("unix"), at("shm-sleep"), at("shm")];
            print_header();
            for address in &addresses {
                // One server at a time, so that a polling one takes no processor from the others.
                let _server =
                    Servers(vec![Command::new(std::env::current_exe()?).args(["serve", address]).spawn()?]);
                measure(connect, split(address)?.0, address)?;
            }
            std::fs::remove_dir_all(folder)?;
            Ok(())
        }
        _ => Err("usage: bench [serve ADDRESS | measure NAME=ADDRESS...]".into()),
    }
}
