//! The side of the benchmark that uses this crate.

use crate::harness::{Echo, Result, number, pin, stream, work};
use shm_transport::{Connection, Server, ServerConfig};
use std::time::Duration;

/// Answers on `BENCH_THREADS` threads.
pub fn serve(path: &str, spin: Duration, work_time: Duration) -> Result<()> {
    let mut config = ServerConfig::default();
    config.spin = spin;
    Server::bind(path, config)?.run_on_threads(number("BENCH_THREADS").unwrap_or(1), |index| {
        pin("BENCH_SERVER_CORE", index);
        move |request: &[u8], response: &mut Vec<u8>| {
            work(work_time);
            response.extend_from_slice(request);
        }
    })?;
    Ok(())
}

pub fn connect(path: &str, spin: Duration) -> Result<Box<dyn Echo>> {
    let mut connection = Connection::connect(path)?;
    connection.set_spin(spin);
    Ok(Box::new(Shared { connection, response: Vec::new() }))
}

struct Shared {
    connection: Connection,
    response: Vec<u8>,
}

impl Echo for Shared {
    fn exchange(&mut self, request: &[u8], batch: usize) -> Result<()> {
        for _ in 0..batch {
            self.connection.queue(0, request)?;
        }
        for _ in 0..batch {
            self.connection.receive(&mut self.response)?;
            assert_eq!(self.response.len(), request.len());
        }
        Ok(())
    }

    fn stream(&mut self, request: &[u8], window: usize, time: Duration) -> Result<usize> {
        stream(
            self,
            window,
            time,
            |client| Ok(client.connection.try_queue(0, request)?),
            |client| Ok(client.connection.receive(&mut client.response).map(drop)?),
            |client| Ok(client.connection.try_receive(&mut client.response)?.is_some()),
        )
    }
}
