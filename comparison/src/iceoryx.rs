//! iceoryx2, with a publisher and a subscriber in each direction, which is its fastest way. Both sides poll.

use crate::harness::{Echo, Result, stream};
use iceoryx2::port::{publisher::Publisher, subscriber::Subscriber};
use iceoryx2::prelude::*;
use std::time::Duration;

/// As many as the benchmark ever has under way.
const LARGEST_WINDOW: usize = 256;
const LARGEST_MESSAGE: usize = 1 << 14;

struct Side {
    outgoing: Publisher<ipc::Service, [u8], ()>,
    incoming: Subscriber<ipc::Service, [u8], ()>,
}

impl Side {
    fn open(sends: &str, receives: &str) -> Result<Self> {
        let node = NodeBuilder::new().create::<ipc::Service>()?;
        let service = |name: &str| {
            node.service_builder(&name.try_into()?)
                .publish_subscribe::<[u8]>()
                .max_publishers(1)
                .max_subscribers(1)
                .history_size(0)
                .subscriber_max_buffer_size(LARGEST_WINDOW)
                .enable_safe_overflow(false)
                .open_or_create()
                .map_err(Box::<dyn std::error::Error>::from)
        };
        let outgoing = service(sends)?
            .publisher_builder()
            .initial_max_slice_len(LARGEST_MESSAGE)
            .backpressure_strategy(BackpressureStrategy::RetryUntilDelivered)
            .create()?;
        let incoming = service(receives)?.subscriber_builder().create()?;
        Ok(Side { outgoing, incoming })
    }

    fn send(&self, message: &[u8]) -> Result<()> {
        self.outgoing.loan_slice_uninit(message.len())?.write_from_slice(message).send()?;
        Ok(())
    }

    /// Hands a message to `take` if there is one, and gives whether there was.
    fn try_receive(&self, take: impl FnOnce(&[u8]) -> Result<()>) -> Result<bool> {
        match self.incoming.receive()? {
            Some(sample) => take(sample.payload()).map(|()| true),
            None => Ok(false),
        }
    }
}

pub fn serve(name: &str) -> Result<()> {
    let side = Side::open(&format!("{name}/responses"), &format!("{name}/requests"))?;
    loop {
        if !side.try_receive(|request| side.send(request))? {
            std::hint::spin_loop();
        }
    }
}

struct Client {
    side: Side,
    /// Ours copies each response out of the shared memory, so this does too.
    response: Vec<u8>,
}

impl Client {
    fn try_receive(&mut self) -> Result<bool> {
        let response = &mut self.response;
        self.side.try_receive(|message| {
            response.clear();
            response.extend_from_slice(message);
            Ok(())
        })
    }

    fn receive(&mut self) -> Result<()> {
        while !self.try_receive()? {
            std::hint::spin_loop();
        }
        Ok(())
    }
}

pub fn connect(name: &str) -> Result<Box<dyn Echo>> {
    let side = Side::open(&format!("{name}/requests"), &format!("{name}/responses"))?;
    let mut client = Client { side, response: Vec::new() };
    // The server may not listen yet, and a message without a subscriber is lost.
    while !client.try_receive()? {
        client.side.send(&[0])?;
        std::thread::sleep(Duration::from_millis(50));
    }
    while client.try_receive()? {}
    Ok(Box::new(client))
}

impl Echo for Client {
    fn exchange(&mut self, request: &[u8], batch: usize) -> Result<()> {
        for _ in 0..batch {
            self.side.send(request)?;
        }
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
            |client| client.side.send(request).map(|()| true),
            Client::receive,
            Client::try_receive,
        )
    }
}
