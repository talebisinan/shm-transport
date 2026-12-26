//! Aeron's C client and driver over its IPC channel. Both sides poll, and the driver runs on a thread of the
//! server's process. It isn't involved in passing messages.

use crate::harness::{Echo, Result, stream};
use rusteron_client::{
    Aeron, AeronContext, AeronExclusivePublication, AeronFragmentHandlerCallback, AeronHeader, AeronImage,
    AeronImageFragmentAssembler, AeronSubscription, Handlers, cformat,
};
use rusteron_media_driver::{AeronDriver, AeronDriverContext, AeronThreadingMode};
use std::ffi::CStr;
use std::thread;
use std::time::Duration;

const CHANNEL: &CStr = c"aeron:ipc";
const REQUESTS: i32 = 1001;
const RESPONSES: i32 = 1002;
const TIMEOUT: Duration = Duration::from_secs(5);
const FRAGMENTS_PER_POLL: usize = 64;

struct Side {
    outgoing: AeronExclusivePublication,
    incoming: AeronSubscription,
    // It only has to stay open.
    _client: Aeron,
}

impl Side {
    fn open(folder: &str, sends: i32, receives: i32) -> Result<Self> {
        let context = AeronContext::new()?;
        context.set_dir(&cformat!("{folder}"))?;
        let client = Aeron::new(&context)?;
        client.start()?;
        let subscription = client
            .async_add_subscription(CHANNEL, receives, Handlers::NONE, Handlers::NONE)?
            .poll_blocking(TIMEOUT)?;
        let outgoing = client.async_add_exclusive_publication(CHANNEL, sends)?.poll_blocking(TIMEOUT)?;
        Ok(Side { outgoing, incoming: subscription, _client: client })
    }
}

/// Waits for the other side to connect.
fn image_of(subscription: &AeronSubscription) -> AeronImage {
    loop {
        if let Some(image) = subscription.image_at_index(0)
            && !image.is_closed()
        {
            return image;
        }
        thread::sleep(Duration::from_millis(1));
    }
}

/// Sends a message, and polls until there is room.
fn send(outgoing: &AeronExclusivePublication, message: &[u8]) {
    while let Err(error) = outgoing.offer(message) {
        assert!(error.is_retryable(), "{error}");
        std::hint::spin_loop();
    }
}

struct Answer(AeronExclusivePublication);

impl AeronFragmentHandlerCallback for Answer {
    fn handle_aeron_fragment_handler(&mut self, request: &[u8], _: &AeronHeader) {
        send(&self.0, request);
    }
}

fn run_driver(folder: &str) -> Result<()> {
    let context = AeronDriverContext::new()?;
    context.set_dir(&cformat!("{folder}"))?;
    context.set_dir_delete_on_start(true)?;
    context.set_threading_mode(AeronThreadingMode::Shared)?;
    // The most it allows, so that it doesn't cut large messages into pieces.
    context.set_ipc_mtu_length(65504)?;
    let driver = AeronDriver::new(&context)?;
    driver.start(true)?;
    loop {
        let work = driver.main_do_work()?;
        driver.main_idle_strategy(work);
    }
}

pub fn serve(folder: &str) -> Result<()> {
    let driver_folder = folder.to_owned();
    thread::spawn(move || run_driver(&driver_folder).unwrap());
    thread::sleep(Duration::from_millis(500));
    let side = Side::open(folder, RESPONSES, REQUESTS)?;
    let mut assembler = AeronImageFragmentAssembler::new(Answer(side.outgoing))?;
    loop {
        let image = image_of(&side.incoming);
        // The benchmark connects again for each size of message.
        loop {
            if assembler.poll(&image, FRAGMENTS_PER_POLL)? == 0 {
                if image.is_closed() {
                    break;
                }
                std::hint::spin_loop();
            }
        }
    }
}

/// Takes responses, which come several at a time.
#[derive(Default)]
struct Inbox {
    response: Vec<u8>,
    /// How many have arrived that the benchmark hasn't counted yet.
    arrived: usize,
}

impl AeronFragmentHandlerCallback for Inbox {
    fn handle_aeron_fragment_handler(&mut self, response: &[u8], _: &AeronHeader) {
        self.response.clear();
        self.response.extend_from_slice(response);
        self.arrived += 1;
    }
}

struct Client {
    side: Side,
    responses: AeronImage,
    assembler: AeronImageFragmentAssembler<Inbox>,
}

impl Client {
    fn try_receive(&mut self) -> Result<bool> {
        if self.assembler.handler().arrived == 0 {
            self.assembler.poll(&self.responses, FRAGMENTS_PER_POLL)?;
        }
        let inbox = self.assembler.handler_mut();
        let has_arrived = inbox.arrived > 0;
        inbox.arrived -= usize::from(has_arrived);
        Ok(has_arrived)
    }

    fn receive(&mut self) -> Result<()> {
        while !self.try_receive()? {
            std::hint::spin_loop();
        }
        Ok(())
    }
}

pub fn connect(folder: &str) -> Result<Box<dyn Echo>> {
    let side = Side::open(folder, REQUESTS, RESPONSES)?;
    let responses = image_of(&side.incoming);
    Ok(Box::new(Client { side, responses, assembler: AeronImageFragmentAssembler::new(Inbox::default())? }))
}

impl Echo for Client {
    fn exchange(&mut self, request: &[u8], batch: usize) -> Result<()> {
        for _ in 0..batch {
            send(&self.side.outgoing, request);
        }
        for _ in 0..batch {
            self.receive()?;
        }
        Ok(())
    }

    fn stream(&mut self, request: &[u8], window: usize, time: Duration) -> Result<usize> {
        stream(
            self,
            window,
            time,
            |client| {
                send(&client.side.outgoing, request);
                Ok(true)
            },
            Client::receive,
            Client::try_receive,
        )
    }
}
