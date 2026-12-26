//! gRPC with tonic over a Unix socket: a call for each message, or all of them in one two-way stream.

use crate::harness::{self, Echo, Result};
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use hyper_util::rt::TokioIo;
use proto::Payload;
use proto::echo_client::EchoClient;
use proto::echo_server::{self, EchoServer};
use std::time::{Duration, Instant};
use tokio::net::{UnixListener, UnixStream};
use tokio::runtime::{Builder, Runtime};
use tokio::sync::mpsc::{Sender, channel};
use tokio_stream::wrappers::{ReceiverStream, UnixListenerStream};
use tonic::transport::{Channel, Endpoint, Server, Uri};
use tonic::{Request, Response, Status, Streaming};

mod proto {
    tonic::include_proto!("echo");
}

struct Service;

#[tonic::async_trait]
impl echo_server::Echo for Service {
    async fn call(&self, request: Request<Payload>) -> std::result::Result<Response<Payload>, Status> {
        Ok(Response::new(request.into_inner()))
    }

    type StreamStream = Streaming<Payload>;

    async fn stream(
        &self,
        request: Request<Streaming<Payload>>,
    ) -> std::result::Result<Response<Self::StreamStream>, Status> {
        Ok(Response::new(request.into_inner()))
    }
}

/// One thread on each side did better than several, since there is one client.
fn runtime() -> Result<Runtime> {
    Ok(Builder::new_current_thread().enable_all().build()?)
}

pub fn serve(path: &str) -> Result<()> {
    runtime()?.block_on(async {
        let listener = UnixListenerStream::new(UnixListener::bind(path)?);
        Server::builder().add_service(EchoServer::new(Service)).serve_with_incoming(listener).await?;
        Ok(())
    })
}

async fn open(path: &str) -> Result<EchoClient<Channel>> {
    let path = path.to_owned();
    let connector = tower::service_fn(move |_: Uri| {
        let path = path.clone();
        async move { UnixStream::connect(path).await.map(TokioIo::new) }
    });
    // The address isn't used, but there has to be one.
    Ok(EchoClient::new(Endpoint::from_static("http://localhost").connect_with_connector(connector).await?))
}

fn payload(request: &[u8]) -> Payload {
    Payload { data: request.to_vec().into() }
}

struct Calls {
    runtime: Runtime,
    client: EchoClient<Channel>,
}

pub fn connect(path: &str) -> Result<Box<dyn Echo>> {
    let runtime = runtime()?;
    let client = runtime.block_on(open(path))?;
    Ok(Box::new(Calls { runtime, client }))
}

impl Echo for Calls {
    fn exchange(&mut self, request: &[u8], batch: usize) -> Result<()> {
        let calls: FuturesUnordered<_> = (0..batch)
            .map(|_| {
                let mut client = self.client.clone();
                async move { client.call(payload(request)).await }
            })
            .collect();
        self.runtime.block_on(calls.for_each(|response| {
            assert_eq!(response.unwrap().get_ref().data.len(), request.len());
            std::future::ready(())
        }));
        Ok(())
    }

    fn stream(&mut self, request: &[u8], window: usize, time: Duration) -> Result<usize> {
        let end = Instant::now() + time;
        let lanes: FuturesUnordered<_> = (0..window)
            .map(|_| {
                let mut client = self.client.clone();
                async move {
                    let mut received = 0;
                    while Instant::now() < end {
                        client.call(payload(request)).await.unwrap();
                        received += 1;
                    }
                    received
                }
            })
            .collect();
        Ok(self.runtime.block_on(lanes.fold(0, |sum, received| std::future::ready(sum + received))))
    }
}

struct TwoWay {
    runtime: Runtime,
    outgoing: Sender<Payload>,
    incoming: Streaming<Payload>,
}

pub fn connect_two_way(path: &str) -> Result<Box<dyn Echo>> {
    let runtime = runtime()?;
    let (outgoing, requests) = channel(1024);
    let incoming = runtime.block_on(async {
        harness::Result::Ok(open(path).await?.stream(ReceiverStream::new(requests)).await?)
    })?;
    Ok(Box::new(TwoWay { runtime, outgoing, incoming: incoming.into_inner() }))
}

impl Echo for TwoWay {
    fn exchange(&mut self, request: &[u8], batch: usize) -> Result<()> {
        self.runtime.block_on(async {
            for _ in 0..batch {
                self.outgoing.send(payload(request)).await?;
            }
            for _ in 0..batch {
                self.incoming.message().await?.ok_or("the server ended the stream")?;
            }
            Ok(())
        })
    }

    fn stream(&mut self, request: &[u8], window: usize, time: Duration) -> Result<usize> {
        self.runtime.block_on(async {
            let (end, mut received) = (Instant::now() + time, 0);
            for _ in 0..window {
                self.outgoing.send(payload(request)).await?;
            }
            // Each response makes room for a request, until the time is up.
            let mut under_way = window;
            while under_way > 0 {
                self.incoming.message().await?.ok_or("the server ended the stream")?;
                received += 1;
                if Instant::now() < end {
                    self.outgoing.send(payload(request)).await?;
                } else {
                    under_way -= 1;
                }
            }
            Ok(received)
        })
    }
}
