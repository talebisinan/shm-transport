//! Greets whoever asks. Start it with `cargo run --example server`, and then the `client` example.

use shm_transport::{Server, ServerConfig};

fn main() -> shm_transport::Result<()> {
    let server = Server::bind("/tmp/greeter.sock", ServerConfig::default())?;
    println!("Listening at /tmp/greeter.sock");
    server.run(|request, response| {
        response.extend_from_slice(b"Hello, ");
        response.extend_from_slice(request);
    })
}
