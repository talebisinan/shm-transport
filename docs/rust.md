# Using it from Rust

Add it from GitHub, since it isn't on crates.io yet:

```sh
cargo add shm-transport --git https://github.com/talebisinan/shm-transport
```

[`examples/server.rs`](../examples/server.rs) and [`examples/client.rs`](../examples/client.rs) are a complete server and client. `cargo doc --open` shows the whole API.

## Server

```rust
let server = Server::bind("/run/app/orders.sock", ServerConfig::default())?;
server.run(|request, response| response.extend_from_slice(request))?;
```

The handler gets the bytes of a request and an empty `Vec` for the response. `run` serves all clients on the current thread, so a slow handler holds up every client.

`server.shutdown_handle()` gives a handle that stops the server from another thread.

| `ServerConfig` | Default | Meaning |
| --- | --- | --- |
| `capacity` | 1 MiB | Buffer size for each direction of each connection: a power of two from 4 KiB to 1 GiB. It also limits the size of a message |
| `spin` | 50 µs | How long the server keeps checking for a request before it sleeps |
| `max_clients` | 256 | How many clients can be connected at once |

## Several threads

```rust
server.run_on_threads(4, |thread| {
    let mut count = 0; // each thread has its own
    move |request, response| {
        count += 1;
        response.extend_from_slice(request);
    }
})?;
```

A new client goes to the thread with the fewest clients and stays there. A slow handler only holds up the clients of its own thread. If one thread fails or panics, all of them stop.

One client doesn't get faster with more threads, but it can open several connections.

## Several processes

With several processes on one path, the others keep working when one crashes or is replaced:

1. The parent process calls `Listener::bind` and accepts no clients itself.
2. It passes the socket's file descriptor to the processes it starts.
3. Each of those calls `Listener::inherit` with it, and then `Server::on(listener, config)`.

Clients of a process that ends get `Error::Disconnected` and can connect again at once.

## Client

```rust
let mut connection = Connection::connect("/run/app/orders.sock")?;
let mut response = Vec::new();
connection.call(b"hello", &mut response)?;
```

`connect` waits up to 5 seconds for a server that is there but doesn't accept clients. `connect_timeout` changes that. A connection isn't opened again by itself after an error.

### Many requests at once

Every message has a number, its **tag**, which the response repeats. That way you can send several requests before the first response arrives, and tell the responses apart:

```rust
for tag in 0..32 {
    connection.queue(tag, b"hello")?;
}
for _ in 0..32 {
    let tag = connection.receive(&mut response)?;
}
```

`queue` holds small messages back, up to 4 KiB of them, so that they go out together. `flush`, or waiting for a response, sends them. `send` sends a message immediately.

## Errors

| `Error` | Meaning |
| --- | --- |
| `Disconnected` | The other process closed the connection or died |
| `MessageTooLarge` | The message doesn't fit into the buffer, see `Connection::max_message` |
| `Corrupted` | The other process broke the protocol. The connection can't be used any more |
| `Handshake` | What listens at this path isn't a server of a compatible version |
| `Io` | A system call failed |

## With an event loop of your own

`Server` has its own event loop. To use another one, take new clients from `Listener::deal` and give them to a `Sessions`, which hands out requests and takes the answers in any order without ever waiting. [The Bun package](../bindings/bun/native/src/server.rs) does this.

There is no `async` API for Rust yet.
