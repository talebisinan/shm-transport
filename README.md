# shm-transport

Fast request/response messaging between processes on the same Linux machine, through shared memory. For Rust, and for TypeScript with [Bun](https://bun.com).

Two services on one machine usually talk over HTTP or a socket, and every message passes through the operating system. With shm-transport, both processes read and write the same piece of memory instead. It also works between containers.

| One small request and its response | Median time |
| --- | --- |
| **shm-transport from Rust** | **0.13 µs** |
| Unix socket from Rust | 6.5 µs |
| TCP on localhost from Rust | 13.3 µs |
| **shm-transport from TypeScript**, typed function | **1.25 µs** |
| HTTP with JSON from TypeScript | 31.3 µs |

[Benchmarks](docs/benchmarks.md) has all results, how they were measured, and a comparison with Aeron, iceoryx2 and gRPC.

> **Status:** version 0.1.0. The API can still change, and it isn't on crates.io or npm yet.

## TypeScript

Describe what the server offers, and both sides are typed and checked:

```ts
// contract.ts
export const orders = contract({
  quote: {
    request: t.struct({ sku: t.string, quantity: t.u32 }),
    response: t.struct({ total: t.f64 }),
  },
});

// server.ts
await serve({
  path: "/tmp/orders.sock",
  ...implement(orders, {
    quote: async ({ quantity }) => ({ total: 12.5 * quantity }),
  }),
});

// client.ts
using client = await Client.connect("/tmp/orders.sock");
const { quote } = callerOf(orders, client);
const { total } = await quote({ sku: "A-1", quantity: 3 }); // 37.5
```

[Install it and read the guide for Bun](bindings/bun/README.md)

## Rust

```sh
cargo add shm-transport --git https://github.com/talebisinan/shm-transport
```

```rust
// Server
let server = Server::bind("/tmp/greeter.sock", ServerConfig::default())?;
server.run(|request, response| {
    response.extend_from_slice(b"Hello, ");
    response.extend_from_slice(request);
})?;

// Client
let mut connection = Connection::connect("/tmp/greeter.sock")?;
let mut response = Vec::new();
connection.call(b"Ada", &mut response)?;
```

In Rust, messages are plain bytes. Use any format you like for their content.

[Read the guide for Rust](docs/rust.md)

## Containers

Two containers need one shared volume that holds the socket. They need no extra privileges and no shared network:

```sh
docker volume create sockets
docker run -v sockets:/run/app orders-server   # listens at /run/app/orders.sock
docker run -v sockets:/run/app orders-client
```

## When to use it

| Your situation | Use |
| --- | --- |
| Services on one machine make many small calls to each other | shm-transport |
| The other side is a browser or another machine | HTTP or gRPC. Shared memory can't reach them |
| Calls are rare, or each one spends milliseconds in a database | HTTP or a Unix socket. The transport is a small part of the total |
| CPU cores are scarce | A Unix socket, or set the polling time to 0 |

The speed has a price: after each message, both sides keep checking for the next one for up to 50 µs before they sleep. Under load, that keeps one CPU core busy on each side. [How it works](docs/how-it-works.md) explains this, and what to know about security.

## Requirements

- Linux. It has been tested on x86-64.
- Rust 1.88 or newer. The Bun package needs it too, to build its native library.
- Bun 1.4.5 or newer for the TypeScript package.

## Documentation

- [Guide for Bun](bindings/bun/README.md)
- [Guide for Rust](docs/rust.md)
- [How it works](docs/how-it-works.md)
- [Benchmarks](docs/benchmarks.md)
- [Working on shm-transport](CONTRIBUTING.md)

## License

[MIT](LICENSE)
