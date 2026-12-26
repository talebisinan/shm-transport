# shm-transport for Bun

A TypeScript client and server that exchange messages through shared memory, for processes and containers on the same Linux machine. The transport itself is [written in Rust](../../README.md).

## Install

The package isn't on npm yet, and its native library is built on your machine. You need Bun 1.4.5 or newer and Rust 1.88 or newer.

```sh
git clone https://github.com/talebisinan/shm-transport.git
(cd shm-transport/bindings/bun && bun install && bun run build)
cd my-app
bun add ../shm-transport/bindings/bun
```

## Example with typed functions

A **contract** lists the functions a server offers, with the types of their input and output. The server and the client both import it.

```ts
// contract.ts
import { contract, t } from "shm-transport";

export const orders = contract({
  quote: {
    request: t.struct({ sku: t.string, quantity: t.u32 }),
    response: t.struct({ total: t.f64, currency: t.choice("EUR", "USD") }),
  },
});
```

```ts
// server.ts
import { implement, serve } from "shm-transport";
import { orders } from "./contract.ts";

await serve({
  path: "/tmp/orders.sock",
  ...implement(orders, {
    quote: async ({ sku, quantity }) => ({ total: 12.5 * quantity, currency: "EUR" }),
  }),
});
```

```ts
// client.ts
import { Client, callerOf } from "shm-transport";
import { orders } from "./contract.ts";

using client = await Client.connect("/tmp/orders.sock");
const { quote } = callerOf(orders, client);
const { total } = await quote({ sku: "A-1", quantity: 3 }); // 37.5
```

TypeScript checks both sides, and every value is also checked while the program runs. [`examples/`](examples) has this as files you can run.

### Types

`t` has `bool`, `u8`, `u16`, `u32`, `i32`, `u64` and `i64` (as `bigint`), `f64`, `string`, `bytes`, `nothing`, `nullable`, `array`, `struct`, `choice` (one of several strings) and `union` (one of several kinds of object).

### Errors

Throw a `ProcedureError` in a handler to send its code and message to the caller. For any other error, the caller only learns that something failed. Pass `error` to `implement` to log the details.

### Changing a contract

Each function is identified by its name and types. After you change its types, old clients get an `UNKNOWN_PROCEDURE` error for that function, and all other functions keep working. To change one without downtime, add the new version under a new name first.

### Clients in other languages

Values are encoded with [Borsh](https://borsh.io). A request is the function's `id` as a little-endian `u32`, followed by the value. A response is one byte, 0 for success or 1 for an error, followed by the value, or by a struct of the strings `code` and `message`.

## Example with plain bytes

Without a contract, a message is a `Uint8Array`:

```ts
using server = await serve({ path, handler: async (request) => request });

using client = await Client.connect(path);
const response = await client.call(new TextEncoder().encode("hello"));
```

`ByteWriter` and `ByteReader` help with a format of your own.

## Server options

| Option | Default | Meaning |
| --- | --- | --- |
| `path` | | Where the socket is created. Use `fd` instead for a socket [from another process](#several-processes) |
| `handler` | | Gets a request and returns the response |
| `error` | | Turns an error of the handler into a response. Without it, the error is printed and the client is disconnected |
| `concurrency` | 64 | How many requests of one client are handled at the same time |
| `maxClients` | 256 | How many clients can be connected at once |
| `capacity` | 1 MiB | Buffer size for each direction of each connection. It also limits the size of a message |
| `spinMicroseconds` | 50 | How long to keep checking for messages before sleeping. While it checks, a CPU core is busy. With 0 it never does, and each call takes about as long as over a Unix socket |
| `borrowRequests` | `false` | See [Avoiding copies](#avoiding-copies) |

`Client.connect(path, options)` takes `spinMicroseconds` too, and `connectTimeoutMilliseconds` (5000).

## When the connection is lost

If the other process ends, all open calls fail with a `TransportError` whose `code` is `DISCONNECTED`. The client doesn't reconnect by itself. Check `client.isOpen`, and call `Client.connect` again.

## Several threads

A handler that computes a lot blocks its thread. `serveOnThreads` runs the server on several:

```ts
// main.ts
await using server = await serveOnThreads({
  path: "/run/app/orders.sock",
  threads: 4,
  service: new URL("./orders.ts", import.meta.url),
});
await server.closed; // rejects if a thread fails
```

```ts
// orders.ts, which every thread loads
const createService: ServiceFactory = async () => {
  const database = await connectToDatabase();
  return { handler: (request) => answer(database, request) };
};
export default createService;
```

- Threads share no variables, so each has its own cache or counter.
- A client stays on the thread it was given when it connected.
- If one thread fails, the whole server stops.
- Use fewer threads than CPU cores.

A handler that mostly waits, for a database for example, doesn't need threads. `concurrency` already lets it handle many requests at once.

## Several processes

Unlike threads, processes keep running when another one crashes. One process creates the socket and passes it on:

```ts
// main.ts
const listener = bindListener("/run/app/orders.sock");
Bun.spawn(["bun", "worker.ts"], { stdio: ["inherit", "inherit", "inherit", listener.fd] });

// worker.ts
const server = await serve({ fd: 3, handler });
```

- **Balancing:** a new client goes to the process with the fewest clients, and stays there.
- **Crashes:** clients of a process that dies get `DISCONNECTED` and can connect again at once.
- **Replacing a process:** call `server.stopAccepting()`, wait until `server.clients` is 0, and then stop it. Clients aren't told to leave, so tell them yourself or set a time limit.
- **Stopping:** the path stays in use until every process that has the socket has ended. End the workers together with the main process.

## Avoiding copies

By default, every message is copied into an array of its own, which you can keep. For small messages, creating those arrays and a promise for each takes longer than the transport itself. Three options avoid it:

```ts
// The request is only valid until the handler returns, or until its first `await`.
await serve({ path, borrowRequests: true, handler: (request) => answer(request) });

// The response is only valid inside the callback, whose result `call` resolves to.
const total = await client.call(request, (response) => decode(response).total);

// One promise for many requests. The results are in the order of the requests.
const totals = await client.callMany(requests, (response) => decode(response).total);
```

## Good to know

- Requests are sent once the running code finishes or awaits something, so that several go out together. Code that computes for a long time after `call` delays the request.
- `pinThread(n)` keeps the current thread on one CPU core.
- The native library is loaded through Node-API, the interface that Bun recommends for production.

[Benchmarks](../../docs/benchmarks.md#from-typescript) compare it with HTTP.
