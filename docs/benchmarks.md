# Benchmarks

Measured on 26 December 2026 on a desktop PC in normal use: AMD Ryzen 9 7900X3D (12 cores), Linux 7.3, Rust 1.99 and Bun 1.5. Other programs, including a game, used about 3 of its 24 CPU threads.

In every test, one process sends requests and another one answers them. The answer is the request itself, so this measures only the transport. Your own code comes on top.

| Column | Meaning |
| --- | --- |
| Median | Half of the requests got their response within this time, sent one after the other |
| p99 | 99% of the requests got their response within this time |
| Messages/s | Requests answered per second, while the client keeps up to 256 of them (or 128 KiB) open at once |

All values are medians of several runs.

## From Rust

Five runs of [`examples/bench`](../examples/bench/main.rs), with one client.

| Message size | Transport | Median | p99 | Messages/s |
| --- | --- | --- | --- | --- |
| 64 B | TCP on localhost | 13.3 µs | 33.5 µs | 10.9 million |
| | Unix socket | 6.5 µs | 12.1 µs | 15.3 million |
| | shm-transport, without polling | 9.5 µs | 19.5 µs | 16.2 million |
| | **shm-transport** | **0.13 µs** | **0.53 µs** | **26.5 million** |
| 1 KiB | TCP on localhost | 13.3 µs | 26.0 µs | 3.6 million |
| | Unix socket | 6.4 µs | 12.5 µs | 4.0 million |
| | shm-transport, without polling | 9.6 µs | 22.4 µs | 10.4 million |
| | **shm-transport** | **0.28 µs** | **0.57 µs** | **11.3 million** |
| 16 KiB | TCP on localhost | 17.3 µs | 39.5 µs | 0.21 million |
| | Unix socket | 12.1 µs | 26.8 µs | 0.27 million |
| | shm-transport, without polling | 11.0 µs | 23.2 µs | 0.74 million |
| | **shm-transport** | **1.8 µs** | **2.6 µs** | **1.0 million** |

[Polling](how-it-works.md#waiting-for-a-message) makes most of the difference for single requests. Without it, a single small request takes longer than over a Unix socket. You also lose the advantage when more than 50 µs pass between two requests, because both sides then go to sleep.

The TCP and Unix socket programs use ordinary blocking calls. A TCP server that polls would be faster than shown here.

## Compared with other libraries

Five runs of [`comparison`](../comparison/src/main.rs), called from Rust. All of them poll, except gRPC.

| Message size | Library | Median | p99 | Messages/s |
| --- | --- | --- | --- | --- |
| 64 B | shm-transport | 0.14 µs | **0.46 µs** | 26.6 million |
| | Aeron, shared memory | **0.11 µs** | 5.5 µs | **51.8 million** |
| | iceoryx2 | 0.49 µs | 0.78 µs | 3.9 million |
| | gRPC (tonic), one stream | 10.7 µs | 18.7 µs | 5.4 million |
| | gRPC (tonic), separate calls | 19.7 µs | 49.0 µs | 0.20 million |
| 16 KiB | shm-transport | **1.8 µs** | **2.6 µs** | **1.0 million** |
| | Aeron, shared memory | 2.0 µs | 13.2 µs | 0.74 million |
| | iceoryx2 | 2.4 µs | 6.2 µs | 0.76 million |
| | gRPC (tonic), one stream | 20.6 µs | 62.4 µs | 0.09 million |
| | gRPC (tonic), separate calls | 29.5 µs | 77.6 µs | 0.05 million |

- **Aeron carries about twice as many small messages per second.** shm-transport has fewer slow outliers, and is faster with 16 KiB messages.
- **iceoryx2 is used here in a way that doesn't suit it.** It can pass on large messages without copying them, and this test copies them.
- **The others can do more.** Aeron and gRPC also work between machines. Aeron and iceoryx2 can send one message to many receivers.
- We wrote this comparison ourselves. People who know the other libraries well may get better results from them.

## From TypeScript

Six runs of [`bench.ts`](../bindings/bun/bench/bench.ts) with Bun on both sides. "Without copies" uses the options in [Avoiding copies](../bindings/bun/README.md#avoiding-copies).

| Message size | Transport | Median | p99 | Messages/s |
| --- | --- | --- | --- | --- |
| 64 B | HTTP with `fetch` | 29.9 µs | 77.8 µs | |
| | TCP on localhost | 15.3 µs | 32.4 µs | 4.7 million |
| | Unix socket | 10.7 µs | 20.4 µs | 10.0 million |
| | **shm-transport** | **0.70 µs** | **4.4 µs** | **5.6 million** |
| | **shm-transport, without copies** | **0.70 µs** | **4.2 µs** | **14.6 million** |
| 16 KiB | HTTP with `fetch` | 37.8 µs | 191.7 µs | |
| | TCP on localhost | 20.5 µs | 62.4 µs | 0.16 million |
| | Unix socket | 15.0 µs | 59.9 µs | 0.18 million |
| | **shm-transport** | **3.2 µs** | **19.8 µs** | **0.26 million** |
| | **shm-transport, without copies** | **2.5 µs** | **6.2 µs** | **0.73 million** |

The socket programs only count bytes and don't split them into messages, which is why the Unix socket carries so many small ones here. A real protocol on top would slow them down. HTTP has no value for messages per second, because so many `fetch` calls at once gave unreliable results.

### Typed functions

The server reads an order, changes one field and sends it back. This includes turning the values into bytes and back.

| | Median | p99 | Calls/s, 32 at a time |
| --- | --- | --- | --- |
| JSON over HTTP, `fetch` to `Bun.serve` | 31.3 µs | 73.0 µs | 102,000 |
| JSON over shared memory | 1.64 µs | 4.8 µs | 1,078,000 |
| **Typed functions** | **1.25 µs** | **4.7 µs** | **1,303,000** |

Five runs of [`typed.ts`](../bindings/bun/bench/typed.ts). Almost all of the gain comes from leaving out HTTP, and only a little from the binary format.

### Threads

Four clients, and a handler that computes for 20 µs per request:

| Server threads | Requests/s |
| --- | --- |
| 1 | 45,700 |
| 2 | 91,600 |
| 3 | 136,700 |
| 4 | 182,700 |

Three runs of [`parallel.ts`](../bindings/bun/bench/parallel.ts).

[How to run the benchmarks yourself](../CONTRIBUTING.md#benchmarks)
