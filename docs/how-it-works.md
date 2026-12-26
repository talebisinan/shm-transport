# How it works

## Connecting

The server listens on a Unix socket, which is a file. For each client that connects, the server reserves new shared memory and sends its file descriptor over that socket. Both processes then map the same memory.

The memory holds two **ring buffers**, one for requests and one for responses. A ring buffer is a fixed piece of memory that is written from start to end and then from the start again. Each has one writer and one reader, so no locks are needed.

## Sending a message

The sender copies the message into the ring buffer and marks it as complete. The receiver notices the mark and copies the message out. The operating system isn't involved, and that is where the speed comes from: a message over a socket needs system calls on both sides.

The mark is in the first bytes of the message itself, not in a separate counter. A small message then has to move only one cache line (64 bytes) from one CPU core to the other.

## Waiting for a message

A side that waits first keeps checking the memory for up to 50 µs. This is called **polling** or spinning. It reacts very quickly, but keeps a CPU core busy.

If nothing arrives in that time, the side raises a flag in the shared memory and goes to sleep. A sender that sees the flag writes one byte to the Unix socket, which wakes the other side up. That takes about as long as a message over an ordinary socket.

So the full speed needs a steady flow of requests. After a pause of more than 50 µs, the next request is slower. Set the time to 0 to never poll, and to a higher value to bridge longer pauses.

## When a process dies

Linux closes the sockets of a process that ends, however it ends. The other side notices that its socket was closed and reports that the connection is gone.

## Security

- **File permissions decide who can connect.** Any process that can write to the socket's file can send requests, so put it into a folder that only the right users or containers can open.
- **The other process isn't trusted.** Every position and length it writes is checked, and the shared memory can't be resized. A client that breaks the protocol only loses its own connection.
- **There is one known gap.** A hostile process can change a message while it is being copied. Rust doesn't define what such a copy does, so in theory more could go wrong than a garbled message.
- **Messages aren't encrypted.** They never leave the machine.

## The code

| Module | What it does |
| --- | --- |
| [`ring`](../src/ring.rs) | The ring buffer |
| [`wake`](../src/wake.rs) | Decides when the other side has to be woken |
| [`segment`](../src/segment.rs), [`sys`](../src/sys.rs) | Shared memory and the other system calls |
| [`connection`](../src/connection.rs) | One end of a connection |
| [`sessions`](../src/sessions.rs) | All clients of a server |
| [`listener`](../src/listener.rs), [`acceptor`](../src/acceptor.rs) | Accept clients and spread them over threads |
| [`server`](../src/server.rs) | The event loop of each thread |
| [`bindings/bun`](../bindings/bun) | The package for Bun |

The part most likely to hide a bug is going to sleep: a message that arrives at that very moment must not be missed. The tests use [Loom](https://github.com/tokio-rs/loom) to try the possible orders in which two threads can run there, up to a limit. That isn't a proof. Other tests kill processes in the middle of their work and connect clients that send garbage.
