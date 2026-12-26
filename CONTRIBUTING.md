# Working on shm-transport

You need Linux, Rust 1.88 or newer, and Bun 1.4.5 or newer for the Bun package.

```sh
cargo test                       # includes killed processes and clients that send garbage
cargo clippy --all-targets
cargo fmt --all
RUSTFLAGS="--cfg loom" cargo test --release --test loom   # tries the orders in which two threads can run
cargo +nightly miri test --lib                            # looks for undefined behaviour in the ring buffer
```

The Bun package:

```sh
cd bindings/bun
bun install
bun run build    # builds the native library
bun test
bun run check    # types
```

## Benchmarks

```sh
cargo run --release --example bench    # against TCP and Unix sockets
containers/bench.sh                    # the same between two Docker containers
(cd comparison && cargo run --release) # against other libraries. Needs CMake 3.30, Clang and libbsd
(cd bindings/bun && bun run bench)     # from TypeScript, also against HTTP
(cd bindings/bun && bun bench/typed.ts 5)
(cd bindings/bun && bun bench/parallel.ts 3)
(cd comparison/bun && bun install && bun frameworks.ts 3)
```

The comments at the top of each file list its options. Put new results in [docs/benchmarks.md](docs/benchmarks.md), with the machine and the date.
