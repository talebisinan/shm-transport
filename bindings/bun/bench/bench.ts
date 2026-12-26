/**
 * Compares this package with Bun's own sockets and HTTP, as an echo between two processes.
 *
 *   bench.ts serve KIND ADDRESS              answers until it is killed
 *   bench.ts measure KIND=ADDRESS...         measures each of these servers in turn
 *   bench.ts                                 starts all the servers itself, and measures them
 *
 * `BENCH_SIZES` lists the messages' sizes, such as `64,1024`. `BENCH_SERVER_CORE` and `BENCH_CLIENT_CORE` keep
 * each side on one processor.
 *
 * An address is a path, or HOST:PORT for `tcp` and `http`. The raw sockets only count bytes, with no framing,
 * which is the least that a protocol on them could cost.
 */
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Socket } from "bun";
import { Client, pinThread, serve } from "../src/index.ts";

const SIZES = (process.env.BENCH_SIZES ?? "64,1024,16384").split(",").map(Number);
const WARM_UP = 5_000;
const ROUND_TRIPS = 30_000;
const BATCH = 32;
/** How many batches are under way at once in a stream, and how many bytes at most. */
const STREAMS = 8;
const LARGEST_STREAM_BYTES = 512 * 1024;
const THROUGHPUT_NS = 1e9;

interface Echo {
  /** Sends a request `batch` times, and waits for all the responses. */
  exchange(request: Uint8Array, batch: number): Promise<void>;
  close(): void;
}

interface Kind {
  serve(address: string): unknown;
  connect(address: string): Promise<Echo>;
}

/** Writes all of the bytes to a socket, however many it takes at a time. */
class Writer {
  #rest: Uint8Array = new Uint8Array(0);

  write(socket: Socket<Writer>, bytes: Uint8Array): void {
    if (this.#rest.length > 0) {
      this.#rest = Buffer.concat([this.#rest, bytes]);
      return;
    }
    const written = Math.max(0, socket.write(bytes));
    if (written < bytes.length) this.#rest = bytes.slice(written);
  }

  drain(socket: Socket<Writer>): void {
    const rest = this.#rest;
    this.#rest = new Uint8Array(0);
    if (rest.length > 0) this.write(socket, rest);
  }
}

const socketKind = (
  locate: (address: string) => { hostname: string; port: number } | { unix: string },
): Kind => ({
  serve: (address) =>
    Bun.listen<Writer>({
      ...(locate(address) as { unix: string }),
      socket: {
        open(socket) {
          socket.data = new Writer();
          socket.setNoDelay(true);
        },
        data: (socket, bytes) => socket.data.write(socket, bytes),
        drain: (socket) => socket.data.drain(socket),
      },
    }),
  async connect(address) {
    const missing: { bytes: number; resolve: () => void }[] = [];
    const socket = await Bun.connect<Writer>({
      ...(locate(address) as { unix: string }),
      data: new Writer(),
      socket: {
        data(_, bytes) {
          for (let left = bytes.length; left > 0; ) {
            const first = missing[0]!;
            const taken = Math.min(left, first.bytes);
            first.bytes -= taken;
            left -= taken;
            if (first.bytes === 0) missing.shift()!.resolve();
          }
        },
        drain: (socket) => socket.data.drain(socket),
      },
    });
    socket.setNoDelay(true);
    return {
      exchange(request, batch) {
        const { promise, resolve } = Promise.withResolvers<void>();
        missing.push({ bytes: request.length * batch, resolve });
        const bytes = batch === 1 ? request : Buffer.concat(new Array<Uint8Array>(batch).fill(request));
        socket.data.write(socket, bytes);
        return promise;
      },
      close: () => socket.end(),
    };
  },
});

const locateTcp = (address: string) => {
  const [hostname, port] = address.split(":") as [string, string];
  return { hostname, port: Number(port) };
};

const sharedKind = (spinMicroseconds: number): Kind => ({
  serve: (path) => serve({ path, spinMicroseconds, handler: (request) => request }),
  async connect(path) {
    const client = await Client.connect(path, { spinMicroseconds });
    return {
      exchange(request, batch) {
        if (batch === 1) return client.call(request) as unknown as Promise<void>;
        const calls = new Array<Promise<Uint8Array>>(batch);
        for (let i = 0; i < batch; i++) calls[i] = client.call(request);
        return Promise.all(calls) as unknown as Promise<void>;
      },
      close: () => client.close(),
    };
  },
});

/** Reuses buffers at both ends, and sends each batch with one call. */
const reusingKind: Kind = {
  serve: (path) => serve({ path, borrowRequests: true, handler: (request) => request }),
  async connect(path) {
    const client = await Client.connect(path);
    const read = (response: Uint8Array) => response.length;
    return {
      exchange(request, batch) {
        if (batch === 1) return client.call(request, read) as unknown as Promise<void>;
        return client.callMany(new Array<Uint8Array>(batch).fill(request), read) as unknown as Promise<void>;
      },
      close: () => client.close(),
    };
  },
};

const KINDS: Record<string, Kind> = {
  http: {
    serve: (address) =>
      Bun.serve({ ...locateTcp(address), fetch: async (request) => new Response(await request.bytes()) }),
    async connect(address) {
      const exchange = async (body: Uint8Array<ArrayBuffer>) => {
        const response = await fetch(`http://${address}/`, { method: "POST", body });
        await response.bytes();
      };
      return {
        async exchange(request, batch) {
          const body = request as Uint8Array<ArrayBuffer>;
          if (batch === 1) await exchange(body);
          else await Promise.all(Array.from({ length: batch }, () => exchange(body)));
        },
        close() {},
      };
    },
  },
  tcp: socketKind(locateTcp),
  unix: socketKind((unix) => ({ unix })),
  "shm-sleep": sharedKind(0),
  shm: sharedKind(50),
  "shm-reuse": reusingKind,
};

function kindOf(name: string): Kind {
  const kind = KINDS[name];
  if (!kind) throw new Error(`unknown kind ${name}, not one of ${Object.keys(KINDS).join(", ")}`);
  return kind;
}

async function connect(name: string, address: string): Promise<Echo> {
  for (let attempt = 0; ; attempt++) {
    try {
      const echo = await kindOf(name).connect(address);
      await echo.exchange(new Uint8Array(1), 1);
      return echo;
    } catch (error) {
      if (attempt === 100) throw error;
      await Bun.sleep(50);
    }
  }
}

async function measure(name: string, address: string): Promise<void> {
  const echo = await connect(name, address);
  for (const size of SIZES) {
    const request = new Uint8Array(size).fill(7);
    for (let i = 0; i < WARM_UP; i++) await echo.exchange(request, 1);

    const times = new Float64Array(ROUND_TRIPS);
    for (let i = 0; i < ROUND_TRIPS; i++) {
      const start = Bun.nanoseconds();
      await echo.exchange(request, 1);
      times[i] = Bun.nanoseconds() - start;
    }
    times.sort();
    const at = (share: number) => (times[Math.floor((ROUND_TRIPS - 1) * share)]! / 1000).toFixed(2);

    const streams = Math.max(1, Math.min(STREAMS, Math.floor(LARGEST_STREAM_BYTES / size / BATCH)));
    const [burst, stream] = [await measureRate(echo, request, 1), await measureRate(echo, request, streams)];
    printRow([name, `${size}`, at(0.5), at(0.9), at(0.99), at(0.999), burst, stream]);
  }
  echo.close();
}

/** Thousands of messages per second, with some number of batches under way at a time. */
async function measureRate(echo: Echo, request: Uint8Array, streams: number): Promise<string> {
  const start = Bun.nanoseconds();
  let messages = 0;
  const run = async () => {
    while (Bun.nanoseconds() - start < THROUGHPUT_NS) {
      await echo.exchange(request, BATCH);
      messages += BATCH;
    }
  };
  await Promise.all(Array.from({ length: streams }, run));
  return ((messages / (Bun.nanoseconds() - start)) * 1e6).toFixed(0);
}

/** Keeps this thread on the processor that a variable names, if it is set. */
function pin(variable: string): void {
  const processor = process.env[variable];
  if (processor) pinThread(Number(processor));
}

function printRow([name, ...cells]: string[]): void {
  console.log(name!.padEnd(10) + cells.map((cell) => cell.padStart(11)).join(""));
}

const printHeader = () =>
  printRow(["", "bytes", "p50 us", "p90 us", "p99 us", "p99.9 us", "burst k/s", "stream k/s"]);

const [command, ...rest] = process.argv.slice(2);
if (command === "serve") {
  const [name, address] = rest as [string, string];
  pin("BENCH_SERVER_CORE");
  await kindOf(name).serve(address);
} else if (command === "measure") {
  printHeader();
  pin("BENCH_CLIENT_CORE");
  for (const server of rest) {
    const [name, address] = server.split("=") as [string, string];
    await measure(name, address);
  }
  process.exit(0);
} else {
  const folder = mkdtempSync(join(tmpdir(), "shm-bench-"));
  printHeader();
  for (const [i, name] of Object.keys(KINDS).entries()) {
    const address = name === "tcp" || name === "http" ? `127.0.0.1:${7420 + i}` : join(folder, name);
    // One server at a time, so that a polling one takes no processor from the others.
    const server = Bun.spawn([process.execPath, import.meta.path, "serve", name, address], {
      stdout: "inherit",
    });
    try {
      await measure(name, address);
    } finally {
      server.kill();
    }
  }
  rmSync(folder, { recursive: true });
  process.exit(0);
}
