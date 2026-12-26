/**
 * Compares typed procedures with JSON, for an order that a server reads and sends back.
 *
 *   typed.ts [RUNS]
 *
 * The server is a process of its own. HTTP goes over the loopback interface.
 */
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Client, callerOf, contract, type Infer, implement, serve, t } from "../src/index.ts";

const order = t.struct({
  id: t.u32,
  sku: t.string,
  quantity: t.u32,
  price: t.f64,
  status: t.choice("new", "paid"),
  note: t.nullable(t.string),
  tags: t.array(t.string),
});
type Order = Infer<typeof order>;

const SAMPLE: Order = {
  id: 123456,
  sku: "SKU-000123",
  quantity: 3,
  price: 12.95,
  status: "paid",
  note: null,
  tags: ["red", "large"],
};

const orders = contract({ update: { request: order, response: order } });
const update = (order: Order): Order => ({ ...order, quantity: order.quantity + 1 });

const encoder = new TextEncoder();
const decoder = new TextDecoder();
const toJson = (order: Order) => encoder.encode(JSON.stringify(order));
const fromJson = (bytes: Uint8Array) => JSON.parse(decoder.decode(bytes)) as Order;

const HTTP_PORT = 7440;

interface Kind {
  serve(path: string): unknown;
  connect(path: string): Promise<(order: Order) => Promise<Order>>;
}

const KINDS: Record<string, Kind> = {
  "json, http": {
    serve: () =>
      Bun.serve({
        hostname: "127.0.0.1",
        port: HTTP_PORT,
        fetch: async (request) => Response.json(update((await request.json()) as Order)),
      }),
    connect: async () => async (order) => {
      const response = await fetch(`http://127.0.0.1:${HTTP_PORT}/`, {
        method: "POST",
        body: JSON.stringify(order),
      });
      return (await response.json()) as Order;
    },
  },
  "json, shm": {
    serve: (path) =>
      serve({ path, borrowRequests: true, handler: (request) => toJson(update(fromJson(request))) }),
    async connect(path) {
      const client = await Client.connect(path);
      return (order) => client.call(toJson(order), fromJson);
    },
  },
  "typed, shm": {
    serve: (path) => serve({ path, ...implement(orders, { update }) }),
    connect: async (path) => callerOf(orders, await Client.connect(path)).update,
  },
};

const WARM_UP = 20_000;
const ROUND_TRIPS = 30_000;
const BATCH = 32;
const THROUGHPUT_NS = 1e9;

async function connect(kind: Kind, path: string) {
  for (let attempt = 0; ; attempt++) {
    try {
      const call = await kind.connect(path);
      await call(SAMPLE);
      return call;
    } catch (error) {
      if (attempt === 100) throw error;
      await Bun.sleep(20);
    }
  }
}

async function measure(name: string, path: string): Promise<void> {
  const call = await connect(KINDS[name]!, path);
  for (let i = 0; i < WARM_UP; i++) await call(SAMPLE);
  const times = new Float64Array(ROUND_TRIPS);
  for (let i = 0; i < ROUND_TRIPS; i++) {
    const start = Bun.nanoseconds();
    await call(SAMPLE);
    times[i] = Bun.nanoseconds() - start;
  }
  times.sort();
  const at = (share: number) => (times[Math.floor((ROUND_TRIPS - 1) * share)]! / 1000).toFixed(2);
  const start = Bun.nanoseconds();
  let calls = 0;
  for (; Bun.nanoseconds() - start < THROUGHPUT_NS; calls += BATCH) {
    await Promise.all(Array.from({ length: BATCH }, () => call(SAMPLE)));
  }
  const rate = ((calls / (Bun.nanoseconds() - start)) * 1e6).toFixed(0);
  console.log(name.padEnd(12) + [at(0.5), at(0.99), rate].map((cell) => cell.padStart(10)).join(""));
}

if (process.argv[2] === "serve") {
  await KINDS[process.argv[3]!]!.serve(process.argv[4]!);
} else {
  const folder = mkdtempSync(join(tmpdir(), "shm-typed-"));
  console.log(" ".repeat(12) + ["p50 us", "p99 us", "calls k/s"].map((title) => title.padStart(10)).join(""));
  for (let run = 0; run < Number(process.argv[2] ?? 1); run++) {
    for (const [i, name] of Object.keys(KINDS).entries()) {
      const path = join(folder, `${run}-${i}`);
      const server = Bun.spawn([process.execPath, import.meta.path, "serve", name, path], {
        stdout: "inherit",
      });
      await measure(name, path);
      server.kill();
      await server.exited;
    }
  }
  rmSync(folder, { recursive: true });
  process.exit(0);
}
