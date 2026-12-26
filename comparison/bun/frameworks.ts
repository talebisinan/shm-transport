/**
 * Compares typed procedures with web frameworks on Bun. The server checks an order, changes a field and sends
 * it back. Each server is a process of its own.
 *
 *   frameworks.ts [RUNS]
 *
 * A round trip is between two Bun programs, over loopback for HTTP. The most that a framework can serve is
 * measured with `wrk`, if that is installed, since `fetch` takes longer than the server does.
 */
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Elysia, t as elysiaType } from "elysia";
import { Hono } from "hono";
import { Client, callerOf, contract, type Infer, implement, serve, t } from "../../bindings/bun/src/index.ts";

const order = t.struct({ id: t.u32, sku: t.string, quantity: t.u32, price: t.f64, tags: t.array(t.string) });
type Order = Infer<typeof order>;

const SAMPLE: Order = { id: 123456, sku: "SKU-000123", quantity: 3, price: 12.95, tags: ["red", "large"] };
const update = (order: Order): Order => ({ ...order, quantity: order.quantity + 1 });
const orders = contract({ update: { request: order, response: order } });

const PORT = 7450;
const HOST = "127.0.0.1";
const ROUTE = "/orders";
const URL = `http://${HOST}:${PORT}${ROUTE}`;

interface Framework {
  serve(path: string): unknown;
  connect(path: string): Promise<(order: Order) => Promise<Order>>;
  readonly isHttp: boolean;
}

const overHttp = (serve: () => unknown): Framework => ({
  serve,
  connect: async () => async (order) => {
    const headers = { "content-type": "application/json" };
    const response = await fetch(URL, { method: "POST", headers, body: JSON.stringify(order) });
    if (!response.ok) throw new Error(`status ${response.status}`);
    return (await response.json()) as Order;
  },
  isHttp: true,
});

const FRAMEWORKS: Record<string, Framework> = {
  elysia: overHttp(() => {
    // Its `Integer` also takes text, and halves how many requests it serves.
    const body = elysiaType.Object({
      id: elysiaType.Number(),
      sku: elysiaType.String(),
      quantity: elysiaType.Number(),
      price: elysiaType.Number(),
      tags: elysiaType.Array(elysiaType.String()),
    });
    new Elysia().post(ROUTE, ({ body }) => update(body), { body }).listen({ port: PORT, hostname: HOST });
  }),
  /** It checks nothing, since Hono leaves that to other libraries. */
  hono: overHttp(() => {
    const app = new Hono().post(ROUTE, async (context) =>
      context.json(update(await context.req.json<Order>())),
    );
    Bun.serve({ port: PORT, hostname: HOST, fetch: app.fetch });
  }),
  typed: {
    serve: (path) => serve({ path, ...implement(orders, { update }) }),
    connect: async (path) => callerOf(orders, await Client.connect(path)).update,
    isHttp: false,
  },
};

const WARM_UP = 20_000;
const ROUND_TRIPS = 30_000;
const BATCH = 32;
const THROUGHPUT_NS = 1e9;

async function connect(framework: Framework, path: string) {
  for (let attempt = 0; ; attempt++) {
    try {
      const call = await framework.connect(path);
      const { quantity } = await call(SAMPLE);
      if (quantity !== SAMPLE.quantity + 1) throw new Error("a wrong answer");
      return call;
    } catch (error) {
      if (attempt === 100) throw error;
      await Bun.sleep(20);
    }
  }
}

/** Thousands of requests per second that the server on `URL` answers over 64 connections. */
async function measureWithWrk(script: string): Promise<string> {
  if (!Bun.which("wrk")) return "";
  const output = await Bun.$`wrk --threads 2 --connections 64 --duration 3s --script ${script} ${URL}`.text();
  if (output.includes("Non-2xx")) throw new Error(output);
  return (Number(/Requests\/sec:\s+([\d.]+)/.exec(output)![1]) / 1000).toFixed(0);
}

async function measure(name: string, path: string, script: string): Promise<void> {
  const framework = FRAMEWORKS[name]!;
  const call = await connect(framework, path);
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
  const most = framework.isHttp ? await measureWithWrk(script) : "";
  console.log(name.padEnd(8) + [at(0.5), at(0.99), rate, most].map((cell) => cell.padStart(11)).join(""));
}

if (process.argv[2] === "serve") {
  await FRAMEWORKS[process.argv[3]!]!.serve(process.argv[4]!);
} else {
  const folder = mkdtempSync(join(tmpdir(), "comparison-"));
  const script = join(folder, "post.lua");
  await Bun.write(
    script,
    `wrk.method = "POST"\nwrk.headers["content-type"] = "application/json"\nwrk.body = '${JSON.stringify(SAMPLE)}'\n`,
  );
  console.log(
    " ".repeat(8) + ["p50 us", "p99 us", "calls k/s", "wrk k/s"].map((title) => title.padStart(11)).join(""),
  );
  for (let run = 0; run < Number(process.argv[2] ?? 1); run++) {
    for (const name of Object.keys(FRAMEWORKS)) {
      const path = join(folder, `${name}-${run}`);
      const server = Bun.spawn([process.execPath, import.meta.path, "serve", name, path], {
        stdout: "inherit",
      });
      await measure(name, path, script);
      server.kill();
      await server.exited;
    }
  }
  rmSync(folder, { recursive: true });
  process.exit(0);
}
