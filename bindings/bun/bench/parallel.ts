/**
 * Measures what several threads bring, and answering out of order.
 *
 *   parallel.ts [RUNS]
 *
 * The server is a process of its own, and each client is a thread. Messages have 64 bytes.
 */
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { isMainThread, parentPort, workerData } from "node:worker_threads";
import { Client, serveOnThreads } from "../src/index.ts";

interface Case {
  readonly handler: "echo" | "compute" | "wait";
  readonly threads: number;
  readonly clients: number;
  readonly concurrency?: number;
  /** How many batches each client keeps under way, and how many requests each has. */
  readonly streams: number;
  readonly batch: number;
  /** Clients that sleep leave the processors to the server. */
  readonly spinMicroseconds?: number;
}

const compute = { handler: "compute", streams: 2, batch: 8, spinMicroseconds: 0 } as const;
const echo = { handler: "echo", streams: 8, batch: 32 } as const;
const wait = { handler: "wait", threads: 1, clients: 1, streams: 1, batch: 32 } as const;

const CASES: readonly Case[] = [
  { ...echo, threads: 1, clients: 1 },
  { ...echo, threads: 1, clients: 2 },
  { ...echo, threads: 2, clients: 2 },
  { ...compute, threads: 1, clients: 4 },
  { ...compute, threads: 2, clients: 4 },
  { ...compute, threads: 3, clients: 4 },
  { ...compute, threads: 4, clients: 4 },
  { ...wait, concurrency: 1 },
  { ...wait, concurrency: 64 },
];

const MEASURED_MS = 1000;
const WARM_UP_MS = 300;

interface Job {
  readonly path: string;
  readonly of: Case;
  /** Counts the clients that are ready. */
  readonly ready: Int32Array;
}

interface Result {
  readonly perSecond: number;
  readonly latencies: Float64Array;
}

/** Runs one client until the time is up. */
async function runClient({ path, of, ready }: Job): Promise<Result> {
  const client = await Client.connect(path, { spinMicroseconds: of.spinMicroseconds });
  const requests = new Array<Uint8Array>(of.batch).fill(new Uint8Array(64));
  const read = (response: Uint8Array) => response.length;
  await client.callMany(requests, read);

  // All clients begin together.
  if (Atomics.add(ready, 0, 1) + 1 === of.clients) Atomics.notify(ready, 0);
  else
    for (let n = Atomics.load(ready, 0); n < of.clients; n = Atomics.load(ready, 0))
      Atomics.wait(ready, 0, n);

  const start = performance.now() + WARM_UP_MS;
  const end = start + MEASURED_MS;
  let messages = 0;
  const stream = async () => {
    for (let now = performance.now(); now < end; now = performance.now()) {
      await client.callMany(requests, read);
      if (now >= start) messages += of.batch;
    }
  };
  await Promise.all(Array.from({ length: of.streams }, stream));
  const perSecond = (messages / (performance.now() - start)) * 1000;

  const latencies: number[] = [];
  const over = performance.now() + MEASURED_MS;
  while (performance.now() < over) {
    const sent = Bun.nanoseconds();
    await client.call(requests[0]!, read);
    latencies.push(Bun.nanoseconds() - sent);
  }
  client.close();
  return { perSecond, latencies: Float64Array.from(latencies) };
}

/** Starts a server, and runs all clients of a case. */
async function measure(path: string, of: Case): Promise<Result[]> {
  const server = Bun.spawn([process.execPath, import.meta.path, "serve", path, JSON.stringify(of)], {
    env: { ...process.env, BENCH_HANDLER: of.handler },
    stdout: "pipe",
  });
  try {
    await server.stdout.getReader().read();
    const ready = new Int32Array(new SharedArrayBuffer(4));
    const run = () => {
      const worker = new Worker(import.meta.path, {
        workerData: { path, of, ready } satisfies Job,
      } as WorkerOptions);
      return new Promise<Result>((resolve, reject) => {
        worker.onmessage = ({ data }) => resolve(data);
        worker.onerror = (event) => reject(new Error(event.message));
      });
    };
    return await Promise.all(Array.from({ length: of.clients }, run));
  } finally {
    server.kill();
    await server.exited;
  }
}

function describe(of: Case, results: readonly Result[]): string {
  const latencies = Float64Array.from(results.flatMap((result) => [...result.latencies])).sort();
  const at = (share: number) => (latencies[Math.floor((latencies.length - 1) * share)]! / 1000).toFixed(2);
  const perSecond = results.reduce((sum, result) => sum + result.perSecond, 0);
  const cells = [
    of.threads,
    of.clients,
    of.concurrency ?? "",
    (perSecond / 1000).toFixed(1),
    at(0.5),
    at(0.99),
  ];
  return of.handler.padEnd(8) + cells.map((cell) => `${cell}`.padStart(12)).join("");
}

if (!isMainThread) {
  // The thread that started this one ends the process.
  parentPort!.postMessage(await runClient(workerData as Job));
} else if (process.argv[2] === "serve") {
  const [path, of] = [process.argv[3]!, JSON.parse(process.argv[4]!) as Case];
  const service = new URL("./service.ts", import.meta.url);
  await serveOnThreads({ path, threads: of.threads, concurrency: of.concurrency, service });
  console.log("READY");
} else {
  const folder = mkdtempSync(join(tmpdir(), "shm-parallel-"));
  const titles = ["threads", "clients", "concurrency", "k/s", "p50 us", "p99 us"];
  console.log(" ".repeat(8) + titles.map((title) => title.padStart(12)).join(""));
  for (let run = 0; run < Number(process.argv[2] ?? 1); run++) {
    for (const [i, of] of CASES.entries())
      console.log(describe(of, await measure(join(folder, `${run}-${i}`), of)));
  }
  rmSync(folder, { recursive: true });
  process.exit(0);
}
