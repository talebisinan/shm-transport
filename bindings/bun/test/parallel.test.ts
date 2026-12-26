import { afterEach, expect, test } from "bun:test";
import { existsSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Client, type ParallelServer, serveOnThreads } from "../src/index.ts";

const SERVICE = new URL("./service.ts", import.meta.url);
const NOTHING = new Uint8Array(0);

let count = 0;
const open: AsyncDisposable[] = [];

afterEach(async () => {
  for (const each of open.splice(0).reverse()) await each[Symbol.asyncDispose]();
});

const newPath = () => join(tmpdir(), `shm-parallel-${process.pid}-${count++}.sock`);

async function start(threads: number): Promise<{ path: string; server: ParallelServer }> {
  const path = newPath();
  const server = await serveOnThreads({ path, threads, service: SERVICE });
  open.push({ [Symbol.asyncDispose]: () => server.stop().catch(() => {}) });
  return { path, server };
}

async function connect(path: string): Promise<Client> {
  const client = await Client.connect(path);
  open.push({ [Symbol.asyncDispose]: async () => client.close() });
  return client;
}

const threadOf = async (client: Client) => (await client.call(NOTHING))[0]!;

const say = (client: Client, text: string) => client.call(new TextEncoder().encode(text));

test("clients are dealt out evenly, and each thread has its own state", async () => {
  const { path, server } = await start(3);
  const clients = await Promise.all(Array.from({ length: 6 }, () => connect(path)));
  const threads = await Promise.all(clients.map(threadOf));
  expect(threads.toSorted()).toEqual([0, 0, 1, 1, 2, 2]);
  // Every thread has had two requests so far, and counts its own.
  const seconds = await Promise.all(clients.map((client) => client.call(NOTHING)));
  expect(seconds.map(([, requests]) => requests).toSorted()).toEqual([3, 3, 3, 4, 4, 4]);

  await server.stop();
  await server.closed;
  expect(existsSync(path)).toBe(false);
  await expect(clients[0]!.call(NOTHING)).rejects.toMatchObject({ code: "DISCONNECTED" });
});

test("a blocked thread holds up only its own clients", async () => {
  const { path } = await start(2);
  const [blocked, free] = [await connect(path), await connect(path)];
  expect(await threadOf(blocked)).not.toBe(await threadOf(free));
  let isBlocked = true;
  const call = say(blocked, "block").then(() => {
    isBlocked = false;
  });
  for (let i = 0; i < 100; i++) await threadOf(free);
  expect(isBlocked).toBe(true);
  await call;
});

for (const [command, reason] of [
  ["throw", "uncaught"],
  ["exit", "ended by itself"],
] as const) {
  test(`a thread that fails by "${command}" stops the whole server`, async () => {
    const { path, server } = await start(2);
    const clients = [await connect(path), await connect(path)];
    await Promise.all(clients.map(threadOf));
    const failure = server.closed.catch((error: Error) => error.message);
    const [call] = await Promise.allSettled([say(clients[0]!, command)]);
    expect(call).toMatchObject({ status: "rejected", reason: { code: "DISCONNECTED" } });
    expect(await failure).toContain(reason);
    await expect(clients[1]!.call(NOTHING)).rejects.toMatchObject({ code: "DISCONNECTED" });
    expect(existsSync(path)).toBe(false);
  });
}

test("a service that can't be made is reported, and frees the path", async () => {
  const path = newPath();
  process.env.FAILING_THREAD = "1";
  try {
    await expect(serveOnThreads({ path, threads: 3, service: SERVICE })).rejects.toThrow("no service");
  } finally {
    delete process.env.FAILING_THREAD;
  }
  const missing = new URL("./missing.ts", import.meta.url);
  await expect(serveOnThreads({ path, threads: 2, service: missing })).rejects.toThrow("missing");
  expect(existsSync(path)).toBe(false);
  await expect(serveOnThreads({ path, threads: 0, service: SERVICE })).rejects.toThrow(RangeError);
});
