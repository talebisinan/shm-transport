import { afterEach, expect, test } from "bun:test";
import { existsSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { type BoundListener, bindListener, Client, serve } from "../src/index.ts";

const WORKER = join(import.meta.dir, "worker.ts");
const NOTHING = new Uint8Array(0);

let count = 0;
const open: Disposable[] = [];

afterEach(() => {
  for (const each of open.splice(0).reverse()) each[Symbol.dispose]();
});

function bind(): { path: string; listener: BoundListener } {
  const path = join(tmpdir(), `shm-processes-${process.pid}-${count++}.sock`);
  const listener = bindListener(path);
  open.push(listener);
  return { path, listener };
}

/** Another process that serves the listener's socket. */
class ServingProcess {
  readonly #process: Bun.Subprocess;
  #heard!: PromiseWithResolvers<string>;

  private constructor(listener: BoundListener) {
    this.#listen();
    this.#process = Bun.spawn(["bun", WORKER], {
      stdio: ["ignore", "inherit", "inherit", listener.fd],
      ipc: (message) => this.#heard.resolve(message),
    });
    open.push({ [Symbol.dispose]: () => this.#process.kill("SIGKILL") });
  }

  static async start(listener: BoundListener): Promise<ServingProcess> {
    const started = new ServingProcess(listener);
    expect(await started.#heard.promise).toBe("ready");
    return started;
  }

  get pid(): number {
    return this.#process.pid;
  }

  get exited(): Promise<number> {
    return this.#process.exited;
  }

  async kill(): Promise<void> {
    this.#process.kill("SIGKILL");
    await this.exited;
  }

  async drain(): Promise<void> {
    this.#listen();
    this.#process.send("drain");
    expect(await this.#heard.promise).toBe("draining");
  }

  #listen(): void {
    this.#heard = Promise.withResolvers();
  }
}

async function connect(path: string, connectTimeoutMilliseconds?: number): Promise<Client> {
  const client = await Client.connect(path, { connectTimeoutMilliseconds });
  open.push(client);
  return client;
}

const connectMany = (path: string, count: number) =>
  Promise.all(Array.from({ length: count }, () => connect(path)));

/** Connects until each process has a client. On a busy machine, one may be slow to take its first. */
async function connectToEach(path: string, workers: ServingProcess[]): Promise<[Client[], number[]]> {
  const [clients, pids]: [Client[], number[]] = [[], []];
  while (!workers.every(({ pid }) => pids.includes(pid))) {
    expect(clients.length).toBeLessThan(200);
    const more = await connectMany(path, 12);
    clients.push(...more);
    pids.push(...(await Promise.all(more.map(pidOf))));
  }
  return [clients, pids];
}

const pidOf = async (client: Client) => Number(new TextDecoder().decode(await client.call(NOTHING)));

test("processes share the clients, and one that is killed is replaced", async () => {
  const { path, listener } = bind();
  const workers = await Promise.all([1, 2, 3].map(() => ServingProcess.start(listener)));
  const [clients, pids] = await connectToEach(path, workers);

  const killed = workers[1]!;
  const lost = clients.filter((_, index) => pids[index] === killed.pid);
  const calls = lost.map((client) => client.call(new Uint8Array(1000)));
  const failures = Promise.allSettled(calls);
  await killed.kill();
  for (const failure of await failures) {
    expect(failure).toMatchObject({ status: "rejected", reason: { code: "DISCONNECTED" } });
  }
  expect(clients.map((client) => client.isOpen)).toEqual(pids.map((pid) => pid !== killed.pid));

  // New clients go to the ones that are left, and then to the new one too.
  const others = await Promise.all((await connectMany(path, 6)).map(pidOf));
  expect(others).not.toContain(killed.pid);
  const replacement = await ServingProcess.start(listener);
  await connectToEach(path, [replacement]);
});

test("clients wait while every process is gone", async () => {
  const { path, listener } = bind();
  const first = await ServingProcess.start(listener);
  await pidOf(await connect(path));
  await first.kill();

  await expect(connect(path, 50)).rejects.toMatchObject({ code: "CONNECT_FAILED" });
  let ticks = 0;
  const timer = setInterval(() => ticks++, 1);
  const waiting = connect(path);
  const second = await ServingProcess.start(listener);
  expect(await pidOf(await waiting)).toBe(second.pid);
  clearInterval(timer);
  // Waiting didn't block this thread.
  expect(ticks).toBeGreaterThan(5);
});

test("a process that drains keeps its clients until they leave", async () => {
  const { path, listener } = bind();
  const old = await ServingProcess.start(listener);
  const client = await connect(path);
  const slow = client.call(new Uint8Array(100));
  const next = await ServingProcess.start(listener);
  await old.drain();

  const others = await Promise.all((await connectMany(path, 8)).map(pidOf));
  expect(new Set(others)).toEqual(new Set([next.pid]));
  await slow;
  expect(await pidOf(client)).toBe(old.pid);
  client.close();
  expect(await old.exited).toBe(0);
  expect(await pidOf(await connect(path))).toBe(next.pid);
});

test("only the listener removes the path", async () => {
  const { path, listener } = bind();
  expect(() => bindListener(path)).toThrow("Address already in use");
  const server = await serve({ fd: listener.fd, handler: () => NOTHING });
  const client = await connect(path);
  server.stop();
  expect(existsSync(path)).toBe(true);
  await expect(client.call(NOTHING)).rejects.toMatchObject({ code: "DISCONNECTED" });
  expect(client.isOpen).toBe(false);

  const another = await serve({ fd: listener.fd, handler: () => NOTHING });
  open.push(another);
  const kept = await connect(path);
  listener.close();
  listener.close();
  expect(existsSync(path)).toBe(false);
  expect(await kept.call(NOTHING)).toEqual(NOTHING);
  kept.close();
  expect(kept.isOpen).toBe(false);
});

test("a server of its own path can stop accepting too", async () => {
  const path = join(tmpdir(), `shm-processes-${process.pid}-${count++}.sock`);
  const server = await serve({ path, handler: () => NOTHING });
  open.push(server);
  const client = await connect(path);
  server.stopAccepting();
  server.stopAccepting();
  expect(existsSync(path)).toBe(false);
  await expect(connect(path)).rejects.toMatchObject({ code: "CONNECT_FAILED" });
  // The path is free for the next one, which the old one leaves alone.
  const next = await serve({ path, handler: () => new Uint8Array(1) });
  open.push(next);
  expect(await client.call(NOTHING)).toEqual(NOTHING);
  expect(server.clients).toBe(1);
  server.stop();
  expect(await (await connect(path)).call(NOTHING)).toEqual(new Uint8Array(1));
});

test("a descriptor has to be a listening socket", async () => {
  const handler = () => NOTHING;
  for (const fd of [-1, 0, 9999]) {
    await expect(serve({ fd, handler })).rejects.toMatchObject({ code: "LISTEN_FAILED" });
  }
});
