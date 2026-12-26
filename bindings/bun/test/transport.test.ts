import { afterEach, describe, expect, spyOn, test } from "bun:test";
import { closeSync, existsSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Client, pinThread, type ServeOptions, type Server, serve } from "../src/index.ts";
import { Inbox, Outbox } from "../src/mailbox.ts";
import { native } from "../src/native.ts";
import { discardTicket, listen } from "../src/server.ts";

const SPINS = [0, 50];
const PEER = join(import.meta.dir, "peer.ts");

let count = 0;
const open: Disposable[] = [];

afterEach(() => {
  for (const each of open.splice(0).reverse()) each[Symbol.dispose]();
});

function newPath(): string {
  return join(tmpdir(), `shm-transport-bun-${process.pid}-${count++}.sock`);
}

const reverse = (request: Uint8Array) => request.toReversed();

async function start(options: Partial<ServeOptions> = {}): Promise<{ path: string; server: Server }> {
  const path = newPath();
  const server = await serve({ path, handler: reverse, capacity: 4096, ...options } as ServeOptions);
  open.push(server);
  return { path, server };
}

async function connect(path: string, spinMicroseconds?: number): Promise<Client> {
  const client = await Client.connect(path, { spinMicroseconds });
  open.push(client);
  return client;
}

/** Starts a process of its own, and waits until it is ready. */
async function startPeer(role: "server" | "client", path: string) {
  const peer = Bun.spawn([process.execPath, PEER, role, path], { stdout: "pipe", stderr: "inherit" });
  open.push({ [Symbol.dispose]: () => peer.kill("SIGKILL") });
  for await (const chunk of peer.stdout) {
    if (new TextDecoder().decode(chunk).includes("READY")) return peer;
  }
  throw new Error(`the ${role} ended early`);
}

function message(seed: number, length: number): Uint8Array {
  return Uint8Array.from({ length }, (_, i) => seed * 31 + i * 7);
}

async function checkCalls(client: Client, calls: number, longest: number): Promise<void> {
  for (let i = 0; i < calls; i++) {
    const request = message(i, (i * 37) % (longest + 1));
    expect(await client.call(request)).toEqual(reverse(request));
  }
}

async function checkEchoes(client: Client): Promise<void> {
  for (let i = 0; i < 20; i++) expect(await client.call(message(i, i))).toEqual(message(i, i));
}

async function until(condition: () => boolean): Promise<void> {
  for (let i = 0; i < 200 && !condition(); i++) await Bun.sleep(10);
  expect(condition()).toBe(true);
}

for (const spin of SPINS) {
  describe(`spinning for ${spin} microseconds`, () => {
    test("many clients get their own answers", async () => {
      const { path, server } = await start({ spinMicroseconds: spin });
      const clients = await Promise.all(Array.from({ length: 5 }, () => connect(path, spin)));
      await Promise.all(clients.map((client) => checkCalls(client, 200, 4080)));
      expect(server.clients).toBe(5);
    });

    test("calls beyond what fits are queued, and answered in order", async () => {
      const { path } = await start({ spinMicroseconds: spin });
      const client = await connect(path, spin);
      const request = new Uint8Array(900);
      const calls = Array.from({ length: 500 }, (_, i) => {
        // Reusing one buffer checks that a queued request is a copy.
        request.fill(i);
        return client.call(request);
      });
      const responses = await Promise.all(calls);
      expect(responses.map((response) => response[0])).toEqual(calls.map((_, i) => i % 256));
    });

    test("async handlers of different clients run side by side", async () => {
      const { path } = await start({
        spinMicroseconds: spin,
        handler: async (request) => {
          await Bun.sleep(request[0]!);
          return request;
        },
      });
      const [slow, fast] = [await connect(path, spin), await connect(path, spin)];
      const order: string[] = [];
      await Promise.all([
        slow.call(Uint8Array.of(100)).then(() => order.push("slow")),
        fast
          .call(Uint8Array.of(1))
          .then(() => fast.call(Uint8Array.of(1)))
          .then(() => order.push("fast")),
      ]);
      expect(order).toEqual(["fast", "slow"]);
    });

    test("async handlers of one client run side by side, up to the limit", async () => {
      let [running, most] = [0, 0];
      const { path } = await start({
        spinMicroseconds: spin,
        concurrency: 5,
        handler: async (request) => {
          most = Math.max(most, ++running);
          await Bun.sleep(request[0]! % 8);
          running--;
          return request;
        },
      });
      const client = await connect(path, spin);
      const requests = Array.from({ length: 200 }, (_, i) => message(i * 7, i * 5));
      const finished: number[] = [];
      const calls = requests.slice(0, 100).map(async (request, i) => {
        expect(await client.call(request)).toEqual(request);
        finished.push(i);
      });
      // The order of these is that of the requests, whichever is answered first.
      expect(await client.callMany(requests.slice(100))).toEqual(requests.slice(100));
      await Promise.all(calls);
      expect(most).toBe(5);
      expect(finished).not.toEqual(finished.toSorted((a, b) => a - b));
    });

    test("with a concurrency of 1, a client's requests are handled one after the other", async () => {
      const { path } = await start({
        spinMicroseconds: spin,
        concurrency: 1,
        handler: async (request) => {
          await Bun.sleep(request[0]!);
          return request;
        },
      });
      const client = await connect(path, spin);
      const order: number[] = [];
      await Promise.all([20, 1, 10].map((time) => client.call(Uint8Array.of(time), ([t]) => order.push(t!))));
      expect(order).toEqual([20, 1, 10]);
    });

    test("a client in another process notices that its server was killed", async () => {
      const path = newPath();
      const peer = await startPeer("server", path);
      const client = await connect(path, spin);
      await checkCalls(client, 300, 12);
      const pending = client.call(new Uint8Array(13));
      await Bun.sleep(50);
      peer.kill("SIGKILL");
      expect(pending).rejects.toMatchObject({ code: "DISCONNECTED" });
      await pending.catch(() => {});
      expect(client.call(new Uint8Array(1))).rejects.toMatchObject({ code: "DISCONNECTED" });

      // The path is left over, and a new server can take it, once all of the old one is gone.
      await peer.exited;
      open.push(await serve({ path, handler: reverse }));
      await checkCalls(await connect(path, spin), 10, 100);
    });

    test("a server forgets a busy client that was killed", async () => {
      const { path, server } = await start({ spinMicroseconds: spin });
      const honest = await connect(path, spin);
      const peer = await startPeer("client", path);
      await until(() => server.clients === 2);
      await checkCalls(honest, 100, 4000);
      peer.kill("SIGKILL");
      await until(() => server.clients === 1);
      await checkCalls(honest, 100, 4000);
    });
  });
}

test("many calls at once share buffers, and give what `read` makes of them", async () => {
  const { path } = await start({ borrowRequests: true, handler: (request) => request });
  const client = await connect(path);
  // More than fits, in many sizes, so that the backlog and both rings are used.
  const requests = Array.from({ length: 700 }, (_, i) => message(i, (i * 13) % 1000));
  const sum = (bytes: Uint8Array) => bytes.reduce((total, byte) => total + byte, 0);
  const [sums, copies, one, none] = await Promise.all([
    client.callMany(requests, sum),
    client.callMany(requests),
    client.call(requests[5]!, sum),
    client.callMany([]),
  ]);
  expect(sums).toEqual(requests.map(sum));
  expect(copies).toEqual(requests);
  expect(one).toBe(sum(requests[5]!));
  expect(none).toEqual([]);

  const tooLarge = client.callMany([requests[1]!, new Uint8Array(5000)]);
  await expect(tooLarge).rejects.toMatchObject({ code: "MESSAGE_TOO_LARGE" });
  await checkEchoes(client);
});

test("a `read` that fails costs only its own call, and may close the client", async () => {
  const { path } = await start({ handler: (request) => request });
  const client = await connect(path);
  const fail = () => {
    throw new Error("unreadable");
  };
  const calls = [client.call(message(1, 5), fail), client.callMany([message(1, 5), message(2, 5)], fail)];
  const after = client.call(message(3, 5));
  const results = await Promise.allSettled(calls);
  expect(results.map((result) => result.status)).toEqual(["rejected", "rejected"]);
  expect(await after).toEqual(message(3, 5));
  await checkEchoes(client);

  const closing = client.call(message(1, 5), () => client.close());
  const lost = client.call(message(1, 5));
  for (const result of await Promise.allSettled([closing, lost])) {
    expect(result).toMatchObject({ status: "rejected", reason: { code: "CLOSED" } });
  }
});

test("a server that answers what nobody asked breaks the protocol", async () => {
  const path = newPath();
  const [ticket] = listen({ path }, 1);
  open.push({ [Symbol.dispose]: () => discardTicket(ticket!) });
  const server = native.NativeServer.open(ticket!.part);
  const [exchange, outbox, inbox] = [
    server.exchange(),
    new Outbox(server.outbox()),
    new Inbox(server.inbox()),
  ];
  const client = await connect(path);
  const call = client.call(new Uint8Array(1));
  // The client may get its memory a moment before the server gets the client.
  let arrival = server.accept();
  while (!arrival) {
    await Bun.sleep(1);
    arrival = server.accept();
  }
  closeSync(arrival.socket);
  outbox.want(1, 0);
  expect(exchange()).toBe(1);
  inbox.next();
  outbox.add(inbox.client, inbox.tag + 1, new Uint8Array(1));
  outbox.want(0, 0);
  expect(exchange()).toBe(0);
  await expect(call).rejects.toMatchObject({ code: "CORRUPTED" });
});

test("an async handler can borrow a request until it first waits", async () => {
  const { path } = await start({
    borrowRequests: true,
    handler: async (request) => {
      const [time, id] = request as unknown as [number, number];
      await Bun.sleep(time);
      return Uint8Array.of(id);
    },
  });
  const client = await connect(path);
  const responses = await client.callMany([5, 1, 3].map((time, id) => Uint8Array.of(time, id)));
  expect(responses).toEqual([0, 1, 2].map((id) => Uint8Array.of(id)));
});

test("a thread can be pinned to a processor that exists", () => {
  expect(() => pinThread(100_000)).toThrow(RangeError);
  expect(() => pinThread(-1)).toThrow(RangeError);
});

test("a handler that fails is answered by `error`", async () => {
  const { path } = await start({
    handler: (request) => {
      if (request.length === 0) throw new Error("empty");
      return request.length === 1 ? Promise.reject(new Error("one")) : new Uint8Array(5000);
    },
    error: (error) => new TextEncoder().encode((error as Error).message),
  });
  const client = await connect(path);
  const texts = [0, 1, 2].map(async (length) =>
    new TextDecoder().decode(await client.call(new Uint8Array(length))),
  );
  expect(await Promise.all(texts)).toEqual(["empty", "one", "the message is too large for the connection"]);
});

test("a handler that fails without `error` costs only that client its connection", async () => {
  const printed = spyOn(console, "error").mockImplementation(() => {});
  const { path, server } = await start({
    handler: (request) => {
      if (request.length === 0) throw new Error("empty");
      return request;
    },
  });
  const [failing, other] = [await connect(path), await connect(path)];
  await expect(failing.call(new Uint8Array(0))).rejects.toMatchObject({ code: "DISCONNECTED" });
  expect(await other.call(Uint8Array.of(1))).toEqual(Uint8Array.of(1));
  expect(server.clients).toBe(1);
  expect(printed).toHaveBeenCalledTimes(1);
  printed.mockRestore();
});

test("a busy client leaves room for timers", async () => {
  const path = newPath();
  await startPeer("server", path);
  const client = await connect(path);
  let ticks = 0;
  const timer = setInterval(() => ticks++, 2);
  const end = performance.now() + 200;
  while (performance.now() < end) await client.call(new Uint8Array(10));
  clearInterval(timer);
  expect(ticks).toBeGreaterThan(30);
});

test("closing fails calls that are under way, and stopping frees the path", async () => {
  const { path, server } = await start({ handler: () => new Promise(() => {}) });
  const client = await connect(path);
  const call = client.call(new Uint8Array(1));
  client.close();
  await expect(call).rejects.toMatchObject({ code: "CLOSED" });
  await expect(client.call(new Uint8Array(1))).rejects.toMatchObject({ code: "CLOSED" });
  client.close();

  const other = await connect(path);
  const pending = other.call(new Uint8Array(1));
  server.stop();
  server.stop();
  await expect(pending).rejects.toMatchObject({ code: "DISCONNECTED" });
  expect(existsSync(path)).toBe(false);
  await expect(Client.connect(path)).rejects.toMatchObject({ code: "CONNECT_FAILED" });
});

test("a server can be stopped by its own handler", async () => {
  const { path, server } = await start({
    handler: (request) => {
      server.stop();
      return request;
    },
  });
  const client = await connect(path);
  await expect(client.call(new Uint8Array(1))).rejects.toMatchObject({ code: "DISCONNECTED" });
});

test("options and sizes are checked", async () => {
  // Finding out that the path is taken connects for a moment, which may count against the other server's limit.
  const { path: taken } = await start();
  await expect(serve({ path: taken, handler: reverse })).rejects.toMatchObject({ code: "LISTEN_FAILED" });
  const { path } = await start({ maxClients: 1 });
  await expect(serve({ path, handler: reverse, capacity: 5000 })).rejects.toThrow(RangeError);
  await expect(serve({ path, handler: reverse, concurrency: 0 })).rejects.toThrow(RangeError);
  await expect(serve({ path, handler: reverse, spinMicroseconds: -1 })).rejects.toThrow(RangeError);

  const client = await connect(path);
  expect(client.maxMessage).toBe(4080);
  await expect(client.call(new Uint8Array(4081))).rejects.toMatchObject({ code: "MESSAGE_TOO_LARGE" });
  await checkCalls(client, 5, 4080);
  await expect(Client.connect(path)).rejects.toThrow();
  await checkCalls(client, 5, 4080);
});

test("descriptors aren't leaked", async () => {
  const descriptors = () =>
    Array.from(new Bun.Glob("*").scanSync({ cwd: "/proc/self/fd", onlyFiles: false })).length;
  const { path, server } = await start();
  await checkCalls(await connect(path), 1, 1);
  const before = descriptors();
  for (let i = 0; i < 50; i++) {
    using client = await Client.connect(path);
    await client.call(new Uint8Array(1));
  }
  await until(() => server.clients === 1 && descriptors() <= before);
});
