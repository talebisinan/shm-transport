import { Doorbell } from "./doorbell.ts";
import { TransportError } from "./errors.ts";
import { type Address, openListener } from "./listener.ts";
import { Inbox, Outbox } from "./mailbox.ts";
import { type Exchange, failure, type NativeServer, native } from "./native.ts";
import { checkSpin, Poller, type Turn } from "./polling.ts";

/** How many requests one turn handles before the event loop gets to run. */
const REQUESTS_PER_TURN = 256;

/** How many requests to take at once at most, and how long handling them should take. */
const LARGEST_BATCH = 64;
const LONGEST_BATCH_NS = 10_000;

const MIN_CAPACITY = 4096;
const MAX_CAPACITY = 2 ** 30;

/** Bytes that the longest message leaves in the buffer. */
const MESSAGE_OVERHEAD = 16;

/** Gives the response to a request. It must not change a response that it has given. */
export type Handler = (request: Uint8Array) => Uint8Array | Promise<Uint8Array>;

/** What a server does with requests. */
export interface Service {
  readonly handler: Handler;
  /**
   * Whether the server uses a request's memory again once the handler returns, which for an async one is at its
   * first `await`. That saves a copy and an allocation for each request. Otherwise the handler owns the request.
   */
  readonly borrowRequests?: boolean;
  /**
   * Gives the response to a request whose handler failed. Without this, or if it fails too, the error is
   * printed and the client loses its connection.
   */
  readonly error?: (error: unknown) => Uint8Array;
}

export interface ConnectionLimits {
  /** The bytes of buffer in each direction of each connection: a power of two from 4 KiB to 1 GiB. */
  readonly capacity?: number;
  /** How many clients may be connected at once. Any more are turned away. */
  readonly maxClients?: number;
  /**
   * How many requests of one client may be handled at once, if the handler is async. Each is answered as soon
   * as it is done. With 1, a client's requests are handled one after the other.
   */
  readonly concurrency?: number;
  /** How long to poll for requests before sleeping. 0 always sleeps, which leaves the processor free. */
  readonly spinMicroseconds?: number;
}

export type ListenOptions = Address & ConnectionLimits;

export type ServeOptions = ListenOptions & Service;

export interface Server extends Disposable {
  /** How many clients are connected. */
  readonly clients: number;
  /**
   * Accepts no more clients, but goes on serving those that are connected. They go to the other processes that
   * serve the same socket. If there are none, the path is free again.
   *
   * To replace a server without failing requests, call this, wait until the clients have left, and stop it.
   */
  stopAccepting(): void;
  /** Closes the server and all its connections. Handlers that are still running have no effect. */
  stop(): void;
}

/** Starts a server, which runs on this thread's event loop until it is stopped. */
export async function serve(options: ServeOptions): Promise<Server> {
  const [ticket] = listen(options, 1);
  return serveTicket(ticket!, options);
}

/** One thread's part of a server that listens. It can be sent to a thread, which has to use it once. */
export interface Ticket {
  /** The number by which native code knows it. */
  readonly part: number;
  readonly maxMessage: number;
  readonly spinMicroseconds: number;
}

/** Starts to listen, and gives a ticket for each of this many threads. */
export function listen(options: ListenOptions, threads: number): Ticket[] {
  const { capacity = 2 ** 20, maxClients = 256, concurrency = 64 } = options;
  const spinMicroseconds = checkSpin(options.spinMicroseconds);
  if (!Number.isInteger(Math.log2(capacity)) || capacity < MIN_CAPACITY || capacity > MAX_CAPACITY) {
    throw new RangeError(`capacity has to be a power of two from 4 KiB to 1 GiB, not ${capacity}`);
  }
  checkCount("maxClients", maxClients, 2 ** 20);
  checkCount("concurrency", concurrency, 2 ** 20);
  checkCount("threads", threads, 1024);
  const listener = openListener(options);
  const maxMessage = capacity - MESSAGE_OVERHEAD;
  try {
    const parts = listener.listen(threads, capacity, maxClients, concurrency);
    return parts.map((part) => ({ part, maxMessage, spinMicroseconds }));
  } catch (error) {
    throw failure("LISTEN_FAILED", error);
  }
}

/** Serves one thread's clients on this thread's event loop. The ticket is used up, even if this fails. */
export function serveTicket(ticket: Ticket, service: Service): Promise<Server> {
  return SharedMemoryServer.start(ticket, service);
}

/** Gives up a ticket that no thread uses. The other threads get the clients instead. */
export function discardTicket(ticket: Ticket): void {
  native.closePart(ticket.part);
}

function checkCount(name: string, count: number, most: number): void {
  if (!Number.isInteger(count) || count < 1 || count > most) {
    throw new RangeError(`${name} has to be from 1 to ${most}, not ${count}`);
  }
}

class SharedMemoryServer implements Server {
  readonly #part: number;
  /** This thread's part of the server, until it is stopped. */
  #native: NativeServer | null;
  readonly #exchange: Exchange;
  readonly #outbox: Outbox;
  readonly #inbox: Inbox;
  readonly #service: Service;
  readonly #maxMessage: number;
  readonly #poller: Poller;
  /** The clients' sockets, which are undefined until Bun watches them. */
  readonly #doorbells = new Map<number, Doorbell | undefined>();
  #arrivals: Doorbell | undefined;
  /** How many handlers are still running. */
  #running = 0;
  /** Whether `#sendSoon` will send. */
  #isSending = false;
  /** How many requests to take at once. */
  #batch = 1;

  private constructor({ part, maxMessage, spinMicroseconds }: Ticket, service: Service) {
    const server = native.NativeServer.open(part);
    this.#part = part;
    this.#native = server;
    this.#exchange = server.exchange();
    this.#outbox = new Outbox(server.outbox());
    this.#inbox = new Inbox(server.inbox());
    this.#service = service;
    this.#maxMessage = maxMessage;
    this.#poller = new Poller(
      {
        takeTurn: (pollNs) => this.#takeTurn(pollNs),
        prepareToSleep: () => this.#native?.prepareToSleep() ?? true,
        wake: () => this.#native?.wake(),
      },
      spinMicroseconds,
    );
  }

  static async start(ticket: Ticket, service: Service): Promise<SharedMemoryServer> {
    const server = new SharedMemoryServer(ticket, service);
    try {
      server.#arrivals = await Doorbell.watch(server.#native!.arrivals(), {
        rung: () => server.#accept(),
        // It accepts no more, but some of those that it accepted may still be there.
        ended: () => server.#accept(),
      });
      return server;
    } catch (error) {
      server.stop();
      throw error;
    }
  }

  get clients(): number {
    return this.#doorbells.size;
  }

  stopAccepting(): void {
    this.#native?.stopAccepting();
    this.#accept();
  }

  stop(): void {
    if (this.#native === null) return;
    // The clients still get the answers that are ready.
    this.#send();
    this.#poller.end();
    this.#arrivals?.close();
    for (const doorbell of this.#doorbells.values()) doorbell?.close();
    this.#doorbells.clear();
    native.closePart(this.#part);
    this.#native = null;
  }

  [Symbol.dispose](): void {
    this.stop();
  }

  #accept(): void {
    for (let arrival = this.#native?.accept(); arrival; arrival = this.#native?.accept()) {
      void this.#watch(arrival.client, arrival.socket);
      this.#poller.start();
    }
  }

  async #watch(client: number, descriptor: number): Promise<void> {
    this.#doorbells.set(client, undefined);
    try {
      const doorbell = await Doorbell.watch(descriptor, {
        rung: () => this.#poller.start(),
        ended: () => {
          // Its last requests still count, so the client goes once a turn has found that it has no more.
          this.#native?.leave(client);
          this.#poller.start();
        },
      });
      if (this.#doorbells.has(client)) this.#doorbells.set(client, doorbell);
      else doorbell.close();
    } catch {
      this.#drop(client);
    }
  }

  #takeTurn(pollNs: number): Turn {
    let handled = 0;
    while (this.#native !== null && handled < REQUESTS_PER_TURN) {
      // Polling would hold up handlers that are still running.
      this.#outbox.want(this.#batch, this.#running === 0 ? pollNs : 0);
      const count = this.#exchange();
      if (count <= 0) return handled > 0 ? "busy" : "waiting";
      this.#handleAll(count);
      handled += count;
      // The handlers get to run on before the next look, which may bring their answers along.
      if (this.#running > 0) break;
    }
    // The event loop's turn may take long.
    this.#send();
    return "busy";
  }

  /** Handles what the last exchange brought. */
  #handleAll(count: number): void {
    const start = Bun.nanoseconds();
    const inbox = this.#inbox;
    inbox.rewind();
    for (let i = 0; i < count && this.#native !== null; i++) {
      inbox.next();
      if (inbox.isEnd) this.#forget(inbox.client);
      else this.#handleRequest(inbox.client, inbox.tag);
    }
    // The first answer waits for the last one, so there are only many at once if they are quick.
    if (Bun.nanoseconds() - start > LONGEST_BATCH_NS) this.#batch = Math.max(1, count >> 1);
    else if (count === this.#batch) this.#batch = Math.min(LARGEST_BATCH, count * 2);
  }

  #handleRequest(client: number, tag: number): void {
    const { borrowRequests, handler } = this.#service;
    let response: Uint8Array | Promise<Uint8Array>;
    try {
      response = handler(borrowRequests ? this.#inbox.view() : this.#inbox.copy());
    } catch (error) {
      this.#answerError(client, tag, error);
      return;
    }
    if (response instanceof Promise) void this.#answerLater(client, tag, response);
    else this.#answer(client, tag, response);
  }

  async #answerLater(client: number, tag: number, response: Promise<Uint8Array>): Promise<void> {
    this.#running++;
    try {
      this.#answer(client, tag, await response);
    } catch (error) {
      this.#answerError(client, tag, error);
    } finally {
      this.#running--;
      this.#sendSoon();
      // The client's next request may already be there, and nobody has asked it to ring for that.
      this.#poller.start();
    }
  }

  #answer(client: number, tag: number, response: Uint8Array): void {
    if (this.#native === null) return;
    if (!(response instanceof Uint8Array)) {
      this.#answerError(client, tag, new TypeError("the handler has to give a Uint8Array"));
    } else if (response.length > this.#maxMessage) {
      this.#answerError(client, tag, TransportError.of("MESSAGE_TOO_LARGE"));
    } else {
      this.#post(client, tag, response);
    }
  }

  #post(client: number, tag: number, response: Uint8Array): void {
    if (this.#outbox.add(client, tag, response)) return;
    // Native code takes all of the answers, so there is room after that.
    this.#send();
    this.#outbox.add(client, tag, response);
  }

  /** Sends the answers so far once the code that is ready to run has done so, which may add others. */
  #sendSoon(): void {
    if (this.#isSending) return;
    this.#isSending = true;
    queueMicrotask(() => {
      this.#isSending = false;
      this.#send();
    });
  }

  /** Sends the answers so far, without taking requests. */
  #send(): void {
    if (this.#native === null || this.#outbox.isEmpty) return;
    this.#outbox.want(0, 0);
    this.#exchange();
  }

  #answerError(client: number, tag: number, error: unknown): void {
    if (this.#native === null) return;
    try {
      const response = this.#service.error?.(error);
      if (response instanceof Uint8Array && response.length <= this.#maxMessage) {
        this.#post(client, tag, response);
        return;
      }
    } catch (another) {
      console.error(another);
    }
    console.error(error);
    this.#drop(client);
  }

  #drop(client: number): void {
    if (this.#native === null) return;
    // It still gets the answers to its other requests.
    this.#send();
    this.#native.dropClient(client);
    this.#forget(client);
  }

  #forget(client: number): void {
    this.#doorbells.get(client)?.close();
    this.#doorbells.delete(client);
  }
}
