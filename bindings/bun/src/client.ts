import { Doorbell } from "./doorbell.ts";
import { TransportError } from "./errors.ts";
import { Inbox, type Message, Outbox } from "./mailbox.ts";
import { type Exchange, failure, type NativeConnection, native } from "./native.ts";
import { Pending, type Waiter } from "./pending.ts";
import { checkSpin, Poller, type Turn } from "./polling.ts";
import { Queue } from "./queue.ts";

/** How many responses one turn takes before the event loop gets to run. */
const RESPONSES_PER_TURN = 256;

export interface ClientOptions {
  /** How long to poll for a response before sleeping. 0 always sleeps, which leaves the processor free. */
  readonly spinMicroseconds?: number;
  /** How long `connect` waits for a server that is there but doesn't accept clients. The default is 5000. */
  readonly connectTimeoutMilliseconds?: number;
}

/**
 * Turns a response into a value, such as by decoding it. The bytes are only valid until this returns, since
 * the client then reuses their memory. That saves a copy and an allocation for each response.
 */
export type Read<T> = (response: Uint8Array) => T;

/** Waits for one response, or several, of which it makes a list. */
class Collector<T> implements Waiter {
  readonly promise: Promise<T[]>;
  readonly #read: Read<T> | undefined;
  readonly #values: T[];
  #missing: number;
  #resolve!: (values: T[]) => void;
  reject!: (error: unknown) => void;

  constructor(count: number, read: Read<T> | undefined) {
    this.#missing = count;
    this.#values = new Array(count);
    this.#read = read;
    this.promise = new Promise((resolve, reject) => {
      this.#resolve = resolve;
      this.reject = reject;
    });
  }

  take(response: Message, index: number): void {
    try {
      this.#values[index] = readWith(this.#read, response);
    } catch (error) {
      // The other responses still have to be taken, but no longer matter.
      this.reject(error);
    }
    if (--this.#missing === 0) this.#resolve(this.#values);
  }
}

class Single<T> implements Waiter {
  readonly promise: Promise<T>;
  readonly #read: Read<T> | undefined;
  #resolve!: (value: T) => void;
  reject!: (error: unknown) => void;

  constructor(read: Read<T> | undefined) {
    this.#read = read;
    this.promise = new Promise((resolve, reject) => {
      this.#resolve = resolve;
      this.reject = reject;
    });
  }

  take(response: Message): void {
    try {
      this.#resolve(readWith(this.#read, response));
    } catch (error) {
      this.reject(error);
    }
  }
}

/** Without a `read`, `T` is `Uint8Array`, by the overloads of `Client.call` and `Client.callMany`. */
function readWith<T>(read: Read<T> | undefined, response: Message): T {
  return read ? read(response.view()) : (response.copy() as T);
}

/**
 * A connection to a server in another process or container.
 *
 * It keeps the process running until it is closed.
 */
export class Client implements Disposable {
  /** The longest request or response, in bytes. */
  readonly maxMessage: number;

  /** The connection, until it is closed. */
  #native: NativeConnection | null;
  readonly #exchange: Exchange;
  readonly #outbox: Outbox;
  readonly #inbox: Inbox;
  readonly #poller: Poller;
  #doorbell: Doorbell | undefined;
  /** Those who wait for a response, by the tag of their request. */
  readonly #pending = new Pending();
  /** Copies of requests that found no room in the outbox, with their tags. */
  readonly #backlog = new Queue<readonly [tag: number, request: Uint8Array]>();
  /** Why this can't be used any more. */
  #failure: TransportError | undefined;

  private constructor(connection: NativeConnection, spinMicroseconds: number) {
    this.#native = connection;
    this.maxMessage = connection.maxMessage();
    this.#exchange = connection.exchange();
    this.#outbox = new Outbox(connection.outbox());
    this.#inbox = new Inbox(connection.inbox());
    this.#poller = new Poller(
      {
        takeTurn: (pollNs) => this.#takeTurn(pollNs),
        prepareToSleep: () => this.#native?.prepareToSleep(!this.#outbox.isEmpty) ?? true,
        wake: () => this.#native?.wake(),
      },
      spinMicroseconds,
    );
  }

  /**
   * Connects to the server that listens at this path. This fails at once if there is none, or if it turns this
   * client away.
   */
  static async connect(path: string, options: ClientOptions = {}): Promise<Client> {
    const spinMicroseconds = checkSpin(options.spinMicroseconds);
    const connection = await openConnection(path, options.connectTimeoutMilliseconds ?? 5000);
    const client = new Client(connection, spinMicroseconds);
    try {
      client.#doorbell = await Doorbell.watch(connection.socket(), {
        rung: () => client.#poller.start(),
        ended: () => client.#peerLeft(),
      });
    } catch (error) {
      client.close();
      throw failure("FAILED", error);
    }
    if (client.#failure) throw client.#failure;
    return client;
  }

  /**
   * Whether calls can still succeed, as far as this end knows. It is false once the client is closed or the
   * server is gone. Then every call fails without sending anything, and only a new client helps.
   */
  get isOpen(): boolean {
    return this.#native !== null;
  }

  /**
   * Sends a request, and gives its response, or what `read` makes of it. Any number of calls can be under way.
   * The server gets them in order, but a later one may be answered first. The request may be reused as soon as
   * this returns.
   *
   * A request with no other under way is sent at once. Any others may be sent together, once the code that is
   * running has finished.
   */
  call(request: Uint8Array): Promise<Uint8Array>;
  call<T>(request: Uint8Array, read: Read<T>): Promise<T>;
  call<T>(request: Uint8Array, read?: Read<T>): Promise<T> {
    const error = this.#check(request);
    if (error) return Promise.reject(error);
    const waiter = new Single<T>(read);
    this.#post(this.#pending.add(waiter, 0), request);
    this.#start();
    return waiter.promise;
  }

  /**
   * Sends many requests together, and gives all their responses, or what `read` makes of them, in the order
   * of the requests. This costs less than a `call` for each one. If one request is too large, none are sent.
   */
  callMany(requests: readonly Uint8Array[]): Promise<Uint8Array[]>;
  callMany<T>(requests: readonly Uint8Array[], read: Read<T>): Promise<T[]>;
  callMany<T>(requests: readonly Uint8Array[], read?: Read<T>): Promise<T[]> {
    if (this.#failure) return Promise.reject(this.#failure);
    if (requests.length === 0) return Promise.resolve([]);
    for (const request of requests) {
      const error = this.#check(request);
      if (error) return Promise.reject(error);
    }
    const waiter = new Collector<T>(requests.length, read);
    requests.forEach((request, index) => {
      this.#post(this.#pending.add(waiter, index), request);
    });
    this.#start();
    return waiter.promise;
  }

  /** Closes the connection. Calls that are under way fail, though the server may still act on them. */
  close(): void {
    this.#fail(TransportError.of("CLOSED"));
  }

  [Symbol.dispose](): void {
    this.close();
  }

  #check(request: Uint8Array): TransportError | undefined {
    if (this.#failure) return this.#failure;
    return request.length > this.maxMessage ? TransportError.of("MESSAGE_TOO_LARGE") : undefined;
  }

  /** Puts a request into the outbox, or keeps a copy if there is no room. */
  #post(tag: number, request: Uint8Array): void {
    if (this.#backlog.size === 0) {
      if (this.#outbox.add(0, tag, request)) return;
      this.#send();
      // If that failed, so did everyone who waits.
      if (this.#native === null || this.#outbox.add(0, tag, request)) return;
    }
    this.#backlog.push([tag, request.slice()]);
  }

  /** Has the outbox sent and the responses received, soon. */
  #start(): void {
    // The event loop may take a while to get to the next turn.
    if (this.#poller.start() === "after the event loop") this.#send();
  }

  /** Sends what fits of the outbox, without receiving anything. */
  #send(): void {
    this.#outbox.want(0, 0);
    const status = this.#exchange();
    if (status < 0) this.#fail(TransportError.ofStatus(status));
  }

  #takeTurn(pollNs: number): Turn {
    const hadBacklog = this.#postBacklog();
    this.#outbox.want(Math.min(this.#pending.size, RESPONSES_PER_TURN), pollNs);
    const count = this.#exchange();
    if (count < 0) {
      this.#fail(TransportError.ofStatus(count));
      return "done";
    }
    const inbox = this.#inbox;
    inbox.rewind();
    // A response may lead to code that closes this client.
    for (let i = 0; i < count && this.#native !== null; i++) {
      inbox.next();
      if (!this.#pending.has(inbox.tag)) {
        this.#fail(TransportError.of("CORRUPTED"));
        return "done";
      }
      this.#pending.settle(inbox.tag, inbox);
    }
    if (this.#pending.size === 0) return "done";
    return count > 0 || hadBacklog ? "busy" : "waiting";
  }

  /** Moves as much of the backlog as fits to the outbox, and gives whether that was anything. */
  #postBacklog(): boolean {
    let hasMoved = false;
    for (let next = this.#backlog.peek(); next; next = this.#backlog.peek()) {
      if (!this.#outbox.add(0, next[0], next[1])) break;
      this.#backlog.shift();
      hasMoved = true;
    }
    return hasMoved;
  }

  #peerLeft(): void {
    // Responses that it sent before still count.
    while (this.#native !== null && this.#takeTurn(0) === "busy") {}
    this.#fail(TransportError.of("DISCONNECTED"));
  }

  #fail(error: TransportError): void {
    if (this.#native === null) return;
    this.#failure = error;
    this.#poller.end();
    this.#doorbell?.close();
    this.#native.close();
    this.#native = null;
    while (this.#backlog.shift()) {}
    this.#pending.rejectAll(error);
  }
}

async function openConnection(path: string, timeout: number): Promise<NativeConnection> {
  if (!Number.isInteger(timeout) || timeout < 1 || timeout > 2 ** 31) {
    throw new RangeError(`connectTimeoutMilliseconds has to be a positive integer, not ${timeout}`);
  }
  try {
    return await native.connect(path, timeout);
  } catch (error) {
    throw failure("CONNECT_FAILED", error);
  }
}
