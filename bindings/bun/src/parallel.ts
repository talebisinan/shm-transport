import { discardTicket, type ListenOptions, listen, type Service, type Ticket } from "./server.ts";

/**
 * Makes one thread's service. It is the default export of a module that each thread loads for itself, so the
 * threads share no variables. `thread` counts from 0.
 */
export type ServiceFactory = (thread: number) => Service | Promise<Service>;

export type ParallelOptions = ListenOptions & {
  /**
   * How many threads to serve on. Each keeps a processor busy while there is work, so more threads than
   * processors are slower than fewer.
   */
  readonly threads: number;
  /** The module whose default export is a `ServiceFactory`, such as `new URL("./orders.ts", import.meta.url)`. */
  readonly service: URL;
};

export interface ParallelServer extends AsyncDisposable {
  /**
   * Resolves once the server has stopped. If a thread fails, such as by an error that nothing catches, the
   * whole server stops and this rejects.
   */
  readonly closed: Promise<void>;
  /** Closes the server and all its connections, once each thread's running code lets it. */
  stop(): Promise<void>;
}

/** What a server tells one of its threads. */
export type ToThread =
  | { readonly type: "start"; readonly thread: number; readonly service: string; readonly ticket: Ticket }
  | { readonly type: "stop" };

/** What a thread tells its server. */
export type FromThread =
  /** It serves its clients. */
  | { readonly type: "started" }
  /** It is done with its ticket, because of a failure if there is one. */
  | { readonly type: "ended"; readonly failure?: Failure };

/** What is left of an error once it is sent to another thread, since not every error can be. */
export interface Failure {
  readonly message: string;
  readonly stack?: string;
}

/**
 * Starts a server on several threads. Each new client goes to the thread that has the fewest, and stays there.
 * This resolves once all of them serve.
 */
export async function serveOnThreads(options: ParallelOptions): Promise<ParallelServer> {
  const tickets = listen(options, options.threads);
  const threads = tickets.map((ticket, index) => new ServerThread(index, options.service, ticket));
  const stop = () => {
    for (const thread of threads) thread.stop();
  };
  // The first one to end takes the others along.
  for (const thread of threads) thread.ended.then(stop, stop);
  const closed = Promise.allSettled(threads.map((thread) => thread.ended)).then((results) => {
    for (const result of results) if (result.status === "rejected") throw result.reason;
  });
  // If one fails now, all of them end, and this throws that error.
  await Promise.race([Promise.all(threads.map((thread) => thread.started)), closed]);
  const stopAll = () => {
    stop();
    return closed;
  };
  // A promise of its own, so that a failure that nobody handles ends the process, as it would without threads.
  return { closed: closed.then(), stop: stopAll, [Symbol.asyncDispose]: stopAll };
}

/** A thread of a server, seen from the thread that started it. */
class ServerThread {
  readonly started: Promise<void>;
  /** Resolves once the thread has ended as it was told, and rejects if it failed. */
  readonly ended: Promise<void>;
  readonly #worker: Worker;

  constructor(thread: number, service: URL, ticket: Ticket) {
    this.#worker = new Worker(new URL("./thread.ts", import.meta.url).href, { name: `shm-serve-${thread}` });
    const started = Promise.withResolvers<void>();
    const ended = Promise.withResolvers<void>();
    this.started = started.promise;
    this.ended = ended.promise;

    let ownsTicket = true;
    this.#worker.addEventListener("message", ({ data }: MessageEvent<FromThread>) => {
      if (data.type === "started") {
        started.resolve();
        return;
      }
      ownsTicket = false;
      if (data.failure) ended.reject(Object.assign(new Error(data.failure.message), data.failure));
      else ended.resolve();
      this.#worker.terminate();
    });
    this.#worker.addEventListener("error", (event) => {
      event.preventDefault();
      ended.reject(event.error ?? new Error(event.message));
      this.#worker.terminate();
    });
    this.#worker.addEventListener("close", () => {
      // It is gone, so nobody else can use the ticket, and its clients would wait for ever.
      if (ownsTicket) discardTicket(ticket);
      ownsTicket = false;
      ended.reject(new Error(`thread ${thread} of the server ended by itself`));
    });
    this.#send({ type: "start", thread, service: service.href, ticket });
  }

  stop(): void {
    this.#send({ type: "stop" });
  }

  #send(message: ToThread): void {
    this.#worker.postMessage(message);
  }
}
