/**
 * When a client or a server looks for work, and when it sleeps.
 *
 * It looks in turns. A turn may poll in native code for a moment, which holds up the event loop, so turns are
 * short and the event loop runs between them. After the spin time without work, it sleeps until a socket has
 * something to read.
 */

/** The longest that one turn polls without finding work. */
const LONGEST_POLL_NS = 20_000;

/** The longest that turns go on before the event loop gets to run. */
const LONGEST_TURN_NS = 1_000_000;

export const DEFAULT_SPIN_MICROSECONDS = 50;

/** What a turn found. */
export type Turn =
  /** There was work, and there may be more. */
  | "busy"
  /** There was no work, but some is expected. */
  | "waiting"
  /** Nothing is expected until something calls `Poller.start`. */
  | "done";

export interface Worker {
  /** Does what there is to do. If there is nothing yet, it may poll for up to `pollNs`. */
  takeTurn(pollNs: number): Turn;
  /** Asks the peers to ring, and gives whether to sleep. */
  prepareToSleep(): boolean;
  /** Ends what `prepareToSleep` began. */
  wake(): void;
}

export class Poller {
  readonly #worker: Worker;
  readonly #spinNs: number;
  readonly #pollNs: number;
  #state: "stopped" | "scheduled" | "asleep" | "ended" = "stopped";
  /** When the event loop last ran, as far as this knows. */
  #loopRanAt = 0;
  #lastWorkAt = 0;

  constructor(worker: Worker, spinMicroseconds: number) {
    this.#worker = worker;
    this.#spinNs = spinMicroseconds * 1000;
    this.#pollNs = Math.min(this.#spinNs, LONGEST_POLL_NS);
  }

  /** Looks for work soon, and gives when. */
  start(): "after this code" | "after the event loop" | "already" {
    if (this.#state === "scheduled" || this.#state === "ended") return "already";
    if (this.#state === "asleep") this.#worker.wake();
    const now = Bun.nanoseconds();
    this.#lastWorkAt = now;
    this.#state = "scheduled";
    // A microtask comes sooner, but the event loop never runs if one always leads to the next.
    if (now - this.#loopRanAt < LONGEST_TURN_NS) {
      queueMicrotask(this.#turn);
      return "after this code";
    }
    setImmediate(this.#turnOfLoop);
    return "after the event loop";
  }

  /** Does nothing more, ever. */
  end(): void {
    this.#state = "ended";
  }

  readonly #turnOfLoop = (): void => {
    this.#loopRanAt = Bun.nanoseconds();
    this.#turn();
  };

  readonly #turn = (): void => {
    if (this.#state !== "scheduled") return;
    const turn = this.#worker.takeTurn(this.#pollNs);
    // The worker may have ended this meanwhile.
    if (this.#state !== "scheduled") return;
    if (turn === "done") {
      this.#state = "stopped";
      return;
    }
    const now = Bun.nanoseconds();
    if (turn === "busy") this.#lastWorkAt = now;
    else if (now - this.#lastWorkAt >= this.#spinNs) {
      if (this.#worker.prepareToSleep()) {
        this.#state = "asleep";
        return;
      }
      this.#worker.wake();
    }
    setImmediate(this.#turnOfLoop);
  };
}

/** Checks an option in microseconds, and gives its default if it is left out. */
export function checkSpin(spinMicroseconds = DEFAULT_SPIN_MICROSECONDS): number {
  if (!(spinMicroseconds >= 0 && spinMicroseconds <= 1_000_000)) {
    throw new RangeError(`spinMicroseconds has to be from 0 to 1000000, not ${spinMicroseconds}`);
  }
  return Math.floor(spinMicroseconds);
}
