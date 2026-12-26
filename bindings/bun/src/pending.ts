import type { Message } from "./mailbox.ts";

/** Takes the responses to one or more requests. */
export interface Waiter {
  /** Takes the response to the request that was added with this index. It must not throw. */
  take(response: Message, index: number): void;
  reject(error: unknown): void;
}

/**
 * The requests that wait for a response, each with a tag of its own. Tags are used again, so that they stay
 * small enough to be places in an array, which is faster than a `Map`.
 */
export class Pending {
  /** Who waits for each tag, or undefined if nobody does. */
  readonly #waiters: (Waiter | undefined)[] = [];
  /** Which of its waiter's requests each tag is. */
  readonly #indices: number[] = [];
  readonly #freeTags: number[] = [];

  get size(): number {
    return this.#waiters.length - this.#freeTags.length;
  }

  /** Gives a tag for a request. The waiter may have several, which it tells apart by their index. */
  add(waiter: Waiter, index: number): number {
    const tag = this.#freeTags.pop() ?? this.#waiters.length;
    this.#waiters[tag] = waiter;
    this.#indices[tag] = index;
    return tag;
  }

  /** Whether somebody waits for this tag, which may be any number that a peer sent. */
  has(tag: number): boolean {
    return tag < this.#waiters.length && this.#waiters[tag] !== undefined;
  }

  /** Gives a response to who waits for it. That may run code that adds others, or rejects all. */
  settle(tag: number, response: Message): void {
    this.#waiters[tag]!.take(response, this.#indices[tag]!);
    // After `rejectAll` there is nothing left to free.
    if (!this.has(tag)) return;
    this.#waiters[tag] = undefined;
    this.#freeTags.push(tag);
  }

  rejectAll(error: unknown): void {
    const waiters = this.#waiters.splice(0);
    this.#indices.length = 0;
    this.#freeTags.length = 0;
    for (const waiter of waiters) waiter?.reject(error);
  }
}
