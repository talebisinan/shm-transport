/**
 * Messages on their way between JavaScript and native code, in memory that both can reach. One native call
 * moves all of them, since such a call takes longer than a message. `native/src/mailbox.rs` is the other half.
 *
 * A record is a header of four numbers and the message's bytes, and takes a multiple of 8 bytes.
 */

/** A record's header, in numbers: the message's length, its tag, its client, and whether that is gone. */
const HEADER_WORDS = 4;
const HEADER_BYTES = HEADER_WORDS * 4;

/** The numbers at the start of an outbox: where its records begin and end, how long to poll, and for how many. */
const START = 0;
const END = 1;
const SPIN = 2;
const LIMIT = 3;
const ORDER_BYTES = 16;

const recordSize = (length: number): number => (HEADER_BYTES + length + 7) & ~7;

/** Messages for native code to send. */
export class Outbox {
  readonly #words: Uint32Array;
  readonly #bytes: Uint8Array;

  constructor(memory: ArrayBuffer) {
    this.#words = new Uint32Array(memory);
    this.#bytes = new Uint8Array(memory);
  }

  get isEmpty(): boolean {
    return this.#words[START] === this.#words[END];
  }

  /** Copies a message, or gives false if there is no room before the next exchange. */
  add(client: number, tag: number, message: Uint8Array): boolean {
    const size = recordSize(message.length);
    if (this.#words[END]! + size > this.#bytes.length) {
      this.#compact();
      if (this.#words[END]! + size > this.#bytes.length) return false;
    }
    const at = this.#words[END]!;
    const word = at >>> 2;
    this.#words[word] = message.length;
    this.#words[word + 1] = tag;
    this.#words[word + 2] = client;
    this.#bytes.set(message, at + HEADER_BYTES);
    this.#words[END] = at + size;
    return true;
  }

  /** Says how many messages the next exchange may receive, and how long it polls for the first one. */
  want(limit: number, spinNs: number): void {
    this.#words[LIMIT] = limit;
    this.#words[SPIN] = spinNs;
  }

  /** Moves what is left to the start. */
  #compact(): void {
    const [start, end] = [this.#words[START]!, this.#words[END]!];
    if (start === ORDER_BYTES) return;
    this.#bytes.copyWithin(ORDER_BYTES, start, end);
    this.#words[START] = ORDER_BYTES;
    this.#words[END] = ORDER_BYTES + end - start;
  }
}

/** A message that was received, whose bytes are only valid until the next exchange. */
export interface Message {
  /** The bytes where they are. */
  view(): Uint8Array;
  /** A copy of its own. */
  copy(): Uint8Array;
}

/** Messages that native code received. It is itself the message that `next` went to. */
export class Inbox implements Message {
  /** Which request this is, or answers. */
  tag = 0;
  /** Who sent it, if this end is a server. */
  client = 0;
  /** Whether this isn't a message, but says that the client is gone. */
  isEnd = false;

  readonly #words: Uint32Array;
  readonly #bytes: Uint8Array;
  #index = -1;
  #start = 0;
  #length = 0;
  #next = 0;
  /**
   * The last view for each index. Making one takes longer than a small message does otherwise, and messages of
   * the same sizes are in the same places again.
   */
  readonly #views: Uint8Array[] = [];
  readonly #viewStarts: number[] = [];

  constructor(memory: ArrayBuffer) {
    this.#words = new Uint32Array(memory);
    this.#bytes = new Uint8Array(memory);
  }

  /** Goes back to before the first message, after an exchange. */
  rewind(): void {
    this.#index = -1;
    this.#next = 0;
  }

  /** Goes to the next message, which the caller knows to be there. */
  next(): void {
    const word = this.#next >>> 2;
    this.#index++;
    this.#length = this.#words[word]!;
    this.tag = this.#words[word + 1]!;
    this.client = this.#words[word + 2]!;
    this.isEnd = this.#words[word + 3] !== 0;
    this.#start = this.#next + HEADER_BYTES;
    this.#next += recordSize(this.#length);
  }

  view(): Uint8Array {
    const index = this.#index;
    const start = this.#start;
    const length = this.#length;
    const last = this.#views[index];
    if (last !== undefined && last.length === length && this.#viewStarts[index] === start) return last;
    const view = this.#bytes.subarray(start, start + length);
    this.#views[index] = view;
    this.#viewStarts[index] = start;
    return view;
  }

  copy(): Uint8Array {
    return this.#bytes.slice(this.#start, this.#start + this.#length);
  }
}
