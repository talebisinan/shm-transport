/** Bytes that don't have the format that their type needs. */
export class FormatError extends Error {
  override readonly name = "FormatError";
}

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

/** Up to this length, looking at each character for ASCII takes less time than the general way. */
const SHORT_TEXT = 24;

/** Writes values one after the other, into memory that grows and is used again for the next message. */
export class ByteWriter {
  #bytes = new Uint8Array(1024);
  #view = new DataView(this.#bytes.buffer);
  #length = 0;

  reset(): void {
    this.#length = 0;
  }

  /** What was written since the last `reset`. It is only valid until the next one. */
  written(): Uint8Array {
    return this.#bytes.subarray(0, this.#length);
  }

  u8(value: number): void {
    const at = this.#take(1);
    this.#bytes[at] = value;
  }

  u16(value: number): void {
    const at = this.#take(2);
    this.#view.setUint16(at, value, true);
  }

  u32(value: number): void {
    const at = this.#take(4);
    this.#view.setUint32(at, value, true);
  }

  u64(value: bigint): void {
    const at = this.#take(8);
    this.#view.setBigUint64(at, value, true);
  }

  f64(value: number): void {
    const at = this.#take(8);
    this.#view.setFloat64(at, value, true);
  }

  bytes(value: Uint8Array): void {
    this.u32(value.length);
    const at = this.#take(value.length);
    this.#bytes.set(value, at);
  }

  text(value: string): void {
    // A UTF-16 unit takes at most 3 bytes in UTF-8.
    const start = this.#take(4 + value.length * 3) + 4;
    const length = this.#writeShortAscii(value, start) ? value.length : this.#writeText(value, start);
    this.#view.setUint32(start - 4, length, true);
    this.#length = start + length;
  }

  #writeText(value: string, start: number): number {
    return encoder.encodeInto(value, this.#bytes.subarray(start)).written;
  }

  #writeShortAscii(value: string, start: number): boolean {
    if (value.length > SHORT_TEXT) return false;
    const bytes = this.#bytes;
    for (let i = 0; i < value.length; i++) {
      const code = value.charCodeAt(i);
      if (code >= 0x80) return false;
      bytes[start + i] = code;
    }
    return true;
  }

  /** Makes room for some more bytes, and gives where they start. */
  #take(size: number): number {
    const start = this.#length;
    this.#length = start + size;
    if (this.#length > this.#bytes.length) this.#grow();
    return start;
  }

  #grow(): void {
    const bytes = new Uint8Array(Math.max(this.#length, this.#bytes.length * 2));
    bytes.set(this.#bytes);
    this.#bytes = bytes;
    this.#view = new DataView(bytes.buffer);
  }
}

/** Reads values one after the other. The bytes come from a peer, so each read checks that they are there. */
export class ByteReader {
  /** All of the memory that has the message in it. */
  #memory: ArrayBufferLike = new ArrayBuffer(0);
  /** The same memory. A `Buffer` is much faster at making short strings. */
  #bytes: Buffer = Buffer.from(this.#memory);
  #view: DataView = new DataView(this.#memory);
  #at = 0;
  #end = 0;

  /** Starts to read a message. The bytes only have to stay valid while they are read. */
  reset(bytes: Uint8Array): void {
    if (this.#memory !== bytes.buffer) {
      // A transport often gives the same memory again, and a view of it takes longer to make than to read.
      this.#memory = bytes.buffer;
      this.#bytes = Buffer.from(bytes.buffer);
      this.#view = new DataView(bytes.buffer);
    }
    this.#at = bytes.byteOffset;
    this.#end = bytes.byteOffset + bytes.length;
  }

  get remaining(): number {
    return this.#end - this.#at;
  }

  /** Checks that everything was read. */
  end(): void {
    if (this.remaining > 0) throw new FormatError(`${this.remaining} bytes too many`);
  }

  u8(): number {
    return this.#bytes[this.#take(1)]!;
  }

  u16(): number {
    return this.#view.getUint16(this.#take(2), true);
  }

  u32(): number {
    return this.#view.getUint32(this.#take(4), true);
  }

  u64(): bigint {
    return this.#view.getBigUint64(this.#take(8), true);
  }

  f64(): number {
    return this.#view.getFloat64(this.#take(8), true);
  }

  /** A copy, since the message's bytes don't last. */
  bytes(): Uint8Array {
    const length = this.u32();
    const start = this.#take(length);
    return new Uint8Array(this.#memory.slice(start, start + length));
  }

  text(): string {
    const length = this.u32();
    const start = this.#take(length);
    if (this.#isShortAscii(start, length)) return this.#bytes.toString("latin1", start, start + length);
    try {
      return decoder.decode(this.#bytes.subarray(start, start + length));
    } catch {
      throw new FormatError("text that isn't UTF-8");
    }
  }

  #isShortAscii(start: number, length: number): boolean {
    if (length > SHORT_TEXT) return false;
    for (let i = start; i < start + length; i++) if (this.#bytes[i]! >= 0x80) return false;
    return true;
  }

  /** Checks that there are this many bytes, and gives where they start. */
  #take(size: number): number {
    const start = this.#at;
    if (size > this.#end - start) throw new FormatError("the message ends early");
    this.#at = start + size;
    return start;
  }
}
