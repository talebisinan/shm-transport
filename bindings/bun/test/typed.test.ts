import { afterEach, describe, expect, test } from "bun:test";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  ByteReader,
  ByteWriter,
  Client,
  callerOf,
  contract,
  FormatError,
  type Handlers,
  type Infer,
  implement,
  ProcedureError,
  type Server,
  serve,
  type Type,
  t,
} from "../src/index.ts";

function encode<T>(type: Type<T>, value: T): Uint8Array {
  const writer = new ByteWriter();
  type.write(writer, value);
  return writer.written();
}

function decode<T>(type: Type<T>, bytes: Uint8Array): T {
  const reader = new ByteReader();
  reader.reset(bytes);
  const value = type.read(reader);
  reader.end();
  return value;
}

const everything = t.struct({
  bool: t.bool,
  u8: t.u8,
  u16: t.u16,
  u32: t.u32,
  i32: t.i32,
  u64: t.u64,
  i64: t.i64,
  f64: t.f64,
  text: t.string,
  bytes: t.bytes,
  missing: t.nullable(t.u8),
  present: t.nullable(t.u8),
  list: t.array(t.struct({ "odd name": t.string })),
  choice: t.choice("red", "green"),
  event: t.union({ created: { id: t.u32 }, removed: {} }),
});

const sample: Infer<typeof everything> = {
  bool: true,
  u8: 255,
  u16: 0x1234,
  u32: 0xfffffffe,
  i32: -2,
  u64: 2n ** 64n - 1n,
  i64: -3n,
  f64: -0.5,
  text: "grüße 🚀",
  bytes: Uint8Array.of(9, 8),
  missing: null,
  present: 7,
  list: [{ "odd name": "a" }, { "odd name": "" }],
  choice: "green",
  event: { type: "created", id: 5 },
};

describe("types", () => {
  test("give values back", () => {
    expect(decode(everything, encode(everything, sample))).toEqual(sample);
    const removed = { ...sample, event: { type: "removed" } as const };
    expect(decode(everything, encode(everything, removed))).toEqual(removed);
  });

  test("have the format of Borsh", () => {
    // From the crate borsh 1.9, with the same types in Rust.
    const expected =
      "01ff3412fefffffffefffffffffffffffffffffffdffffffffffffff000000000000e0bf0c0000006772c3bcc39f6520f09f9a8002000000090800010702000000010000006100000000010005000000";
    expect(Buffer.from(encode(everything, sample)).toString("hex")).toBe(expected);
  });

  test("carry text of every length and alphabet", () => {
    const type = t.array(t.string);
    const texts = ["", "a", "é", "漢字", "🚀", "\0", "\ufeffx"].flatMap((unit) =>
      [1, 8, 23, 24, 25, 5000].map((count) => unit.repeat(count)),
    );
    expect(decode(type, encode(type, texts))).toEqual(texts);
  });

  test("refuse values that aren't of the type", () => {
    const wrong: [Type<never>, unknown][] = [
      [t.u8, 256],
      [t.u8, -1],
      [t.u16, 1.5],
      [t.u32, "1"],
      [t.i32, 2 ** 31],
      [t.u64, 1],
      [t.u64, -1n],
      [t.i64, 2n ** 63n],
      [t.f64, Number.NaN],
      [t.f64, null],
      [t.bool, 1],
      [t.string, undefined],
      [t.bytes, "a"],
      [t.array(t.u8), "ab"],
      [t.nullable(t.u8), undefined],
      [t.choice("a"), "b"],
      [t.union({ a: {} }), { type: "b" }],
      [t.struct({ a: t.u8 }), {}],
    ] as never;
    for (const [type, value] of wrong) {
      expect(() => encode(type, value as never), `${type.description} ${String(value)}`).toThrow();
    }
  });

  test("refuse bytes that aren't of the type", () => {
    const wrong: [Type<unknown>, number[]][] = [
      [t.u32, [1, 2, 3]],
      [t.u8, [1, 2]],
      [t.bool, [2]],
      [t.choice("a", "b"), [2]],
      [t.nullable(t.u8), [2, 0]],
      [t.string, [5, 0, 0, 0, 65]],
      [t.string, [1, 0, 0, 0, 0xff]],
      [t.bytes, [0xff, 0xff, 0xff, 0xff]],
      [t.array(t.u64), [0xff, 0xff, 0xff, 0xff, 0, 0]],
      [t.f64, [0, 0, 0, 0, 0, 0, 0xf8, 0x7f]],
    ];
    for (const [type, bytes] of wrong) {
      expect(() => decode(type, Uint8Array.from(bytes)), type.description).toThrow(FormatError);
    }
    // Every cut and every changed byte of a real message gives a value or this error, and nothing else.
    const bytes = encode(everything, sample).slice();
    for (let i = 0; i < bytes.length; i++) {
      expect(() => decode(everything, bytes.subarray(0, i))).toThrow(FormatError);
      for (const change of [1, 0x80, 0xff]) {
        const changed = bytes.slice();
        changed[i]! ^= change;
        try {
          decode(everything, changed);
        } catch (error) {
          expect(error).toBeInstanceOf(FormatError);
        }
      }
    }
  });

  test("refuse definitions that can't work", () => {
    expect(() => t.array(t.nothing)).toThrow(TypeError);
    expect(() => t.array(t.struct({}))).toThrow(TypeError);
    expect(() => t.choice()).toThrow(TypeError);
    expect(() => t.choice("a", "a")).toThrow(TypeError);
    expect(() => t.union({ a: { type: t.u8 } })).toThrow(TypeError);
    expect(() => t.struct({ ["__proto__"]: t.u8 })).toThrow(TypeError);
  });
});

const orders = contract({
  quote: {
    request: t.struct({ sku: t.string, quantity: t.u32 }),
    response: t.struct({ sku: t.string, total: t.f64 }),
  },
  later: { request: t.u8, response: t.string },
  count: { request: t.nothing, response: t.u32 },
});

describe("procedures", () => {
  const open: Disposable[] = [];
  afterEach(() => {
    for (const each of open.splice(0).reverse()) each[Symbol.dispose]();
  });

  let served = 0;
  const handlers: Handlers<(typeof orders)["signatures"]> = {
    quote: ({ sku, quantity }) => {
      if (sku === "gone") throw new ProcedureError("SOLD_OUT", `there is no ${sku}`);
      if (sku === "bug") throw new Error("a secret");
      return { sku, total: quantity * 1.5 };
    },
    later: async (time) => {
      await Bun.sleep(time);
      if (time === 3) throw new Error("another secret");
      return `after ${time}`;
    },
    count: () => served,
  };

  async function start(): Promise<{ client: Client; server: Server; errors: string[] }> {
    const path = join(tmpdir(), `shm-typed-${process.pid}-${served++}.sock`);
    const errors: string[] = [];
    const error = (error: unknown, name: string) => errors.push(`${name}: ${(error as Error).message}`);
    const server = await serve({ path, ...implement(orders, handlers, { error }) });
    const client = await Client.connect(path);
    open.push(server, client);
    return { client, server, errors };
  }

  test("take and give values, also when many run at once", async () => {
    const { client } = await start();
    const { quote, later, count } = callerOf(orders, client);
    expect(await count()).toBe(served);
    const quotes = Array.from({ length: 300 }, (_, i) => quote({ sku: `sku ${i}`, quantity: i }));
    const waits = [9, 1, 5].map((time) => later(time));
    expect(await Promise.all(quotes)).toEqual(quotes.map((_, i) => ({ sku: `sku ${i}`, total: i * 1.5 })));
    expect(await Promise.all(waits)).toEqual(["after 9", "after 1", "after 5"]);
  });

  test("only show callers the errors that are meant for them", async () => {
    const { client, errors } = await start();
    const { quote, later } = callerOf(orders, client);
    const results = await Promise.allSettled([
      quote({ sku: "gone", quantity: 1 }),
      quote({ sku: "bug", quantity: 1 }),
      later(3),
    ]);
    expect(results).toMatchObject([
      { reason: { name: "ProcedureError", code: "SOLD_OUT", message: "there is no gone" } },
      { reason: { code: "INTERNAL", message: "quote failed" } },
      { reason: { code: "INTERNAL", message: "later failed" } },
    ]);
    expect(errors).toEqual(["quote: a secret", "later: another secret"]);
    // A value of the wrong type never leaves.
    await expect(quote({ sku: "a", quantity: -1 })).rejects.toThrow(RangeError);
    expect(await quote({ sku: "a", quantity: 2 })).toEqual({ sku: "a", total: 3 });
  });

  test("of another version are refused, and the others still work", async () => {
    const { client } = await start();
    const newer = contract({
      quote: { ...orders.signatures.quote, request: t.struct({ sku: t.string, quantity: t.u64 }) },
      count: orders.signatures.count,
    });
    const { quote, count } = callerOf(newer, client);
    await expect(quote({ sku: "a", quantity: 1n })).rejects.toMatchObject({ code: "UNKNOWN_PROCEDURE" });
    expect(await count()).toBe(served);
  });

  test("answer garbage with an error", async () => {
    const { client } = await start();
    const code = async (bytes: Uint8Array) => new TextDecoder().decode(await client.call(bytes));
    expect(await code(new Uint8Array(3))).toContain("UNKNOWN_PROCEDURE");
    const id = orders.procedures.find(({ name }) => name === "quote")!.id;
    expect(await code(new Uint8Array(Uint32Array.of(id, 99).buffer))).toContain("INVALID_REQUEST");
  });
});
