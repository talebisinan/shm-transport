/**
 * Types of values that two programs agree on. The format is Borsh (https://borsh.io), which has libraries for
 * other languages, such as `borsh` for Rust. It has no field names or tags, so both sides need the same types.
 */
import { type ByteReader, type ByteWriter, FormatError } from "./bytes.ts";

export interface Type<T> {
  /** Describes the format in full, so that two types with equal descriptions fit each other. */
  readonly description: string;
  /** The fewest bytes that a value takes. */
  readonly minSize: number;
  /** Writes a value. Throws a `TypeError` or `RangeError` if the value isn't of this type. */
  write(to: ByteWriter, value: T): void;
  /** Reads a value. Throws a `FormatError` if the bytes aren't of this type. */
  read(from: ByteReader): T;
}

/** The TypeScript type of a `Type`'s values. */
export type Infer<Of> = Of extends Type<infer T> ? T : never;

type Fields = Readonly<Record<string, Type<unknown>>>;
type InferFields<F extends Fields> = { readonly [Name in keyof F]: Infer<F[Name]> };

/** A value of one of several kinds, with the kind's name in `type`. */
type InferUnion<Kinds extends Readonly<Record<string, Fields>>> = {
  [Kind in keyof Kinds]: { readonly type: Kind } & InferFields<Kinds[Kind]>;
}[keyof Kinds];

function integer(
  description: string,
  minSize: number,
  [least, most]: readonly [number, number],
  write: (to: ByteWriter, value: number) => void,
  read: (from: ByteReader) => number,
): Type<number> {
  return {
    description,
    minSize,
    write(to, value) {
      if (!Number.isInteger(value) || value < least || value > most) {
        throw new RangeError(`${String(value)} isn't ${description}`);
      }
      write(to, value);
    },
    read,
  };
}

function bigInteger(
  description: string,
  [least, most]: readonly [bigint, bigint],
  read: (from: ByteReader) => bigint,
): Type<bigint> {
  return {
    description,
    minSize: 8,
    write(to, value) {
      if (typeof value !== "bigint" || value < least || value > most) {
        throw new RangeError(`${String(value)} isn't ${description}`);
      }
      to.u64(BigInt.asUintN(64, value));
    },
    read,
  };
}

const u8 = integer(
  "u8",
  1,
  [0, 0xff],
  (to, value) => to.u8(value),
  (from) => from.u8(),
);
const u16 = integer(
  "u16",
  2,
  [0, 0xffff],
  (to, value) => to.u16(value),
  (from) => from.u16(),
);
const u32 = integer(
  "u32",
  4,
  [0, 0xffff_ffff],
  (to, value) => to.u32(value),
  (from) => from.u32(),
);
const i32 = integer(
  "i32",
  4,
  [-(2 ** 31), 2 ** 31 - 1],
  (to, value) => to.u32(value),
  (from) => from.u32() | 0,
);
const u64 = bigInteger("u64", [0n, 2n ** 64n - 1n], (from) => from.u64());
const i64 = bigInteger("i64", [-(2n ** 63n), 2n ** 63n - 1n], (from) => BigInt.asIntN(64, from.u64()));

/** Any number but NaN, which Borsh doesn't allow. */
const f64: Type<number> = {
  description: "f64",
  minSize: 8,
  write(to, value) {
    if (typeof value !== "number" || Number.isNaN(value)) throw new RangeError(`${String(value)} isn't f64`);
    to.f64(value);
  },
  read(from) {
    const value = from.f64();
    if (Number.isNaN(value)) throw new FormatError("a number that is NaN");
    return value;
  },
};

const bool: Type<boolean> = {
  description: "bool",
  minSize: 1,
  write(to, value) {
    if (typeof value !== "boolean") throw new TypeError(`${String(value)} isn't bool`);
    to.u8(value ? 1 : 0);
  },
  read: (from) => readIndex(from, 2) === 1,
};

const string: Type<string> = {
  description: "string",
  minSize: 4,
  write(to, value) {
    if (typeof value !== "string") throw new TypeError(`${String(value)} isn't string`);
    to.text(value);
  },
  read: (from) => from.text(),
};

const bytes: Type<Uint8Array> = {
  description: "bytes",
  minSize: 4,
  write(to, value) {
    if (!(value instanceof Uint8Array)) throw new TypeError(`${String(value)} isn't bytes`);
    to.bytes(value);
  },
  read: (from) => from.bytes(),
};

/** No value, for a request or response that has nothing to say. */
const nothing: Type<void> = { description: "nothing", minSize: 0, write() {}, read() {} };

/** A value of the type, or null. */
function nullable<T>(type: Type<T>): Type<T | null> {
  return {
    description: `nullable(${type.description})`,
    minSize: 1,
    write(to, value) {
      to.u8(value === null ? 0 : 1);
      if (value !== null) type.write(to, value);
    },
    read: (from) => (readIndex(from, 2) === 0 ? null : type.read(from)),
  };
}

function array<T>(type: Type<T>): Type<readonly T[]> {
  // Otherwise a short message could claim billions of them.
  if (type.minSize === 0)
    throw new TypeError(`an array can't hold ${type.description}, which takes no bytes`);
  return {
    description: `array(${type.description})`,
    minSize: 4,
    write(to, value) {
      if (!Array.isArray(value)) throw new TypeError(`${String(value)} isn't an array`);
      to.u32(value.length);
      for (const item of value) type.write(to, item);
    },
    read(from) {
      const length = from.u32();
      if (length * type.minSize > from.remaining) throw new FormatError("the message ends early");
      const items: T[] = [];
      for (let i = 0; i < length; i++) items.push(type.read(from));
      return items;
    },
  };
}

function struct<F extends Fields>(fields: F): Type<InferFields<F>> {
  return compile<InferFields<F>>(fields);
}

/** One of these texts, which takes one byte. */
function choice<const Options extends readonly string[]>(...options: Options): Type<Options[number]> {
  const indices = indexOf(options);
  return {
    description: `choice(${options.map((option) => JSON.stringify(option)).join()})`,
    minSize: 1,
    write(to, value) {
      const index = indices.get(value);
      if (index === undefined) throw new TypeError(`${String(value)} isn't one of ${options.join(", ")}`);
      to.u8(index);
    },
    read: (from) => options[readIndex(from, options.length)]!,
  };
}

/** A value of one of several kinds, such as an event. Each has its own fields, and its name in `type`. */
function union<const Kinds extends Readonly<Record<string, Fields>>>(kinds: Kinds): Type<InferUnion<Kinds>> {
  const names = Object.keys(kinds);
  const indices = indexOf(names);
  const types = names.map((name) => {
    if ("type" in kinds[name]!) throw new TypeError(`the kind ${name} can't have a field called type`);
    return compile<InferUnion<Kinds>>(kinds[name]!, name);
  });
  const described = names.map((name, i) => `${JSON.stringify(name)}:${types[i]!.description}`);
  return {
    description: `union(${described.join()})`,
    minSize: 1,
    write(to, value) {
      const index = indices.get(value.type as string);
      if (index === undefined) throw new TypeError(`${String(value.type)} isn't one of ${names.join(", ")}`);
      to.u8(index);
      types[index]!.write(to, value);
    },
    read: (from) => types[readIndex(from, types.length)]!.read(from),
  };
}

export const t = {
  u8,
  u16,
  u32,
  i32,
  u64,
  i64,
  f64,
  bool,
  string,
  bytes,
  nothing,
  nullable,
  array,
  struct,
  choice,
  union,
} as const;

function indexOf(names: readonly string[]): ReadonlyMap<string, number> {
  const indices = new Map(names.map((name, i) => [name, i]));
  if (names.length === 0 || names.length > 256 || indices.size < names.length) {
    throw new TypeError("there have to be from 1 to 256 names, all different");
  }
  return indices;
}

function readIndex(from: ByteReader, count: number): number {
  const index = from.u8();
  if (index >= count) throw new FormatError(`${index} where the most is ${count - 1}`);
  return index;
}

/**
 * Makes the type of an object with these fields, and with `kind` in `type` if that is given.
 *
 * It generates code that names each field, which is several times as fast as a loop over them. Names only get
 * into the code as string literals.
 */
function compile<T>(fields: Fields, kind?: string): Type<T> {
  const names = Object.keys(fields);
  if (names.includes("__proto__")) throw new TypeError("a field can't be called __proto__");
  const types = names.map((name) => fields[name]!);
  const literals = names.map((name) => JSON.stringify(name));
  const writes = literals.map((name, i) => `t${i}.write(to, value[${name}]);`);
  const reads = literals.map((name, i) => `${name}: t${i}.read(from),`);
  if (kind !== undefined) reads.unshift(`"type": ${JSON.stringify(kind)},`);
  const make = new Function(
    ...types.map((_, i) => `t${i}`),
    `return {
      write(to, value) { ${writes.join(" ")} },
      read(from) { return { ${reads.join(" ")} }; },
    };`,
  );
  return {
    description: `struct(${literals.map((name, i) => `${name}:${types[i]!.description}`).join()})`,
    minSize: types.reduce((sum, type) => sum + type.minSize, 0),
    ...(make(...types) as Pick<Type<T>, "write" | "read">),
  };
}
