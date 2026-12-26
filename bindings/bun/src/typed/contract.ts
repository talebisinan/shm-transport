import type { Infer, Type } from "./types.ts";

/** What a procedure takes and gives. */
export interface Signature<Request = unknown, Response = unknown> {
  readonly request: Type<Request>;
  readonly response: Type<Response>;
}

export type Signatures = Readonly<Record<string, Signature>>;

export type RequestOf<S extends Signature> = Infer<S["request"]>;
export type ResponseOf<S extends Signature> = Infer<S["response"]>;

/** A procedure of a contract, with the number that stands for it in a message. */
export interface Procedure extends Signature {
  readonly name: string;
  /**
   * A hash of its name and types. If a client and a server have different ideas of a procedure, the server
   * doesn't know the client's, instead of misreading its bytes. Other procedures aren't affected.
   */
  readonly id: number;
}

/** The procedures that a server offers and a client calls. Both import the same one. */
export interface Contract<S extends Signatures = Signatures> {
  readonly signatures: S;
  readonly procedures: readonly Procedure[];
}

/**
 * Makes a contract:
 *
 *     export const orders = contract({
 *       quote: { request: t.struct({ sku: t.string, quantity: t.u32 }), response: t.f64 },
 *     });
 */
export function contract<S extends Signatures>(signatures: S): Contract<S> {
  const names = new Map<number, string>();
  const procedures = Object.entries(signatures).map(([name, { request, response }]) => {
    const id = hash(`${JSON.stringify(name)}(${request.description}):${response.description}`);
    const other = names.get(id);
    if (other !== undefined) throw new TypeError(`${name} and ${other} have the same hash, so rename one`);
    names.set(id, name);
    return { name, id, request, response };
  });
  return { signatures, procedures };
}

/** 32-bit FNV-1a over UTF-8, which is easy to repeat in another language. */
function hash(text: string): number {
  let hash = 0x811c9dc5;
  for (const byte of new TextEncoder().encode(text)) hash = Math.imul(hash ^ byte, 0x01000193);
  return hash >>> 0;
}
