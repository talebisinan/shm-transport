import type { Client } from "../client.ts";
import { ByteReader, ByteWriter } from "./bytes.ts";
import type { Contract, Procedure, RequestOf, ResponseOf, Signatures } from "./contract.ts";
import { Outcome, readFailure } from "./outcome.ts";

/** One function for each procedure of a contract. */
export type Caller<S extends Signatures> = {
  readonly [Name in keyof S]: (request: RequestOf<S[Name]>) => Promise<ResponseOf<S[Name]>>;
};

/**
 * Makes functions that call a server's procedures. They reject with a `ProcedureError` if the server says that
 * the procedure failed, and otherwise as `Client.call` does. Several callers can share a client.
 */
export function callerOf<S extends Signatures>({ procedures }: Contract<S>, client: Client): Caller<S> {
  const reader = new ByteReader();
  const writer = new ByteWriter();
  const caller = ({ id, request, response }: Procedure) => {
    const read = (bytes: Uint8Array): unknown => {
      reader.reset(bytes);
      if (reader.u8() !== Outcome.Success) throw readFailure(reader);
      const value = response.read(reader);
      reader.end();
      return value;
    };
    // It is async so that a value of the wrong type rejects, as every other failure does.
    return async (value: unknown): Promise<unknown> => {
      writer.reset();
      writer.u32(id);
      request.write(writer, value);
      return client.call(writer.written(), read);
    };
  };
  return Object.fromEntries(procedures.map((each) => [each.name, caller(each)])) as unknown as Caller<S>;
}
