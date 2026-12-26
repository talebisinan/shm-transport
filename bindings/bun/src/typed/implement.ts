import type { Service } from "../server.ts";
import { ByteReader, ByteWriter } from "./bytes.ts";
import type { Contract, Procedure, RequestOf, ResponseOf, Signatures } from "./contract.ts";
import { Outcome, ProcedureError, writeFailure } from "./outcome.ts";

/** One function for each procedure of a contract, which may be async. */
export type Handlers<S extends Signatures> = {
  readonly [Name in keyof S]: (
    request: RequestOf<S[Name]>,
  ) => ResponseOf<S[Name]> | Promise<ResponseOf<S[Name]>>;
};

export interface ImplementOptions {
  /** Takes errors that a handler didn't mean for its caller. By default they are printed. */
  readonly error?: (error: unknown, procedure: string) => void;
}

interface Implementation {
  readonly procedure: Procedure;
  readonly handler: (request: unknown) => unknown;
}

/** Makes a service for `serve` or `serveOnThreads` from functions that take and give values. */
export function implement<S extends Signatures>(
  { procedures }: Contract<S>,
  handlers: Handlers<S>,
  { error: report = (error) => console.error(error) }: ImplementOptions = {},
): Service {
  const implementations = new Map<number, Implementation>();
  for (const procedure of procedures) {
    const handler = handlers[procedure.name] as Implementation["handler"];
    implementations.set(procedure.id, { procedure, handler });
  }
  const reader = new ByteReader();
  const writer = new ByteWriter();

  const fail = (error: unknown, { name }: Procedure): Uint8Array => {
    if (!(error instanceof ProcedureError)) {
      report(error, name);
      error = new ProcedureError(ProcedureError.Code.Internal, `${name} failed`);
    }
    return refuse(error as ProcedureError);
  };
  const refuse = (error: ProcedureError): Uint8Array => {
    writer.reset();
    writeFailure(writer, error);
    return writer.written();
  };
  const succeed = (response: unknown, procedure: Procedure): Uint8Array => {
    try {
      writer.reset();
      writer.u8(Outcome.Success);
      procedure.response.write(writer, response);
      return writer.written();
    } catch (error) {
      return fail(error, procedure);
    }
  };

  return {
    // The request is read before the handler runs, so it doesn't need a copy of its bytes.
    borrowRequests: true,
    handler(bytes) {
      reader.reset(bytes);
      const implementation = reader.remaining >= 4 ? implementations.get(reader.u32()) : undefined;
      if (!implementation) {
        const message = "the server has no procedure with this name and these types";
        return refuse(new ProcedureError(ProcedureError.Code.Unknown, message));
      }
      const { procedure, handler } = implementation;
      let request: unknown;
      try {
        request = procedure.request.read(reader);
        reader.end();
      } catch (error) {
        return refuse(new ProcedureError(ProcedureError.Code.InvalidRequest, (error as Error).message));
      }
      try {
        const response = handler(request);
        if (!isThenable(response)) return succeed(response, procedure);
        // Another response may be written before the server takes this one, so it needs a copy.
        return Promise.resolve(response).then(
          (response) => succeed(response, procedure).slice(),
          (error) => fail(error, procedure).slice(),
        );
      } catch (error) {
        return fail(error, procedure);
      }
    },
  };
}

/** Some libraries' queries can be awaited, but aren't a `Promise`. */
function isThenable(value: unknown): value is PromiseLike<unknown> {
  return typeof (value as PromiseLike<unknown> | null | undefined)?.then === "function";
}
