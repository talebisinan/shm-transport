import type { ByteReader, ByteWriter } from "./bytes.ts";
import { type Infer, t } from "./types.ts";

/** What a response starts with. */
export const Outcome = { Success: 0, Failure: 1 } as const;

const failure = t.struct({ code: t.string, message: t.string });

/**
 * An error that a handler throws for its caller to see, and that the call then rejects with. The callers of
 * other errors only learn that there was one, since those may say more than a caller should know.
 */
export class ProcedureError extends Error {
  override readonly name = "ProcedureError";

  constructor(
    /** Tells the caller's code what went wrong. The codes in `ProcedureError.Code` have a meaning already. */
    readonly code: string,
    message: string,
  ) {
    super(message);
  }

  static readonly Code = {
    /** The server has no procedure with this name and these types. */
    Unknown: "UNKNOWN_PROCEDURE",
    /** The request's bytes aren't of its type. */
    InvalidRequest: "INVALID_REQUEST",
    /** The handler failed. The server's `error` option has the details. */
    Internal: "INTERNAL",
  } as const;
}

export function writeFailure(to: ByteWriter, error: ProcedureError): void {
  to.u8(Outcome.Failure);
  failure.write(to, error);
}

export function readFailure(from: ByteReader): ProcedureError {
  const { code, message }: Infer<typeof failure> = failure.read(from);
  return new ProcedureError(code, message);
}
