import { Status } from "./status.ts";

export type TransportErrorCode =
  | "CONNECT_FAILED"
  | "LISTEN_FAILED"
  | "DISCONNECTED"
  | "MESSAGE_TOO_LARGE"
  | "CORRUPTED"
  | "CLOSED"
  | "FAILED";

const MESSAGES = {
  DISCONNECTED: "the peer disconnected",
  MESSAGE_TOO_LARGE: "the message is too large for the connection",
  CORRUPTED: "the peer broke the protocol",
  CLOSED: "this end is closed",
  FAILED: "a system call failed",
} satisfies Partial<Record<TransportErrorCode, string>>;

/** Why an operation on a client or a server failed. */
export class TransportError extends Error {
  override readonly name = "TransportError";

  constructor(
    readonly code: TransportErrorCode,
    message: string,
  ) {
    super(message);
  }

  static of(code: keyof typeof MESSAGES): TransportError {
    return new TransportError(code, MESSAGES[code]);
  }

  /** The error for a negative result of a native function. */
  static ofStatus(status: number): TransportError {
    switch (status) {
      case Status.Disconnected:
        return TransportError.of("DISCONNECTED");
      case Status.TooLarge:
        return TransportError.of("MESSAGE_TOO_LARGE");
      case Status.Corrupted:
        return TransportError.of("CORRUPTED");
      case Status.Closed:
        return TransportError.of("CLOSED");
      default:
        return TransportError.of("FAILED");
    }
  }
}
