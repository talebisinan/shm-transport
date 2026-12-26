/** The Node-API module of `native/src`, which says what each function does. */
import { createRequire } from "node:module";
import { join } from "node:path";
import { TransportError, type TransportErrorCode } from "./errors.ts";

/** Sends an outbox and fills an inbox. It gives how many messages came, or a negative `Status`. */
export type Exchange = () => number;

/** What both ends of a connection have. */
export interface NativeEnd {
  exchange(): Exchange;
  outbox(): ArrayBuffer;
  inbox(): ArrayBuffer;
}

export interface NativeConnection extends NativeEnd {
  maxMessage(): number;
  socket(): number;
  prepareToSleep(needsRoom: boolean): boolean;
  wake(): void;
  close(): void;
}

export interface NativeListener {
  socket(): number;
  listen(threads: number, capacity: number, maxClients: number, concurrency: number): number[];
  close(): void;
}

export interface NativeServer extends NativeEnd {
  arrivals(): number;
  accept(): { client: number; socket: number } | null;
  stopAccepting(): void;
  leave(client: number): void;
  dropClient(client: number): void;
  prepareToSleep(): boolean;
  wake(): void;
}

interface NativeModule {
  connect(path: string, timeout: number): Promise<NativeConnection>;
  readonly NativeListener: {
    bind(path: string): NativeListener;
    inherit(descriptor: number): NativeListener;
  };
  readonly NativeServer: { open(part: number): NativeServer };
  closePart(part: number): void;
  pin(processor: number): boolean;
}

const MODULE = process.env.SHM_TRANSPORT_LIBRARY ?? join(import.meta.dir, "../lib/shm_transport_bun.node");

export const native = createRequire(import.meta.url)(MODULE) as NativeModule;

/** The error for one that a native function threw. */
export function failure(code: TransportErrorCode, error: unknown): TransportError {
  return new TransportError(code, error instanceof Error ? error.message : String(error));
}
