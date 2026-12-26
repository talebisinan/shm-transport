import { failure, type NativeListener, native } from "./native.ts";

/** Where a server gets its clients from. */
export type Address =
  /** Where to listen. Containers can share it through a volume, whose permissions decide who may connect. */
  | { readonly path: string; readonly fd?: undefined }
  /**
   * The descriptor of a listening socket, from a process that called `bindListener`. Other processes may serve
   * the same socket. The server uses a duplicate, so the descriptor stays with the caller.
   */
  | { readonly fd: number; readonly path?: undefined };

/** A socket that listens, but accepts no clients by itself. */
export interface BoundListener extends Disposable {
  /** The socket's descriptor, which is open until `close`. */
  readonly fd: number;
  /** Closes this process's end, and removes the path. Those who serve the socket keep their clients. */
  close(): void;
}

/**
 * Listens at a path for other processes, which serve it with `serve({ fd })`. Clients that connect while none
 * of them runs wait for the next one.
 *
 * The path has to be free, or left over from a process that died. Pass the descriptor on through `stdio`:
 *
 *     const listener = bindListener(path);
 *     Bun.spawn(["bun", "worker.ts"], { stdio: ["inherit", "inherit", "inherit", listener.fd] });
 *     // In worker.ts
 *     await serve({ fd: 3, handler });
 */
export function bindListener(path: string): BoundListener {
  const listener = openListener({ path });
  const close = () => listener.close();
  return { fd: listener.socket(), close, [Symbol.dispose]: close };
}

/** The native listener of an address. The caller closes it. */
export function openListener({ path, fd }: Address): NativeListener {
  const { NativeListener } = native;
  try {
    return path === undefined ? NativeListener.inherit(fd) : NativeListener.bind(path);
  } catch (error) {
    throw failure("LISTEN_FAILED", error);
  }
}
