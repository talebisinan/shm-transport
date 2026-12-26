import type { Socket, SocketHandler } from "bun";

/** Has Bun's event loop watch an open socket. `Bun.connect` takes this, but its declared type leaves it out. */
function adopt(descriptor: number, socket: SocketHandler): Promise<Socket> {
  const options: Bun.FdSocketOptions = { fd: descriptor, socket };
  return Bun.connect(options as unknown as Bun.TCPSocketConnectOptions);
}

export interface DoorbellEvents {
  /** The peer did something that this end may be waiting for. */
  rung(): void;
  /** The peer closed its end or died. This isn't called after `Doorbell.close`. */
  ended(): void;
}

/** Watches a socket whose bytes mean nothing but that they came. It owns the descriptor. */
export class Doorbell {
  #socket: Socket | undefined;
  #isClosed = false;

  private constructor() {}

  static async watch(descriptor: number, events: DoorbellEvents): Promise<Doorbell> {
    const doorbell = new Doorbell();
    const end = () => {
      if (doorbell.#isClosed) return;
      doorbell.close();
      events.ended();
    };
    const socket = await adopt(descriptor, {
      data: () => {
        if (!doorbell.#isClosed) events.rung();
      },
      end,
      close: end,
      error: end,
    });
    if (doorbell.#isClosed) socket.terminate();
    else doorbell.#socket = socket;
    return doorbell;
  }

  close(): void {
    this.#isClosed = true;
    this.#socket?.terminate();
    this.#socket = undefined;
  }
}
