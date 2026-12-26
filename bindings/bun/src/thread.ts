/** What each thread of `serveOnThreads` runs. */
import type { Failure, FromThread, ServiceFactory, ToThread } from "./parallel.ts";
import { discardTicket, type Server, type Service, serveTicket } from "./server.ts";

declare const self: Worker;

let server: Server | undefined;
let isStopped = false;

const describe = (error: unknown): Failure =>
  error instanceof Error
    ? { message: `${error.message}`, stack: `${error.stack}` }
    : { message: String(error) };

const send = (message: FromThread) => postMessage(message);

self.addEventListener("message", ({ data }: MessageEvent<ToThread>) => {
  if (data.type === "start") void start(data);
  else stop();
});

async function start({ thread, service: module, ticket }: ToThread & { type: "start" }): Promise<void> {
  let service: Service;
  try {
    const { default: createService } = (await import(module)) as { default: ServiceFactory };
    service = await createService(thread);
  } catch (error) {
    discardTicket(ticket);
    send({ type: "ended", failure: describe(error) });
    return;
  }
  try {
    server = await serveTicket(ticket, service);
  } catch (error) {
    send({ type: "ended", failure: describe(error) });
    return;
  }
  if (isStopped) stop();
  else send({ type: "started" });
}

function stop(): void {
  isStopped = true;
  if (!server) return;
  server.stop();
  send({ type: "ended" });
}
