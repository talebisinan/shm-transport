/** What the server of `parallel.ts` does with each request, by `BENCH_HANDLER`. */
import type { ServiceFactory } from "../src/index.ts";

/** Stands in for a handler that computes something. */
function compute(nanoseconds: number): void {
  const end = Bun.nanoseconds() + nanoseconds;
  while (Bun.nanoseconds() < end) {}
}

const HANDLERS: Record<string, ServiceFactory> = {
  echo: () => ({ borrowRequests: true, handler: (request) => request }),
  compute: () => ({
    borrowRequests: true,
    handler: (request) => {
      compute(20_000);
      return request;
    },
  }),
  /** Stands in for a query of a database. */
  wait: () => ({
    handler: async (request) => {
      await Bun.sleep(2);
      return request;
    },
  }),
};

const createService: ServiceFactory = (thread) => HANDLERS[process.env.BENCH_HANDLER ?? "echo"]!(thread);
export default createService;
