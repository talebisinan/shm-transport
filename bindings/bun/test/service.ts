/** The service of the tests of `serveOnThreads`. The request's text says what to do. */
import type { ServiceFactory } from "../src/index.ts";

let requests = 0;

const createService: ServiceFactory = async (thread) => {
  if (thread === Number(process.env.FAILING_THREAD)) throw new Error("no service");
  await Bun.sleep(1);
  return {
    handler: async (request) => {
      switch (new TextDecoder().decode(request)) {
        case "block":
          Bun.sleepSync(300);
          break;
        case "throw":
          setTimeout(() => {
            throw new Error("uncaught");
          });
          await Bun.sleep(60_000);
          break;
        case "exit":
          process.exit(3);
      }
      return Uint8Array.of(thread, ++requests);
    },
  };
};
export default createService;
