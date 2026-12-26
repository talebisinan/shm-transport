/** One of several processes that serve the same socket, for the tests. It answers with its process id. */
import { serve } from "../src/index.ts";

const pid = new TextEncoder().encode(String(process.pid));
const server = await serve({
  fd: 3,
  handler: async (request) => {
    await Bun.sleep(request.length);
    return pid;
  },
});
process.on("message", async () => {
  server.stopAccepting();
  process.send!("draining");
  while (server.clients > 0) await Bun.sleep(5);
  server.stop();
  process.disconnect?.();
});
process.send!("ready");
