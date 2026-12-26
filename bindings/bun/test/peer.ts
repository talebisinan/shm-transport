/** A process for the tests: `peer.ts server|client PATH`. */
import { Client, serve } from "../src/index.ts";

const [role, path] = process.argv.slice(2) as [string, string];
if (role === "server") {
  await serve({
    path,
    capacity: 4096,
    handler: async (request) => {
      if (request.length === 13) await Bun.sleep(60_000);
      return request.toReversed();
    },
  });
  console.log("READY");
} else {
  const client = await Client.connect(path);
  await client.call(new Uint8Array(10));
  console.log("READY");
  for (;;) await client.call(new Uint8Array(3000));
}
