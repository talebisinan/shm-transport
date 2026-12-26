/** Start it with `bun examples/server.ts`, and then `bun examples/client.ts`. */
import { implement, ProcedureError, serve } from "../src/index.ts";
import { orders, PATH } from "./contract.ts";

const PRICES: Record<string, number> = { "A-1": 12.5 };

await serve({
  path: PATH,
  ...implement(orders, {
    quote: async ({ sku, quantity }) => {
      const price = PRICES[sku];
      if (price === undefined) throw new ProcedureError("UNKNOWN_SKU", `There is no ${sku}`);
      return { total: price * quantity, currency: "EUR" };
    },
  }),
});
console.log(`Listening at ${PATH}`);
