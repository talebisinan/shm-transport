/** What the orders service offers. The server and the client both import it. */
import { contract, t } from "../src/index.ts";

export const PATH = "/tmp/orders.sock";

export const orders = contract({
  quote: {
    request: t.struct({ sku: t.string, quantity: t.u32 }),
    response: t.struct({ total: t.f64, currency: t.choice("EUR", "USD") }),
  },
});
