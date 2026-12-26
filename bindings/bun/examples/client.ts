import { Client, callerOf } from "../src/index.ts";
import { orders, PATH } from "./contract.ts";

using client = await Client.connect(PATH);
const { quote } = callerOf(orders, client);
const { total, currency } = await quote({ sku: "A-1", quantity: 3 });
console.log(`${total} ${currency}`);
