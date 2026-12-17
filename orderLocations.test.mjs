import test from "node:test";
import assert from "node:assert/strict";
import { readOrderLocations } from "./orderLocations.js";

const node = (name) => ({
  name, createdAt: "2026-12-01T00:00:00Z", lineItems: { nodes: [] }, fulfillments: [],
  fulfillmentOrders: { nodes: [{ status: "CLOSED", assignedLocation: { name: "Ours", location: { id: "gid://1" } }, lineItems: { nodes: [] } }] }
});

test("every page is read, with the location of each order", async () => {
  const pages = [
    { orders: { pageInfo: { hasNextPage: true, endCursor: "a" }, nodes: [node("#1")] } },
    { orders: { pageInfo: { hasNextPage: false }, nodes: [node("#2")] } }
  ];
  const found = await readOrderLocations({ graphql: async () => pages.shift(), since: "2026-11-20" });

  assert.deepEqual(found.map((o) => [o.order, o.assigned[0].location]), [["#1", "Ours"], ["#2", "Ours"]]);
});

test("a date that is not one is refused", async () => {
  await assert.rejects(readOrderLocations({ graphql: async () => ({}), since: "x" }));
});
