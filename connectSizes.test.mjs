import test from "node:test";
import assert from "node:assert/strict";

import { createShopifyWriter } from "./shopifyWriter.js";

const items = (n) => Array.from({ length: n }, (_, i) => ({ inventoryItemId: String(i + 1), sku: "A", size: String(i) }));

function shop({ bad = null, breakBatches = false } = {}) {
  const calls = { batch: 0, single: 0, connected: new Set(), tracked: new Set() };

  const graphql = async (query, v) => {
    if (query.includes("query tracked")) {
      return { nodes: v.ids.map((id) => ({ id, tracked: Number(id.split("/").pop()) % 2 === 0 })) };
    }
    if (query.includes("mutation connect")) {
      calls.batch += 1;
      if (breakBatches) throw new Error("down");
      const answer = {};
      for (const [, key, field, n] of query.matchAll(/([ta]\d+): (\w+)\([^$]*\$i(\d+)/g)) {
        const id = v[`i${n}`];
        const wrong = id === bad && field === "inventoryActivate";
        answer[key] = { userErrors: wrong ? [{ message: "no" }] : [] };
        if (!wrong) (field === "inventoryActivate" ? calls.connected : calls.tracked).add(id);
      }
      return answer;
    }
    calls.single += 1;
    if (query.includes("mutation track")) return { inventoryItemUpdate: { userErrors: [] } };
    if (v.inventoryItemId === bad) return { inventoryActivate: { userErrors: [{ message: "no" }] } };
    calls.connected.add(v.inventoryItemId);
    return { inventoryActivate: { userErrors: [] } };
  };

  return { calls, writer: createShopifyWriter({ graphql, locationId: "9", apply: true }) };
}

test("sizes are connected twenty to a call, and only untracked ones are tracked", async () => {
  const { calls, writer } = shop();
  await writer.activateAtOurLocation(items(45));
  assert.deepEqual([calls.batch, calls.single, calls.connected.size, calls.tracked.size], [3, 0, 45, 23]);
});

test("one refused size is tried alone and costs the others nothing", async () => {
  const { calls, writer } = shop({ bad: "gid://shopify/InventoryItem/3" });
  await writer.activateAtOurLocation(items(20));
  assert.deepEqual([calls.batch, calls.single, calls.connected.size], [1, 2, 19]);
});

test("a failed batch falls back to one by one", async () => {
  const { calls, writer } = shop({ breakBatches: true });
  await writer.activateAtOurLocation(items(5));
  assert.deepEqual([calls.single, calls.connected.size], [10, 5]);
});
