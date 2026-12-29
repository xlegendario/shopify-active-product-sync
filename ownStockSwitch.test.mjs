/*
 * Run with: node --test ownStockSwitch.test.mjs
 */
import test from "node:test";
import assert from "node:assert/strict";

import { clearVirtualStock, removeLightning, syncFastTag, withoutLightning } from "./ownStockSwitch.js";

test("the lightning comes out of a size name", () => {
  assert.equal(withoutLightning("42 ⚡"), "42");
  assert.equal(withoutLightning("⚡️ 36 2/3"), "36 2/3");
  assert.equal(withoutLightning("44"), "44");
});

test("removeLightning skips a value that would clash with another", async () => {
  const graphql = async () => ({ products: { pageInfo: { hasNextPage: false }, nodes: [{
    id: "gid://shopify/Product/1", title: "Dunk", options: [{ id: "o1", name: "Maat", optionValues: [
      { id: "a", name: "42 ⚡" }, { id: "b", name: "42" }, { id: "c", name: "43 ⚡" }
    ] }]
  }] } });
  const report = await removeLightning({ graphql });
  assert.equal(report.values, 1);
  assert.deepEqual(report.sample[0].update, [{ id: "c", name: "43" }]);
  assert.equal(report.clashCount, 1);
});

test("clear: dry run counts the virtual stock and the variants to put on continue, sizes without a SKU left alone", async () => {
  const graphql = async () => ({ productVariants: { pageInfo: { hasNextPage: false }, nodes: [
    { id: "gid://shopify/ProductVariant/1", product: { id: "gid://shopify/Product/9" }, sku: "DD1391-100", inventoryPolicy: "DENY",
      inventoryItem: { id: "gid://shopify/InventoryItem/1", tracked: true, inventoryLevels: { nodes: [
        { location: { id: "gid://shopify/Location/5" }, quantities: [{ quantity: 3 }] },
        { location: { id: "gid://shopify/Location/6" }, quantities: [{ quantity: 1 }] }
      ] } } },
    { id: "gid://shopify/ProductVariant/2", product: { id: "gid://shopify/Product/9" }, sku: "DD1391-100", inventoryPolicy: "CONTINUE",
      inventoryItem: { id: "gid://shopify/InventoryItem/2", tracked: true, inventoryLevels: { nodes: [] } } },
    { id: "gid://shopify/ProductVariant/3", product: { id: "gid://shopify/Product/8" }, sku: "", inventoryPolicy: "DENY",
      inventoryItem: { id: "gid://shopify/InventoryItem/3", tracked: true, inventoryLevels: { nodes: [
        { location: { id: "gid://shopify/Location/5" }, quantities: [{ quantity: 4 }] }
      ] } } }
  ] } });
  const report = await clearVirtualStock({ graphql, location: "5", log: { log() {} } });
  assert.deepEqual(report, { dryRun: true, variants: 2, withoutSku: 1, zeroed: 1, pieces: 3, toContinue: 1 });
});

test("the fast tag goes on stocked products and off the rest", async () => {
  const graphql = async (_q, vars) => ({ products: { pageInfo: { hasNextPage: false }, nodes:
    vars.query.startsWith("inventory") ? [{ id: "p1" }, { id: "p2" }] : [{ id: "p2" }, { id: "p3" }] } });
  assert.deepEqual(await syncFastTag({ graphql }), { dryRun: true, inStock: 2, tagged: 2, add: 1, remove: 1 });
});

test("clear: a size already sold out stays closed, a negative count goes to 0", async () => {
  const size = (id, policy, quantity) => ({
    id: `gid://shopify/ProductVariant/${id}`, product: { id: "gid://shopify/Product/9" }, sku: `DD1391-100-${id}`, inventoryPolicy: policy,
    inventoryItem: { id: `gid://shopify/InventoryItem/${id}`, tracked: true, inventoryLevels: { nodes: [{ location: { id: "gid://shopify/Location/5" }, quantities: [{ quantity }] }] } }
  });
  const writes = [];
  const graphql = async (query, vars) => {
    if (query.includes("mutation")) { writes.push(vars); return {}; }
    return { productVariants: { pageInfo: { hasNextPage: false }, nodes: [size(1, "DENY", 0), size(2, "CONTINUE", -1), size(3, "DENY", 2)] } };
  };
  await clearVirtualStock({ graphql, location: "5", apply: true, log: { log() {} } });
  assert.deepEqual(writes[0].variants, [{ id: "gid://shopify/ProductVariant/3", inventoryPolicy: "CONTINUE" }]);
  assert.deepEqual(writes[1].input.quantities.map((q) => [q.inventoryItemId.split("/").pop(), q.quantity]), [["2", 0], ["3", 0]]);
});
