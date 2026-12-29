/*
 * The whole consignment run for a store with the supplier network on, against
 * a made-up shop. Run with: node --test supplierNetworkRun.test.mjs
 */
import test from "node:test";
import assert from "node:assert/strict";

import { runConsignmentForMerchant } from "./consignmentRun.js";

const MAIN = "gid://shopify/Location/1";
const PARTNER = "gid://shopify/Location/2";
const page = (product, sku, sizes, extra = {}) => ({
  id: `gid://shopify/Product/${product}`, status: "ACTIVE", tags: [], ...extra,
  variants: { nodes: sizes.map(([size, total]) => ({
    id: `gid://shopify/ProductVariant/${product}${size}`, sku, price: "150", inventoryQuantity: total,
    selectedOptions: [{ name: "Maat", value: size }], inventoryItem: { id: `gid://shopify/InventoryItem/${product}${size}` }, delivery: null
  })) }
});

function shop(writes) {
  return async (query, variables) => {
    if (/^\s*mutation/.test(query)) { writes.push({ query, variables }); return {}; }
    if (/locations\(first/.test(query)) return { locations: { nodes: [MAIN, PARTNER, "gid://shopify/Location/3"].map((id) => ({ id, isActive: true })) } };
    if (/query Catalogue/.test(query)) return { products: { nodes: [page(1, "AA1111-100", [["41", 1], ["42", 0], ["43", 0], ["44", 0]])], pageInfo: { hasNextPage: false } } };
    if (variables?.id === MAIN || variables?.id === PARTNER) return { location: { inventoryLevels: { nodes: [], pageInfo: { hasNextPage: false } } } };
    return {};
  };
}

const row = (size, extra = {}) => ({ id: "r" + size, sku: "AA1111-100", size, vat_type: "VAT0", selling_price_suggested: 100, quantity: 1, seller_id: "SE-1", product_name: "Shoe", brand: "Nike", ...extra });
const net = (size) => row(size, { id: "n" + size, seller_id: "supplier-network", fixed_store_price: 110, selling_price_suggested: 110, lead_time_days: 6 });

async function run(fields, writes = [], slowStock = []) {
  const realFetch = globalThis.fetch;
  globalThis.fetch = async (url) => /storage/.test(String(url))
    ? new Response(JSON.stringify({ statusCode: "404", error: "not_found" }), { status: 400 })
    : new Response("[]", { status: 200 });
  try {
    return await runConsignmentForMerchant({
      merchant: { recordId: "rec1", name: "Test", fields: {
        "Client ID": "CL-1", "Shopify Location ID": "1", "Shopify Partner Location ID": "2", "Consignment Sync?": true, "Price Sync?": true,
        "Offer Method": "Percentage", "Offer Percentage": 0.05, "Margin Cap": 20, "VAT Rate": 0.21, ...fields
      } },
      graphql: shop(writes), stock: [row("42")], slowStock, ladders: new Map(), photos: new Map(),
      supabaseUrl: "https://db.test", supabaseKey: "k", apply: false, storeMargins: [{ from: 0, margin: 50 }], network: ["41", "42", "43", "44"].map(net)
    });
  } finally {
    globalThis.fetch = realFetch;
  }
}

test("on: each size from one place only, own first, then fast, then the network", async () => {
  const writes = [];
  const result = await run({ "Supplier Network?": true, "Auto Offer Accept?": true }, writes);

  assert.equal(result.error, undefined);
  assert.equal(result.partner.setQuantities, 2);
  assert.deepEqual([result.delivery.own, result.delivery.fast, result.delivery.network], [1, 1, 2]);
  assert.equal(writes.length, 0);
});

test("off: nothing of the network, no labels", async () => {
  const result = await run({ "Auto Offer Accept?": true });

  assert.equal(result.delivery, undefined);
  assert.ok(!result.partner?.setQuantities);
});

test("off, for a store that sells from stock only: labels stay, no slower stock goes in", async () => {
  const slow = [row("43", { id: "s43", lead_time_days: 5 })];
  const only = await run({ "Shopify Own Stock Location ID": "3" }, [], slow);

  assert.deepEqual([only.delivery.own, only.delivery.fast, only.delivery.network], [1, 1, 0]);
  assert.ok(!only.partner.setQuantities);
  // Genky: a Partner location without one of its own keeps getting the slower stock, without labels.
  const other = await run({}, [], slow);
  assert.equal(other.delivery, undefined);
  assert.equal(other.partner.setQuantities, 1);
});
