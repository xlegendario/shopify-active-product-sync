/*
 * Run with: node --test closedSizes.test.mjs
 */
import test from "node:test";
import assert from "node:assert/strict";

import { planClosedSizes, syncClosedSizes } from "./closedSizes.js";

const row = (id, size, extra = {}) => ({ sku: "FZ5808-001", size, status: "active", shopify_variant_id: id, ...extra });
const liveSkus = new Set(["FZ5808-001"]);
const open = (size) => ({ sku: "FZ5808-001", size, status: "open", price: 200 });
const shut = (size) => ({ sku: "FZ5808-001", size, status: "closed", price: null });

test("no price or closed closes; own and custom prices and other styles are left alone", () => {
  const plan = planClosedSizes({
    liveSkus, rows: [open("42"), shut("46")],
    listings: [
      row("1", "42"), row("2", "46"), row("3", "38.5"),
      row("4", "47", { price_mode: "own" }), row("5", "47", { price_mode: "custom", custom_price: 90 }),
      row("6", "48", { status: "inactive" }), row("7", "39", { sku: "OTHER-1" })
    ],
    closedBefore: ["1", "7", "2"]
  });

  assert.deepEqual(plan.close, ["3"]);
  // 1 has a price again; 7 belongs to a style this run did not look at.
  assert.deepEqual(plan.reopen, ["1"]);
});

test("a market source that is down closes nothing", () => {
  const listings = Array.from({ length: 600 }, (_, i) => row(String(i + 1), String(i)));
  const plan = planClosedSizes({ liveSkus, listings, rows: listings.slice(0, 500).map((l) => open(l.size)) });

  assert.equal(plan.tooMany, true);
  assert.deepEqual(plan.close, []);
});

test("closes, remembers, opens again; a size the store switched off itself stays off", async () => {
  const policy = { 1: "CONTINUE", 2: "DENY", 3: "CONTINUE" };
  const graphql = async (query, vars) => {
    if (query.includes("query policies")) {
      return { nodes: vars.ids.map((id) => { const n = id.split("/").pop(); return policy[n] ? { id, inventoryPolicy: policy[n], product: { id: "p" } } : null; }) };
    }
    for (const v of vars.variants) policy[v.id.split("/").pop()] = v.inventoryPolicy;
    return { productVariantsBulkUpdate: { userErrors: [] } };
  };
  let saved = [];
  const store = { load: async () => saved, save: async (v) => { saved = v; } };
  const listings = [row("1", "46"), row("2", "47"), row("3", "42")];
  const run = (rows, apply = true) => syncClosedSizes({ graphql, listings, liveSkus, rows, store, apply });

  assert.equal((await run([open("42")], false)).toClose, 1);
  assert.equal(policy[1], "CONTINUE");

  await run([open("42")]);
  assert.deepEqual(policy, { 1: "DENY", 2: "DENY", 3: "CONTINUE" });
  assert.deepEqual(saved, ["1"]);

  await run([open("42"), open("46"), open("47")]);
  assert.deepEqual(policy, { 1: "CONTINUE", 2: "DENY", 3: "CONTINUE" });
  assert.deepEqual(saved, []);
});
