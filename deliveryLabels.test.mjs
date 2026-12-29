/*
 * Run with: node --test deliveryLabels.test.mjs
 */
import test from "node:test";
import assert from "node:assert/strict";

import { planDrafts, planLabels, stylesGone, syncDelivery } from "./deliveryLabels.js";

const row = (product, sku, size, extra = {}) => ({
  productId: "gid://shopify/Product/" + product, sku, size, variantId: `gid://shopify/ProductVariant/${product}${size}`, productStatus: "ACTIVE", productTags: [], ...extra
});
const now = new Date("2026-12-29T08:00:00Z");
const daysAgo = (n) => new Date(now - n * 86400000).toISOString();

test("own before fast before network, and the tag only on own pairs", () => {
  const catalogue = [
    row(1, "A-1", "41"), row(1, "A-1", "42"), row(1, "A-1", "43", { deliveryLabel: "network" }), row(1, "A-1", "44"),
    row(2, "B-1", "42", { productTags: ["Snelle levering"] })
  ];
  const plan = planLabels({
    catalogue, theirStock: new Map([[catalogue[0].variantId, 1]]),
    fast: [{ sku: "A-1", size: "41" }, { sku: "A-1", size: "42" }, { sku: "B-1", size: "42" }],
    network: [{ sku: "A-1", size: "43" }]
  });

  assert.deepEqual(plan.set.map((c) => c.value), ["own", "fast", "fast"]);
  assert.deepEqual(plan.tag, ["gid://shopify/Product/1"]);
  assert.deepEqual(plan.untag, ["gid://shopify/Product/2"]);
});

const page = (id, extra = {}) => ({ id: "gid://shopify/Product/" + id, sku: "S-" + id, status: "ACTIVE", sellable: false, ...extra });

test("draft after three days, only when StockX was asked and had nothing", () => {
  const plan = planDrafts({
    products: [page(1), page(2), page(3), page(4, { sku: "" }), page(5, { sellable: true })],
    gone: new Set(["S-1", "S-2"]), memory: { since: { 1: daysAgo(3), 2: daysAgo(1), 5: daysAgo(9) } }, now
  });

  assert.deepEqual(plan.draft.map((p) => p.sku), ["S-1"]);
  assert.deepEqual(plan.unsure.map((p) => p.sku), ["S-3", ""]);
  // Sellable again in between starts the count over.
  assert.deepEqual(Object.keys(plan.memory.since), ["1", "2"]);
});

test("back to active only what this drafted; the store's own drafts and choices stay", () => {
  const plan = planDrafts({
    products: [page(1, { status: "DRAFT", sellable: true }), page(2, { status: "DRAFT", sellable: true }), page(3, { sellable: true }), page(4, { status: "DRAFT" })],
    gone: new Set(), memory: { since: {}, drafted: { 1: {}, 3: {}, 4: {}, 9: {} } }, now
  });

  assert.deepEqual(plan.restore.map((p) => p.sku), ["S-1"]);
  assert.deepEqual(Object.keys(plan.memory.drafted), ["1", "4"]);
});

test("half the shop sold out at once is a source that is down", () => {
  const products = Array.from({ length: 200 }, (_, i) => page(i + 1));
  const plan = planDrafts({ products, gone: new Set(products.map((p) => p.sku)), memory: {}, now, days: 0 });

  assert.equal(plan.tooMany, true);
  assert.deepEqual(plan.draft, []);
  // The changeover is allowed to do it in one go.
  assert.equal(planDrafts({ products, gone: new Set(products.map((p) => p.sku)), memory: {}, now, days: 0, maxShare: 1 }).draft.length, 200);
});

test("a failed read, an unknown style and an outlier are not gone", () => {
  const gone = stylesGone({
    skus: ["A", "B", "C", "D"], now,
    products: ["A", "B", "D"].map((sku) => ({ sku, stockx_product_id: sku === "D" ? null : "x", pro_checked_at: daysAgo(1) })),
    // B: Pro failed lately and kept its old price.
    prices: [{ sku: "B", source: "stockx_pro", observed_at: daysAgo(6) }]
  });

  assert.deepEqual([...gone], ["A"]);
});

test("a dry run writes nothing; a page Shopify refuses to draft is not remembered as ours", async () => {
  const saved = [];
  const calls = [];
  const input = {
    catalogue: [row(1, "A", "42"), row(2, "B", "42")], theirStock: new Map(), fast: [{ sku: "B", size: "42" }], network: [], now, days: 0,
    db: { select: async (table) => table === "market_products" ? [{ sku: "A", stockx_product_id: "x", pro_checked_at: daysAgo(1) }] : [] },
    store: { load: async () => ({ since: {}, drafted: {} }), save: async (m) => saved.push(JSON.parse(JSON.stringify(m))) },
    graphql: async (query, variables) => {
      calls.push(variables);
      return { metafieldsSet: { userErrors: [] }, productUpdate: { userErrors: [{ message: "no" }] } };
    }
  };

  const dry = await syncDelivery(input);
  assert.deepEqual([dry.dryRun, dry.toDraft, dry.toLabel, calls.length, saved.length], [true, 1, 1, 0, 0]);

  const wet = await syncDelivery({ ...input, apply: true });
  assert.deepEqual(wet.problems, ["no"]);
  assert.deepEqual(saved.at(-1).drafted, {});
});

test("draftSoldOut: only active pages with nothing to sell, and remembered", async () => {
  const { draftSoldOut } = await import("./deliveryLabels.js");
  const pages = [
    { id: "1", sku: "A", status: "ACTIVE", sellable: true }, { id: "2", sku: "B", status: "ACTIVE", sellable: false },
    { id: "3", sku: "C", status: "DRAFT", sellable: false }, { id: "4", sku: "D", status: "ACTIVE", sellable: false }
  ];
  let saved = { since: { 2: "x" }, drafted: { 9: { sku: "Z", at: "y" } } };
  const store = { load: async () => structuredClone(saved), save: async (m) => { saved = structuredClone(m); } };
  const sent = [];
  const graphql = async (q, v) => { sent.push(v.product); return { productUpdate: { userErrors: v.product.id.endsWith("/4") ? [{ message: "no" }] : [] } }; };

  assert.equal((await draftSoldOut({ graphql, pages, store })).toDraft, 2);
  assert.equal(sent.length, 0);

  const result = await draftSoldOut({ graphql, pages, store, apply: true });
  assert.deepEqual([result.drafted, result.problems.length], [1, 1]);
  assert.deepEqual(sent[0], { id: "gid://shopify/Product/2", status: "DRAFT" });
  assert.ok(saved.drafted[2] && saved.drafted[9] && !saved.drafted[3] && !saved.since[2]);
  await assert.rejects(draftSoldOut({ graphql, pages: pages.slice(1), store, apply: true }));
});

test("a page written down for draft just now stays on the list while still active", async () => {
  const { planDrafts } = await import("./deliveryLabels.js");
  const now = new Date("2026-12-29T21:00:00Z");
  const products = [1, 2].map((id) => ({ id: String(id), sku: "S" + id, status: "ACTIVE", sellable: false }));
  const memory = { since: {}, drafted: { 1: { sku: "S1", at: "2026-12-29T20:50:00Z" }, 2: { sku: "S2", at: "2026-12-29T12:00:00Z" } } };

  assert.deepEqual(Object.keys(planDrafts({ products, gone: new Set(), memory, now }).memory.drafted), ["1"]);
});
