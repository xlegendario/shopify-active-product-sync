/*
 * Run with: node --test autopricePreview.test.mjs
 */
import test from "node:test";
import assert from "node:assert/strict";

import { discoverNew, freeAutopricing, previewRows } from "./autopricePreview.js";

const NOW = new Date("2026-12-09T12:00:00Z");
const hoursAgo = (h) => new Date(NOW - h * 3600000).toISOString();

test("free autopricing: a connected store that does not only order by hand", () => {
  const shop = { "Shopify Store URL": "https://x.myshopify.com", "Shopify Token": "t" };
  assert.equal(freeAutopricing({ ...shop, "Order Intake": "Both" }), true);
  assert.equal(freeAutopricing({ ...shop, "Order Intake": "Manual" }), false);
  assert.equal(freeAutopricing({ "Order Intake": "Both" }), false);
});

test("preview rows: own margins, only the style codes asked for, no price history", () => {
  const observations = new Map([
    ["AA1|42", { stockx_pro: { cost: 100, observedAt: hoursAgo(2) } }],
    ["BB2|42", { stockx_pro: { cost: 100, observedAt: hoursAgo(2) } }]
  ]);
  const rows = previewRows({
    merchantId: "rec1", skus: ["AA1"], observations, now: NOW,
    merchantFields: { "Autoprice Sources": ["StockX", "GOAT"] },
    ownBands: [{ from: 0, margin: 50 }]
  });

  assert.equal(rows.length, 1);
  assert.equal(rows[0].sku, "AA1");
  assert.equal(rows[0].status, "open");
  assert.ok(rows[0].basis > 0);
  assert.ok(rows[0].price >= rows[0].basis + 50);
});

test("only unknown style codes are looked up, at most the limit", async () => {
  const db = { select: async () => [{ sku: "aa1" }] };
  let asked = null;
  const n = await discoverNew({ db, skus: ["AA1", "BB2", "CC3", "DD4"], limit: 2, refresh: async (skus) => { asked = skus; } });
  assert.equal(n, 2);
  assert.deepEqual(asked, ["BB2", "CC3"]);
  assert.equal(await discoverNew({ db, skus: ["AA1"], refresh: async () => { throw new Error("not called"); } }), 0);
});
