/*
 * Run with: node --test supplierNetwork.test.mjs
 */
import test from "node:test";
import assert from "node:assert/strict";

import { capNewSizes, decideStyle, levelledPrices, networkOn, networkStorePrice, outlierSizes, stockxCosts, withoutTheirs } from "./supplierNetwork.js";
import { buildDesiredListings } from "./desiredListings.js";
import { STORE_MARGINS } from "./storePricing.js";

const now = new Date("2026-12-29T08:00:00Z");
const ago = (hours) => new Date(now - hours * 3600000).toISOString();
const price = (size, cost, extra = {}) => ({ sku: "X-1", size, source: "stockx_pro", cost, observed_at: ago(5), ...extra });

test("our margin by cost, up to whole fives", () => {
  assert.equal(networkStorePrice(100), 110);
  assert.equal(networkStorePrice(97.46), 110);
  assert.equal(networkStorePrice(150), 165);
  assert.equal(networkStorePrice(250), 270);
  assert.equal(networkStorePrice(401), 430);
  assert.equal(networkStorePrice(0), null);
});

test("one dear size between two normal ones goes; dearer large sizes stay", () => {
  // Dario's own example, 41 to 44.
  assert.deepEqual([...outlierSizes([
    { size: "41", cost: 120 }, { size: "42", cost: 130 }, { size: "42.5", cost: 170 }, { size: "43", cost: 125 }, { size: "44", cost: 140 }
  ])], ["42.5"]);

  assert.deepEqual([...outlierSizes([
    { size: "42", cost: 120 }, { size: "43", cost: 122 }, { size: "44", cost: 125 }, { size: "45", cost: 130 },
    { size: "46", cost: 160 }, { size: "47", cost: 165 }, { size: "47.5", cost: 170 }
  ])], ["46"].filter(() => false));
});

test("a slope stays, and the last size goes only when it is absurd", () => {
  const drop = (...costs) => [...outlierSizes(costs.map((cost, i) => ({ size: String(36 + i), cost })))];

  assert.deepEqual(drop(110, 110, 115, 145, 190), []);
  assert.deepEqual(drop(110, 110, 115, 120, 360), ["40"]);
  assert.deepEqual(drop(100, 100, 170, 170, 100, 100), ["38", "39"]);
});

test("Pro before the API, and nothing older than 36 hours", () => {
  const costs = stockxCosts([
    price("42", 110, { source: "stockx_api" }), price("42", 100), price("43", 90, { observed_at: ago(40) }),
    price("44", 95, { source: "stockx_api" }), price("45", 50, { source: "goat" })
  ], now);

  assert.deepEqual(costs.map((c) => [c.size, c.cost]), [["42", 100], ["44", 95]]);
});

const four = [price("41", 100), price("42", 100), price("43", 100), price("44", 100)];

test("fewer than four sizes: none of them", () => {
  assert.ok(decideStyle({ sku: "X-1", prices: four.slice(1), now }).every((r) => r.status === "closed" && r.reason === "few_sizes"));
});

test("a price holds for a day, unless it leaves us under ten euros", () => {
  const before = (store_price, hours) => new Map([["41", { status: "open", store_price, priced_at: ago(hours) }]]);
  const of41 = (previous, prices = four) => decideStyle({ sku: "X-1", prices, previous, now }).find((r) => r.size === "41");

  assert.equal(of41(before(120, 6)).store_price, 120);
  assert.equal(of41(before(120, 6)).priced_at, ago(6));
  assert.equal(of41(before(120, 21)).store_price, 110);
  assert.equal(of41(before(110, 6), [price("41", 104), ...four.slice(1)]).store_price, 115);
});

test("a size without a price any more closes", () => {
  const rows = decideStyle({ sku: "X-1", prices: four, previous: new Map([["45", { status: "open", store_price: 110, priced_at: ago(2) }]]), now });
  assert.deepEqual(rows.find((r) => r.size === "45").reason, "no_price");
});

test("the store pays the network price, its own margin on top with VAT", () => {
  const { listings } = buildDesiredListings({
    inventoryRows: [{ sku: "X-1", size: "42", vat_type: "VAT0", selling_price_suggested: 110, fixed_store_price: 110, quantity: 1 }],
    merchantFields: { "Offer Method": "Percentage", "Offer Percentage": 0.05, "Margin Cap": 20, "VAT Rate": 0.21, [STORE_MARGINS]: [{ from: 0, margin: 50 }] },
    priceSync: true
  });

  assert.equal(listings[0].cost, 110);
  // 110 x 1.21 = 133.10, + 50, up to whole euros.
  assert.equal(listings[0].sellingPrice, 184);
});

test("on only with everything it leans on", () => {
  const on = { "Supplier Network?": true, "Auto Offer Accept?": true, "Price Sync?": true, "Consignment Sync?": true, "Shopify Partner Location ID": "1" };

  assert.equal(networkOn(on), true);
  for (const key of Object.keys(on)) assert.equal(networkOn({ ...on, [key]: "" }), false, key);
});

test("the store's own pair keeps ours away; the first fill goes in parts", () => {
  const stock = [{ sku: "X-1", size: "42" }, { sku: "X-1", size: "43" }];
  assert.deepEqual(withoutTheirs(stock, [{ sku: "X-1", size: "42", variantId: "a" }, { sku: "X-1", size: "43", variantId: "b" }], new Map([["a", 1]])).map((r) => r.size), ["43"]);

  const change = (variantId) => ({ variantId });
  const plan = { activate: ["a", "b", "c"].map(change), setQuantities: ["a", "b", "c", "d"].map(change), setPrices: ["c", "d"].map(change) };
  assert.equal(capNewSizes(plan, 2), 1);
  assert.deepEqual([plan.activate.length, plan.setQuantities.map((c) => c.variantId), plan.setPrices.map((c) => c.variantId)], [2, ["a", "b", "d"], ["d"]]);
});

test("neighbouring sizes within 15 euros ask the dearest of them, and it does not creep", () => {
  const sizes = [["40", 199.63], ["40.5", 192.21], ["41.5", 198.57], ["42", 208.11], ["42.5", 127.55], ["44", 127.55]]
    .map(([size, cost]) => ({ size, cost }));
  const prices = levelledPrices(sizes);
  assert.deepEqual([...prices.values()], [225, 225, 225, 225, 140, 140]);
  // Never below a size's own price, never more than 15 above it.
  for (const { size, cost } of sizes) assert.ok(prices.get(size) >= networkStorePrice(cost) && prices.get(size) <= networkStorePrice(cost) + 15);
  // A slope is cut in groups, not pulled up to its top.
  const slope = levelledPrices([["40", 90], ["41", 100], ["42", 110], ["43", 120]].map(([size, cost]) => ({ size, cost })));
  assert.deepEqual([...slope.values()], [110, 110, 130, 130]);
});
