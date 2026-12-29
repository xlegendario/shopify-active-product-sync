import test from "node:test";
import assert from "node:assert/strict";
import { nextToRead, planHours, planSettings, readIntervals, syncReadIntervals, updateDue } from "./autopricePlan.js";
import { autopriceMerchant } from "./autopriceRun.js";
import { refreshMarketPrices } from "./marketPrices.js";

const now = new Date("2026-12-29T12:00:00Z");
const ago = (h) => new Date(now.getTime() - h * 3600000).toISOString();
const quiet = { log() {}, error() {} };

test("the plan in Merchants gives the hours; no plan or no subscription is every round", () => {
  assert.equal(planHours({ "Autopricing?": true, "Autopricing Plan": "Weekly" }), 168);
  assert.equal(planHours({ "Autopricing?": true, "Autopricing Plan": { name: "Advanced" } }), 56);
  assert.equal(planHours({ "Autopricing?": true, "Autopricing Plan": "Pro" }), null);
  assert.equal(planHours({ "Autopricing?": true }), null);
  assert.equal(planHours({ "Autopricing Plan": "Weekly" }), null);
});

test("a cost may be as old as the plan reads it, Pro keeps its limits", () => {
  assert.equal(planSettings(168).maxAgeHours.stockx_pro, 192);
  assert.equal(planSettings(null).maxAgeHours.stockx_pro, 36);
});

test("a product waits for its interval and for a newer read", () => {
  const due = (over) => updateDue({ hours: 168, lastUpdate: ago(100), lastRead: ago(1), now, ...over });
  assert.equal(due(), false);
  assert.equal(due({ lastUpdate: ago(165) }), true);
  assert.equal(due({ lastUpdate: ago(165), lastRead: ago(167) }), false);
  assert.equal(due({ lastUpdate: ago(200), lastRead: ago(210) }), true, "nothing new for too long");
  assert.equal(due({ marginsChanged: ago(2) }), true);
  assert.equal(due({ lastUpdate: null }), true);
  assert.equal(due({ hours: null }), true);
});

test("over three weeks of six-hour rounds a product gets the updates its plan sells", () => {
  for (const [hours, perWeek] of [[168, 1], [56, 3]]) {
    let last = 0, read = 0, updates = 0;
    for (let h = 1; h <= 21 * 24; h += 1) {
      if (h - read >= hours) read = h;
      if (h % 6 === 0 && updateDue({ hours, lastUpdate: new Date(last * 3600000), lastRead: new Date(read * 3600000), now: new Date(h * 3600000) })) {
        updates += 1; last = h;
      }
    }
    assert.ok(Math.abs(updates - perWeek * 3) <= 1, `${perWeek}x a week gave ${updates} in three weeks`);
  }
});

test("the highest plan wins, and what is needed daily is never slowed down", () => {
  const out = readIntervals({ slow: [{ hours: 168, skus: ["A", "b", "C"] }, { hours: 56, skus: ["B"] }], daily: ["c"] });
  assert.deepEqual([...out], [["A", 168], ["B", 56]]);
});

function fakeDb(tables) {
  const writes = [];
  return {
    writes,
    async select(table, query) {
      if (tables[table] instanceof Error) throw tables[table];
      let rows = tables[table] || [];
      const id = query.match(/merchant_record_id=eq\.([^&]+)/)?.[1];
      if (id) rows = rows.filter((r) => r.merchant_record_id === id);
      if (query.includes("read_every_hours=not.is.null")) rows = rows.filter((r) => r.read_every_hours != null);
      return rows;
    },
    async upsert(table, rows) { writes.push(...rows); }
  };
}

const stores = [
  { recordId: "w", fields: { "Autopricing?": true, "Autopricing Plan": "Weekly" } },
  { recordId: "p", fields: { "Autopricing?": true } }
];
const tables = () => ({
  market_products: [{ sku: "ONLY-W", read_every_hours: null }, { sku: "BOTH", read_every_hours: null }, { sku: "WOOVIN", read_every_hours: 168 }, { sku: "GONE", read_every_hours: 56 }],
  store_catalogue_products: ["ONLY-W", "BOTH", "WOOVIN", "NEW"].map((sku) => ({ merchant_record_id: "w", sku })).concat({ merchant_record_id: "p", sku: "BOTH" }),
  woovin_sourcing_candidates: [{ sku: "WOOVIN" }]
});

test("only changed products are written, and unknown ones are left to the pricing run", async () => {
  const db = fakeDb(tables());
  await syncReadIntervals({ db, merchants: stores, log: quiet });
  assert.deepEqual(db.writes, [
    { sku: "ONLY-W", read_every_hours: 168 }, { sku: "WOOVIN", read_every_hours: null }, { sku: "GONE", read_every_hours: null }
  ]);
});

test("a store on the supplier network stays daily, and a failed read changes nothing", async () => {
  const db = fakeDb({ ...tables(), market_products: [{ sku: "ONLY-W", read_every_hours: null }] });
  await syncReadIntervals({ db, merchants: stores, networkOn: () => true, log: quiet });
  assert.deepEqual(db.writes, []);

  const broken = fakeDb({ ...tables(), woovin_sourcing_candidates: new Error("down") });
  await assert.rejects(syncReadIntervals({ db: broken, merchants: stores, log: quiet }));
  assert.deepEqual(broken.writes, []);
});

test("reads go to the most overdue against their own interval", async () => {
  const lanes = {
    "is.null": [{ sku: "DAY-30", at: ago(30) }, { sku: "DAY-6", at: ago(6) }],
    "eq.168": [{ sku: "WEEK-180", at: ago(180) }], "eq.56": [{ sku: "NEVER", at: null }]
  };
  const queries = [];
  const db = { async select(_t, q) { queries.push(q); return lanes[q.match(/read_every_hours=([^&]+)/)[1]]; } };
  const rows = await nextToRead({ db, column: "at", select: "sku", filter: "x=not.is.null", dailyHours: 4, n: 3, now: now.getTime() });
  assert.deepEqual(rows.map((r) => r.sku), ["NEVER", "DAY-30", "WEEK-180"]);
  assert.ok(queries.find((q) => q.includes("eq.168")).includes(encodeURIComponent(ago(168))));
});

test("a product with nothing due is not written again", async () => {
  const at = new Date().toISOString();
  const product = { sku: "A", stockx_product_id: "x", stockx_sizes: [], dewu_spu_id: null, goat_id: null, pro_priced_at: at, updated_at: at };
  const db = fakeDb({ market_products: [product] });
  await refreshMarketPrices(["A"], { db, skipDewu: true, log: quiet });
  assert.deepEqual(db.writes, []);
});

// The whole run for one store, against a stand-in for Supabase.
async function runStore({ plan, hoursSinceUpdate, oldPrice = 150 }) {
  const real = globalThis.fetch;
  const saved = [];
  const t = (h) => new Date(Date.now() - h * 3600000).toISOString();
  const answers = {
    autoprice_settings: [{ margin_bands: [{ from: 0, margin: 30 }], lojiq_stock: false, updated_at: t(9999) }],
    autoprice_live: [{ sku: "A", live_since: t(9999) }],
    store_catalogue_products: [{ sku: "A" }],
    market_prices: [{ sku: "A", size: "42", source: "goat", cost: 200, observed_at: t(1) }],
    autoprice_listings: [{ sku: "A", size: "42", status: "open", source: "goat", cost: 120, target_price: oldPrice, price: oldPrice, reason: "new", priced_at: t(hoursSinceUpdate), updated_at: t(hoursSinceUpdate) }]
  };
  globalThis.fetch = async (url, init = {}) => {
    const table = String(url).match(/rest\/v1\/([a-z_]+)/)?.[1];
    if (init.method === "POST") { if (table === "autoprice_listings") saved.push(...JSON.parse(init.body)); return new Response("[]"); }
    return new Response(JSON.stringify(answers[table] || []));
  };
  try {
    const summary = await autopriceMerchant({
      merchant: { "Record ID": "w", "Autopricing?": true, "Autopricing Plan": plan }, refresh: false, apply: false, log: quiet,
      env: { SUPABASE_URL: "https://x.test", SUPABASE_SERVICE_ROLE_KEY: "k" }
    });
    return { summary, saved };
  } finally { globalThis.fetch = real; }
}

test("a Weekly store keeps its price until the week is over; a Pro store follows the market at once", async () => {
  const waiting = await runStore({ plan: "Weekly", hoursSinceUpdate: 48 });
  assert.deepEqual(waiting.saved, []);
  assert.equal(waiting.summary.waiting, 1);
  assert.equal(waiting.summary.open, 1);

  for (const run of [await runStore({ plan: "Weekly", hoursSinceUpdate: 168 }), await runStore({ plan: "Pro", hoursSinceUpdate: 6 })]) {
    assert.equal(run.saved.length, 1);
    assert.ok(run.saved[0].price >= 230);
  }
});
