import test from "node:test";
import assert from "node:assert/strict";
import { storeProPrices, storeGoatPrices } from "./marketPrices.js";

function fakeDb() {
  const writes = [];
  return { writes, remove: async () => {}, upsert: async (table, rows) => { writes.push({ table, rows }); } };
}

const stored = async (sizes) => {
  const db = fakeDb();
  await storeProPrices({ db, sku: "AB1234-100", sizes });
  return db.writes.find((w) => w.table === "market_prices").rows;
};

test("service levels are kept in raw and never change the cost", async () => {
  const [row] = await stored({ "42.5": { total: 214.45, buyNow: 192, asks: 7, levels: { standard: { ask: 192, count: 7 }, expressStandard: { ask: 205, count: 2 } } } });

  assert.equal(row.cost, 214.45);
  assert.equal(row.depth, 7);
  assert.deepEqual(row.raw, { buyNow: 192, levels: { standard: { ask: 192, count: 7 }, expressStandard: { ask: 205, count: 2 } } });
});

test("an extension without levels stores exactly what it did before", async () => {
  const [row] = await stored({ "43": { total: 100, buyNow: 85, asks: 1 } });

  assert.deepEqual(row.raw, { buyNow: 85 });
});

test("empty or broken levels are left out", async () => {
  const [row] = await stored({ "44": { total: 100, buyNow: 85, levels: { express: { ask: 0 }, other: null } } });

  assert.deepEqual(row.raw, { buyNow: 85 });
});

const storedGoat = async (sizes) => {
  const db = { ...fakeDb(), select: async () => [{ sku: "AB1234-100", stockx_sizes: [{ native: "US M 9", eu: "42.5" }] }] };
  await storeGoatPrices({ db, sku: "AB1234-100", slug: "shoe", sizes });
  return db.writes.find((w) => w.table === "market_prices").rows;
};

test("GOAT Instant is kept in raw and never changes the cost", async () => {
  const [plain] = await storedGoat([{ us: 9, cents: 9865 }]);
  const [row] = await storedGoat([{ us: 9, cents: 9865, currency: "EUR", levels: { instantShip: { ask: 149.25 } } }]);

  assert.deepEqual(plain.raw, { us: 9, eurCents: 9865, slug: "shoe" });
  assert.equal(row.cost, plain.cost);
  assert.deepEqual(row.raw, { us: 9, eurCents: 9865, slug: "shoe", currency: "EUR", levels: { instantShip: { ask: 149.25, count: null } } });
});

test("a GOAT size without Instant stores no level", async () => {
  const [row] = await storedGoat([{ us: 9, cents: 9865, levels: { instantShip: { ask: 0 } } }]);

  assert.equal("levels" in row.raw, false);
});
