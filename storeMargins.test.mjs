/*
 * The store's own margins from the Pricing tab price our Lojiq Stock too
 * (Dario, 06-12-2026); without them the Firm Range stays the rule.
 */
import test from "node:test";
import assert from "node:assert/strict";

import { STORE_MARGINS, minimumSellingPrice, readStoreMargins, sellingPriceFor, storeBandPrice } from "./storePricing.js";
import { ownBandPrice, readOwnBands } from "./autoprice.js";

const bands = [{ from: 0, margin: 20 }, { from: 100, margin: 35 }, { from: 200, margin: 60 }];
const firmRange = { "Margin Method": "Percentage", "Minimum Margin (%)": 0.2, "Min Margin Amount": 25, "VAT Rate": 0.21 };

test("without own margins the Firm Range rule prices as before", () => {
  const args = { buyingPrice: 120, vatType: "Margin", merchantFields: firmRange };
  assert.equal(sellingPriceFor(args), minimumSellingPrice(args));
});

test("own margins: the band on the Lojiq price, then the price ending", () => {
  const fields = { ...firmRange, [STORE_MARGINS]: bands, "Price Ending": 0.95 };
  assert.equal(sellingPriceFor({ buyingPrice: 120, vatType: "Margin", merchantFields: fields }), 155.95);
  assert.equal(sellingPriceFor({ buyingPrice: 80, vatType: "Margin", merchantFields: fields }), 100.95);
  assert.equal(sellingPriceFor({ buyingPrice: 250, vatType: "Margin", merchantFields: fields }), 310.95);
});

test("a VAT pair picks its band on the price with VAT", () => {
  const fields = { ...firmRange, [STORE_MARGINS]: bands };
  // 100 net + 21% = 121, in the 100+ band: 121 + 35 = 156.
  assert.equal(sellingPriceFor({ buyingPrice: 100, vatType: "VAT21", merchantFields: fields }), 156);
});

test("autopricing and Lojiq Stock use the same band rule", () => {
  const fields = { "Price Ending": 0.95 };
  assert.equal(ownBandPrice({ basis: 150, bands, merchantFields: fields }), storeBandPrice({ basis: 150, bands, merchantFields: fields }));
});

test("a margin of its own for Lojiq Stock moves our pairs only, market prices keep the other", () => {
  const raw = [{ from: 0, margin: 35, stock: 45 }, { from: 200, margin: 50 }];
  const fields = { ...firmRange, [STORE_MARGINS]: readStoreMargins(raw) };
  assert.equal(sellingPriceFor({ buyingPrice: 120, vatType: "Margin", merchantFields: fields }), 165);
  // A band without one sells our pairs on the same margin.
  assert.equal(sellingPriceFor({ buyingPrice: 210, vatType: "Margin", merchantFields: fields }), 260);
  assert.equal(ownBandPrice({ basis: 120, bands: readOwnBands(raw), merchantFields: {} }), 155);
  // What pagePrices does with the bands the consignment run puts on the fields.
  assert.equal(ownBandPrice({ basis: 120, bands: readOwnBands(fields[STORE_MARGINS]), merchantFields: {} }), 155);
});
