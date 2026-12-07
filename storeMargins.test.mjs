/*
 * The store's own margins from the Pricing tab price our Lojiq Stock too
 * (Dario, 06-12-2026); without them the Firm Range stays the rule.
 */
import test from "node:test";
import assert from "node:assert/strict";

import { STORE_MARGINS, minimumSellingPrice, sellingPriceFor, storeBandPrice } from "./storePricing.js";
import { ownBandPrice } from "./autoprice.js";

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
