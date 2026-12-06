import test from "node:test";
import assert from "node:assert/strict";
import { onlyOurVariants, customPricesOffOurStock } from "./consignmentRun.js";

test("with Express and Standard, only the price set on our variant counts", () => {
  const prices = new Map([["HQ8708|42", 120], ["HQ8708|43", 150], ["HQ8708|44", 99]]);
  prices.byVariant = new Map([
    ["HQ8708|42", [{ variantId: "11", value: 160 }, { variantId: "12", value: 120 }]],
    ["HQ8708|43", [{ variantId: "22", value: 150 }]],
    ["HQ8708|44", [{ variantId: "31", value: 99 }]]
  ]);
  const state = [
    { sku: "HQ8708", size: "42", variantId: "gid://shopify/ProductVariant/11" },
    { sku: "HQ8708", size: "43", variantId: "gid://shopify/ProductVariant/21" }
  ];
  const kept = onlyOurVariants(prices, state);
  assert.deepEqual([...kept], [["HQ8708|42", 160]]);

  const own = new Set(["HQ8708|42", "HQ8708|43"]);
  own.byVariant = new Map([["HQ8708|42", [{ variantId: "12", value: true }]], ["HQ8708|43", [{ variantId: "21", value: true }]]]);
  assert.deepEqual([...onlyOurVariants(own, state)], ["HQ8708|43"]);
});

test("a custom Standard price on a size we hold is written to Standard", () => {
  const rows = [
    { sku: "HQ8708", size: "42", shopify_product_id: "1", shopify_variant_id: "12", store_price: 145.95, custom_price: 120 },
    { sku: "HQ8708", size: "42", shopify_product_id: "1", shopify_variant_id: "11", store_price: 186.95, custom_price: 160 }
  ];
  const listings = [{ sku: "HQ8708", size: "42" }];
  const state = [{ sku: "HQ8708", size: "42", variantId: "gid://shopify/ProductVariant/11" }];
  assert.deepEqual(customPricesOffOurStock(rows, listings, 0, state).map((c) => [c.variantId, c.to]), [["gid://shopify/ProductVariant/12", 120]]);
  assert.deepEqual(customPricesOffOurStock(rows, listings, 0), []);
});
