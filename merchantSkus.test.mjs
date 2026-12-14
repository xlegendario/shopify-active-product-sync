import test from "node:test";
import assert from "node:assert/strict";

import { withStoreSkus } from "./merchantSkus.js";

test("SNEAKEREGEER rows are read as the style code, per product", () => {
  const rows = [
    { productId: "p1", variantId: "v1", sku: "ID1435-36", size: "36" },
    { productId: "p1", variantId: "v2", sku: "ID1435-3623", size: "36 2/3" },
    { productId: "p2", variantId: "v3", sku: "CW1590-103-375", size: "37.5" }
  ];
  withStoreSkus({ name: "SNEAKEREGEER" }, rows);
  assert.deepEqual(rows.map((r) => r.sku), ["ID1435", "ID1435", "CW1590-103"]);
});

test("other stores keep their SKUs", () => {
  const rows = [{ productId: "p1", variantId: "v1", sku: "DD1391-100", size: "42" }];
  withStoreSkus({ name: "UNION Amsterdam" }, rows);
  assert.equal(rows[0].sku, "DD1391-100");
});
