/*
 * Run with: node --test livePriceWriter.test.mjs
 */
import test from "node:test";
import assert from "node:assert/strict";

import { planLivePrices, writeLivePrices } from "./livePriceWriter.js";

test("only moved prices are written; Custom Price and unpriced sizes are left alone", () => {
  const row = (size, extra) => ({ sku: "dd1391-100", size, shopify_product_id: "1", shopify_variant_id: "v" + size, ...extra });
  const prices = new Map([["DD1391-100|42", 170.5], ["DD1391-100|43", 180.5], ["DD1391-100|44", 190.5]]);
  const { changes, skipped } = planLivePrices({
    prices,
    listings: [
      row("42", { store_price: 199.5 }),
      row("43", { store_price: 180.5 }),
      row("44", { store_price: 210, custom_price: 210 }),
      row("45", { store_price: 220 }),
      row("44", { store_price: 230, price_mode: "own", shopify_variant_id: "v44b" }),
      // Lojiq Stock: the consignment push prices it.
      row("43", { store_price: 175, shopify_price: 175, shopify_variant_id: "v43b" })
    ]
  });

  assert.deepEqual(changes.map((c) => [c.size, c.from, c.to]), [["42", 199.5, 170.5]]);
  assert.deepEqual(skipped, { custom: 1, own: 1, ours: 1, same: 1, noPrice: 1, ownStock: 0, gone: 0 });
});

test("a size deleted from the shop is not sent along: it would fail the whole product", async () => {
  const listing = (id, size, status) => ({ sku: "FZ5808-001", size, status, shopify_product_id: "1", shopify_variant_id: id, store_price: 209.5 });
  const listings = [listing("11", "43", "active"), listing("12", "44", "inactive"), listing("13", "44", "active")];
  const db = {
    select: async (table, query) => {
      if (table === "store_catalogue_products") return [{ shopify_product_id: "1" }];
      assert.match(query, /select=[^&]*\bstatus\b/);
      return listings;
    }
  };
  const graphql = async (query, vars) => {
    const gone = vars.variants.some((v) => v.id.endsWith("/12"));
    return { productVariantsBulkUpdate: { userErrors: gone ? [{ message: "Product variant does not exist" }] : [] } };
  };
  const rows = [{ sku: "FZ5808-001", size: "43", status: "open", price: 322 }, { sku: "FZ5808-001", size: "44", status: "open", price: 213 }];
  const report = await writeLivePrices({ db, graphql, merchantId: "rec1", liveSkus: new Set(["FZ5808-001"]), rows, log: { log() {} } });

  assert.equal(report.written, 2);
  assert.equal(report.skipped.gone, 1);
  assert.deepEqual(report.problems, []);
});

test("a size with our stock on our location is left to the consignment push", async () => {
  const listings = [
    { sku: "FZ5808-001", size: "40.5", shopify_product_id: "1", shopify_variant_id: "11", store_price: 190 },
    { sku: "FZ5808-001", size: "41", shopify_product_id: "1", shopify_variant_id: "12", store_price: 199.5 }
  ];
  const db = { select: async (table) => table === "store_catalogue_products" ? [{ shopify_product_id: "1" }] : listings };
  const rows = [{ sku: "FZ5808-001", size: "40.5", status: "open", price: 226 }, { sku: "FZ5808-001", size: "41", status: "open", price: 189 }];
  const written = [];
  const graphql = async (query, vars) => {
    if (query.includes("ownStock")) {
      assert.equal(vars.location, "gid://shopify/Location/55");
      return { product: { variants: { nodes: [{ legacyResourceId: "11", inventoryItem: { inventoryLevel: { quantities: [{ quantity: 1 }] } } }] } } };
    }
    written.push(...vars.variants.map((v) => [v.id, v.price]));
    return { productVariantsBulkUpdate: { userErrors: [] } };
  };
  const report = await writeLivePrices({ db, graphql, merchantId: "rec1", liveSkus: new Set(["FZ5808-001"]), rows, lojiqLocationId: "55", log: { log() {} } });

  assert.deepEqual(written, [["gid://shopify/ProductVariant/12", "189"]]);
  assert.equal(report.skipped.ours, 1);
});

test("a size the store holds on its own location keeps its price; sold out, autopricing takes it", async () => {
  const listings = [
    { sku: "DD1391-100", size: "42", shopify_product_id: "1", shopify_variant_id: "11", store_price: 199.95 },
    { sku: "DD1391-100", size: "43", shopify_product_id: "1", shopify_variant_id: "12", store_price: 199.95 }
  ];
  const db = { select: async (table) => table === "store_catalogue_products" ? [{ shopify_product_id: "1" }] : listings };
  const rows = [{ sku: "DD1391-100", size: "42", status: "open", price: 170.95 }, { sku: "DD1391-100", size: "43", status: "open", price: 175.95 }];
  const run = async (held) => {
    const written = [];
    const graphql = async (query, vars) => {
      if (query.includes("ownStock")) {
        assert.equal(vars.location, "gid://shopify/Location/77");
        return { product: { variants: { nodes: [
          { legacyResourceId: "11", inventoryItem: { inventoryLevel: { quantities: [{ quantity: held }] } } },
          { legacyResourceId: "12", inventoryItem: { inventoryLevel: null } }
        ] } } };
      }
      written.push(...vars.variants.map((v) => [v.id, v.price]));
      return { productVariantsBulkUpdate: { userErrors: [] } };
    };
    const report = await writeLivePrices({ db, graphql, merchantId: "rec1", liveSkus: new Set(["DD1391-100"]), rows, ownLocationId: "77", log: { log() {} } });
    return { written, report };
  };

  const withPair = await run(2);
  assert.deepEqual(withPair.written, [["gid://shopify/ProductVariant/12", "175.95"]]);
  assert.equal(withPair.report.skipped.ownStock, 1);

  const soldOut = await run(0);
  assert.deepEqual(soldOut.written.map((w) => w[1]), ["170.95", "175.95"]);
});
