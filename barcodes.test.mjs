/*
 * Run with: node --test barcodes.test.mjs
 */
import test from "node:test";
import assert from "node:assert/strict";

import {
  normalizeGtin, gtinCheckDigitOk, stockxCodesBySize, lookupBarcodes, planBarcodeFill,
  barcodesOn, barcodeKey, backfillStoreBarcodes, barcodeFinderFor, barcodeLookupFor
} from "./barcodes.js";
import { createShopifyWriter } from "./shopifyWriter.js";
import { writeStandardVariants } from "./standardWriter.js";

// A valid code from any 11/12 digits: the check digit worked out.
function withCheck(body) {
  const sum = body.split("").map(Number).reverse().reduce((t, d, i) => t + d * (i % 2 === 0 ? 3 : 1), 0);
  return body + ((10 - (sum % 10)) % 10);
}

const EAN = "4006381333931";
const UPC = "036000291452";

test("check digit", () => {
  assert.ok(gtinCheckDigitOk(EAN));
  assert.ok(gtinCheckDigitOk(UPC));
  assert.ok(!gtinCheckDigitOk("4006381333932"));
});

test("normalizeGtin: 12/13 valid, 14 with a leading zero stripped, the rest refused", () => {
  assert.equal(normalizeGtin(EAN), EAN);
  assert.equal(normalizeGtin(UPC), UPC);
  assert.equal(normalizeGtin(" 0197596931129 "), "0197596931129");
  assert.equal(normalizeGtin("0" + EAN), EAN);
  assert.equal(normalizeGtin("00" + UPC), "0" + UPC);
  assert.equal(normalizeGtin("4006381333932"), null, "bad check digit");
  assert.equal(normalizeGtin("96385074"), null, "8 digits");
  assert.equal(normalizeGtin(withCheck("200000012345")), null, "in-store 2xx");
  assert.equal(normalizeGtin(withCheck("021234567890")), null, "in-store 02x");
  assert.equal(normalizeGtin(withCheck("21234567890")), null, "UPC 2xxxx");
  assert.equal(normalizeGtin("0000000000000"), null);
  assert.equal(normalizeGtin(""), null);
  assert.equal(normalizeGtin(null), null);
});

test("barcodesOn: by Record ID or Client ID, in both merchant shapes", () => {
  const env = { BARCODE_STORES: "recYJgfQMAAXkrY4Q, CL-00099" };
  assert.ok(barcodesOn({ recordId: "recYJgfQMAAXkrY4Q", fields: {} }, env));
  assert.ok(barcodesOn({ "Record ID": "recX", "Client ID": "CL-00099" }, env));
  assert.ok(!barcodesOn({ recordId: "recOther", fields: { "Client ID": "CL-00001" } }, env));
  assert.ok(barcodesOn({ recordId: "recYJgfQMAAXkrY4Q" }, {}), "UNION by default");
  assert.ok(!barcodesOn({ recordId: "recYJgfQMAAXkrY4Q" }, { BARCODE_STORES: "" }), "empty = off");
});

test("stockxCodesBySize: size by variantId, EAN-13 first, invalid codes are no code", () => {
  const variants = [
    { variantId: "v1", gtins: [{ identifier: UPC, type: "UPC" }, { identifier: EAN, type: "EAN-13" }] },
    { variantId: "v2", gtins: [{ identifier: withCheck("200000012345"), type: "EAN-13" }] },
    { variantId: "v3", sizeChart: { availableConversions: [{ type: "eu", size: "EU 44 2/3" }] }, gtins: [{ identifier: "0" + UPC }] }
  ];
  const map = stockxCodesBySize(variants, [{ variantId: "v1", eu: "38.5" }, { variantId: "v2", eu: "39" }]);
  assert.equal(map.get("38.5"), EAN);
  assert.equal(map.get("39"), null);
  assert.equal(map.get("44 2/3"), "0" + UPC);
});

function fakeDb(tables) {
  const upserts = [];
  return {
    upserts,
    async select(table, query) {
      const skus = decodeURIComponent(query).match(/in\.\((.*)\)/)[1].split(",").map((s) => s.replace(/"/g, ""));
      return (tables[table] || []).filter((row) => skus.includes(row.sku));
    },
    async upsert(table, rows) { upserts.push({ table, rows }); }
  };
}

test("lookupBarcodes: bol first, then cache, then StockX, and StockX is cached", async () => {
  const codeB = withCheck("019759693112");
  const codeC = withCheck("019759693113");
  const db = fakeDb({
    bol_barcodes: [
      { sku: "AAA", size: "40", ean: EAN, gtin: null },
      { sku: "AAA", size: "41", ean: null, gtin: null },
      { sku: "AAA", size: "42", ean: withCheck("200000012345"), gtin: UPC }
    ],
    product_barcodes: [
      { sku: "AAA", size: "41", ean: codeB, checked_at: "2026-12-01T00:00:00Z" },
      { sku: "BBB", size: "40", ean: null, checked_at: "2026-12-05T00:00:00Z" }
    ],
    market_products: [
      { sku: "BBB", stockx_product_id: "pB", stockx_sizes: [{ variantId: "b40", eu: "40" }, { variantId: "b41", eu: "41" }] },
      { sku: "CCC", stockx_product_id: "pC", stockx_sizes: [{ variantId: "c40", eu: "40" }] }
    ]
  });

  const calls = [];
  const stockx = {
    async call(url) {
      calls.push(url);
      if (url.includes("/pB/")) return [{ variantId: "b40", gtins: [] }, { variantId: "b41", gtins: [{ identifier: codeC, type: "UPC" }] }];
      return [{ variantId: "c40", gtins: [] }];
    }
  };

  const { codes, stats } = await lookupBarcodes({
    db,
    stockx,
    now: new Date("2026-12-09T00:00:00Z"),
    wanted: [
      { sku: "aaa", size: "40" }, { sku: "AAA", size: "41" }, { sku: "AAA", size: "42" },
      { sku: "BBB", size: "40" }, { sku: "BBB", size: "41" }, { sku: "CCC", size: "40" }, { sku: "DDD", size: "40" }
    ]
  });

  assert.equal(codes.get(barcodeKey("AAA", "40")), EAN, "bol ean");
  assert.equal(codes.get(barcodeKey("AAA", "41")), codeB, "cache");
  assert.equal(codes.get(barcodeKey("AAA", "42")), UPC, "bol gtin when the ean is an in-store code");
  assert.equal(codes.get(barcodeKey("BBB", "41")), codeC, "StockX");
  assert.ok(!codes.has(barcodeKey("BBB", "40")), "recent nothing is not asked again");
  assert.ok(!codes.has(barcodeKey("CCC", "40")));
  assert.equal(calls.length, 2, "BBB once for 41, CCC once; DDD has no StockX id");
  assert.equal(stats.noStockxId, 1);
  assert.equal(stats.none, 3);

  const cached = db.upserts.flatMap((u) => u.rows);
  assert.ok(cached.some((r) => r.sku === "BBB" && r.size === "41" && r.ean === codeC));
  assert.ok(cached.some((r) => r.sku === "CCC" && r.size === "40" && r.ean === null), "nothing is cached too");
});

test("lookupBarcodes: StockX capped per run", async () => {
  const db = fakeDb({
    market_products: ["A", "B", "C"].map((sku) => ({ sku, stockx_product_id: "p" + sku, stockx_sizes: [] }))
  });
  let calls = 0;
  const { stats } = await lookupBarcodes({
    db, maxStockx: 2, stockx: { async call() { calls += 1; return []; } },
    wanted: ["A", "B", "C"].map((sku) => ({ sku, size: "40" }))
  });
  assert.equal(calls, 2);
  assert.equal(stats.stockxCapped, 1);
});

const variant = (id, productId, sku, size, delivery, barcode = "") => ({
  id, sku, barcode, product: { id: productId },
  selectedOptions: [{ name: "Maat", value: size }, ...(delivery ? [{ name: "Levering", value: delivery }] : [])]
});

test("planBarcodeFill: Express and Standard of one size get the same code, existing codes stay", () => {
  const codes = new Map([[barcodeKey("AAA", "40"), EAN]]);
  const plan = planBarcodeFill([
    variant("v1", "p1", "AAA", "40", "Express"),
    variant("v2", "p1", "AAA", "40", "Standard"),
    variant("v3", "p1", "AAA", "41", "Express"),
    variant("v4", "p1", "AAA", "42", "Express", UPC),
    variant("v5", "p1", "", "40", "Express")
  ], codes);

  assert.deepEqual(plan.byProduct.get("p1"), [{ id: "v1", barcode: EAN }, { id: "v2", barcode: EAN }]);
  assert.equal(plan.counts.fill, 2);
  assert.equal(plan.counts.fillStandard, 1);
  assert.equal(plan.counts.noCode, 1);
  assert.equal(plan.counts.hasBarcode, 1);
  assert.equal(plan.counts.noSku, 1);
  assert.deepEqual(plan.missing, [{ sku: "AAA", size: "41" }]);
});

test("backfillStoreBarcodes: dry writes nothing, apply writes per product", async () => {
  const db = fakeDb({ bol_barcodes: [{ sku: "AAA", size: "40", ean: EAN }] });
  const pages = [
    { productVariants: { pageInfo: { hasNextPage: true, endCursor: "c1" }, nodes: [variant("v1", "p1", "AAA", "40", "Express")] } },
    { productVariants: { pageInfo: { hasNextPage: false }, nodes: [variant("v2", "p1", "AAA", "40", "Standard")] } }
  ];

  const sent = [];
  const graphql = (pageList) => {
    let i = 0;
    return async (query, variables) => {
      if (query.includes("productVariants(")) return pageList[i++];
      sent.push(variables);
      return { productVariantsBulkUpdate: { userErrors: [] } };
    };
  };

  const dry = await backfillStoreBarcodes({ graphql: graphql(pages), db, apply: false });
  assert.equal(dry.fill, 2);
  assert.equal(dry.written, 0);
  assert.equal(sent.length, 0);

  const live = await backfillStoreBarcodes({ graphql: graphql(pages), db, apply: true });
  assert.equal(live.written, 2);
  assert.deepEqual(sent, [{ productId: "p1", variants: [{ id: "v1", barcode: EAN }, { id: "v2", barcode: EAN }] }]);
});

test("writer: a new page and added sizes carry the barcode, a size without one carries none", async () => {
  const db = fakeDb({ bol_barcodes: [{ sku: "AAA", size: "40", ean: EAN }] });
  const barcodeFor = await barcodeFinderFor({
    merchant: { recordId: "recYJgfQMAAXkrY4Q" }, entries: [{ sku: "AAA", sizes: ["40", "41"] }], db, log: {}
  });

  const writer = createShopifyWriter({ graphql: async () => null, locationId: "1", apply: false, expressOption: true, barcodeFor });

  await writer.createProduct({ sku: "AAA", title: "A", sizes: ["40", "41"], variants: [{ size: "40", price: 100, quantity: 1 }] });
  await writer.addSizes({ sku: "AAA", productId: "p1", sizes: ["40"], reorderTo: ["40"] }).catch(() => {});

  const created = writer.report.wouldDo.find((w) => w.label.startsWith("maten zetten")).variables.variants;
  assert.equal(created[0].barcode, EAN);
  assert.equal("barcode" in created[1], false);
});

test("writer: a store outside BARCODE_STORES gets no lookup at all", async () => {
  const barcodeFor = await barcodeFinderFor({
    merchant: { recordId: "recOther", fields: {} }, entries: [{ sku: "AAA", sizes: ["40"] }],
    db: { select() { throw new Error("should not read"); } }
  });
  assert.equal(barcodeFor, null);
});

test("standard writer: new Standard sizes get the code of their size", async () => {
  const db = fakeDb({ bol_barcodes: [{ sku: "AAA", size: "41", ean: EAN }] });
  const barcodeLookup = barcodeLookupFor({ merchant: { "Record ID": "recYJgfQMAAXkrY4Q" }, db, log: {} });

  const page = {
    id: "p1",
    options: [
      { id: "o1", name: "Maat", optionValues: [{ id: "a", name: "40" }, { id: "b", name: "41" }] },
      { id: "o2", name: "Levering", optionValues: [{ id: "e", name: "Express" }, { id: "s", name: "Standard" }] }
    ],
    variants: { nodes: [
      { id: "v1", sku: "AAA", price: "100", inventoryPolicy: "DENY", selectedOptions: [{ name: "Maat", value: "40" }, { name: "Levering", value: "Express" }] },
      { id: "v2", sku: "AAA", price: "100", inventoryPolicy: "DENY", selectedOptions: [{ name: "Maat", value: "41" }, { name: "Levering", value: "Express" }] }
    ] }
  };

  const sent = [];
  const graphql = async (query, variables) => {
    if (query.includes("standardPage") || query.includes("products(")) return { products: { nodes: [page] }, product: page };
    sent.push({ query, variables });
    return { productVariantsBulkCreate: { productVariants: [], userErrors: [] }, productOptionsReorder: { userErrors: [] } };
  };

  await writeStandardVariants({
    graphql, skus: ["AAA"], apply: true, barcodeLookup, log: { log() {}, warn() {}, error() {} },
    listingsBySku: new Map([["AAA", [{ size: "40", price: 120 }, { size: "41", price: 130 }]]])
  });

  const create = sent.find((s) => s.query.includes("createStandard"));
  assert.ok(create, "Standard variants were created");
  const bySize = Object.fromEntries(create.variables.variants.map((v) => [v.optionValues[0].name, v.barcode]));
  assert.equal(bySize["41"], EAN);
  assert.equal(bySize["40"], undefined);
});
