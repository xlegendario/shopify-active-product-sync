/*
 * Barcodes (EAN/GTIN) per size, for Google Merchant Center.
 *
 * Without a GTIN Google hardly shows a branded sneaker in (free) Shopping,
 * and a page made by this service used to arrive without one. On 02-12 and
 * 08-12-2026 UNION's were filled by hand; this keeps them filled.
 *
 * Where a code comes from, in order:
 *   1. bol_barcodes (sku, size, ean, gtin) - kept by sneakerask-consignment
 *      for bol, from StockX, and by far the largest store of codes we have.
 *   2. product_barcodes - this service's own cache of what StockX said,
 *      including "nothing" (ean null), so a size StockX has no code for is
 *      not asked again for BARCODE_STOCKX_RETRY_DAYS.
 *   3. StockX /v2/catalog/products/{id}/variants -> gtins, the product id
 *      and variantId -> EU size from market_products. Never a search: the
 *      key is shared with autopricing, the portal, OE and the runner (it hit
 *      429 on 06-12-2026), so only products market_products already knows,
 *      a capped number per run, and everything it says is written to the
 *      cache.
 *
 * A code is used only when it is a real retail GTIN: 12 or 13 digits after
 * leading zeros of a 14-digit GTIN are taken off, a correct check digit, and
 * not a restricted in-store number (prefix 2 / 02). Express and Standard of
 * one size are the same box, so they get the same code.
 *
 * Only for the stores named in BARCODE_STORES (Merchants Record ID or
 * Client ID). The writers only ever fill an empty barcode; a store's own is
 * never replaced.
 */
import { normalizeSize } from "./sizes.js";
import { isStandardVariant } from "./delivery.js";

const VARIANTS_URL = "https://api.stockx.com/v2/catalog/products";

const clean = (sku) => String(sku || "").trim().toUpperCase();

export const barcodeKey = (sku, size) => `${clean(sku)}|${normalizeSize(size)}`;

/* ------------------------------------------------------------------ *
 * The code itself
 * ------------------------------------------------------------------ */

export function gtinCheckDigitOk(code) {
  if (!/^\d{8,14}$/.test(code)) return false;

  const digits = code.split("").map(Number);
  const check = digits.pop();

  // From the right: x3, x1, x3, ... - the same rule for every GTIN length.
  const sum = digits.reverse().reduce((total, digit, i) => total + digit * (i % 2 === 0 ? 3 : 1), 0);

  return (10 - (sum % 10)) % 10 === check;
}

/*
 * The code as it goes onto the variant, or null.
 *
 * A 14-digit GTIN with a leading zero is the same box as the 13 digits after
 * it, and Google wants the 12/13-digit form. Restricted circulation numbers
 * (UPC 2xxxx, EAN 020-029 and 2xx) are a shop's own labels, not the
 * manufacturer's, and Google rejects them.
 */
export function normalizeGtin(raw) {
  let code = String(raw ?? "").replace(/\D/g, "");

  while (code.length > 13 && code.startsWith("0")) code = code.slice(1);

  if (code.length !== 12 && code.length !== 13) return null;
  if (!gtinCheckDigitOk(code)) return null;
  if (code.replace(/^0+/, "").startsWith("2")) return null;
  if (/^0+$/.test(code)) return null;

  return code;
}

/* ------------------------------------------------------------------ *
 * Which stores
 * ------------------------------------------------------------------ */

const DEFAULT_STORES = "recYJgfQMAAXkrY4Q"; // UNION Amsterdam

export function barcodeStores(env = process.env) {
  return String(env.BARCODE_STORES ?? DEFAULT_STORES)
    .split(",")
    .map((id) => id.trim())
    .filter(Boolean);
}

/*
 * Whether a store takes part. Merchants rows reach this service in two
 * shapes: { recordId, fields } from server.js and the Airtable fields with
 * "Record ID" in them from autopricing.
 */
export function barcodesOn(merchant, env = process.env) {
  const wanted = barcodeStores(env);

  if (!merchant || !wanted.length) return false;

  const fields = merchant.fields || merchant;
  const ids = [merchant.recordId, fields["Record ID"], fields["Client ID"]].filter(Boolean).map(String);

  return ids.some((id) => wanted.includes(id));
}

/* ------------------------------------------------------------------ *
 * Supabase
 * ------------------------------------------------------------------ */

/*
 * The three calls this file makes, over REST. Handed in so the tests can
 * pass plain objects (barcodes.test.mjs).
 */
export function supabaseBarcodeDb({ supabaseUrl, supabaseKey, fetchImpl = fetch }) {
  const base = String(supabaseUrl || "").replace(/[/]+$/, "") + "/rest/v1";
  const headers = { apikey: supabaseKey, Authorization: `Bearer ${supabaseKey}` };

  // Paged: Supabase gives at most 1000 rows whatever limit is asked.
  async function select(table, query) {
    const rows = [];

    for (let from = 0; ; from += 1000) {
      const res = await fetchImpl(`${base}/${table}?${query}`, {
        headers: { ...headers, Range: `${from}-${from + 999}`, "Range-Unit": "items" }
      });

      if (!res.ok) throw new Error(`Supabase ${table} ${res.status}: ${(await res.text()).slice(0, 200)}`);

      const page = await res.json();
      rows.push(...page);

      if (page.length < 1000) return rows;
    }
  }

  async function upsert(table, rows, onConflict) {
    for (let i = 0; i < rows.length; i += 500) {
      const res = await fetchImpl(`${base}/${table}?on_conflict=${onConflict}`, {
        method: "POST",
        headers: {
          ...headers,
          "Content-Type": "application/json",
          Prefer: "resolution=merge-duplicates,return=minimal"
        },
        body: JSON.stringify(rows.slice(i, i + 500))
      });

      if (!res.ok) throw new Error(`Supabase ${table} upsert ${res.status}: ${(await res.text()).slice(0, 200)}`);
    }
  }

  return { select, upsert };
}

const inList = (values) =>
  "in.(" + values.map((v) => `"${String(v).replace(/["\\]/g, "")}"`).join(",") + ")";

async function selectBySku(db, table, columns, skus) {
  const rows = [];

  for (let i = 0; i < skus.length; i += 80) {
    rows.push(...(await db.select(table, `select=${columns}&sku=${encodeURIComponent(inList(skus.slice(i, i + 80)))}`)));
  }

  return rows;
}

/* ------------------------------------------------------------------ *
 * StockX
 * ------------------------------------------------------------------ */

const euOfChart = (variant) =>
  (variant?.sizeChart?.availableConversions || [])
    .find((entry) => String(entry.type).toLowerCase() === "eu")?.size || null;

/*
 * StockX's variants as EU size -> code, the size by variantId from
 * market_products.stockx_sizes, else the variant's own size chart.
 *
 * Every code of a variant is tried, EAN-13 first; one that fails the
 * checks is no code at all, never a reason to take the next variant's.
 */
export function stockxCodesBySize(variants, stockxSizes = []) {
  const euById = new Map(
    (Array.isArray(stockxSizes) ? stockxSizes : [])
      .filter((s) => s?.variantId && s?.eu)
      .map((s) => [String(s.variantId), String(s.eu)])
  );

  const bySize = new Map();

  for (const variant of Array.isArray(variants) ? variants : []) {
    const eu = euById.get(String(variant?.variantId || variant?.id || "")) ||
      String(euOfChart(variant) || "").replace(/^EU\s*/i, "");
    const size = normalizeSize(eu);

    if (!size || bySize.get(size)) continue;

    const gtins = [...(variant?.gtins || [])].sort((a, b) =>
      (String(b?.type || "").toUpperCase() === "EAN-13") - (String(a?.type || "").toUpperCase() === "EAN-13")
    );

    const code = gtins.map((g) => normalizeGtin(g?.identifier)).find(Boolean) || null;

    bySize.set(size, code);
  }

  return bySize;
}

/* ------------------------------------------------------------------ *
 * The lookup
 * ------------------------------------------------------------------ */

const RETRY_DAYS = () => Number(process.env.BARCODE_STOCKX_RETRY_DAYS || 30);

/*
 * Codes for a set of (sku, size) pairs.
 *
 * wanted:    [{ sku, size }]
 * stockx:    a client with call(url) (stockxSizes.createStockxClient), or
 *            null to use only what is stored
 * maxStockx: at most this many StockX products asked in one go
 *
 * Returns { codes: Map(key -> code), stats }. A pair without a code is
 * simply absent from the map.
 */
export async function lookupBarcodes({ db, wanted, stockx = null, maxStockx = 50, now = new Date(), log = console }) {
  const stats = { wanted: 0, bol: 0, cache: 0, stockx: 0, stockxProducts: 0, stockxCapped: 0, stockxFailed: 0, none: 0, noStockxId: 0 };
  const codes = new Map();

  const pairs = new Map();
  for (const { sku, size } of wanted || []) {
    const key = barcodeKey(sku, size);
    if (clean(sku) && normalizeSize(size) && !pairs.has(key)) pairs.set(key, { sku: clean(sku), size: normalizeSize(size) });
  }

  stats.wanted = pairs.size;
  if (!pairs.size) return { codes, stats };

  const skus = [...new Set([...pairs.values()].map((p) => p.sku))];

  // 1. bol_barcodes
  for (const row of await selectBySku(db, "bol_barcodes", "sku,size,ean,gtin", skus)) {
    const key = barcodeKey(row.sku, row.size);
    if (!pairs.has(key) || codes.has(key)) continue;

    const code = normalizeGtin(row.ean) || normalizeGtin(row.gtin);
    if (code) { codes.set(key, code); stats.bol += 1; }
  }

  // 2. our cache; a recent "nothing" means: do not ask StockX again yet
  const askedRecently = new Set();
  const retryBefore = now.getTime() - RETRY_DAYS() * 24 * 3600 * 1000;

  for (const row of await selectBySku(db, "product_barcodes", "sku,size,ean,checked_at", skus)) {
    const key = barcodeKey(row.sku, row.size);
    if (!pairs.has(key) || codes.has(key)) continue;

    const code = normalizeGtin(row.ean);

    if (code) { codes.set(key, code); stats.cache += 1; continue; }
    if (new Date(row.checked_at).getTime() > retryBefore) askedRecently.add(key);
  }

  // 3. StockX, for what is left and not asked recently
  const open = new Map();
  for (const [key, pair] of pairs) {
    if (codes.has(key) || askedRecently.has(key)) continue;
    if (!open.has(pair.sku)) open.set(pair.sku, []);
    open.get(pair.sku).push(pair.size);
  }

  if (stockx && open.size) {
    const products = new Map(
      (await selectBySku(db, "market_products", "sku,stockx_product_id,stockx_sizes", [...open.keys()]))
        .filter((row) => row.stockx_product_id)
        .map((row) => [clean(row.sku), row])
    );

    const cacheRows = [];

    for (const [sku, sizes] of open) {
      const product = products.get(sku);

      if (!product) { stats.noStockxId += sizes.length; continue; }
      if (stats.stockxProducts >= maxStockx) { stats.stockxCapped += 1; continue; }

      stats.stockxProducts += 1;

      let bySize;

      try {
        bySize = stockxCodesBySize(
          await stockx.call(`${VARIANTS_URL}/${product.stockx_product_id}/variants`),
          product.stockx_sizes
        );
      } catch (error) {
        stats.stockxFailed += 1;
        log.warn?.("BARCODES STOCKX FAILED", { sku, error: error.message });
        continue;
      }

      const checkedAt = now.toISOString();

      // Every size StockX knows goes in the cache, not only the ones asked.
      for (const [size, code] of bySize) {
        cacheRows.push({ sku, size, ean: code, source: "stockx", stockx_product_id: product.stockx_product_id, checked_at: checkedAt });
      }

      for (const size of sizes) {
        const code = bySize.get(size) || null;

        if (code) { codes.set(barcodeKey(sku, size), code); stats.stockx += 1; }
        else if (!bySize.has(size)) {
          cacheRows.push({ sku, size, ean: null, source: "stockx", stockx_product_id: product.stockx_product_id, checked_at: checkedAt });
        }
      }
    }

    if (cacheRows.length) {
      await db.upsert("product_barcodes", cacheRows, "sku,size").catch((error) =>
        log.error?.("BARCODES CACHE NOT SAVED", { rows: cacheRows.length, error: error.message })
      );
    }
  }

  stats.none = stats.wanted - codes.size;

  return { codes, stats };
}

/*
 * For the writers: a function (sku, size) -> code or undefined, for every
 * size of the given style codes, or null when the store does not take part.
 *
 * Never fatal: a page without a barcode is how pages were made until now,
 * and the nightly backfill tries again.
 */
export async function barcodeFinderFor({
  merchant, entries, supabaseUrl, supabaseKey, stockx = null, maxStockx = 20, env = process.env, log = console, db = null
}) {
  if (!barcodesOn(merchant, env) || !entries?.length) return null;

  try {
    const { codes, stats } = await lookupBarcodes({
      db: db || supabaseBarcodeDb({ supabaseUrl, supabaseKey }),
      wanted: entries.flatMap(({ sku, sizes }) => (sizes || []).map((size) => ({ sku, size }))),
      stockx,
      maxStockx,
      log
    });

    log.log?.("BARCODES FOR NEW VARIANTS " + JSON.stringify(stats));

    return (sku, size) => codes.get(barcodeKey(sku, size));
  } catch (error) {
    log.error?.("BARCODES NOT LOOKED UP", { error: error.message });
    return null;
  }
}

/*
 * The same, asked per style code at the moment sizes are made: an async
 * (sku, sizes) -> (size -> code) for standardWriter, or null when the store
 * does not take part.
 */
export function barcodeLookupFor({ merchant, supabaseUrl, supabaseKey, stockx = null, maxStockx = 5, env = process.env, log = console, db = null }) {
  if (!barcodesOn(merchant, env)) return null;

  const store = db || supabaseBarcodeDb({ supabaseUrl, supabaseKey });

  return async (sku, sizes) => {
    const { codes } = await lookupBarcodes({
      db: store, wanted: sizes.map((size) => ({ sku, size })), stockx, maxStockx, log
    });

    return (size) => codes.get(barcodeKey(sku, size));
  };
}

/* ------------------------------------------------------------------ *
 * The backfill
 * ------------------------------------------------------------------ */

const SIZE_OPTION = /^(maat|maten|size|sizes|taille|tailles|gr[oö](ss|ß)e|grootte|talla|tamanho|misura)$/i;
const DELIVERY = /^(levering|delivery)$/i;

// The size of a variant, whatever the shop named the option.
export function sizeOfVariant(variant) {
  const options = variant?.selectedOptions || [];

  return (
    options.find((o) => SIZE_OPTION.test(String(o.name || "").trim()))?.value ||
    options.find((o) => !DELIVERY.test(String(o.name || "").trim()))?.value ||
    ""
  );
}

const STORE_VARIANTS = `
  query storeVariants($after: String) {
    productVariants(first: 250, after: $after) {
      pageInfo { hasNextPage endCursor }
      nodes {
        id
        sku
        barcode
        selectedOptions { name value }
        product { id }
      }
    }
  }
`;

const SET_BARCODES = `
  mutation setBarcodes($productId: ID!, $variants: [ProductVariantsBulkInput!]!) {
    productVariantsBulkUpdate(productId: $productId, variants: $variants) {
      productVariants { id barcode }
      userErrors { field message }
    }
  }
`;

export async function readStoreVariants(graphql) {
  const variants = [];
  let after = null;

  for (;;) {
    const data = await graphql(STORE_VARIANTS, { after });
    const page = data?.productVariants;

    variants.push(...(page?.nodes || []));

    if (!page?.pageInfo?.hasNextPage) return variants;
    after = page.pageInfo.endCursor;
  }
}

/*
 * What the backfill would write, decided from plain objects.
 *
 * variants: Shopify variants (id, sku, barcode, selectedOptions, product.id)
 * codes:    Map(barcodeKey -> code)
 */
export function planBarcodeFill(variants, codes) {
  const counts = { variants: 0, noSku: 0, hasBarcode: 0, invalidExisting: 0, empty: 0, fill: 0, fillStandard: 0, noCode: 0 };
  const byProduct = new Map();
  const missing = new Map();

  for (const variant of variants) {
    counts.variants += 1;

    const sku = clean(variant.sku);
    if (!sku) { counts.noSku += 1; continue; }

    if (String(variant.barcode || "").trim()) {
      counts.hasBarcode += 1;
      if (!normalizeGtin(variant.barcode)) counts.invalidExisting += 1;
      continue;
    }

    counts.empty += 1;

    const size = sizeOfVariant(variant);
    const code = codes.get(barcodeKey(sku, size));

    if (!code) {
      counts.noCode += 1;
      missing.set(barcodeKey(sku, size), { sku, size: normalizeSize(size) });
      continue;
    }

    counts.fill += 1;
    if (isStandardVariant(variant)) counts.fillStandard += 1;

    const productId = variant.product?.id;
    if (!byProduct.has(productId)) byProduct.set(productId, []);
    byProduct.get(productId).push({ id: variant.id, barcode: code });
  }

  return { counts, byProduct, missing: [...missing.values()] };
}

/*
 * One store: read every variant, look up the empty ones, write per product.
 * Dry unless apply.
 */
export async function backfillStoreBarcodes({ graphql, db, stockx = null, apply = false, maxStockx = 150, log = console, storeName = "" }) {
  const variants = await readStoreVariants(graphql);

  const empty = variants.filter((v) => clean(v.sku) && !String(v.barcode || "").trim());

  const { codes, stats } = await lookupBarcodes({
    db,
    wanted: empty.map((v) => ({ sku: v.sku, size: sizeOfVariant(v) })),
    stockx,
    maxStockx,
    log
  });

  const plan = planBarcodeFill(variants, codes);
  const report = { store: storeName, apply, ...plan.counts, products: plan.byProduct.size, lookup: stats, written: 0, failed: [], missingSample: plan.missing.slice(0, 25) };

  if (!apply) return report;

  for (const [productId, list] of plan.byProduct) {
    try {
      const data = await graphql(SET_BARCODES, { productId, variants: list });
      const errors = data?.productVariantsBulkUpdate?.userErrors || [];

      if (errors.length) report.failed.push({ productId, error: errors.map((e) => e.message).join("; ") });
      else report.written += list.length;
    } catch (error) {
      report.failed.push({ productId, error: error.message });
    }
  }

  return report;
}
