/*
 * Autopricing prices on a store's own variants.
 *
 * For a store with its own autopricing margins (autoprice_settings) and only
 * for the products it put live in the portal (autoprice_live). Everything
 * else stays in test mode: priced in autoprice_listings, shown in the portal,
 * never written to Shopify.
 *
 * Left alone:
 *   - a size with a Custom Price: the store priced it itself (own stock, or
 *     simply its own choice);
 *   - a size on "Keep my price" (price_mode own), set in the portal: the
 *     store keeps that price, live product or not;
 *   - a closed size (no fresh cost): its price stays as it was, and it stops
 *     selling without stock (closedSizes.js);
 *   - a size whose shop price already is the autopricing price;
 *   - a size the store holds itself, on its own stock location ("Shopify
 *     Own Stock Location ID" in Merchants): its own price stays while it has
 *     a pair, and autopricing takes the size over once that is sold. Only
 *     for stores that keep real stock on a location of their own; without
 *     the field nothing changes (Dario, 12-12-2026).
 *
 *   - a size that is gone from the shop (status inactive): Shopify refuses
 *     the whole product when one variant in the call no longer exists, so
 *     one deleted size kept 75 SNEAKEREGEER products on their old prices
 *     (15-12-2026);
 *   - a size we push a price for (shopify_price set): Lojiq Stock is priced
 *     by the consignment push every 30 minutes, with the same margins since
 *     the Pricing tab (07-12-2026). Writing it here as well would have the
 *     two take turns. Every store gets free autopricing now, most of them
 *     with our stock, so this had to be settled before that went out;
 *   - a size with our stock on our location in the shop itself. shopify_price
 *     is missing on most of those (SNEAKEREGEER: 535 of 5.700), and then the
 *     two did take turns: a size of ours stood at the autopricing price until
 *     the next push put it back (15-12-2026). Only with Price Sync? on;
 *     without it the push sets no prices.
 */
import { syncClosedSizes } from "./closedSizes.js";

const UPDATE = `
  mutation autopriceLive($productId: ID!, $variants: [ProductVariantsBulkInput!]!) {
    productVariantsBulkUpdate(productId: $productId, variants: $variants) {
      productVariants { id price }
      userErrors { field message }
    }
  }
`;

const STOCK_AT = `
  query ownStock($id: ID!, $location: ID!) {
    product(id: $id) {
      variants(first: 250) {
        nodes { legacyResourceId inventoryItem { inventoryLevel(locationId: $location) { quantities(names: ["available"]) { quantity } } } }
      }
    }
  }
`;

const clean = (sku) => String(sku || "").trim().toUpperCase().replace(/\s+/g, "-");
const gid = (kind, id) => (String(id).startsWith("gid://") ? String(id) : `gid://shopify/${kind}/${id}`);

/*
 * What would change: one entry per variant whose price moves.
 * listings: store_listings rows; prices: Map "SKU|size" -> price.
 */
export function planLivePrices({ listings, prices, ownStock = null, lojiqStock = null }) {
  const changes = [];
  const skipped = { custom: 0, own: 0, ours: 0, same: 0, noPrice: 0, ownStock: 0, gone: 0 };

  for (const l of listings) {
    if (!l.shopify_variant_id || !l.shopify_product_id) continue;
    if (l.status && l.status !== "active") { skipped.gone += 1; continue; }

    const price = prices.get(clean(l.sku) + "|" + String(l.size || "").trim());

    if (!(price > 0)) { skipped.noPrice += 1; continue; }
    if (Number(l.custom_price) > 0 || l.price_mode === "custom") { skipped.custom += 1; continue; }
    if (l.price_mode === "own") { skipped.own += 1; continue; }
    if (Number(l.shopify_price) > 0 || lojiqStock?.has(String(l.shopify_variant_id))) { skipped.ours += 1; continue; }
    if (ownStock?.has(String(l.shopify_variant_id))) { skipped.ownStock += 1; continue; }

    const now = Number(l.store_price ?? l.shopify_price);

    if (Number.isFinite(now) && Math.abs(now - price) < 0.005) { skipped.same += 1; continue; }

    changes.push({
      sku: clean(l.sku), size: l.size, productId: l.shopify_product_id, variantId: l.shopify_variant_id,
      from: Number.isFinite(now) ? now : null, to: price
    });
  }

  return { changes, skipped };
}

/*
 * The variants of these products with a pair on one location: the store's
 * own, or ours in its shop.
 * Only asked for the products whose prices would move, so a pass costs one
 * read per changed product, not one per product in the shop.
 */
export async function readStockAt({ graphql, productIds, locationId }) {
  const held = new Set();

  for (const productId of productIds) {
    const data = await graphql(STOCK_AT, { id: gid("Product", productId), location: gid("Location", locationId) });

    for (const v of data?.product?.variants?.nodes || []) {
      const available = Number(v?.inventoryItem?.inventoryLevel?.quantities?.[0]?.quantity) || 0;
      if (available > 0) held.add(String(v.legacyResourceId));
    }
  }

  return held;
}

export async function writeLivePrices({ db, graphql, merchantId, liveSkus, rows, apply = true, ownLocationId = "", lojiqLocationId = "", closedStore = null, scope = null, log = console }) {
  if (!liveSkus.size) return { live: 0 };

  const prices = new Map();

  for (const r of rows) {
    if (r.status === "open" && r.price > 0 && liveSkus.has(r.sku)) prices.set(r.sku + "|" + r.size, r.price);
  }

  const list = [...liveSkus];
  const listings = [];

  for (let i = 0; i < list.length; i += 100) {
    // The catalogue keeps the store's own spelling, and a few are lower case.
    const spellings = list.slice(i, i + 100).flatMap((s) => [s, s.toLowerCase()]);
    const inList = "(" + [...new Set(spellings)].map((s) => `"${s}"`).join(",") + ")";
    const products = await db.select(
      "store_catalogue_products",
      "select=shopify_product_id&order=shopify_product_id.asc&merchant_record_id=eq." + encodeURIComponent(merchantId) + "&sku=in." + inList
    );
    const ids = [...new Set(products.map((p) => p.shopify_product_id).filter(Boolean))];

    if (!ids.length) continue;

    /*
      On the product id (idx_store_listings_lookup): store_listings has no
      index on merchant + sku, and a big store has 40k rows.
    */
    listings.push(...await db.select(
      "store_listings",
      "select=sku,size,status,shopify_product_id,shopify_variant_id,shopify_price,store_price,custom_price,price_mode&order=id.asc" +
        "&merchant_record_id=eq." + encodeURIComponent(merchantId) +
        "&shopify_product_id=in.(" + ids.map((id) => `"${id}"`).join(",") + ")"
    ));
  }

  let { changes, skipped } = planLivePrices({ listings, prices });

  /*
    Without knowing whose stock a size holds a change is never written: better
    a price that waits a pass than a pair sold at the wrong one.
  */
  if ((ownLocationId || lojiqLocationId) && changes.length) {
    if (!graphql) return { live: liveSkus.size, error: "stock location set, but no Shopify connection" };
    const productIds = [...new Set(changes.map((c) => c.productId))];
    const lojiqStock = lojiqLocationId ? await readStockAt({ graphql, productIds, locationId: lojiqLocationId }) : null;
    const ownStock = ownLocationId ? await readStockAt({ graphql, productIds, locationId: ownLocationId }) : null;
    ({ changes, skipped } = planLivePrices({ listings, prices, ownStock, lojiqStock }));
  }
  const byProduct = new Map();

  for (const c of changes) {
    if (!byProduct.has(c.productId)) byProduct.set(c.productId, []);
    byProduct.get(c.productId).push(c);
  }

  const problems = [];
  let written = 0;

  if (apply && graphql) {
    for (const [productId, group] of byProduct) {
      try {
        const data = await graphql(UPDATE, {
          productId: gid("Product", productId),
          variants: group.map((c) => ({ id: gid("ProductVariant", c.variantId), price: String(c.to) }))
        });
        const errors = data?.productVariantsBulkUpdate?.userErrors || [];

        if (errors.length) problems.push({ sku: group[0].sku, errors: errors.map((e) => e.message) });
        else written += group.length;
      } catch (error) {
        problems.push({ sku: group[0].sku, errors: [error.message] });
      }
    }
  }

  /*
    After the prices, so a size that opens again never sells at its old one.
    A problem here must not undo the prices that did land.
  */
  const closed = closedStore && graphql
    ? await syncClosedSizes({ graphql, listings, liveSkus, rows, store: closedStore, scope, apply }).catch((error) => ({ error: error.message }))
    : null;

  const report = {
    live: liveSkus.size, variants: listings.length, changes: changes.length, written, skipped, problems, closed,
    sample: changes.slice(0, 5)
  };

  log.log("AUTOPRICE LIVE " + JSON.stringify({ merchant: merchantId, apply, ...report, sample: undefined }));

  return report;
}
