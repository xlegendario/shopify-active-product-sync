/*
 * Autopricing preview for a store on the free autopricing (Dario, 09-12-2026).
 *
 * A store with the subscription (Autopricing? in Merchants) gets its whole
 * catalogue priced by autopriceRun.js, with a test mode for what it has not
 * put live. A store on the free plan only had its few live products priced,
 * so it could not see what autopricing would do for the rest - and that is
 * what makes it take the subscription.
 *
 * This pass fills that in: every active product of such a store, priced
 * with its own margins, into autoprice_listings, so the portal's Autopricing
 * tab shows "now in shop / autopricing / change" for all of it. It writes
 * nothing to Shopify, and it leaves alone the style codes the normal pass
 * owns (what the store added from us, what it put live): their rows carry
 * the price history the live writer smooths from.
 *
 * Market prices are only read here, not refreshed: the StockX Pro reader on
 * the VPS keeps every style code we know fresh. What a store carries that we
 * have never looked up is looked up a few hundred at a time per run
 * (discoverNew): a search and one price read on the shared StockX key per
 * style code, once, and from then on Pro prices it. Until then it shows as "not priced yet".
 */
import { allowedSources, outlierKeys, priceSize, readOwnBands } from "./autoprice.js";
import { PLAN_HOURS, planSettings } from "./autopricePlan.js";
import { refreshMarketPrices } from "./marketPrices.js";

// How many unknown style codes one run looks up per store.
const DISCOVER_PER_RUN = Number(process.env.AUTOPRICE_PREVIEW_DISCOVER || 300);

const clean = (sku) => String(sku || "").trim().toUpperCase().replace(/\s+/g, "-");

/*
 * Free autopricing: a store we reach in Shopify that does not only order by
 * hand. KEEP IN STEP with autopricingAccess in the portal (index.js).
 */
export function freeAutopricing(fields = {}) {
  const connected = Boolean(String(fields["Shopify Store URL"] || "").trim() && String(fields["Shopify Token"] || "").trim());
  const intake = String(fields["Order Intake"] || "").trim().toLowerCase();

  return connected && intake !== "manual";
}

// Rows for autoprice_listings, one per size with a market price; pure, for the test.
export function previewRows({ merchantId, skus, observations, merchantFields, ownBands, now = new Date() }) {
  const wanted = new Set(skus);
  const rows = [];
  // Nothing here is sold on, so a cost from a product that is read weekly will do.
  const settings = planSettings(PLAN_HOURS.weekly);
  const outliers = outlierKeys(observations, { now, settings, sources: allowedSources(merchantFields) });

  for (const [key, seen] of observations) {
    const [sku, size] = key.split("|");
    if (!wanted.has(sku)) continue;

    // No previous price: nothing is in the shop from us, so no slow steps either.
    const d = priceSize({ observations: seen, previous: null, merchantFields, ownBands, outlier: outliers.has(key), now, settings });

    rows.push({
      merchant_record_id: merchantId, sku, size, status: d.status, source: d.source, cost: d.cost, basis: d.basis,
      target_price: d.targetPrice, price: d.price, reason: d.reason,
      priced_at: d.pricedAt ? new Date(d.pricedAt).toISOString() : null, updated_at: now.toISOString()
    });
  }

  return rows;
}

/*
 * The style codes in skus that market_products does not know, up to limit,
 * looked up (refreshMarketPrices finds them on each platform and reads a
 * first price). Returns how many were looked up.
 */
export async function discoverNew({ db, skus, limit = DISCOVER_PER_RUN, refresh = refreshMarketPrices, log = console }) {
  if (!(limit > 0)) return 0;

  const known = new Set();
  for (let i = 0; i < skus.length; i += 100) {
    const list = "(" + skus.slice(i, i + 100).map((s) => `"${s.replace(/"/g, "")}"`).join(",") + ")";
    for (const r of await db.select("market_products", "select=sku&order=sku&sku=in." + encodeURIComponent(list))) known.add(clean(r.sku));
  }

  const unknown = skus.filter((sku) => !known.has(sku)).slice(0, limit);
  if (!unknown.length) return 0;

  // No Dewu reads and no GOAT calls: the store's own preview does not need them to start.
  await refresh(unknown, { db, retailedKey: "", skipDewu: true, log });
  return unknown.length;
}

export async function previewMerchant({ db, merchant, discoverLimit = DISCOVER_PER_RUN, log = console }) {
  const merchantId = merchant["Record ID"];
  const forStore = "merchant_record_id=eq." + encodeURIComponent(merchantId);

  if (merchant["Autopricing?"] || !freeAutopricing(merchant)) return null;

  const [settings] = await db.select("autoprice_settings", "select=margin_bands&" + forStore).catch(() => []);
  const ownBands = readOwnBands(settings?.margin_bands);

  // The portal makes the row (from the store's agreement) when the store opens the tab.
  if (!ownBands.length) return null;

  const [products, choices, live] = await Promise.all([
    db.select("store_catalogue_products", "select=sku&status=eq.active&order=sku.asc&" + forStore),
    db.select("store_catalogue_choices", "select=sku&choice=eq.add&order=sku.asc&" + forStore).catch(() => []),
    db.select("autoprice_live", "select=sku&order=sku.asc&" + forStore).catch(() => [])
  ]);

  const owned = new Set([...choices, ...live].map((r) => clean(r.sku)));
  const skus = [...new Set(products.map((p) => clean(p.sku)).filter((sku) => sku && !owned.has(sku)))];
  const observations = new Map();

  for (let i = 0; i < skus.length; i += 100) {
    const list = "(" + skus.slice(i, i + 100).map((s) => `"${s.replace(/"/g, "")}"`).join(",") + ")";

    // Ordered, or the Range pages can skip and repeat rows (see autopriceRun.js).
    for (const r of await db.select("market_prices", "select=sku,size,source,cost,observed_at&order=sku,size,source&sku=in." + encodeURIComponent(list))) {
      const key = r.sku + "|" + r.size;
      if (!observations.has(key)) observations.set(key, {});
      observations.get(key)[r.source] = { cost: Number(r.cost), observedAt: r.observed_at };
    }
  }

  const rows = previewRows({ merchantId, skus, observations, merchantFields: merchant, ownBands });
  const discovered = await discoverNew({ db, skus, limit: discoverLimit, log }).catch((error) => {
    log.log("AUTOPRICE PREVIEW lookup failed for " + merchant["Client ID"] + ": " + error.message);
    return 0;
  });

  await db.upsert("autoprice_listings", rows, "merchant_record_id,sku,size");

  const summary = {
    merchant: merchant["Client ID"], skus: skus.length, sizes: rows.length,
    open: rows.filter((r) => r.status === "open").length, looked_up: discovered
  };

  log.log("AUTOPRICE PREVIEW " + JSON.stringify(summary));

  return summary;
}
