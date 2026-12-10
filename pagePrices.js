/*
 * The first prices of a page we make for a product a store added.
 *
 * The model (Dario, 06-12-2026): autopricing sets a product's first prices
 * when it is added - every size, also the ones we hold none of - and from
 * there the store (Price Sync off) or the push (Price Sync on) takes over.
 *
 * Sizes we hold keep the price of our pair (desiredListings): that is the
 * price the store's margin gate judges our stock by, so it has to fit. This
 * only names the sizes without our stock, which used to get our lowest
 * price whatever the market said.
 *
 * Same arithmetic as the autopricing pass (autoprice.js priceSize): the
 * market's cheapest fresh cost plus the store's margins - its own bands
 * when it has Autopricing? on. A size the market has no fresh cost for
 * gets no price here, and falls back to the lowest of ours as before.
 */
import { priceSize, readOwnBands, allowedSources, outlierKeys } from "./autoprice.js";
import { refreshMarketPrices, readDewuFee, supabase } from "./marketPrices.js";
import { normalizeSize as sizeKey } from "./sizes.js";
import { STORE_MARGINS } from "./storePricing.js";

const clean = (sku) => String(sku || "").trim().toUpperCase().replace(/\s+/g, "-");

export async function marketPricesForPages({
  skus,
  merchantRecordId,
  merchantFields,
  supabaseUrl,
  supabaseKey,
  refresh = true,
  env = process.env,
  log = console
}) {
  const wanted = [...new Set((skus || []).map(clean).filter(Boolean))];
  const prices = new Map();

  if (!wanted.length || !supabaseUrl || !supabaseKey) return prices;

  const db = supabase({ supabaseUrl, supabaseKey });

  if (refresh) {
    const sources = allowedSources(merchantFields);
    const skipDewu = Boolean(sources && !sources.has("dewu"));
    const dewuFee = skipDewu ? 0 : await readDewuFee({ airtableToken: env.AIRTABLE_TOKEN, airtableBaseId: env.AIRTABLE_BASE_ID }).catch(() => null);

    await refreshMarketPrices(wanted, { db, retailedKey: "", dewuFee, skipDewu: skipDewu || dewuFee === null, log });
  }

  /*
    The store's own margins: the ones it saved for its Lojiq Stock in the
    portal (put on the fields by the consignment run), else its autopricing
    settings when it has the subscription.
  */
  const injected = readOwnBands(merchantFields?.[STORE_MARGINS]);
  const [settings] = !injected.length && merchantFields?.["Autopricing?"] && merchantRecordId
    ? await db.select("autoprice_settings", "select=margin_bands&merchant_record_id=eq." + encodeURIComponent(merchantRecordId)).catch(() => [])
    : [];
  const ownBands = injected.length ? injected : readOwnBands(settings?.margin_bands);

  const observations = new Map();
  const list = "(" + wanted.map((s) => `"${s}"`).join(",") + ")";

  for (const r of await db.select("market_prices", "select=sku,size,source,cost,observed_at&order=sku,size,source&sku=in." + list)) {
    const key = clean(r.sku) + "|" + sizeKey(r.size);
    if (!observations.has(key)) observations.set(key, {});
    observations.get(key)[r.source] = { cost: Number(r.cost), observedAt: r.observed_at };
  }

  const outliers = outlierKeys(observations, { sources: allowedSources(merchantFields) });

  for (const [key, seen] of observations) {
    const decided = priceSize({ observations: seen, merchantFields, ownBands: ownBands.length ? ownBands : null, outlier: outliers.has(key) });
    if (decided.status !== "open" || !(decided.price > 0)) continue;

    const [sku, size] = key.split("|");
    if (!prices.has(sku)) prices.set(sku, new Map());
    prices.get(sku).set(size, decided.price);
  }

  return prices;
}

/*
 * Name and brand of a style nobody holds, for its page: from the trend
 * list, else StockX's, as the autopricing pages do (standardPages.js).
 * null when neither knows it.
 */
import { createStockxClient } from "./stockxSizes.js";

let stockx = null;

export async function stockxTitle(sku, { supabaseUrl = process.env.SUPABASE_URL, supabaseKey = process.env.SUPABASE_SERVICE_ROLE_KEY } = {}) {
  const wanted = clean(sku);

  // The trend list already named it for the store that saw it there.
  if (supabaseUrl && supabaseKey) {
    const [row] = await supabase({ supabaseUrl, supabaseKey })
      .select("store_trend_suggestions", "select=name,brand&name=not.is.null&limit=1&sku=eq." + encodeURIComponent(wanted))
      .catch(() => []);
    if (row?.name) return { title: row.name, brand: row.brand || "" };
  }

  stockx = stockx || createStockxClient();
  const search = await stockx.call(`https://api.stockx.com/v2/catalog/search?query=${encodeURIComponent(wanted)}`);
  const hit = (search?.products || []).find((p) => clean(p.styleId) === wanted);

  return hit ? { title: hit.title || wanted, brand: hit.brand || "" } : null;
}
