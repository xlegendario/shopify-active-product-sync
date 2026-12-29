/*
 * One autopricing pass for one store.
 *
 * Reads the store's shelf (catalogue choices "add"), refreshes the market
 * prices that are due, decides every size with autoprice.js and writes the
 * outcome to autoprice_listings. A store with "Express Option?" on also gets
 * the open prices written to Shopify as "<size> / Standard" variants
 * (standardWriter.js); for any other store nothing goes to Shopify.
 */
import { allowedSources, outlierKeys, priceSize, readOwnBands } from "./autoprice.js";
import { planHours, planSettings, updateDue } from "./autopricePlan.js";
import { writeLivePrices } from "./livePriceWriter.js";
import { closedSizesStore } from "./closedSizes.js";
import { refreshMarketPrices, readDewuFee, supabase } from "./marketPrices.js";
import { expressOptionOn } from "./delivery.js";
import { writeStandardVariants } from "./standardWriter.js";
import { createMissingPages } from "./standardPages.js";
import { barcodeLookupFor } from "./barcodes.js";
import { networkOn, stockOnly } from "./supplierNetwork.js";

/*
 * Products a store may put on autopricing without the subscription
 * (Dario, 06-12-2026). KEEP IN STEP with FREE_AUTOPRICING in the portal.
 */
export const FREE_AUTOPRICING = 10;

const clean = (sku) => String(sku || "").trim().toUpperCase().replace(/\s+/g, "-");

export async function autopriceMerchant({ merchant, env = process.env, refresh = true, onlySkus = null, graphql = null, apply = true, photoSources = [], log = console }) {
  const merchantId = merchant["Record ID"];
  const db = supabase({ supabaseUrl: env.SUPABASE_URL, supabaseKey: env.SUPABASE_SERVICE_ROLE_KEY });

  const forStore = "merchant_record_id=eq." + encodeURIComponent(merchantId);

  /*
    A store prices with its own margins (autoprice_settings, set in the
    portal's Pricing tab) when it has a row there and one of:
      - Autopricing? ticked in Merchants: the subscription, every active
        product, with a test mode for the ones not put live yet;
      - margins saved in the Pricing tab (lojiq_stock), so its Lojiq Stock
        and its autopricing follow the same margins;
      - products on the free autopricing (FREE_AUTOPRICING, any store with a
        Shopify token).
    Without any of those the row is kept but not used: priced as before
    (Firm Range, Price Sync?).
  */
  const subscribed = Boolean(merchant["Autopricing?"]);
  const [settingsRow] = await db.select("autoprice_settings", "select=margin_bands,lojiq_stock,updated_at&" + forStore)
    .catch(() => db.select("autoprice_settings", "select=margin_bands&" + forStore))
    .catch(() => []);
  const ownBands = readOwnBands(settingsRow?.margin_bands);
  const allLive = ownBands.length
    ? (await db.select("autoprice_live", "select=sku,live_since&order=live_since.asc,sku.asc&" + forStore).catch(() => [])).map((r) => clean(r.sku))
    : [];
  // Without the subscription only the first FREE_AUTOPRICING products count; the portal refuses more.
  const liveSkus = new Set(subscribed ? allLive : allLive.slice(0, FREE_AUTOPRICING));
  const own = ownBands.length > 0 && (subscribed || settingsRow?.lojiq_stock === true || liveSkus.size > 0);

  // The plan's hours between updates; null is every round (Pro, and every store without the subscription).
  const hours = own && subscribed ? planHours(merchant) : null;
  const settings = planSettings(hours);

  let skus = onlySkus;

  if (!skus && own && subscribed) {
    // Autopricing covers the whole active catalogue, not only what we added.
    const products = await db.select("store_catalogue_products", "select=sku&status=eq.active&order=sku.asc&" + forStore);
    skus = products.map((p) => p.sku);

    /*
      And what the store added that has no page yet ("We source it"): on a
      store with Express Option? this pass builds that page, so it has to be
      in scope, and live - the store chose it to sell (Dario, 07-12-2026).
      Once built it goes into autoprice_live below and stays live.
    */
    const onPage = new Set(skus.map(clean));
    const adds = await db.select(
      "store_catalogue_choices",
      "select=sku&choice=eq.add&status=eq.pending&order=sku.asc&merchant_record_id=eq." + encodeURIComponent(merchantId)
    ).catch(() => []);
    for (const add of adds) {
      const sku = clean(add.sku);
      if (!sku || onPage.has(sku)) continue;
      skus.push(sku);
      liveSkus.add(sku);
    }
  } else if (!skus) {
    const choices = await db.select(
      "store_catalogue_choices",
      "select=sku&choice=eq.add&merchant_record_id=eq." + encodeURIComponent(merchantId) + "&order=sku.asc"
    );
    skus = choices.map((c) => c.sku);
    // The free products are the store's own, not always ones it added from us.
    if (own) skus = [...skus, ...liveSkus];
  }

  skus = [...new Set(skus.map(clean).filter(Boolean))];

  let market = null;

  if (refresh) {
    const dewuFee = await readDewuFee({ airtableToken: env.AIRTABLE_TOKEN, airtableBaseId: env.AIRTABLE_BASE_ID });
    /*
      GOAT costs Retailed calls (one per product per day), so it is a switch
      of its own: AUTOPRICE_GOAT=true once the Retailed plan carries it.
    */
    const retailedKey = String(env.AUTOPRICE_GOAT || "").toLowerCase() === "true" ? env.RETAILED_API_KEY : "";
    // A store that does not price from Dewu does not spend Dewu reads.
    const sources = allowedSources(merchant);
    const skipDewu = Boolean(sources && !sources.has("dewu"));

    /*
      A whole catalogue is thousands of style codes. The StockX API is only
      the stand-in for Pro there, so it is read once a day instead of every
      six hours - Pro keeps them fresh. On a slower plan every platform
      waits as long as the plan does.
    */
    const pace = hours || 24;
    const every = own && subscribed ? { stockx_api: pace, dewu: pace, goat: pace } : undefined;
    const proSkip = hours ? { proSkipHours: settings.maxAgeHours.stockx_pro } : {};

    market = await refreshMarketPrices(skus, { db, retailedKey, dewuFee, skipDewu, log, ...(every ? { every } : {}), ...proSkip });
  }

  const observations = new Map();
  const previous = new Map();
  // Per style code, only kept on a slower plan: when it was priced, and its newest market price.
  const lastUpdate = new Map();
  const lastRead = new Map();
  const later = (map, sku, at) => { if (at && (!map.has(sku) || new Date(at) > new Date(map.get(sku)))) map.set(sku, at); };

  for (let i = 0; i < skus.length; i += 100) {
    const list = "(" + skus.slice(i, i + 100).map((s) => `"${s}"`).join(",") + ")";

    /*
      Ordered on purpose. select() pages through with Range headers, and
      without an order Postgres may hand back the pages in a different
      order each time - rows skipped on one page and repeated on the next.
      A batch of 100 style codes is ~8000 price rows, so it pages, and the
      skipped ones turned whole products "no fresh cost" (U9060PB, 17-11).
    */
    for (const r of await db.select("market_prices", "select=sku,size,source,cost,observed_at&order=sku,size,source&sku=in." + list)) {
      const key = r.sku + "|" + r.size;
      if (!observations.has(key)) observations.set(key, {});
      observations.get(key)[r.source] = { cost: Number(r.cost), observedAt: r.observed_at };
      later(lastRead, r.sku, r.observed_at);
    }

    for (const r of await db.select(
      "autoprice_listings",
      "select=sku,size,status,source,cost,target_price,price,reason,priced_at,updated_at&order=sku,size&merchant_record_id=eq." + encodeURIComponent(merchantId) + "&sku=in." + list
    )) {
      previous.set(r.sku + "|" + r.size, { status: r.status, price: Number(r.price) || null, pricedAt: r.priced_at, row: r });
      later(lastUpdate, r.sku, r.updated_at);
    }
  }

  const now = new Date();
  const rows = [];
  const kept = [];
  const tally = { open: 0, closed: 0, bySource: {} };
  const outliers = outlierKeys(observations, { now, settings, sources: allowedSources(merchant) });

  // Between updates a live product keeps the prices it has.
  const waiting = new Set(hours ? skus.filter((sku) => liveSkus.has(sku) && !updateDue({
    hours, lastUpdate: lastUpdate.get(sku), lastRead: lastRead.get(sku), marginsChanged: settingsRow?.updated_at, now
  })) : []);

  for (const key of new Set([...observations.keys(), ...previous.keys()])) {
    const [sku, size] = key.split("|");

    if (waiting.has(sku)) {
      const row = previous.get(key)?.row;
      if (!row) continue;

      tally[row.status] += 1;
      if (row.source) tally.bySource[row.source] = (tally.bySource[row.source] || 0) + 1;
      kept.push({ ...row, merchant_record_id: merchantId, price: Number(row.price) || null });
      continue;
    }

    /*
      In test mode nothing is in the shop yet, so there is no shown price to
      come down slowly from: the store sees the price its margins give, and
      sees a margin change straight away.
    */
    const inTest = own && subscribed && !liveSkus.has(sku);
    const d = priceSize({
      observations: observations.get(key) || {}, previous: inTest ? null : previous.get(key) || null,
      merchantFields: merchant, ownBands: own ? ownBands : null, outlier: outliers.has(key), now, settings
    });

    tally[d.status] += 1;
    if (d.source) tally.bySource[d.source] = (tally.bySource[d.source] || 0) + 1;

    rows.push({
      merchant_record_id: merchantId, sku, size, status: d.status, source: d.source, cost: d.cost,
      // basis only exists once sql/autoprice_margins.sql ran, and so do own margins.
      ...(own ? { basis: d.basis } : {}),
      target_price: d.targetPrice, price: d.price, reason: d.reason,
      priced_at: d.pricedAt ? new Date(d.pricedAt).toISOString() : null, updated_at: now.toISOString()
    });
  }

  await db.upsert("autoprice_listings", rows, "merchant_record_id,sku,size");
  // Not saved again, their updated_at is the last real update; Shopify still gets them.
  rows.push(...kept);

  const express = Boolean(graphql && expressOptionOn(merchant));

  /*
    The products the store put live get their prices in Shopify; the rest
    stays a preview. A store with Express Option? gets them on its Standard
    variants below instead: writing the size's own variants there would put
    the autopricing price on the Express variant, which is our consignors'
    stock and belongs to the consignment run.
  */
  // The supplier network prices those sizes instead; this run then only keeps the market fresh.
  const live = own && liveSkus.size && !express && !networkOn(merchant)
    ? await writeLivePrices({
        db, graphql, merchantId, liveSkus, rows, apply, log,
        ownLocationId: String(merchant["Shopify Own Stock Location ID"] || "").trim(),
        // The consignment push prices our stock only with both of these on.
        lojiqLocationId: merchant["Price Sync?"] && merchant["Consignment Sync?"] ? String(merchant["Shopify Location ID"] || "").trim() : "",
        closedStore: subscribed && !stockOnly(merchant) ? closedSizesStore({ env, clientId: merchant["Client ID"] }) : null,
        // Every style this run looked at, also the ones no market knows.
        scope: new Set(skus)
      })
    : null;

  let shopify = null;

  if (express) {
    const listingsBySku = new Map();

    for (const r of rows) {
      if (r.status !== "open" || !(r.price > 0)) continue;
      // With own margins only live products, the same test mode as without Express.
      if (own && subscribed && !liveSkus.has(r.sku)) continue;
      if (!listingsBySku.has(r.sku)) listingsBySku.set(r.sku, []);
      listingsBySku.get(r.sku).push({ size: r.size, price: r.price });
    }

    // With own margins, a product back in test mode keeps its Standard sizes as they are.
    const standardSkus = own && subscribed ? skus.filter((sku) => liveSkus.has(sku)) : skus;

    /*
      Sizes the store prices itself in the portal (custom, or Lojiq pricing
      off): their Standard variant keeps its price. Before 06-12-2026 this
      wrote over it every six hours, and the consignment run put it back.
    */
    const keep = new Set(
      (await db.select(
        "store_listings",
        "select=shopify_variant_id&status=eq.active&price_mode=in.(custom,own)&order=id.asc&merchant_record_id=eq." + encodeURIComponent(merchantId)
      ).catch(() => [])).map((r) => String(r.shopify_variant_id || "").replace(/\D/g, "")).filter(Boolean)
    );

    // Stored barcodes only; StockX is the nightly barcodes job's (barcodes.js).
    const barcodeLookup = barcodeLookupFor({
      merchant, supabaseUrl: env.SUPABASE_URL, supabaseKey: env.SUPABASE_SERVICE_ROLE_KEY, log
    });

    shopify = await writeStandardVariants({ graphql, skus: standardSkus, listingsBySku, apply, keep, barcodeLookup, log });

    /*
      A pair the store chose that has no page yet - nobody ever held it, so
      the consignment run never built one. With Standard it can be sold, so
      the page is made here and then given its Standard sizes.
    */
    const toBuild = (shopify.missing || []).filter((sku) => listingsBySku.has(sku));

    if (toBuild.length) {
      const drafts = new Set(
        (await db.select(
          "store_catalogue_choices",
          "select=sku,photos&photos=eq.own&merchant_record_id=eq." + encodeURIComponent(merchantId)
        ).catch(() => [])).map((c) => clean(c.sku))
      );

      const pages = await createMissingPages({
        graphql, merchant, skus: toBuild, listingsBySku, photoSources, drafts,
        supabaseUrl: env.SUPABASE_URL, supabaseKey: env.SUPABASE_SERVICE_ROLE_KEY, apply, log
      });

      const madeNow = [...pages.created, ...pages.drafts].filter((p) => p.productId);

      // A page made for a product the store added stays live from here on.
      if (apply && madeNow.length && own && subscribed) {
        await db.insertNew("autoprice_live", madeNow.map((p) => ({ merchant_record_id: merchantId, sku: clean(p.sku) })), "merchant_record_id,sku")
          .catch((err) => log.error("AUTOPRICE LIVE NOT SAVED", { merchant: merchant["Client ID"], error: err.message }));
      }
      const second = apply && madeNow.length
        ? await writeStandardVariants({
          graphql, skus: madeNow.map((p) => p.sku), listingsBySku, apply, keep, barcodeLookup, log,
          pageIds: new Map(madeNow.map((p) => [p.sku, p.productId]))
        })
        : null;

      shopify = { ...shopify, pages: { created: pages.created.length, drafts: pages.drafts.length, skipped: pages.skipped, problems: pages.problems }, afterPages: second };
    }
  }

  const summary = {
    merchant: merchant["Client ID"], skus: skus.length, sizes: rows.length, ...tally, market, shopify,
    ...(hours ? { plan: merchant["Autopricing Plan"], waiting: waiting.size } : {}),
    ...(own ? { ownMargins: ownBands.length, live } : {})
  };
  log.log("AUTOPRICE " + JSON.stringify(summary));

  return summary;
}
