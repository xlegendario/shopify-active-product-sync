/*
 * The consignment push, per store, as the service runs it.
 *
 * This is what create-all-products.mjs did from a laptop, turned round and
 * put where it belongs. Two things changed in the turning.
 *
 * It reads the store once instead of once per style code. Seven hundred and
 * twenty-four separate questions became two: what is on our location, and
 * what does the store already sell. For a store our size that is seconds
 * rather than minutes, and it is the same two questions however big the
 * catalogue gets.
 *
 * And it can now take things away. The old runner walked our stock and asked
 * the store about each pair, so a pair we no longer had was never asked
 * about and never switched off - a consignor could withdraw their shoe and it
 * stayed for sale. Reading our location first means the store's side of the
 * comparison is complete, so the planner sees both halves: what has to go on,
 * and what has to come off.
 *
 * Everything that decides is still in the modules it was in. This only
 * fetches, calls them in order, and writes.
 */
import { buildDesiredListings, normalizeSku, sizeKey } from "./desiredListings.js";
import { planListings, indexCurrentListings } from "./listingPlan.js";
import { ladderFor } from "./sizeLadders.js";
import { createStockxClient } from "./stockxSizes.js";
import { photoSources, photosForSkus, photosFor } from "./storePhotos.js";
import { createShopifyWriter, applyPlan, productImageUrl } from "./shopifyWriter.js";
import { wantsNormalizedPhotos, normalizedPhotoUrls, isNormalizedPhoto } from "./photoNormalize.js";
import { withStoreSkus } from "./merchantSkus.js";
import { sellersOnHoliday } from "./holiday.js";
import { readStoreState, readStoreStateForSkus, readOurLocationStock, readFlagSetting, readSellsWithoutStock } from "./storeState.js";
import { expressOptionOn } from "./delivery.js";
import { barcodeFinderFor } from "./barcodes.js";
import { showsDeals, dealChanges, writeDealChanges } from "./bfDeals.js";
import { STORE_MARGINS, nearestEnding, priceEnding, readStoreMargins, sortEuSizes } from "./storePricing.js";
import { marketPricesForPages, stockxTitle } from "./pagePrices.js";
import { supabase as marketDb } from "./marketPrices.js";
import { capNewSizes, networkOn, networkStock, stockOnly, withoutTheirs } from "./supplierNetwork.js";
import { draftStore, syncDelivery } from "./deliveryLabels.js";

/*
 * Our consignment stock, whole - but only what ships fast.
 *
 * Paged, because Supabase answers at most a thousand rows and a silent
 * thousand-row answer once made a full catalogue look like a small one.
 *
 * And filtered on the delivery time, because this is the one place where our
 * stock becomes somebody else's shop. A store that sells a pair from here
 * tells its own customer when it arrives, and that promise is built on a
 * consignor posting within two days. A supplier who first has to have the
 * pair sent to him from his own shelf abroad takes five, and those sizes
 * must not quietly end up on a shelf that promises two.
 *
 * An empty lead_time_days is the old promise, so nothing that was already
 * being pushed changes.
 */
export async function fetchConsignmentStock({ supabaseUrl, supabaseKey, slow = false, skus = null }) {
  /*
    A few style codes only (the quick run after a store adds products): one
    small read per batch instead of the whole shelf of ~60.000 rows. Matched
    without regard to case, and checked exactly afterwards.
  */
  if (skus) {
    const wanted = new Set([...skus].map(normalizeSku).filter(Boolean));
    const list = [...wanted];
    const found = [];

    for (let i = 0; i < list.length; i += 40) {
      const skuOr = list.slice(i, i + 40).map((sku) => `sku.ilike."${sku.replace(/"/g, "")}"`).join(",");
      const page = await fetchConsignmentRows({ supabaseUrl, supabaseKey, slow, skuOr });
      found.push(...page.filter((row) => wanted.has(normalizeSku(row.sku))));
    }

    return found;
  }

  return fetchConsignmentRows({ supabaseUrl, supabaseKey, slow });
}

async function fetchConsignmentRows({ supabaseUrl, supabaseKey, slow = false, skuOr = "" }) {
  const rows = [];

  /*
    slow: only what takes longer than two days - the supplier stock that a
    store with a Partner location gets there, apart from the rest.
  */
  const fast = `or(lead_time_days.is.null,lead_time_days.lte.2)`;
  const leadTime = skuOr
    ? `&and=(${slow ? "lead_time_days.gt.2" : fast},or(${encodeURIComponent(skuOr)}))`
    : slow ? `&lead_time_days=gt.2` : `&${fast.replace("(", "=(")}`;

  for (let from = 0; ; from += 1000) {
    const response = await fetch(
      `${supabaseUrl}/rest/v1/consignment_inventory` +
        `?select=id,sku,size,vat_type,selling_price_suggested,quantity,seller_id,` +
        `seller_record_id,brand,product_name,lead_time_days,contract_labels_only,own_stock,reference_price&quantity=gt.0` +
        leadTime,
      {
        headers: {
          apikey: supabaseKey,
          Authorization: `Bearer ${supabaseKey}`,
          Range: `${from}-${from + 999}`
        }
      }
    );

    const page = await response.json().catch(() => null);

    /*
      A database that is down has to sound like a database that is down.

      This read treated anything that was not an array as "no more rows" and
      handed back what it had - which for a 503 on the first page is an empty
      shelf. The push then concluded that nothing belonged in any store any
      more and set every quantity to zero, in every shop, on 25-09-2026 while
      Supabase was unreachable.
    */
    if (!response.ok || !Array.isArray(page)) {
      throw new Error(
        `Consignment stock could not be read (${response.status}): ` +
        `${JSON.stringify(page).slice(0, 150)}`
      );
    }

    if (!page.length) break;

    rows.push(...page);

    if (page.length < 1000) break;
  }

  /*
    Consignors who are away today (see holiday.js).

    Left out here rather than anywhere further down, so the whole push - the
    plan, the prices, the take-offs - sees the same shelf a withdrawn pair
    would leave behind. His rows are untouched; on the day after his holiday
    the next run puts the sizes back exactly as he left them.
  */
  const away = await sellersOnHoliday();

  if (away.size === 0) return rows;

  return rows.filter(
    (row) =>
      !away.has(String(row.seller_id || "").toUpperCase()) &&
      !away.has(String(row.seller_record_id || ""))
  );
}

/*
 * Prices we are not allowed to set.
 *
 * A store that sells the same pair itself owns that product page, and its
 * price is a decision it made. We add our stock to its variant on our own
 * location and leave the number alone; the customer sees one page, one
 * price, and the sum of both stocks.
 *
 * "Sells it itself" is read as stock at any location other than ours. That
 * is not perfect - a store with none left of its own reads as unowned for
 * one run - but it errs towards leaving prices untouched, which is the side
 * to err on.
 */
function dropPricesTheStoreOwns(plan, theirStock) {
  const keep = [];
  const left = [];

  for (const change of plan.setPrices) {
    if (theirStock.get(change.variantId) > 0) {
      left.push(change);
      continue;
    }

    keep.push(change);
  }

  return { setPrices: keep, pricesLeftAlone: left };
}

/*
 * Which variants have the store's flag wrong.
 *
 * The rule is the simplest one there is: we supply this pair, or we do not.
 * Read from what is actually on our location rather than from what the plan
 * meant to do, so a flag that ended up wrong for any reason is put right on
 * the next run instead of staying wrong forever.
 *
 * A variant that has never had the flag reads as null, which is not the same
 * as false and still has to be written.
 */
export function flagChangesFor(rows, flag) {
  if (!flag) return [];

  const changes = [];

  for (const row of rows) {
    const should = row.quantity > 0;
    const is = row.flagValue === null ? null : row.flagValue === "true";

    if (is === should) continue;

    changes.push({ variantId: row.variantId, sku: row.sku, size: row.size, value: should });
  }

  return changes;
}

/*
 * What our location will look like once the plan has run.
 *
 * Only used to say what a dry run would do. After a real run the store is
 * read again instead, because what happened beats what was intended.
 */
function afterPlan(rows, plan) {
  const next = new Map(rows.map((row) => [row.variantId, { ...row }]));

  for (const change of [...plan.setQuantities, ...plan.clearQuantities]) {
    const row = next.get(change.variantId);

    if (row) row.quantity = change.to;
  }

  return [...next.values()];
}

/*
 * One store, all the way through.
 *
 * Dry unless apply is true. The three merchant checkboxes are the answer to
 * what this may do: Consignment Sync at all, Product Sync to create pages
 * the store does not have, Price Sync to set the numbers.
 */
/*
 * The prices a shop set for itself, by "SKU|size".
 *
 * Kept on the listing rather than in a table of its own: that row already
 * knows the merchant, the SKU, the size and which Shopify variant it is,
 * so there is nothing to join and nothing to keep in step.
 *
 * Read per merchant, because a price is one shop's answer and means
 * nothing in another.
 */
/*
 * Which variant a custom or own price was set on. A store with Express and
 * Standard (delivery.js) has two variants per size, and "SKU|size" alone
 * cannot tell them apart: a Standard price would land on the Express
 * variant that carries our pair. Kept beside the plain map, as
 * map.byVariant: "SKU|size" -> [{ variantId (numeric), value }].
 */
function remember(map, key, variantId, value) {
  const id = String(variantId ?? "").replace(/\D/g, "");
  if (!id) return;
  if (!map.byVariant) map.byVariant = new Map();
  if (!map.byVariant.has(key)) map.byVariant.set(key, []);
  map.byVariant.get(key).push({ variantId: id, value });
}

const numericId = (gid) => String(gid ?? "").replace(/\D/g, "");

/*
 * For a store with Express and Standard: keep, per size, only the custom
 * or own price that was set on the variant our stock goes on (the one in
 * the store state, never a Standard). A size whose variant we cannot place
 * is left out rather than guessed. Works for the price map and the own set.
 */
export function onlyOurVariants(entries, stateRows) {
  const byVariant = entries?.byVariant;
  if (!byVariant) return entries;

  const ours = new Map(
    (stateRows || [])
      .filter((row) => row.variantId)
      .map((row) => [`${normalizeSku(row.sku)}|${sizeKey(row.size)}`, numericId(row.variantId)])
  );

  const isSet = entries instanceof Set;
  const kept = isSet ? new Set() : new Map();

  for (const key of isSet ? entries : entries.keys()) {
    const hit = (byVariant.get(key) || []).find((e) => e.variantId === ours.get(key));
    if (!hit) continue;
    if (isSet) kept.add(key); else kept.set(key, hit.value);
  }

  return kept;
}

/*
 * The store's own margins from the Pricing tab, when it saved them there
 * (lojiq_stock on). Empty - the Firm Range - when it did not, and also when
 * Supabase cannot be read: a price on the agreement is never wrong, only less
 * of the store's own choosing.
 */
export async function storeMarginsFor(merchantRecordId, { supabaseUrl, supabaseKey }) {
  if (!merchantRecordId || !supabaseUrl || !supabaseKey) return [];

  const url =
    String(supabaseUrl).replace(/[/]+$/, "") + "/rest/v1/autoprice_settings" +
    "?select=margin_bands&lojiq_stock=is.true" +
    "&merchant_record_id=eq." + encodeURIComponent(merchantRecordId);

  const response = await fetch(url, {
    headers: { apikey: supabaseKey, Authorization: "Bearer " + supabaseKey }
  }).catch(() => null);

  const rows = response && response.ok ? await response.json().catch(() => []) : [];

  return readStoreMargins(Array.isArray(rows) && rows[0] ? rows[0].margin_bands : []);
}

export async function customPricesFor(merchantRecordId, { supabaseUrl, supabaseKey }) {
  const prices = new Map();

  if (!merchantRecordId || !supabaseUrl || !supabaseKey) return prices;

  const base = String(supabaseUrl).replace(/[/]+$/, "");
  const page = 1000;

  /*
    Page by page. A store that names a price for fifty shoes is past a
    thousand sizes, and a single read would hand back the first thousand
    without saying so - the rest of its prices would quietly stop working.
  */
  for (let offset = 0; ; offset += page) {
    const url =
      base + "/rest/v1/store_listings" +
      "?select=sku,size,custom_price,shopify_variant_id" +
      "&merchant_record_id=eq." + encodeURIComponent(merchantRecordId) +
      "&price_mode=eq.custom" +
      "&custom_price=gt.0" +
      "&order=id.asc" +
      "&limit=" + page +
      "&offset=" + offset;

    const response = await fetch(url, {
      headers: { apikey: supabaseKey, Authorization: "Bearer " + supabaseKey }
    }).catch(() => null);

    const rows = response && response.ok ? await response.json().catch(() => []) : [];

    if (!Array.isArray(rows) || !rows.length) break;

    for (const row of rows) {
      const sku = normalizeSku(row.sku);
      const size = sizeKey(row.size);

      if (!sku || !size) continue;

      prices.set(sku + "|" + size, Number(row.custom_price));
      remember(prices, sku + "|" + size, row.shopify_variant_id, Number(row.custom_price));
    }

    if (rows.length < page) break;
  }

  return prices;
}

/*
 * What a store chose in its catalogue (the portal's My Shelf), by style.
 *
 * Unlike a price, a failed read here is not something to carry on without:
 * an empty answer would put our stock straight back on every page the
 * store unlinked. So it throws, and the store sits this run out.
 */
export async function catalogueChoicesFor(merchantRecordId, { supabaseUrl, supabaseKey }) {
  const choices = new Map();

  if (!merchantRecordId || !supabaseUrl || !supabaseKey) return choices;

  /*
    FIXED - read in pages. limit=50000 was capped at Supabase's 1000 rows
    without a word, so a store with more choices than that never had the
    rest carried out: UNION's 1682 left 539 pages it switched off live and
    its new picks never made (15-11-2026).
  */
  const page = 1000;

  for (let from = 0; ; from += page) {
    const response = await fetch(
      String(supabaseUrl).replace(/[/]+$/, "") + "/rest/v1/store_catalogue_choices" +
        "?select=sku,choice,photos,status,sell_without_stock" +
        "&merchant_record_id=eq." + encodeURIComponent(merchantRecordId) +
        "&order=sku.asc",
      {
        headers: {
          apikey: supabaseKey,
          Authorization: "Bearer " + supabaseKey,
          Range: `${from}-${from + page - 1}`
        }
      }
    );

    if (!response.ok) {
      throw new Error(`Could not read the store's catalogue choices (Supabase ${response.status})`);
    }

    const rows = await response.json();

    for (const row of rows) {
      const sku = normalizeSku(row.sku);
      if (sku) choices.set(sku, { choice: row.choice, photos: row.photos, status: row.status, sellWithoutStock: row.sell_without_stock ?? null });
    }

    if (rows.length < page) break;
  }

  return choices;
}

/*
 * The sizes a store prices itself, even with Price Sync on: "SKU|size".
 *
 * Own price means we leave the number alone and judge the pair against it,
 * exactly as for a store without Price Sync.
 */
export async function ownPricedFor(merchantRecordId, { supabaseUrl, supabaseKey }) {
  const own = new Set();

  if (!merchantRecordId || !supabaseUrl || !supabaseKey) return own;

  const base = String(supabaseUrl).replace(/[/]+$/, "");
  const page = 1000;

  for (let offset = 0; ; offset += page) {
    const response = await fetch(
      base + "/rest/v1/store_listings" +
        "?select=sku,size,shopify_variant_id" +
        "&merchant_record_id=eq." + encodeURIComponent(merchantRecordId) +
        "&price_mode=eq.own" +
        "&order=id.asc&limit=" + page + "&offset=" + offset,
      { headers: { apikey: supabaseKey, Authorization: "Bearer " + supabaseKey } }
    ).catch(() => null);

    const rows = response && response.ok ? await response.json().catch(() => []) : [];

    if (!Array.isArray(rows) || !rows.length) break;

    for (const row of rows) {
      const sku = normalizeSku(row.sku);
      const size = sizeKey(row.size);

      if (sku && size) {
        own.add(sku + "|" + size);
        remember(own, sku + "|" + size, row.shopify_variant_id, true);
      }
    }

    if (rows.length < page) break;
  }

  return own;
}

/*
 * Custom prices on sizes we hold none of.
 *
 * A store with Price Sync can name a price for any size in its catalogue,
 * not only the ones carrying our stock - it is their shop, and the portal
 * is where they price it. The sizes we do hold already get their custom
 * price through the plan; these are the rest, written as they are.
 *
 * Only active sizes, and only where the shop's price is not already that
 * number (store_price follows Shopify through the webhooks).
 */
export async function customPriceRowsFor(merchantRecordId, { supabaseUrl, supabaseKey }) {
  const rows = [];

  if (!merchantRecordId || !supabaseUrl || !supabaseKey) return rows;

  const base = String(supabaseUrl).replace(/[/]+$/, "");
  const page = 1000;

  for (let offset = 0; ; offset += page) {
    const response = await fetch(
      base + "/rest/v1/store_listings" +
        "?select=sku,size,shopify_product_id,shopify_variant_id,store_price,custom_price" +
        "&merchant_record_id=eq." + encodeURIComponent(merchantRecordId) +
        "&price_mode=eq.custom&custom_price=gt.0&status=eq.active" +
        "&order=id.asc&limit=" + page + "&offset=" + offset,
      { headers: { apikey: supabaseKey, Authorization: "Bearer " + supabaseKey } }
    ).catch(() => null);

    const found = response && response.ok ? await response.json().catch(() => []) : [];

    if (!Array.isArray(found) || !found.length) break;

    rows.push(...found);

    if (found.length < page) break;
  }

  return rows;
}

export function customPricesOffOurStock(rows, listings, ending = 0, stateRows = null) {
  const ours = new Set(listings.map((listing) => `${normalizeSku(listing.sku)}|${sizeKey(listing.size)}`));
  /*
    With Express and Standard, the size we hold has a second variant that is
    not ours: a custom price on that one (Standard) is written here like any
    other. Without state rows, the size as a whole counts as ours.
  */
  const ourVariant = stateRows
    ? new Map(stateRows.filter((r) => r.variantId).map((r) => [`${normalizeSku(r.sku)}|${sizeKey(r.size)}`, numericId(r.variantId)]))
    : null;
  const changes = [];

  for (const row of rows) {
    const sku = normalizeSku(row.sku);
    const size = sizeKey(row.size);
    const price = nearestEnding(Number(row.custom_price), ending);

    if (!sku || !size || !(price > 0) || !row.shopify_variant_id || !row.shopify_product_id) continue;
    if (ours.has(`${sku}|${size}`) && (!ourVariant || !ourVariant.has(`${sku}|${size}`) || ourVariant.get(`${sku}|${size}`) === numericId(row.shopify_variant_id))) continue;
    if (Number(row.store_price) === price) continue;

    changes.push({
      sku,
      size,
      productId: `gid://shopify/Product/${row.shopify_product_id}`,
      variantId: `gid://shopify/ProductVariant/${row.shopify_variant_id}`,
      from: row.store_price === null ? null : Number(row.store_price),
      to: price
    });
  }

  return changes;
}

/*
 * The store's choices this run carried out, marked so its catalogue says so.
 *
 *   add          done once the page exists (made now, or already there);
 *                failed with Shopify's reason when making it was refused.
 *                Still pending when we hold none of it at the moment - the
 *                page is made the day stock comes in.
 *   unlinked     done: our stock came off in this run.
 *   deactivated  done once the page is on draft, or when there was no page.
 */
export function choiceOutcomes({ choices, plan, current, outcomes }) {
  const marks = [];

  for (const [sku, chosen] of choices) {
    if (chosen.status !== "pending") continue;

    const result = outcomes.get(sku);

    if (chosen.choice === "add") {
      if (result) marks.push({ sku, status: result.ok ? "done" : "failed", error: result.ok ? null : result.error });
      else if (current.has(sku)) marks.push({ sku, status: "done", error: null });
      continue;
    }

    if (chosen.choice === "unlinked") {
      marks.push({ sku, status: "done", error: null });
      continue;
    }

    if (chosen.choice === "deactivated") {
      const planned = (plan.deactivateProducts || []).some((entry) => entry.sku === sku);

      if (!planned) marks.push({ sku, status: "done", error: null });
      else if (result) marks.push({ sku, status: result.ok ? "done" : "failed", error: result.ok ? null : result.error });
    }
  }

  return marks;
}

async function markChoices(merchantRecordId, marks, { supabaseUrl, supabaseKey }) {
  const base = String(supabaseUrl).replace(/[/]+$/, "");
  let written = 0;

  for (const mark of marks) {
    const response = await fetch(
      base + "/rest/v1/store_catalogue_choices" +
        "?merchant_record_id=eq." + encodeURIComponent(merchantRecordId) +
        "&sku=eq." + encodeURIComponent(mark.sku) +
        // Only while still pending: a store that changed its mind during
        // this run keeps its new choice.
        "&status=eq.pending",
      {
        method: "PATCH",
        headers: {
          apikey: supabaseKey,
          Authorization: "Bearer " + supabaseKey,
          "Content-Type": "application/json",
          Prefer: "return=minimal"
        },
        body: JSON.stringify({
          status: mark.status,
          error: mark.error ? String(mark.error).slice(0, 500) : null,
          done_at: new Date().toISOString()
        })
      }
    ).catch(() => null);

    if (response?.ok) written += 1;
  }

  return written;
}

/*
 * What the shop asks for our pairs, kept on the listing.
 *
 * The pricing screen in the store portal shows this, and it cannot read
 * Shopify itself. The push has just read every price in the shop anyway, so
 * the numbers are already in hand.
 *
 * FIXED - this read the shop's listings over PostgREST, which hands back a
 * thousand rows and says nothing about the rest. A store with 28.000
 * listings therefore had prices written onto an arbitrary thousand of them,
 * and the screen showed that arbitrary thousand as the shop's shelf. One
 * call now carries every pair and the database does the matching.
 *
 * Only the pairs we supply. A price here is what marks a row as ours, so
 * what we stopped supplying has its price cleared in the same call and
 * leaves the screen rather than lingering as a pair nobody can explain.
 *
 * Only where we set prices. With Price Sync off the shop names its own
 * numbers and there is nothing on that screen to decide.
 */
async function rememberShopPrices({ merchantRecordId, pairs, supabaseUrl, supabaseKey }) {
  const total = { written: 0, cleared: 0, added: 0 };

  if (!merchantRecordId || !supabaseUrl || !supabaseKey) return total;

  const base = String(supabaseUrl).replace(/[/]+$/, "");

  /*
    In helpings. A statement's timeout is armed before the call begins, so
    raising it from inside does nothing: the database does at most a
    thousand rows per call and says whether more is waiting. A shop whose
    shelf is new takes four or five of these; one that is already right
    takes one, and that one is a couple of hundred milliseconds.
  */
  for (let round = 0; round < 25; round += 1) {
    const response = await fetch(base + "/rest/v1/rpc/remember_shop_prices", {
      method: "POST",
      headers: {
        apikey: supabaseKey,
        Authorization: "Bearer " + supabaseKey,
        "Content-Type": "application/json"
      },
      body: JSON.stringify({ p_merchant: merchantRecordId, p_pairs: pairs })
    });

    if (!response.ok) {
      const body = await response.text().catch(() => "");

      throw new Error("prices not stored (" + response.status + "): " + body.slice(0, 150));
    }

    const answer = await response.json().catch(() => null);

    total.written += Number(answer?.written || 0);
    total.cleared += Number(answer?.cleared || 0);
    total.added += Number(answer?.added || 0);

    if (!answer?.more) break;
  }

  return total;
}

/*
 * A page we just built, written into the catalogue mirror straight away.
 *
 * store_listings is our copy of what a shop sells, and the pricing screen in
 * the store portal reads it. It is filled by the nightly catalogue pass, so
 * a product this run created was invisible on that screen until the small
 * hours - a store could not name a price for a shoe on the day it arrived.
 *
 * Only for the pages this run touched, which on almost every run is none.
 * The twelve Fear of God styles that prompted this were one afternoon's
 * work; the usual number is zero and then this costs nothing.
 *
 * Read back from the shop rather than assembled from the plan: the ids, the
 * title and the image are Shopify's answer, which is what the nightly pass
 * would have written too. One wrong guess here is a row that never matches
 * anything again.
 */
const PAGE_BY_SKU = `
  query paginaBijSku($q: String!) {
    products(first: 3, query: $q) {
      nodes {
        id
        title
        vendor
        status
        featuredImage { url }
        variants(first: 100) {
          nodes { id title sku inventoryItem { id } }
        }
      }
    }
  }
`;

export async function mirrorPages({ graphql, merchant, skus, supabaseUrl, supabaseKey }) {
  if (!skus.length || !supabaseUrl || !supabaseKey) return 0;

  const rows = [];
  const now = new Date().toISOString();

  for (const sku of skus) {
    const data = await graphql(PAGE_BY_SKU, { q: `sku:${sku}` }).catch(() => null);

    const page = (data?.products?.nodes || []).find((product) =>
      (product.variants?.nodes || []).some((variant) => normalizeSku(variant.sku) === sku)
    );

    if (!page) continue;

    for (const variant of page.variants?.nodes || []) {
      if (normalizeSku(variant.sku) !== sku) continue;

      rows.push({
        merchant_record_id: merchant.recordId,
        merchant_name: merchant.name,
        shopify_product_id: String(page.id).split("/").pop(),
        shopify_variant_id: String(variant.id).split("/").pop(),
        shopify_inventory_item_id: variant.inventoryItem?.id
          ? String(variant.inventoryItem.id).split("/").pop()
          : null,
        shopify_product_name: page.title,
        shopify_sku: variant.sku,
        sku,
        size: sizeKey(variant.title),
        brand: page.vendor || null,
        picture_url: page.featuredImage?.url || null,
        status: page.status === "ACTIVE" ? "active" : String(page.status || "").toLowerCase(),
        last_shopify_sync_at: now,
        updated_at: now
      });
    }
  }

  if (!rows.length) return 0;

  /*
    On the variant, which is what the table is unique on. A row the nightly
    pass already wrote is updated rather than doubled.
  */
  const response = await fetch(
    `${String(supabaseUrl).replace(/[/]+$/, "")}/rest/v1/store_listings?on_conflict=merchant_record_id,shopify_product_id,shopify_variant_id`,
    {
      method: "POST",
      headers: {
        apikey: supabaseKey,
        Authorization: "Bearer " + supabaseKey,
        "Content-Type": "application/json",
        Prefer: "resolution=merge-duplicates,return=minimal"
      },
      body: JSON.stringify(rows)
    }
  );

  if (!response.ok) {
    const body = await response.text().catch(() => "");

    throw new Error("pages not mirrored (" + response.status + "): " + body.slice(0, 150));
  }

  return rows.length;
}

/*
 * Which pair carries which price once this run has landed.
 *
 * Starts at what the shop asks today and is overruled by what we are about
 * to set, so a price a store named this morning shows as that price straight
 * away instead of lagging a run behind.
 */
function pricesAfterThisRun({ listings, currentPrices, setPrices }) {
  const byPair = new Map();

  for (const listing of listings) {
    const key = normalizeSku(listing.sku) + "|" + sizeKey(listing.size);
    const price = Number(currentPrices.get(key) ?? listing.sellingPrice);

    if (price > 0) byPair.set(key, price);
  }

  for (const change of setPrices) {
    const price = Number(change.to);

    if (price > 0) byPair.set(normalizeSku(change.sku) + "|" + sizeKey(change.size), price);
  }

  return [...byPair].map(([key, price]) => {
    const [sku, size] = key.split("|");

    return { sku, size, price };
  });
}

/*
 * The slow stock minus every size the fast pass already lists, so a size
 * is on one of our two locations and never on both.
 */
export function withoutPairs(stock, listings) {
  const taken = new Set((listings || []).map((l) => normalizeSku(l.sku) + "|" + sizeKey(l.size)));

  return (stock || []).filter((row) => !taken.has(normalizeSku(row.sku) + "|" + sizeKey(row.size)));
}

/*
 * What the slow pass may know of the store's catalogue choices: only what
 * keeps our stock off a page (unlinked, switched off), and as already
 * handled, so the page is not drafted a second time.
 */
export function blockingChoicesOnly(choices) {
  return new Map(
    [...(choices || new Map())]
      .filter(([, c]) => c?.choice === "unlinked" || c?.choice === "deactivated")
      .map(([sku, c]) => [sku, { ...c, status: "done" }])
  );
}

/*
 * The pages the plan does not make for products a store added.
 *
 * Two cases, both waiting for good before (06-12-2026):
 *
 *   Price Sync off. The plan judges our pairs against the shop's own price,
 *   and a page that does not exist has none, so nothing was ever made. The
 *   model is that we price a product once, when it is added, and the store
 *   takes it from there - so the page is made at our price.
 *
 *   Only 3-5 day stock, in a store without a Partner location to put it on.
 *   The page is made at the price of those pairs, with none of our stock on
 *   it: the store promises 48h, so our run only stocks it once a pair that
 *   ships in 48h comes in. (A store with a Partner location gets these from
 *   the slow pass instead, stocked.)
 *
 * A product we hold nothing of at all still waits: there is no price to
 * make the page at.
 */
export function pagesForAddsLeftOver({ choices, current, plan, stock, slowStock = [], merchantFields, customPrices = new Map(), ladders = new Map(), excludeSellerRecordId = null }) {
  const planned = new Set(plan.createProducts.map((entry) => entry.sku));
  const left = new Map([...(choices || new Map())].filter(([sku, chosen]) =>
    chosen?.choice === "add" && chosen.status === "pending" && !current.has(sku) && !planned.has(sku)
  ));

  if (!left.size) return [];

  const ofLeft = (rows) => (rows || []).filter((row) => left.has(normalizeSku(row.sku)));
  const fast = ofLeft(stock);
  const fastSkus = new Set(fast.map((row) => normalizeSku(row.sku)));
  const slow = ofLeft(slowStock).filter((row) => !fastSkus.has(normalizeSku(row.sku)));

  const { listings } = buildDesiredListings({
    inventoryRows: [...fast, ...slow],
    merchantFields,
    customPrices,
    priceSync: true,
    excludeSellerRecordId
  });

  // The slow pairs give the page its price, never its stock.
  const priced = listings.map((listing) => fastSkus.has(normalizeSku(listing.sku)) ? listing : { ...listing, quantity: 0 });

  return planListings({ desired: priced, current, sizeLadders: ladders, choices: left, priceSync: true }).createProducts;
}

/*
 * Added in the catalogue, still waiting, with no page in the store and no
 * pair that ships in 48h: the ones only the slow pass can make.
 */
export function slowOnlyAdds(choices, listings, current) {
  const fast = new Set((listings || []).map((listing) => normalizeSku(listing.sku)));

  return [...(choices || new Map())].filter(([sku, chosen]) =>
    chosen?.choice === "add" && chosen.status === "pending" && !fast.has(sku) && !current.has(sku)
  );
}

function summarisePartner(partner) {
  if (partner.error || partner.skipped) return { error: partner.error, skipped: partner.skipped };

  const { onOurLocation, wanted, rejected, createProducts, setQuantities, setPrices, clearQuantities, activate, sizesLater, pricesLeftAlone, choicesMarked, done, problems } = partner;

  return { onOurLocation, wanted, rejected, createProducts, setQuantities, setPrices, clearQuantities, activate, sizesLater, pricesLeftAlone, choicesMarked, done, problems };
}

export async function runConsignmentForMerchant({
  merchant,
  graphql,
  stock,
  ladders,
  photos,
  customPrices = new Map(),
  // What the store chose in its catalogue, and the sizes it prices itself.
  choices = new Map(),
  ownPriced = new Set(),
  // Only to keep the shop's own prices where the pricing screen can read
  // them; nothing in the push itself needs Supabase.
  supabaseUrl = "",
  supabaseKey = "",
  apply = false,
  /*
    The supplier stock that takes longer than two days, for a store with a
    "Shopify Partner Location ID". It goes onto that second location in a
    pass of its own, so the store can see which pairs are the slow ones and
    give them other shipping (Genky, 20-11-2026). Only for a size we have no
    fast pair of: fast wins, and one size carries one price.
  */
  slowStock = [],
  partnerPass = false,
  /*
    A set of style codes: only those, nothing else in the store is read or
    touched. The quick run right after a store adds products (runChosenNow).
    Everything below that compares "what we want" with "what is there" then
    compares the same few codes on both sides, so nothing outside them can
    look like something to clear.
  */
  only = null,
  // For tests: the store's margins as given, instead of read from Supabase.
  storeMargins = null,
  // The supplier network's sizes as given, instead of read (tests, dry runs).
  network = null
}) {
  const margins = storeMargins ?? await storeMarginsFor(merchant.recordId, { supabaseUrl, supabaseKey });
  const fields = margins.length ? { ...(merchant.fields || {}), [STORE_MARGINS]: margins } : merchant.fields || {};

  /*
    With the supplier network on, its sizes join the slow supplier stock on
    the Partner location. Not readable stops this store's run: going on
    without them would clear every one of them from the shop.
  */
  const withNetwork = networkOn(fields);
  const withLabels = withNetwork || stockOnly(fields);

  // Fast pairs only while its network is off: no slower supplier stock either.
  if (stockOnly(fields) && !withNetwork && !partnerPass) slowStock = [];

  if (withNetwork && !partnerPass) {
    slowStock = [
      ...slowStock,
      ...(network ?? await networkStock({ db: marketDb({ supabaseUrl, supabaseKey }), merchantId: merchant.recordId }))
    ];
  }

  if (only) {
    const inScope = (row) => only.has(normalizeSku(row.sku));
    stock = stock.filter(inScope);
    slowStock = slowStock.filter(inScope);
    choices = new Map([...choices].filter(([sku]) => only.has(sku)));
  }

  /*
    Turum's stock ships on Turum's own label, straight to the shopper, and
    we can only give them that address for a store whose labels we make on
    our contract - we read it from its Shopify. Any other store sends us a
    label of its own, so those sizes stay off its shelf.
  */
  if (!fields["Labels On Contract?"]) {
    stock = stock.filter((row) => !row.contract_labels_only);
  }

  const consignmentSync = Boolean(fields["Consignment Sync?"]);
  const priceSync = Boolean(fields["Price Sync?"]);

  // A whole number typed as a custom price still lands on the store's
  // Price Ending (UNION: 100 -> 99,95).
  const ending = priceEnding(fields);
  const customByVariant = customPrices.byVariant;
  customPrices = new Map([...customPrices].map(([key, price]) => [key, nearestEnding(price, ending)]));
  if (customByVariant) {
    customPrices.byVariant = new Map([...customByVariant].map(([key, list]) => [key, list.map((e) => ({ ...e, value: nearestEnding(e.value, ending) }))]));
  }

  /*
    CHANGED - Product Sync? is no longer read. Which pages we make is now
    the store's choice per product in its catalogue (`choices`), never a
    switch that makes a page for everything we hold.
  */
  const base = {
    merchantRecordId: merchant.recordId,
    merchantName: merchant.name,
    consignmentSync,
    priceSync
  };

  if (!consignmentSync) {
    return { ...base, skipped: "Consignment Sync is off" };
  }

  const mainLocationId = String(fields["Shopify Location ID"] ?? "").trim();
  const partnerLocationId = String(fields["Shopify Partner Location ID"] ?? "").trim();
  const locationId = partnerPass ? partnerLocationId : mainLocationId;

  if (!locationId) {
    return { ...base, skipped: "No Shopify Location ID" };
  }

  // Both Lojiq locations are ours; neither may read as the store's own stock.
  const otherOurs = partnerPass ? mainLocationId : partnerLocationId;

  /*
    One store wants a flag on each variant its theme reads. That setting
    lives on the merchant, so a second store with a different arrangement is
    a value in Airtable rather than a change here.
  */
  const flag = readFlagSetting(fields);

  /*
    The store is read BEFORE deciding what belongs on it, not after.

    With Price Sync off we set no prices, so the gate has to judge the
    store's own asking price, and that means knowing it. This ran the other
    way round and handed buildDesiredListings an empty price map, which made
    every single pair come back as "the store has no price for this" - so a
    store that sets its own prices could never be supplied at all. The two
    calls only had to swap places.

    Its own catalogue is read as well when the store has a location besides
    ours, which is the closest thing to "does it keep its own stock" that
    does not depend on somebody ticking a box.
  */
  const state = only ? await readStoreStateForSkus(graphql, {
    locationId,
    skus: [...only],
    alsoOurs: otherOurs && otherOurs !== locationId ? [otherOurs] : []
  }) : await readStoreState(graphql, {
    locationId,
    // The flag is the main pass's business: it reads our main location.
    flag: partnerPass ? null : flag,
    labels: withLabels && !partnerPass,
    alsoOurs: otherOurs && otherOurs !== locationId ? [otherOurs] : []
  });

  // A store that glues the size onto its SKU: read as the style code, or nothing matches.
  withStoreSkus(merchant, state.rows);

  // Express and Standard: only the prices set on the variant our pair goes on (never Standard's).
  if (expressOptionOn(fields)) {
    customPrices = onlyOurVariants(customPrices, state.rows);
    ownPriced = onlyOurVariants(ownPriced, state.rows);
  }

  const currentPrices = new Map(
    state.rows
      .filter((row) => row.price > 0)
      .map((row) => [`${normalizeSku(row.sku)}|${sizeKey(row.size)}`, row.price])
  );

  const { listings, rejected } = buildDesiredListings({
    inventoryRows: stock,
    merchantFields: fields,
    currentPrices,
    customPrices,
    ownPriced,
    priceSync,

    /*
      A store that consigns to us should not be sold its own shoes. The
      merchant's own seller record is left out of the cheapest-per-pair
      choice entirely.
    */
    excludeSellerRecordId: (fields["Seller ID"] || [])[0] || null
  });

  const current = indexCurrentListings(state.rows);

  const plan = planListings({
    desired: listings,
    current,
    sizeLadders: ladders,
    choices,
    priceSync
  });

  /*
    Every product a store adds gets its page, also where the plan above
    makes none (Dario, 06-12-2026: "die producten moeten alsnog worden
    aangemaakt, alleen zet onze run er onze stock niet op").
  */
  if (!partnerPass) {
    plan.createProducts.push(...pagesForAddsLeftOver({
      choices,
      current,
      plan,
      stock,
      slowStock: partnerLocationId ? [] : slowStock.filter((row) => fields["Labels On Contract?"] || !row.contract_labels_only),
      merchantFields: fields,
      customPrices,
      ladders,
      excludeSellerRecordId: (fields["Seller ID"] || [])[0] || null
    }));
  }

  const { setPrices, pricesLeftAlone } = dropPricesTheStoreOwns(plan, state.theirStock);

  /*
    And the custom prices on sizes we hold none of. After the line above on
    purpose: that one protects a price the shop set on its own stock, and a
    custom price is the shop setting it.
  */
  const customElsewhere = priceSync && !partnerPass
    ? customPricesOffOurStock(await customPriceRowsFor(merchant.recordId, { supabaseUrl, supabaseKey }), listings, ending, expressOptionOn(fields) ? state.rows : null)
        .filter((change) => !only || only.has(normalizeSku(change.sku)))
    : [];

  plan.setPrices = [...setPrices, ...customElsewhere];

  /*
    Variants the store made itself, which we are about to put stock on.

    Shopify refuses a quantity at a location where the item has no level, so
    these need connecting and tracking turned on first. The old Make scenario
    did this with the REST connect endpoint; the difference is that this only
    fires for the handful that need it instead of on every single row.
  */
  plan.activate = plan.setQuantities.filter(
    (change) => change.to > 0 && !state.ourVariantIds.has(change.variantId)
  );

  const sizesLater = partnerPass && withNetwork ? capNewSizes(plan) : 0;

  const counts = {
    onOurLocation: state.ourRows,
    storeCatalogueRows: state.catalogueRows,
    wanted: listings.length,
    rejected: rejected.length,
    createProducts: plan.createProducts.length,
    deactivateProducts: plan.deactivateProducts.length,
    addSizes: plan.addSizes.length,
    setQuantities: plan.setQuantities.length,
    setPrices: plan.setPrices.length,
    customPricesOffOurStock: customElsewhere.length,
    clearQuantities: plan.clearQuantities.length,
    rejectedReasons: rejected.reduce((seen, row) => {
      seen[row.reason] = (seen[row.reason] || 0) + 1;
      return seen;
    }, {}),
    activate: plan.activate.length,
    ...(sizesLater ? { sizesLater } : {}),
    pricesLeftAlone: pricesLeftAlone.length
  };

  /*
    The slow pass, once the fast one has decided. Run from here so the
    prices of both passes are remembered in one call: that call clears
    whatever it is not given, so two calls would wipe each other.
  */
  const slowPass = (wrote) => !partnerPass && partnerLocationId
    ? runConsignmentForMerchant({
        merchant,
        graphql,
        // With the network on, a size the store holds itself never gets a slow pair beside it.
        stock: withoutPairs(withNetwork ? withoutTheirs(slowStock, state.rows, state.theirStock) : slowStock, listings),
        ladders,
        photos,
        customPrices,
        /*
          What keeps our stock off a page, and the products the store added
          that this pass alone can make: no page yet and no pair that ships
          in 48h, only the slower stock (they waited for good before,
          06-12-2026). Every other page is the main pass's to make.
        */
        choices: new Map([...blockingChoicesOnly(choices), ...slowOnlyAdds(choices, listings, current)]),
        ownPriced,
        supabaseUrl,
        supabaseKey,
        apply: wrote,
        partnerPass: true,
        only,
        // The same margins on both locations, also when a second read would fail.
        storeMargins: margins
      })
    : null;

  /*
    What each size promises, the store's fast-delivery tag, and pages nobody
    can supply to draft (deliveryLabels.js). Only after a slow pass that
    worked: without it every network size would read as sold out.
  */
  const delivery = async (partner, wrote) => {
    if (!withLabels || partnerPass || only) return undefined;
    if (!partner || partner.error || partner.skipped) return { skipped: "the slow pass did not finish" };

    return syncDelivery({
      graphql,
      stockOnly: !withNetwork,
      catalogue: state.labelRows,
      // A size without a SKU can only hold the store's own stock.
      theirStock: new Map(state.labelRows.map((row) => [row.variantId, row.sku ? state.theirStock.get(row.variantId) || 0 : row.otherStock])),
      fast: listings,
      network: partner.listed || [],
      db: marketDb({ supabaseUrl, supabaseKey }),
      store: draftStore({ env: { SUPABASE_URL: supabaseUrl, SUPABASE_SERVICE_ROLE_KEY: supabaseKey }, clientId: fields["Client ID"] }),
      apply: wrote
    }).catch((err) => {
      console.error("DELIVERY LABELS FAILED", { merchant: merchant.name, error: err.message });
      return { error: err.message };
    });
  };

  /*
    The first prices of the pages we are about to make, for the sizes we
    hold none of: what autopricing would ask (pagePrices.js). Not for a
    store with Express Option?, whose open sizes are the autopricing pass's
    Standard variants already. Read fresh only when writing.
  */
  let pagePriced = 0;

  /*
    And the products a store added that we hold nothing of ("We source
    it" in the catalogue): a page too, every size at what autopricing asks
    and sold out - the market is all there is to price it by (Dario,
    06-12-2026). Waits while the market has no fresh price for it.
  */
  const marketKey = (sku) => String(sku).toUpperCase().replace(/\s+/g, "-");
  const sourced = partnerPass || expressOptionOn(fields) ? [] : [...choices]
    .filter(([sku, chosen]) => chosen?.choice === "add" && chosen.status === "pending" && !current.has(sku) &&
      !plan.createProducts.some((entry) => entry.sku === sku))
    .map(([sku]) => sku);

  if ((plan.createProducts.length || sourced.length) && !expressOptionOn(fields)) {
    const market = await marketPricesForPages({
      skus: [...plan.createProducts.map((entry) => entry.sku), ...sourced],
      merchantRecordId: merchant.recordId,
      merchantFields: fields,
      supabaseUrl,
      supabaseKey,
      refresh: apply
    }).catch((err) => {
      console.error("PAGE PRICES NOT READ", { merchant: merchant.name, error: err.message });
      return new Map();
    });

    for (const entry of plan.createProducts) {
      entry.openPrices = market.get(marketKey(entry.sku)) || null;
      if (entry.openPrices?.size) pagePriced += 1;
    }

    for (const sku of sourced) {
      const open = market.get(marketKey(sku));
      if (!open?.size) continue;

      const named = await stockxTitle(sku, { supabaseUrl, supabaseKey }).catch(() => null);
      if (!named) continue;

      const sizes = sortEuSizes((ladders.get(sku)?.length ? ladders.get(sku) : [...open.keys()]).map((size) => sizeKey(size)));

      plan.createProducts.push({
        sku,
        title: named.title,
        brand: named.brand,
        // No photo anywhere: a draft, as the autopricing pages do.
        draft: choices.get(sku)?.photos === "own" || !photosFor(photos, sku).length,
        sizes,
        variants: [],
        openPrices: open,
        continueSellingWhenOutOfStock: false
      });
      pagePriced += 1;
    }

    counts.createProducts = plan.createProducts.length;
  }

  /*
    A page we make behaves like the store's own products when sold out:
    orderable where theirs are, and we source the pair. Not on a store with
    Express Option?, whose sizes are our stock only (Standard is the
    orderable one there), and not on the slow location.
  */
  let sellsWithoutStock = null;

  if (plan.createProducts.length && !partnerPass && !expressOptionOn(fields)) {
    // What the store chose when adding ("Sizes without stock"); else like its own products.
    const chosen = (entry) => choices.get(entry.sku)?.sellWithoutStock ?? null;

    if (plan.createProducts.some((entry) => chosen(entry) === null)) {
      sellsWithoutStock = await readSellsWithoutStock(graphql, mainLocationId).catch((err) => {
        console.error("STORE POLICY NOT READ", { merchant: merchant.name, error: err.message });
        return null;
      });
    }

    for (const entry of plan.createProducts) entry.continueSellingWhenOutOfStock = chosen(entry) ?? sellsWithoutStock === true;
  }

  if (!apply) {
    const partner = await slowPass(false);

    return {
      ...base,
      dryRun: true,
      ...counts,
      pagePriced,
      sellsWithoutStock,
      pagesPlanned: plan.createProducts.map((entry) => ({
        sku: entry.sku,
        held: entry.variants.filter((v) => v.quantity > 0).map((v) => `${v.size}:${v.price}`),
        open: entry.openPrices ? [...entry.openPrices].map(([size, price]) => `${size}:${price}`) : []
      })),
      partner: partner ? summarisePartner(partner) : undefined,
      delivery: await delivery(partner, false),
      listed: partnerPass ? listings.map(({ sku, size }) => ({ sku, size })) : undefined,
      // Only the slow pass hands its pairs back, to be remembered with the main ones.
      pricePairs: partnerPass ? pricesAfterThisRun({ listings, currentPrices, setPrices: plan.setPrices }) : undefined,
      pagesMirrored: 0,
      pricesRemembered: 0,
      pricesAdded: 0,
      pricesCleared: 0,
      setFlags: flagChangesFor(afterPlan(state.rows, plan), flag).length,
      deals: showsDeals(merchant.name) ? dealSummary(dealChanges({ rows: afterPlan(state.rows, plan), listings, priceBefore: pricesBefore(state.rows) })) : null
    };
  }

  /*
    Barcodes for every size about to be created, for the stores in
    BARCODE_STORES (barcodes.js). Stored codes first, StockX for a handful
    at most; the nightly barcodes job fills whatever this misses.
  */
  const barcodeFor = await barcodeFinderFor({
    merchant,
    entries: [...plan.createProducts, ...plan.addSizes],
    supabaseUrl,
    supabaseKey,
    stockx: createStockxClient(),
    maxStockx: 10
  });

  const writer = createShopifyWriter({ graphql, locationId, apply: true, expressOption: expressOptionOn(fields), barcodeFor });

  /*
    A store that wants one look for every photograph gets them normalised
    first (photoNormalize.js). Only new pages pass through here, so a run
    normalises a handful of images at most; each is kept and never redone.
  */
  const normalize = wantsNormalizedPhotos(merchant);
  const photosBySku = new Map();

  for (const entry of plan.createProducts) {
    const urls = photosFor(photos, entry.sku);

    photosBySku.set(
      entry.sku,
      normalize && urls.length ? await normalizedPhotoUrls(urls, { supabaseUrl, supabaseKey }) : urls
    );
  }

  const report = await applyPlan(plan, writer, { photosBySku });

  /*
    The store's choices, marked done or failed so its catalogue stops
    saying "next pass". Never allowed to hold up the push either.
  */
  const choicesMarked = await markChoices(
    merchant.recordId,
    choiceOutcomes({ choices, plan, current, outcomes: report.outcomes }),
    { supabaseUrl, supabaseKey }
  ).catch((err) => {
    console.error("CATALOGUE CHOICES NOT MARKED", { merchant: merchant.name, error: err.message });

    return 0;
  });

  /*
    A page we just built belongs in the catalogue mirror now, not after the
    nightly pass: the pricing screen reads that mirror, and a store that
    cannot name a price for a shoe on the day it arrives has a screen that
    is always a day behind.

    Never allowed to hold up the push. A row that did not land is a shoe
    missing from a screen until tonight, which is where we were anyway.
  */
  const touched = [...new Set([
    ...plan.createProducts.map((entry) => entry.sku),
    ...plan.addSizes.map((entry) => entry.sku)
  ])];

  const pagesMirrored = touched.length
    ? await mirrorPages({ graphql, merchant, skus: touched, supabaseUrl, supabaseKey }).catch((err) => {
        console.error("CONSIGNMENT PAGES NOT MIRRORED", { merchant: merchant.name, error: err.message });

        return 0;
      })
    : 0;

  /*
    And then the prices, which need those rows to exist - which is why this
    sits after the writing rather than beside the plan.
  */
  const ownPairs = pricesAfterThisRun({ listings, currentPrices, setPrices: plan.setPrices });

  if (partnerPass) {
    return {
      ...base,
      partnerPass: true,
      dryRun: false,
      ...counts,
      listed: listings.map(({ sku, size }) => ({ sku, size })),
      pagesMirrored,
      pricePairs: ownPairs,
      choicesMarked,
      done: report.done.length,
      problems: report.problems.slice(0, 10)
    };
  }

  let partner = null;

  try {
    partner = await slowPass(true);
  } catch (err) {
    console.error("CONSIGNMENT PARTNER PASS FAILED", { merchant: merchant.name, error: err.message });
    partner = { error: err.message };
  }

  /*
    Not on a quick run: that call clears every price it is not handed, and a
    quick run only holds a few codes. The next full run remembers them.
  */
  const prices = priceSync && !only
    ? await rememberShopPrices({
        merchantRecordId: merchant.recordId,
        pairs: [...ownPairs, ...(partner?.pricePairs || [])],
        supabaseUrl,
        supabaseKey
      }).catch((err) => {
        console.error("CONSIGNMENT PRICES NOT STORED", { merchant: merchant.name, error: err.message });

        return { written: 0, cleared: 0, added: 0 };
      })
    : { written: 0, cleared: 0, added: 0 };

  /*
    The flag, set from what the store ended up with rather than from what we
    asked for. That costs one more read of our location, and it means a
    product created in this same run gets its flag in this same run.
  */
  let flagsSet = 0;
  let after = null;

  if (flag) {
    after = await readOurLocationStock(graphql, locationId, flag);
    const changes = flagChangesFor(after, flag);

    await writer.setFlags(changes, flag);

    flagsSet = changes.length;
  }

  /*
    Our own pairs on sale, shown as a discount (bfDeals.js). From the same
    after-read as the flag, so a page built in this run is a deal in this
    run. Never allowed to hold up the push.
  */
  let deals = null;

  /*
    Only when there is something to show or to take away: the after-read is
    a full pass over our location, and most runs have no sale at all.
  */
  const dealsInPlay =
    listings.some((listing) => listing.onSale) ||
    state.rows.some((row) => row.refPrice || (row.productTags || []).includes("bf-deal"));

  if (!only && showsDeals(merchant.name) && dealsInPlay) {
    try {
      after = after || await readOurLocationStock(graphql, locationId, flag);
      const changes = dealChanges({ rows: after, listings, priceBefore: pricesBefore(state.rows) });
      deals = { ...dealSummary(changes), problems: await writeDealChanges(graphql, changes) };
    } catch (err) {
      console.error("DEALS NOT WRITTEN", { merchant: merchant.name, error: err.message });
      deals = { error: err.message };
    }
  }

  return {
    ...base,
    dryRun: false,
    ...counts,
    pagesMirrored,
    pricesRemembered: prices.written,
    pricesAdded: prices.added,
    pricesCleared: prices.cleared,
    setFlags: flagsSet,
    deals,
    choicesMarked,
    partner: partner ? summarisePartner(partner) : undefined,
    delivery: await delivery(partner, true),
    done: report.done.length,
    problems: report.problems.slice(0, 10)
  };
}

// What each variant cost in the store when this run began, before any price
// we set in it: the "before the sale" price a deal's from-price starts at.
function pricesBefore(rows) {
  return new Map(rows.filter((row) => row.variantId && row.price > 0).map((row) => [row.variantId, row.price]));
}

// What a deals pass did or would do, in counts.
function dealSummary(changes) {
  return {
    products: changes.deals,
    setRefs: changes.setRefs.length,
    clearRefs: changes.clearRefs.length,
    tag: changes.tag.length,
    untag: changes.untag.length,
    activate: changes.activate.length
  };
}

/*
 * Every store with the box ticked.
 *
 * Our stock, the size ladders and the photographs are fetched once and
 * handed to each store, because they do not differ per store and asking
 * again per store is what made the old script slow.
 *
 * One store's failure stays that store's failure, same as the nightly
 * product sync.
 */
export async function runConsignmentForAll({
  merchants,
  photoSourceMerchants,
  graphqlFor,
  supabaseUrl,
  supabaseKey,
  apply = false,
  onProgress = () => {},
  // One store is never written to by two runs at once (see runChosenNow).
  lockStore = (_merchant, work) => work()
}) {
  const wanted = merchants.filter((m) => Boolean(m.fields?.["Consignment Sync?"]));

  if (!wanted.length) {
    return { merchants: 0, results: [], message: "No merchant has Consignment Sync ticked" };
  }

  const stock = await fetchConsignmentStock({ supabaseUrl, supabaseKey });

  /*
    An empty shelf is never a fact worth acting on. We always hold stock, so
    nothing to list means something went wrong upstream - and acting on it
    would clear every store. Stopping here costs one run; the next one half
    an hour later puts it right.
  */
  if (!stock.length) {
    return { merchants: 0, results: [], message: "Consignment stock came back empty - nothing was touched" };
  }

  /*
    The slow supplier stock: stocked on a Partner location where a store
    has one, and the price of a page for an added product everywhere.
  */
  const slowStock = await fetchConsignmentStock({ supabaseUrl, supabaseKey, slow: true });

  /*
    Plus whatever a store added that we hold none of, so the page made for
    it (a product we source) has its size ladder and photos too.
  */
  const sourcedSkus = await pendingAddSkus({ supabaseUrl, supabaseKey }).catch(() => []);
  const skus = [...new Set([...stock.map((row) => String(row.sku || "").trim().toUpperCase()), ...sourcedSkus])]
    .filter(Boolean)
    .sort();

  const { ladders } = await ladderFor(skus, { stockx: createStockxClient() });
  const { photos } = await photosForSkus(skus, { sources: photoSources(photoSourceMerchants) });

  const results = [];

  for (const merchant of wanted) {
    onProgress({ merchant: merchant.name, stage: "start" });

    try {
      results.push(
        await lockStore(merchant, async () => runConsignmentForMerchant({
          merchant,
          graphql: graphqlFor(merchant),
          stock,
          ladders,
          photos,
          customPrices: await customPricesFor(merchant.recordId, { supabaseUrl, supabaseKey }),
          choices: await catalogueChoicesFor(merchant.recordId, { supabaseUrl, supabaseKey }),
          ownPriced: await ownPricedFor(merchant.recordId, { supabaseUrl, supabaseKey }),
          supabaseUrl,
          supabaseKey,
          apply,
          slowStock
        }))
      );
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);

      console.error("CONSIGNMENT PUSH FAILED", {
        merchantRecordId: merchant.recordId,
        merchantName: merchant.name,
        error: message
      });

      results.push({
        merchantRecordId: merchant.recordId,
        merchantName: merchant.name,
        error: message
      });
    }
  }

  return {
    merchants: wanted.length,
    stockRows: stock.length,
    styleCodes: skus.length,
    apply,
    results
  };
}

/* Every style code some store added and still waits for, in all stores. */
async function pendingAddSkus({ supabaseUrl, supabaseKey }) {
  const response = await fetch(
    String(supabaseUrl).replace(/[/]+$/, "") + "/rest/v1/store_catalogue_choices?select=sku&choice=eq.add&status=eq.pending&limit=5000",
    { headers: { apikey: supabaseKey, Authorization: "Bearer " + supabaseKey } }
  );

  if (!response.ok) return [];

  return [...new Set((await response.json()).map((row) => normalizeSku(row.sku)).filter(Boolean))];
}

/*
 * Right after a store adds products in its catalogue: those products, in
 * that store, now - instead of on the next half-hourly run.
 *
 * Exactly what the full run does for that store, only for these codes
 * (runConsignmentForMerchant's `only`): our stock of them, the store's pages
 * for them, their size ladders and photos. Seconds instead of a full pass.
 *
 * What the full run would leave pending stays pending here too: a product
 * we hold no pair of that ships in time gets its page the day we do.
 */
export async function runChosenNow({
  merchant,
  skus,
  photoSourceMerchants,
  graphql,
  supabaseUrl,
  supabaseKey,
  apply = false
}) {
  const only = new Set([...(skus || [])].map(normalizeSku).filter(Boolean));
  const fields = merchant.fields || {};

  if (!only.size) return { merchantName: merchant.name, skipped: "Nothing to do" };
  if (!fields["Consignment Sync?"]) return { merchantName: merchant.name, skipped: "Consignment Sync is off" };

  const stock = await fetchConsignmentStock({ supabaseUrl, supabaseKey, skus: only });
  const slowStock = await fetchConsignmentStock({ supabaseUrl, supabaseKey, slow: true, skus: only });

  const codes = [...only].sort();
  const { ladders } = await ladderFor(codes, { stockx: createStockxClient() });
  const { photos } = await photosForSkus(codes, { sources: photoSources(photoSourceMerchants) });

  return runConsignmentForMerchant({
    merchant,
    graphql,
    stock,
    ladders,
    photos,
    customPrices: await customPricesFor(merchant.recordId, { supabaseUrl, supabaseKey }),
    choices: await catalogueChoicesFor(merchant.recordId, { supabaseUrl, supabaseKey }),
    ownPriced: await ownPricedFor(merchant.recordId, { supabaseUrl, supabaseKey }),
    supabaseUrl,
    supabaseKey,
    apply,
    slowStock,
    only
  });
}

/* ------------------------------------------------------------------ *
 * Pictures for products that were born without any
 *
 * A product gets its photographs when it is made and never again, so a pair
 * nobody had a picture of that day keeps a blank card for good - even once a
 * source store starts carrying it. Twenty-seven of UNION's first seven
 * hundred landed that way, and seven of those had a picture within the hour
 * once more stores were asked.
 *
 * Nothing has to look for pictures here: the consignment run asks for all of
 * them every half hour, and the library re-asks whatever nobody had once a
 * day. All that is missing is hanging what was found onto the products that
 * are still empty, which is what this does.
 *
 * Only ever adds. A product with one picture already is left alone, because
 * a second set from another shop beside the first looks worse than either.
 * ------------------------------------------------------------------ */

const BLANK_PRODUCTS = `
  query Blank($cursor: String) {
    products(first: 250, after: $cursor, query: "status:active") {
      nodes {
        id
        title
        media(first: 1) { nodes { id } }
        variants(first: 1) { nodes { sku } }
      }
      pageInfo { hasNextPage endCursor }
    }
  }
`;

const ADD_MEDIA = `
  mutation add($id: ID!, $media: [CreateMediaInput!]!) {
    productCreateMedia(productId: $id, media: $media) {
      media { id }
      mediaUserErrors { field message }
    }
  }
`;

export async function backfillPhotosForMerchant({
  merchant,
  graphql,
  photos,
  supabaseUrl = "",
  supabaseKey = "",
  apply = false
}) {
  const fields = merchant.fields || {};

  const base = { merchantRecordId: merchant.recordId, merchantName: merchant.name };

  if (!fields["Consignment Sync?"]) return { ...base, skipped: "Consignment Sync is off" };

  const blank = [];

  let cursor = null;

  for (;;) {
    const data = await graphql(BLANK_PRODUCTS, { cursor });

    for (const product of data?.products?.nodes || []) {
      if (product.media.nodes.length) continue;

      const sku = String(product.variants.nodes[0]?.sku || "").trim().toUpperCase();

      if (sku) blank.push({ id: product.id, sku, title: product.title });
    }

    if (!data?.products?.pageInfo?.hasNextPage) break;

    cursor = data.products.pageInfo.endCursor;
  }

  const fillable = blank
    .map((item) => ({ ...item, urls: photosFor(photos, item.sku) }))
    .filter((item) => item.urls.length);

  if (!apply) {
    return { ...base, dryRun: true, blank: blank.length, fillable: fillable.length };
  }

  let filled = 0;
  const problems = [];

  const normalize = wantsNormalizedPhotos(merchant);

  for (const item of fillable) {
    try {
      // Normalised images are finished as they are; only the raw ones get
      // Shopify's resize-and-pad treatment.
      const urls = normalize ? await normalizedPhotoUrls(item.urls, { supabaseUrl, supabaseKey }) : item.urls;

      const data = await graphql(ADD_MEDIA, {
        id: item.id,
        media: urls.map((url) => ({
          originalSource: isNormalizedPhoto(url) ? url : productImageUrl(url),
          mediaContentType: "IMAGE"
        }))
      });

      const errors = data?.productCreateMedia?.mediaUserErrors || [];

      if (errors.length) {
        problems.push({ sku: item.sku, error: errors.map((e) => e.message).join("; ") });
        continue;
      }

      filled += 1;
    } catch (error) {
      problems.push({ sku: item.sku, error: error instanceof Error ? error.message : String(error) });
    }
  }

  return {
    ...base,
    dryRun: false,
    blank: blank.length,
    fillable: fillable.length,
    filled,
    problems: problems.slice(0, 10)
  };
}

export async function backfillPhotosForAll({
  merchants,
  photoSourceMerchants,
  graphqlFor,
  supabaseUrl,
  supabaseKey,
  apply = false
}) {
  const wanted = merchants.filter((m) => Boolean(m.fields?.["Consignment Sync?"]));

  if (!wanted.length) return { merchants: 0, results: [] };

  const stock = await fetchConsignmentStock({ supabaseUrl, supabaseKey });

  /*
    An empty shelf is never a fact worth acting on. We always hold stock, so
    nothing to list means something went wrong upstream - and acting on it
    would clear every store. Stopping here costs one run; the next one half
    an hour later puts it right.
  */
  if (!stock.length) {
    return { merchants: 0, results: [], message: "Consignment stock came back empty - nothing was touched" };
  }

  const skus = [...new Set(stock.map((row) => String(row.sku || "").trim().toUpperCase()))].filter(Boolean);

  const { photos } = await photosForSkus(skus, { sources: photoSources(photoSourceMerchants) });

  const results = [];

  for (const merchant of wanted) {
    try {
      results.push(
        await backfillPhotosForMerchant({
          merchant,
          graphql: graphqlFor(merchant),
          photos,
          supabaseUrl,
          supabaseKey,
          apply
        })
      );
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);

      console.error("PHOTO BACKFILL FAILED", { merchantName: merchant.name, error: message });

      results.push({ merchantName: merchant.name, error: message });
    }
  }

  return { merchants: wanted.length, apply, results };
}
