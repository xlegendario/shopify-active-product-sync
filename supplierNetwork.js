/*
 * The supplier network: pairs that ship in 2-6 working days.
 *
 * A store with "Supplier Network?" on in Merchants shows sizes we do not hold
 * but can buy the moment they sell. They sit on its second Lojiq location
 * ("Shopify Partner Location ID"), next to the slow supplier stock, and go in
 * through the slow pass of the consignment run - so a size with a fast pair
 * never gets one of these on top (Dario, 28-12-2026, SNEAKEREGEER first).
 *
 * Off by default, and never in consignment_inventory: what stands there shows
 * up in every store and on every marketplace. The sizes have a table of their
 * own, supplier_network_listings.
 *
 * The rules:
 *
 *   1. Only StockX, and only a price read in the last 36 hours. What a pair
 *      costs is the Pro total (fee and shipping in it, no VAT); without Pro
 *      the API stands in, which was never below it.
 *   2. At least four sizes with a price, or the page has none of them.
 *   3. A size far above its neighbours is left out (outlierSizes).
 *   4. Our margin on top by what the pair costs, then up to whole fives.
 *      Sizes next to each other within LEVEL_WITHIN euros all ask the dearest
 *      of them (Dario, 29-12-2026), so no size leaves less than its own margin.
 *   5. One price a day. In between it only goes up, when it no longer leaves
 *      us MIN_MARGIN.
 */
import { normalizeSku, sizeKey } from "./desiredListings.js";
import { parseEuSize } from "./storePricing.js";

export const MAX_AGE_HOURS = 36;
export const REPRICE_HOURS = 20;
export const MIN_SIZES = 4;
// What must be left for us; the buying side stops at the same line.
export const MIN_MARGIN = 10;
export const NETWORK_SELLER = "supplier-network";

const HOUR = 3600000;
const PRICE_STEP = 5;
const OUTLIER_SHARE = 0.15;
const OUTLIER_SHARE_END = 0.5;
const OUTLIER_AMOUNT = 15;
const LEVEL_WITHIN = 15;

// By what the pair costs us, without VAT.
const MARGINS = [
  { from: 0, margin: 10 },
  { from: 150, margin: 15 },
  { from: 250, margin: 20 },
  { from: 400, margin: 25 }
];

export function networkOn(fields) {
  return Boolean(
    fields?.["Supplier Network?"] &&
    fields?.["Auto Offer Accept?"] &&
    fields?.["Price Sync?"] &&
    fields?.["Consignment Sync?"] &&
    String(fields?.["Shopify Partner Location ID"] ?? "").trim()
  );
}

/*
 * A store that sells from stock only (SNEAKEREGEER, 29-12-2026): its own pairs
 * on a location of its own, ours on the two Lojiq locations, nothing that
 * still has to be found. It has both location fields in Merchants. The
 * supplier network can be on or off; the delivery time per size stays, and
 * autopricing never puts a sold out size back on "continue selling".
 */
export function stockOnly(fields) {
  return Boolean(
    String(fields?.["Shopify Own Stock Location ID"] ?? "").trim() &&
    String(fields?.["Shopify Partner Location ID"] ?? "").trim()
  );
}

export function networkMargin(cost) {
  return [...MARGINS].reverse().find((band) => cost >= band.from)?.margin ?? MARGINS[0].margin;
}

// What the store pays us, without VAT.
export function networkStorePrice(cost) {
  if (!(cost > 0)) return null;

  return Math.ceil((cost + networkMargin(cost)) / PRICE_STEP - 1e-9) * PRICE_STEP;
}

function median(values) {
  const sorted = [...values].sort((a, b) => a - b);
  const half = Math.floor(sorted.length / 2);

  return sorted.length % 2 ? sorted[half] : (sorted[half - 1] + sorted[half]) / 2;
}

/*
 * Sizes that stick out: a peak, more than 15% AND more than 15 euros above
 * the median of the two sizes below it and of the two above it. Prices that
 * climb towards the large or small sizes stay - that is the market. The last
 * size of a ladder has neighbours on one side only, and goes only when it is
 * more than half again as dear.
 *
 * The first rule took both sides together, and dropped 23% of all sizes on
 * the trial of 29-12-2026, most of them on such a slope.
 *
 * sizes: [{ size, cost }]. Returns the size labels to leave out.
 */
export function outlierSizes(sizes) {
  const ladder = sizes
    .map((entry) => ({ ...entry, at: parseEuSize(entry.size) }))
    .filter((entry) => entry.at !== null)
    .sort((a, b) => a.at - b.at);
  const out = new Set();

  ladder.forEach((entry, i) => {
    const sides = [[ladder[i - 2], ladder[i - 1]], [ladder[i + 1], ladder[i + 2]]]
      .map((side) => side.filter(Boolean).map((n) => n.cost))
      .filter((side) => side.length);
    const share = sides.length > 1 ? OUTLIER_SHARE : OUTLIER_SHARE_END;

    if (sides.length && sides.every((side) => entry.cost > median(side) * (1 + share) && entry.cost > median(side) + OUTLIER_AMOUNT)) {
      out.add(entry.size);
    }
  });

  return out;
}

/*
 * What the store pays per size, neighbours levelled. sizes: [{ size, cost }]
 * of the sizes that are for sale. Worked out from the costs every time, never
 * from levelled prices: those would pull the next group in, round after round.
 * Returns a Map of size to price.
 */
export function levelledPrices(sizes) {
  const prices = new Map(sizes.map(({ size, cost }) => [size, networkStorePrice(cost)]));
  const ladder = sizes
    .map(({ size }) => ({ size, at: parseEuSize(size), price: prices.get(size) }))
    .filter((entry) => entry.at !== null && entry.price !== null)
    .sort((a, b) => a.at - b.at);
  let group = [];

  const close = () => {
    const top = Math.max(...group.map((entry) => entry.price));
    for (const entry of group) prices.set(entry.size, top);
    group = [];
  };

  for (const entry of ladder) {
    const all = [...group, entry].map((e) => e.price);
    if (group.length && Math.max(...all) - Math.min(...all) > LEVEL_WITHIN) close();
    group.push(entry);
  }
  if (group.length) close();

  return prices;
}

/*
 * What one style costs per size. prices: market_prices rows of that style.
 */
export function stockxCosts(prices, now = new Date()) {
  const bySize = new Map();

  for (const row of prices || []) {
    if (row.source !== "stockx_pro" && row.source !== "stockx_api") continue;

    const cost = Number(row.cost);
    const age = (now - new Date(row.observed_at)) / HOUR;
    if (!(cost > 0) || !(age <= MAX_AGE_HOURS)) continue;

    const size = sizeKey(row.size);
    const held = bySize.get(size);
    if (!size || (held && (held.source === "stockx_pro" || row.source !== "stockx_pro"))) continue;

    bySize.set(size, { size, cost, source: row.source });
  }

  return [...bySize.values()];
}

/*
 * Every size of one style: open with a price, or closed with the reason.
 * previous: its rows from the last run, by size.
 */
export function decideStyle({ sku, prices, previous = new Map(), now = new Date() }) {
  const costs = stockxCosts(prices, now);
  const out = outlierSizes(costs);
  const fresh = levelledPrices(costs.filter(({ size }) => !out.has(size)));
  const rows = [];

  // A closed size keeps its last price: an order from minutes before still needs it.
  const last = (size) => ({ store_price: previous.get(size)?.store_price ?? null, priced_at: previous.get(size)?.priced_at ?? null });

  for (const { size, cost } of costs) {
    const reason = costs.length < MIN_SIZES ? "few_sizes" : out.has(size) ? "outlier" : null;

    if (reason) {
      rows.push({ sku, size, status: "closed", reason, cost, ...last(size) });
      continue;
    }

    const before = previous.get(size);
    const kept =
      before?.status === "open" &&
      Number(before.store_price) > 0 &&
      (now - new Date(before.priced_at)) / HOUR < REPRICE_HOURS &&
      Number(before.store_price) - cost >= MIN_MARGIN - 1e-9;

    rows.push(kept
      ? { sku, size, status: "open", reason: null, cost, store_price: Number(before.store_price), priced_at: before.priced_at }
      : { sku, size, status: "open", reason: null, cost, store_price: fresh.get(size), priced_at: now.toISOString() });
  }

  // Gone from StockX, or no fresh price: closed, never sold on an old number.
  const seen = new Set(costs.map((entry) => entry.size));
  for (const [size] of previous) {
    if (!seen.has(size)) rows.push({ sku, size, status: "closed", reason: "no_price", cost: previous.get(size).cost ?? null, ...last(size) });
  }

  return rows;
}

const marketSku = (sku) => String(sku || "").trim().toUpperCase().replace(/\s+/g, "-");
const forMerchant = (id) => "merchant_record_id=eq." + encodeURIComponent(id);
const quoted = (list) => encodeURIComponent("(" + list.map((s) => `"${String(s).replace(/"/g, "")}"`).join(",") + ")");

/*
 * One pricing round for one store, written to supplier_network_listings.
 * Nothing goes to Shopify here; the next consignment run reads the table.
 */
export async function priceNetwork({ db, merchantId, onlySkus = null, extraSkus = [], apply = false, now = new Date() }) {
  const products = await db.select("store_catalogue_products", "select=sku,name,brand&status=eq.active&order=sku.asc&" + forMerchant(merchantId));
  const wanted = onlySkus ? new Set(onlySkus.map(marketSku)) : null;
  const skus = [...new Set([...products.map((p) => p.sku), ...extraSkus].map(marketSku))].filter((sku) => sku && (!wanted || wanted.has(sku)));

  const names = new Map(products.map((p) => [marketSku(p.sku), p]));
  const rows = [];

  for (let i = 0; i < skus.length; i += 50) {
    const chunk = skus.slice(i, i + 50);
    const prices = await db.select(
      "market_prices",
      "select=sku,size,source,cost,observed_at&source=in.(stockx_pro,stockx_api)&order=sku,size,source&sku=in." + quoted(chunk)
    );
    const before = await db.select(
      "supplier_network_listings",
      "select=sku,size,status,cost,store_price,priced_at&order=sku,size&" + forMerchant(merchantId) + "&sku=in." + quoted(chunk)
    );

    for (const sku of chunk) {
      rows.push(...decideStyle({
        sku,
        prices: prices.filter((row) => row.sku === sku),
        previous: new Map(before.filter((row) => row.sku === sku).map((row) => [row.size, row])),
        now
      }).map((row) => ({
        ...row,
        merchant_record_id: merchantId,
        product_name: names.get(sku)?.name || null,
        brand: names.get(sku)?.brand || null,
        updated_at: now.toISOString()
      })));
    }
  }

  if (apply && rows.length) await db.upsert("supplier_network_listings", rows, "merchant_record_id,sku,size");

  const open = rows.filter((row) => row.status === "open");
  const reasons = {};
  for (const row of rows) if (row.reason) reasons[row.reason] = (reasons[row.reason] || 0) + 1;

  return {
    dryRun: !apply, styles: skus.length, stylesOpen: new Set(open.map((r) => r.sku)).size, sizesOpen: open.length, closed: reasons,
    ...(apply ? {} : { rows })
  };
}

/*
 * The open sizes as stock rows for the slow pass.
 *
 * fixed_store_price is what the store pays: our margin is in it already, so
 * the store's Offer Percentage must not come on top.
 *
 * A price nobody confirmed for MAX_AGE_HOURS is left out, so a pricing round
 * that stopped running empties the shelf instead of selling on old numbers.
 */
export async function networkStock({ db, merchantId, now = new Date() }) {
  const since = new Date(now - MAX_AGE_HOURS * HOUR).toISOString();
  const rows = await db.select(
    "supplier_network_listings",
    "select=sku,size,store_price,product_name,brand&status=eq.open&order=sku,size&" + forMerchant(merchantId) +
      "&updated_at=gte." + encodeURIComponent(since)
  );

  return rows.filter((row) => Number(row.store_price) > 0).map((row) => ({
    id: `network|${row.sku}|${row.size}`,
    sku: row.sku,
    size: row.size,
    vat_type: "VAT0",
    selling_price_suggested: Number(row.store_price),
    fixed_store_price: Number(row.store_price),
    quantity: 1,
    seller_id: NETWORK_SELLER,
    seller_record_id: "",
    brand: row.brand,
    product_name: row.product_name,
    lead_time_days: 6,
    contract_labels_only: false
  }));
}

// The sizes the store has a pair of itself: never one of ours in 2-6 days beside it.
export function withoutTheirs(stock, stateRows, theirStock) {
  const theirs = new Set(stateRows
    .filter((row) => theirStock.get(row.variantId) > 0)
    .map((row) => normalizeSku(row.sku) + "|" + sizeKey(row.size)));

  return stock.filter((row) => !theirs.has(normalizeSku(row.sku) + "|" + sizeKey(row.size)));
}

/*
 * Connecting a size to a location is Shopify's slowest write. The first fill
 * is tens of thousands of them, so a run takes a part and the next the rest.
 */
export const MAX_NEW_PER_RUN = 8000;

export function capNewSizes(plan, max = MAX_NEW_PER_RUN) {
  if (plan.activate.length <= max) return 0;

  const later = new Set(plan.activate.slice(max).map((change) => change.variantId));

  plan.activate = plan.activate.slice(0, max);
  plan.setQuantities = plan.setQuantities.filter((change) => !later.has(change.variantId));
  plan.setPrices = plan.setPrices.filter((change) => !later.has(change.variantId));

  return later.size;
}
