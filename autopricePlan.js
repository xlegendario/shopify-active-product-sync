/*
 * What an autopricing plan buys: how often a product gets a new price
 * (Dario, 29-12-2026).
 *
 *   Weekly     once a week
 *   Advanced   three times a week
 *   Pro        every day
 *
 * The plan is Merchants "Autopricing Plan". A store with Autopricing? on and
 * no plan there is on Pro: that is what every store got before plans existed.
 *
 * Reading StockX and GOAT is what costs us, so a product is read only as
 * often as somebody needs it: market_products.read_every_hours holds the
 * hours for a product only slower plans carry, and is empty for one that is
 * needed every day (a Pro store, Woovin, a store that prices its own
 * products with us). The highest plan wins on a product several stores sell.
 *
 * Updates run per product, not per store: each product gets its new price
 * right after its own read, which spreads the reading over the week and
 * keeps a price from being built on a cost that is already days old.
 */
import { SETTINGS } from "./autoprice.js";

export const PLAN_FIELD = "Autopricing Plan";

export const PLAN_HOURS = { weekly: 168, advanced: 56 };
const DAY = 24;
const HOUR = 3600000;

// The rounds are six hours apart; without this a product would slip one round every time.
const ROUND_SLACK = 6;
// Reads run behind now and then, and StockX and GOAT are not read at the same moment.
const AGE_SLACK = 24;

const clean = (sku) => String(sku || "").trim().toUpperCase().replace(/\s+/g, "-");

// Hours between updates, or null for a store that is updated every round.
export function planHours(merchantFields) {
  if (!merchantFields?.["Autopricing?"]) return null;

  const raw = merchantFields[PLAN_FIELD];
  return PLAN_HOURS[String(raw?.name ?? raw ?? "").trim().toLowerCase()] || null;
}

// The pricing settings of a plan: a cost may be as old as the plan reads it.
export function planSettings(hours, settings = SETTINGS) {
  if (!hours) return settings;

  const maxAgeHours = Object.fromEntries(
    Object.entries(settings.maxAgeHours).map(([source, age]) => [source, Math.max(age, hours + AGE_SLACK)])
  );

  return { ...settings, maxAgeHours };
}

/*
 * Whether a product is due for a new price on its store's plan.
 *
 * lastUpdate: when its prices were last set (autoprice_listings.updated_at).
 * lastRead: the newest market price we hold for it. Due once the plan's
 * interval has passed and there is a newer read to price on. With no new
 * read for longer than a cost may live it is due as well, so a product
 * nobody can price any more is closed instead of kept for sale.
 * A margin the store changed since shows straight away.
 */
export function updateDue({ hours, lastUpdate, lastRead, marginsChanged = null, now = new Date() }) {
  if (!hours || !lastUpdate) return true;

  const last = new Date(lastUpdate).getTime();
  if (marginsChanged && new Date(marginsChanged).getTime() > last) return true;

  const passed = (now.getTime() - last) / HOUR;
  if (passed < hours - ROUND_SLACK) return false;

  return passed > hours + AGE_SLACK || Boolean(lastRead && new Date(lastRead).getTime() > last);
}

/*
 * Hours per style code for the products only slower plans need.
 * slow: [{ hours, skus }], daily: every style code needed each day.
 */
export function readIntervals({ slow = [], daily = [] }) {
  const everyDay = new Set([...daily].map(clean));
  const out = new Map();

  for (const { hours, skus } of slow) {
    for (const raw of skus) {
      const sku = clean(raw);
      if (!sku || everyDay.has(sku)) continue;
      out.set(sku, Math.min(hours, out.get(sku) ?? Infinity));
    }
  }

  return out;
}

/*
 * Brings market_products.read_every_hours in line with who needs what.
 *
 * merchants: the active stores, { recordId, fields }. networkOn: the store's
 * sizes are priced by the supplier network, which needs daily costs whatever
 * the plan. Any read that fails stops it with everything left as it was: a
 * missing list would put products on the slow lane that are needed daily.
 */
export async function syncReadIntervals({ db, merchants, networkOn = () => false, log = console }) {
  const slowStores = new Map();
  for (const m of merchants) {
    const hours = networkOn(m.fields) ? null : planHours(m.fields);
    if (hours) slowStores.set(m.recordId, hours);
  }

  const current = await db.select("market_products", "select=sku,read_every_hours&read_every_hours=not.is.null&order=sku.asc");
  if (!slowStores.size && !current.length) return { slow: 0, changed: 0 };

  const activeSkus = (recordId) =>
    db.select("store_catalogue_products", "select=sku&status=eq.active&order=shopify_product_id.asc&merchant_record_id=eq." + encodeURIComponent(recordId));

  const slow = new Map([...slowStores].map(([id, hours]) => [id, { hours, skus: [] }]));
  const daily = [];

  for (const m of merchants) {
    const store = slow.get(m.recordId);
    if (!store && !m.fields["Autopricing?"]) continue;
    for (const p of await activeSkus(m.recordId)) (store ? store.skus : daily).push(p.sku);
  }

  // What stores added from us, and what stores without the subscription put live.
  for (const r of await db.select("store_catalogue_choices", "select=merchant_record_id,sku&choice=eq.add&order=merchant_record_id.asc,sku.asc")) {
    (slow.get(r.merchant_record_id)?.skus || daily).push(r.sku);
  }
  for (const r of await db.select("autoprice_live", "select=merchant_record_id,sku&order=merchant_record_id.asc,sku.asc")) {
    (slow.get(r.merchant_record_id)?.skus || daily).push(r.sku);
  }

  // Our own sourced listings on Woovin.
  for (const r of await db.select("woovin_sourcing_candidates", "select=sku&order=sku.asc")) daily.push(r.sku);

  const wanted = readIntervals({ slow: [...slow.values()], daily });
  const known = wanted.size ? await db.select("market_products", "select=sku,read_every_hours&order=sku.asc") : current;

  // Only products we know already: a new one is found by the pricing run first.
  const rows = known
    .map((p) => ({ sku: p.sku, was: p.read_every_hours ?? null, read_every_hours: wanted.get(clean(p.sku)) ?? null }))
    .filter((p) => p.was !== p.read_every_hours)
    .map(({ sku, read_every_hours }) => ({ sku, read_every_hours }));

  if (rows.length) await db.upsert("market_products", rows, "sku");

  const summary = { slow: wanted.size, changed: rows.length };
  log.log("AUTOPRICE READS " + JSON.stringify(summary));

  return summary;
}

/*
 * The products to read next on one platform, the most overdue first.
 *
 * Overdue against its own interval: a daily product read 24 hours ago is as
 * late as a weekly one read a week ago. Plain oldest-first would put every
 * weekly product ahead of the daily ones. A product never read goes first.
 *
 * column: pro_checked_at or goat_checked_at. dailyHours: how soon a daily
 * product may be read again when there is time to spare (Render setting).
 */
export async function nextToRead({ db, column, select, filter, dailyHours, n, now = Date.now() }) {
  const lanes = [
    { is: "is.null", every: DAY, after: dailyHours },
    ...Object.values(PLAN_HOURS).map((hours) => ({ is: "eq." + hours, every: hours, after: hours }))
  ];

  const found = await Promise.all(lanes.map(async ({ is, every, after }) => {
    const cutoff = new Date(now - after * HOUR).toISOString();
    const rows = await db.select(
      "market_products",
      `select=${select},${column}&${filter}&read_every_hours=${is}` +
        `&or=(${column}.is.null,${column}.lt.%22${encodeURIComponent(cutoff)}%22)&order=${column}.asc.nullsfirst&limit=${n}`
    );

    return rows.map((row) => ({
      row, late: row[column] ? (now - new Date(row[column]).getTime()) / (every * HOUR) : Infinity
    }));
  }));

  return found.flat()
    .sort((a, b) => (a.late === b.late ? 0 : b.late - a.late))
    .slice(0, n)
    .map((x) => x.row);
}
