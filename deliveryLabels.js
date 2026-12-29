/*
 * What a size promises, and which pages have nothing left to sell.
 *
 * For stores with the supplier network on (supplierNetwork.js). A size can
 * come from three places and the theme cannot see which, so it is written on
 * the variant as lojiq.delivery:
 *
 *   own       the store's own pair
 *   fast      ours, on the main Lojiq location
 *   network   2-6 working days, on the Partner location
 *
 * The first that applies wins. A sold out size has no value.
 *
 * The same round keeps the store's fast-delivery tag on its own pairs only,
 * and puts a page nobody can supply on draft after three days
 * (Giovanni, 28-12-2026). Back to active the moment a size can be sold again
 * - only pages this drafted itself.
 */
import { BUCKET, FAST_TAG, storage } from "./ownStockSwitch.js";
import { normalizeSku, sizeKey } from "./desiredListings.js";

export const LABEL = { namespace: "lojiq", key: "delivery", type: "single_line_text_field" };
export const DRAFT_AFTER_DAYS = 3;
/*
 * More of the shop than this newly due in one round is a source that is
 * down, not a shop that sold out: then no page goes.
 */
export const MAX_DRAFT_SHARE = 0.05;

const DAY = 86400000;
const HOUR = 3600000;
const pairKey = (sku, size) => normalizeSku(sku) + "|" + sizeKey(size);
const digits = (id) => String(id || "").replace(/^gid:\/\/shopify\/\w+\//, "");
const productGid = (id) => `gid://shopify/Product/${digits(id)}`;

/*
 * catalogue: every variant of the store's active and draft pages.
 * fast, network: what this run lists on our two locations, as { sku, size }.
 */
export function planLabels({ catalogue, theirStock, fast = [], network = [], tag = FAST_TAG }) {
  const fastPairs = new Set(fast.map((l) => pairKey(l.sku, l.size)));
  const networkPairs = new Set(network.map((l) => pairKey(l.sku, l.size)));
  const set = [];
  const products = new Map();
  const counts = { own: 0, fast: 0, network: 0 };

  for (const row of catalogue) {
    const key = String(row.sku || "").trim() ? pairKey(row.sku, row.size) : null;
    const label = theirStock.get(row.variantId) > 0 ? "own"
      : key && fastPairs.has(key) ? "fast"
      : key && networkPairs.has(key) ? "network"
      : null;

    if (label) counts[label] += 1;
    // A sold out size keeps its last value: the theme only reads it on a size that can be bought.
    if (label && label !== (row.deliveryLabel || null)) set.push({ variantId: row.variantId, value: label });

    if (!products.has(row.productId)) {
      products.set(row.productId, { id: row.productId, sku: "", status: row.productStatus, tags: row.productTags || [], own: false, sellable: false });
    }

    const product = products.get(row.productId);
    if (!product.sku && key) product.sku = normalizeSku(row.sku);
    if (label === "own") product.own = true;
    if (label) product.sellable = true;
  }

  const all = [...products.values()];

  return {
    set, counts, products: all,
    tag: all.filter((p) => p.own && !p.tags.includes(tag)).map((p) => p.id),
    untag: all.filter((p) => !p.own && p.tags.includes(tag)).map((p) => p.id)
  };
}

/*
 * Which pages go to draft and which come back.
 *
 * memory: { since: { productId: iso }, drafted: { productId: { sku, at } } }.
 * gone: style codes StockX was asked for lately and had no size of at all.
 * A page whose style is not in there stays up and is listed as unsure - no
 * style code, not found on StockX, or not read yet.
 */
export function planDrafts({ products, gone, memory = {}, now = new Date(), days = DRAFT_AFTER_DAYS, maxShare = MAX_DRAFT_SHARE }) {
  const since = {};
  const drafted = { ...(memory.drafted || {}) };
  const byId = new Map(products.map((p) => [digits(p.id), p]));
  const draft = [];
  const restore = [];
  const unsure = [];

  for (const [id, entry] of Object.entries(drafted)) {
    const product = byId.get(id);
    // Written down just now: draftSoldOut may still be on its way to this page.
    if (product?.status === "ACTIVE" && now - new Date(entry.at) < 2 * HOUR) continue;
    // Removed, archived, or put live by the store: its own decision now.
    if (!product || product.status !== "DRAFT") delete drafted[id];
    else if (product.sellable) restore.push(product);
  }

  const active = products.filter((p) => p.status === "ACTIVE");

  for (const product of active) {
    if (product.sellable) continue;
    if (!product.sku || !gone.has(product.sku)) { unsure.push(product); continue; }

    const id = digits(product.id);
    since[id] = memory.since?.[id] || now.toISOString();
    if (now - new Date(since[id]) >= days * DAY) draft.push(product);
  }

  const tooMany = draft.length > Math.max(25, active.length * maxShare);

  return { draft: tooMany ? [] : draft, due: draft.length, tooMany, restore, unsure, waiting: Object.keys(since).length, memory: { since, drafted } };
}

/*
 * Style codes with no StockX pair in any size, out of the ones given.
 *
 * Pro replaces its prices on every good read and keeps them on a failed one,
 * so a style read lately without a single Pro price really had none. An API
 * price of the last three days still counts as a pair.
 */
export function stylesGone({ skus, products, prices, now = new Date() }) {
  const priced = new Set(prices
    .filter((row) => row.source === "stockx_pro" || (row.source === "stockx_api" && now - new Date(row.observed_at) < 3 * DAY))
    .map((row) => normalizeSku(row.sku)));
  const asked = new Set(products
    .filter((row) => row.stockx_product_id && row.pro_checked_at && now - new Date(row.pro_checked_at) < 3 * DAY)
    .map((row) => normalizeSku(row.sku)));

  return new Set(skus.filter((sku) => asked.has(sku) && !priced.has(sku)));
}

export async function readGone({ db, skus, now = new Date() }) {
  const products = [];
  const prices = [];

  for (let i = 0; i < skus.length; i += 100) {
    const list = encodeURIComponent("(" + skus.slice(i, i + 100).map((s) => `"${s.replace(/"/g, "")}"`).join(",") + ")");
    products.push(...await db.select("market_products", "select=sku,stockx_product_id,pro_checked_at&order=sku&sku=in." + list));
    prices.push(...await db.select("market_prices", "select=sku,size,source,observed_at&source=in.(stockx_pro,stockx_api)&order=sku,size,source&sku=in." + list));
  }

  return stylesGone({ skus, products, prices, now });
}

export function draftStore({ env, clientId }) {
  const file = `object/${BUCKET}/drafted/${clientId}.json`;

  return {
    async load() {
      const response = await storage(env, file);
      const text = await response.text();

      if (response.ok) return JSON.parse(text);
      // Storage answers 400 with a 404 in the body for a file that is not there.
      if (response.status === 404 || /"statusCode"\s*:\s*"?404|not_found/i.test(text)) return { since: {}, drafted: {} };
      throw new Error(`drafted pages not readable: ${response.status} ${text.slice(0, 150)}`);
    },
    async save(memory) {
      const response = await storage(env, file, {
        method: "POST",
        headers: { "Content-Type": "application/json", "x-upsert": "true" },
        body: JSON.stringify({ clientId, at: new Date().toISOString(), ...memory })
      });

      if (!response.ok) throw new Error(`drafted pages not saved: ${response.status} ${(await response.text()).slice(0, 150)}`);
    }
  };
}

const SET = `mutation labels($metafields: [MetafieldsSetInput!]!) { metafieldsSet(metafields: $metafields) { userErrors { message } } }`;
const TAG = `mutation tag($id: ID!, $tags: [String!]!) { tagsAdd(id: $id, tags: $tags) { userErrors { message } } }`;
const UNTAG = `mutation untag($id: ID!, $tags: [String!]!) { tagsRemove(id: $id, tags: $tags) { userErrors { message } } }`;
const STATUS = `mutation status($product: ProductUpdateInput!) { productUpdate(product: $product) { product { id status } userErrors { message } } }`;

/*
 * Every page with nothing to sell to draft at once, for a store that just went
 * to stock only (SNEAKEREGEER, 29-12-2026: 2,331 pages, far past the limit a
 * normal round keeps to). They are written down like the ones a round drafts,
 * so each comes back by itself once a size can be sold again. A round that
 * reads the shop halfway leaves the pages not on draft yet on the list
 * (planDrafts), and the list is written again at the end.
 *
 * pages: [{ id, sku, status, sellable }].
 */
export async function draftSoldOut({ graphql, pages, store, apply = false, now = new Date() }) {
  const active = pages.filter((p) => p.status === "ACTIVE");
  const due = active.filter((p) => !p.sellable);
  const report = { active: active.length, sellable: active.length - due.length, toDraft: due.length, sample: due.slice(0, 5).map((p) => p.sku || digits(p.id)) };

  // Nothing at all to sell is a read that went wrong, not a shop.
  if (due.length === active.length) throw new Error("no page has anything to sell, nothing drafted");
  if (!apply) return { dryRun: true, ...report };

  const add = async (list) => {
    const memory = await store.load();
    memory.since = memory.since || {};
    memory.drafted = memory.drafted || {};
    for (const p of list) {
      memory.drafted[digits(p.id)] = { sku: p.sku, at: now.toISOString() };
      delete memory.since[digits(p.id)];
    }
    await store.save(memory);
  };
  const problems = [];
  const done = [];

  await add(due);

  for (const p of due) {
    try {
      const data = await graphql(STATUS, { product: { id: productGid(p.id), status: "DRAFT" } });
      const errors = data?.productUpdate ? data.productUpdate.userErrors || [] : [{ message: "productUpdate: no answer" }];
      if (errors.length) problems.push(`${p.sku || digits(p.id)}: ${errors.map((e) => e.message).join("; ")}`);
      else done.push(p);
    } catch (error) {
      problems.push(`${p.sku || digits(p.id)}: ${error.message}`);
    }
  }

  // One that failed is still active; the next round drops it from the list.
  await add(done);

  return { ...report, drafted: done.length, problems: problems.slice(0, 20) };
}

export async function syncDelivery({ graphql, stockOnly = false, catalogue, theirStock, fast, network, db, store, apply = false, days = DRAFT_AFTER_DAYS, maxShare = MAX_DRAFT_SHARE, now = new Date() }) {
  const labels = planLabels({ catalogue, theirStock, fast, network });
  const soldOut = [...new Set(labels.products.filter((p) => p.status === "ACTIVE" && !p.sellable && p.sku).map((p) => p.sku))];
  // With the network off it does not matter what StockX has: nothing of it is sold here.
  const gone = stockOnly ? new Set(soldOut) : await readGone({ db, skus: soldOut, now });
  const plan = planDrafts({ products: labels.products, gone, memory: await store.load(), now, days, maxShare });

  const report = {
    ...labels.counts, toLabel: labels.set.length, toTag: labels.tag.length, toUntag: labels.untag.length,
    soldOutPages: soldOut.length, waiting: plan.waiting, toDraft: plan.draft.length, toRestore: plan.restore.length,
    ...(plan.tooMany ? { tooMany: plan.due } : {}),
    unsure: plan.unsure.length, unsureSkus: plan.unsure.slice(0, 50).map((p) => p.sku || digits(p.id))
  };

  if (!apply) return { dryRun: true, ...report };

  const problems = [];
  const run = async (query, variables, key) => {
    try {
      const data = await graphql(query, variables);
      const errors = data?.[key] ? data[key].userErrors || [] : [{ message: `${key}: no answer` }];
      problems.push(...errors.map((e) => e.message));
      return !errors.length;
    } catch (error) {
      problems.push(error.message);
      return false;
    }
  };

  for (let i = 0; i < labels.set.length; i += 25) {
    await run(SET, { metafields: labels.set.slice(i, i + 25).map((c) => ({ ownerId: c.variantId, ...LABEL, value: c.value })) }, "metafieldsSet");
  }
  for (const id of labels.tag) await run(TAG, { id, tags: [FAST_TAG] }, "tagsAdd");
  for (const id of labels.untag) await run(UNTAG, { id, tags: [FAST_TAG] }, "tagsRemove");

  // Written down first: a run that stops halfway must still know which pages are ours to bring back.
  const memory = plan.memory;
  for (const p of plan.draft) memory.drafted[digits(p.id)] = { sku: p.sku, at: now.toISOString() };
  await store.save(memory);

  for (const p of plan.draft) {
    if (await run(STATUS, { product: { id: productGid(p.id), status: "DRAFT" } }, "productUpdate")) delete memory.since[digits(p.id)];
    else delete memory.drafted[digits(p.id)];
  }
  for (const p of plan.restore) {
    if (await run(STATUS, { product: { id: productGid(p.id), status: "ACTIVE" } }, "productUpdate")) delete memory.drafted[digits(p.id)];
  }
  if (plan.draft.length || plan.restore.length) await store.save(memory);

  return { ...report, problems: problems.slice(0, 20) };
}
