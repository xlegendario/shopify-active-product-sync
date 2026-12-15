/*
 * Sizes without a market price stop selling without stock.
 *
 * Autopricing closes a size when nobody offers the pair, or only at an absurd
 * price (autoprice.js). On a store with Express Option? the Standard variant
 * then goes (standardWriter.js). On the other stores the size used to stay
 * orderable at its old price: 339,50 for a pair that would cost 1.180 to buy
 * (FZ5808-001 46, SNEAKEREGEER, 15-12-2026). Here such a size goes off
 * "continue selling when out of stock". Real stock, the store's or ours, still
 * sells; with none the size is sold out.
 *
 * As soon as there is a price again it goes back on - but only the sizes this
 * closed itself. A size the store took off "continue selling" on its own stays
 * off. Which ones are ours is kept in the backups bucket, closed/<client>.json.
 *
 * Left alone: a size the store prices itself (custom, or "Keep my price").
 */
import { BUCKET, storage } from "./ownStockSwitch.js";

/*
 * More than this share of the sizes without a price is a market source that is
 * down, not a market that dried up. Then nothing new closes.
 */
export const MAX_CLOSED_SHARE = 0.1;
// Below this many sizes (a run on a few style codes) the share says nothing.
const SHARE_FROM = 500;

const clean = (sku) => String(sku || "").trim().toUpperCase().replace(/\s+/g, "-");
const gid = (kind, id) => `gid://shopify/${kind}/${id}`;
const digits = (id) => String(id || "").replace(/\D/g, "");

const POLICIES = `
  query policies($ids: [ID!]!) {
    nodes(ids: $ids) { ... on ProductVariant { id inventoryPolicy product { id } } }
  }
`;

const SET_POLICY = `
  mutation closedSizes($productId: ID!, $variants: [ProductVariantsBulkInput!]!) {
    productVariantsBulkUpdate(productId: $productId, variants: $variants) {
      productVariants { id }
      userErrors { field message }
    }
  }
`;

/*
 * rows: what this run decided (autoprice_listings). A run on a few style codes
 * only speaks for those; the rest is out of scope and stays as it is.
 */
export function planClosedSizes({ listings, liveSkus, rows, closedBefore = [], maxShare = MAX_CLOSED_SHARE, scope = null }) {
  const inScope = scope || new Set(rows.map((r) => clean(r.sku)));
  const open = new Set(rows.filter((r) => r.status === "open" && r.price > 0).map((r) => clean(r.sku) + "|" + r.size));
  const unpriced = new Set();
  const seen = new Set();
  const outOfScope = new Set();

  for (const l of listings) {
    const id = digits(l.shopify_variant_id);
    const sku = clean(l.sku);
    const size = String(l.size || "").trim();

    if (!id || (l.status && l.status !== "active")) continue;
    if (!inScope.has(sku)) { outOfScope.add(id); continue; }

    seen.add(id);
    if (!size || !liveSkus.has(sku)) continue;
    if (Number(l.custom_price) > 0 || l.price_mode === "custom" || l.price_mode === "own") continue;
    if (!open.has(sku + "|" + size)) unpriced.add(id);
  }

  const before = new Set(closedBefore.map(digits));
  const tooMany = seen.size >= SHARE_FROM && unpriced.size > seen.size * maxShare;

  return {
    sizes: seen.size,
    unpriced: unpriced.size,
    tooMany,
    close: tooMany ? [] : [...unpriced].filter((id) => !before.has(id)),
    reopen: [...before].filter((id) => !unpriced.has(id) && !outOfScope.has(id))
  };
}

async function setPolicy({ graphql, ids, from, to, apply }) {
  const byProduct = new Map();
  const problems = [];
  const gone = [];
  let already = 0;

  for (let i = 0; i < ids.length; i += 200) {
    const chunk = ids.slice(i, i + 200);
    const nodes = (await graphql(POLICIES, { ids: chunk.map((id) => gid("ProductVariant", id)) }))?.nodes || [];
    const found = new Map(nodes.filter((n) => n?.id).map((n) => [digits(n.id), n]));

    for (const id of chunk) {
      const node = found.get(id);
      if (!node) { gone.push(id); continue; }
      if (node.inventoryPolicy !== from) { already += 1; continue; }
      if (!byProduct.has(node.product.id)) byProduct.set(node.product.id, []);
      byProduct.get(node.product.id).push(id);
    }
  }

  return {
    ids: [...byProduct.values()].flat(), already, gone, problems,
    async write() {
      const done = [];
      if (!apply) return done;

      for (const [productId, group] of byProduct) {
        try {
          const data = await graphql(SET_POLICY, { productId, variants: group.map((id) => ({ id: gid("ProductVariant", id), inventoryPolicy: to })) });
          const errors = data?.productVariantsBulkUpdate?.userErrors || [];
          if (errors.length) problems.push({ productId, errors: errors.map((e) => e.message) });
          else done.push(...group);
        } catch (error) {
          problems.push({ productId, errors: [error.message] });
        }
      }

      return done;
    }
  };
}

export async function syncClosedSizes({ graphql, listings, liveSkus, rows, store, scope = null, apply = true }) {
  // Not readable: nothing is touched, or a size of the store's own could open.
  const before = await store.load();
  const plan = planClosedSizes({ listings, liveSkus, rows, closedBefore: before, scope });
  const closing = await setPolicy({ graphql, ids: plan.close, from: "CONTINUE", to: "DENY", apply });
  const opening = await setPolicy({ graphql, ids: plan.reopen, from: "DENY", to: "CONTINUE", apply });

  // Written down first: a run that stops halfway must still know what is ours.
  const ours = new Set([...before.map(digits), ...closing.ids]);
  if (apply && closing.ids.length) await store.save([...ours]);

  const closed = await closing.write();
  const reopened = await opening.write();

  if (apply) {
    const failed = new Set(opening.ids.filter((id) => !reopened.includes(id)));
    const notClosed = new Set(closing.ids.filter((id) => !closed.includes(id)));
    const after = [...ours].filter((id) => !notClosed.has(id) && (!plan.reopen.includes(id) || failed.has(id)));
    if (after.length !== before.length || after.some((id) => !before.includes(id))) await store.save(after);
  }

  return {
    sizes: plan.sizes, unpriced: plan.unpriced, ...(plan.tooMany ? { tooMany: true } : {}),
    toClose: closing.ids.length, alreadyOff: closing.already, closed: closed.length,
    toReopen: opening.ids.length, reopened: reopened.length,
    problems: [...closing.problems, ...opening.problems].slice(0, 20)
  };
}

export function closedSizesStore({ env, clientId }) {
  const file = `object/${BUCKET}/closed/${clientId}.json`;

  return {
    async load() {
      const response = await storage(env, file);
      const text = await response.text();

      if (response.ok) return JSON.parse(text).variants || [];
      // Storage answers 400 with a 404 in the body for a file that is not there.
      if (response.status === 404 || /"statusCode"\s*:\s*"?404|not_found/i.test(text)) return [];
      throw new Error(`closed sizes not readable: ${response.status} ${text.slice(0, 150)}`);
    },
    async save(variants) {
      const response = await storage(env, file, {
        method: "POST",
        headers: { "Content-Type": "application/json", "x-upsert": "true" },
        body: JSON.stringify({ clientId, at: new Date().toISOString(), variants })
      });

      if (!response.ok) throw new Error(`closed sizes not saved: ${response.status} ${(await response.text()).slice(0, 150)}`);
    }
  };
}
