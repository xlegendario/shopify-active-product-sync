/*
 * Moving a store onto a location of its own for its real stock.
 *
 * Written for SNEAKEREGEER (Dario, 14-12-2026): its whole shop ran on one
 * location with "virtual" stock that kept every size orderable, and its real
 * pairs were only marked with a ⚡ in the size name. After the switch:
 *
 *   - its real pairs on its own location ("Shopify Own Stock Location ID");
 *   - our pairs on our location, as at every store;
 *   - no stock anywhere else, and every size still orderable (sell when out
 *     of stock), priced by autopricing.
 *
 * Steps, each run on its own and each a dry run unless apply=true:
 *
 *   locations   the store's locations, to fill in the Merchants field
 *   backup      every variant: price, policy, quantity per location, title
 *               - to Supabase Storage (bucket "backups"); nothing changes
 *   clear       the virtual stock off one location (to 0) and every variant
 *               on "continue selling", so nothing becomes unorderable
 *   sellout     every variant off "continue selling": what is not in stock
 *               anywhere is sold out (the switch to the supplier network)
 *   lightning   the ⚡ out of the size names
 *   tag         the fast-delivery tag on products with a pair in stock
 *   restore     prices, policies and quantities back from a backup
 *
 * The backup is the way back: restore puts every price, policy and quantity
 * back as it was. Size names are in it too, but are put back by hand.
 */

export const FAST_TAG = "Snelle levering";
export const BUCKET = "backups";

const gid = (kind, id) => (String(id).startsWith("gid://") ? String(id) : `gid://shopify/${kind}/${id}`);
const legacy = (id) => String(id || "").replace(/^gid:\/\/shopify\/\w+\//, "");
const LIGHTNING = /\s*⚡️?\s*/gu;
const HAS_LIGHTNING = /⚡/u;

export function withoutLightning(name) {
  return String(name || "").replace(LIGHTNING, " ").replace(/\s+/g, " ").trim();
}

export async function listLocations({ graphql }) {
  const data = await graphql(`{ locations(first: 50, includeInactive: true) { nodes { id name isActive fulfillsOnlineOrders } } }`);

  return (data?.locations?.nodes || []).map((l) => ({ ...l, id: legacy(l.id) }));
}

/*
 * Every variant of the store, 100 at a time (a page of 250 with its
 * inventory levels costs more than Shopify allows in one query).
 */
export async function readVariants({ graphql, log = console }) {
  const variants = [];
  let after = null;

  do {
    const data = await graphql(`
      query variants($after: String) {
        productVariants(first: 100, after: $after) {
          pageInfo { hasNextPage endCursor }
          nodes {
            id title price inventoryPolicy sku availableForSale
            product { id status }
            inventoryItem { id tracked inventoryLevels(first: 10) { nodes { location { id } quantities(names: ["available"]) { quantity } } } }
          }
        }
      }`, { after });
    const page = data?.productVariants;

    for (const v of page?.nodes || []) {
      variants.push({
        id: legacy(v.id),
        product: legacy(v.product?.id),
        productStatus: v.product?.status,
        sellable: v.availableForSale === true,
        title: v.title,
        sku: v.sku,
        price: v.price,
        policy: v.inventoryPolicy,
        item: legacy(v.inventoryItem?.id),
        tracked: v.inventoryItem?.tracked === true,
        levels: Object.fromEntries((v.inventoryItem?.inventoryLevels?.nodes || [])
          .map((l) => [legacy(l.location?.id), Number(l.quantities?.[0]?.quantity) || 0]))
      });
    }

    after = page?.pageInfo?.hasNextPage ? page.pageInfo.endCursor : null;
    if (variants.length % 5000 < 100) log.log(`OWN STOCK read ${variants.length} variants`);
  } while (after);

  return variants;
}

export async function storage(env, path, init = {}) {
  const base = String(env.SUPABASE_URL || "").replace(/\/+$/, "");
  const response = await fetch(`${base}/storage/v1/${path}`, {
    ...init,
    headers: { apikey: env.SUPABASE_SERVICE_ROLE_KEY, Authorization: `Bearer ${env.SUPABASE_SERVICE_ROLE_KEY}`, ...(init.headers || {}) }
  });

  return response;
}

export async function saveBackup({ env, clientId, variants }) {
  // The bucket once; "already exists" is fine.
  await storage(env, "bucket", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ id: BUCKET, name: BUCKET, public: false })
  });

  const name = `${clientId}/${new Date().toISOString().replace(/[:.]/g, "-")}.json`;
  const response = await storage(env, `object/${BUCKET}/${name}`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ clientId, at: new Date().toISOString(), variants })
  });

  if (!response.ok) throw new Error(`backup not saved: ${response.status} ${(await response.text()).slice(0, 200)}`);

  return name;
}

export async function loadBackup({ env, clientId, name = "" }) {
  let file = name;

  if (!file) {
    const list = await storage(env, `object/list/${BUCKET}`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ prefix: `${clientId}/`, limit: 100, sortBy: { column: "name", order: "desc" } })
    });
    const files = list.ok ? await list.json() : [];

    if (!files.length) throw new Error(`no backup for ${clientId}`);
    file = `${clientId}/${files[0].name}`;
  }

  const response = await storage(env, `object/${BUCKET}/${file}`);

  if (!response.ok) throw new Error(`backup ${file} not readable: ${response.status}`);

  return { name: file, ...(await response.json()) };
}

async function setQuantities({ graphql, changes, reason = "correction" }) {
  const problems = [];

  for (let i = 0; i < changes.length; i += 250) {
    const chunk = changes.slice(i, i + 250);
    const data = await graphql(`
      mutation set($input: InventorySetQuantitiesInput!) {
        inventorySetQuantities(input: $input) { userErrors { message } }
      }`, {
      input: {
        name: "available",
        reason,
        ignoreCompareQuantity: true,
        quantities: chunk.map((c) => ({ inventoryItemId: gid("InventoryItem", c.item), locationId: gid("Location", c.location), quantity: c.quantity }))
      }
    });

    problems.push(...(data?.inventorySetQuantities?.userErrors || []).map((e) => e.message));
  }

  return problems;
}

async function setVariants({ graphql, byProduct }) {
  const problems = [];
  let written = 0;

  for (const [product, variants] of byProduct) {
    const data = await graphql(`
      mutation update($productId: ID!, $variants: [ProductVariantsBulkInput!]!) {
        productVariantsBulkUpdate(productId: $productId, variants: $variants) { userErrors { message } }
      }`, { productId: gid("Product", product), variants });
    const errors = data?.productVariantsBulkUpdate?.userErrors || [];

    if (errors.length) problems.push({ product, errors: errors.map((e) => e.message) });
    else written += variants.length;
  }

  return { written, problems };
}

const groupBy = (list, key) => {
  const map = new Map();
  for (const x of list) {
    if (!map.has(key(x))) map.set(key(x), []);
    map.get(key(x)).push(x);
  }
  return map;
};

/*
 * The virtual stock off `location`; a size that sold from it goes on
 * continue selling, so it stays orderable. Sold out sizes stay closed.
 * Read fresh from Shopify (not from the backup): a sale in between must not
 * be undone.
 */
export async function clearVirtualStock({ graphql, location, apply = false, log = console }) {
  if (!location) throw new Error("which location holds the virtual stock? (location=)");

  // Only sizes with a SKU: those autopricing and our stock can fill. A size
  // without one (clothing) keeps its stock and policy, or it would be sold
  // with nothing behind it.
  const all = await readVariants({ graphql, log });
  const variants = all.filter((v) => String(v.sku || "").trim());
  const toZero = variants.filter((v) => v.tracked && (v.levels[location] || 0) !== 0)
    .map((v) => ({ item: v.item, location, quantity: 0, was: v.levels[location] }));
  // Only what this would close: a size already sold out stays sold out, or it
  // would sell with nothing behind it until the real stock is in.
  const toContinue = variants.filter((v) => v.policy !== "CONTINUE" && v.tracked && (v.levels[location] || 0) > 0);

  const report = {
    variants: variants.length,
    withoutSku: all.length - variants.length,
    zeroed: toZero.length,
    pieces: toZero.reduce((sum, c) => sum + c.was, 0),
    toContinue: toContinue.length
  };

  if (!apply) return { dryRun: true, ...report };

  // Policy first: a size set to 0 before it may be sold without stock would be unorderable for a moment.
  const policy = await setVariants({
    graphql,
    byProduct: new Map([...groupBy(toContinue, (v) => v.product)].map(([p, vs]) => [p, vs.map((v) => ({ id: gid("ProductVariant", v.id), inventoryPolicy: "CONTINUE" }))]))
  });
  const quantityProblems = await setQuantities({ graphql, changes: toZero });

  return { ...report, policyWritten: policy.written, problems: [...policy.problems, ...quantityProblems].slice(0, 20) };
}

/*
 * Every variant off "continue selling", so only real stock sells. Which
 * quantities are still there without a SKU is reported, not touched: those
 * may be the store's own.
 */
export async function stopSellingWithoutStock({ graphql, apply = false, log = console }) {
  const variants = await readVariants({ graphql, log });
  const toDeny = variants.filter((v) => v.policy !== "DENY");
  const report = {
    variants: variants.length,
    toDeny: toDeny.length,
    untracked: variants.filter((v) => !v.tracked).length,
    withoutSkuInStock: variants.filter((v) => !String(v.sku || "").trim() && Object.values(v.levels || {}).some((q) => q > 0)).length
  };

  if (!apply) return { dryRun: true, ...report };

  const written = await setVariants({
    graphql,
    byProduct: new Map([...groupBy(toDeny, (v) => v.product)].map(([p, vs]) => [p, vs.map((v) => ({ id: gid("ProductVariant", v.id), inventoryPolicy: "DENY" }))]))
  });

  return { ...report, policyWritten: written.written, problems: written.problems.slice(0, 20) };
}

/*
 * The ⚡ out of option values. A value that would end up the same as another
 * value of the product (a "42 ⚡" next to a "42") is left as it is and listed.
 */
export async function removeLightning({ graphql, apply = false, log = console }) {
  const changes = [];
  const clashes = [];
  let after = null;

  do {
    const data = await graphql(`
      query products($after: String) {
        products(first: 100, after: $after) {
          pageInfo { hasNextPage endCursor }
          nodes { id title options { id name optionValues { id name } } }
        }
      }`, { after });
    const page = data?.products;

    for (const p of page?.nodes || []) {
      for (const option of p.options || []) {
        const names = new Set(option.optionValues.map((v) => v.name));
        const update = [];

        for (const value of option.optionValues) {
          if (!HAS_LIGHTNING.test(value.name)) continue;
          const name = withoutLightning(value.name);

          if (!name || names.has(name)) clashes.push({ product: p.title, value: value.name });
          else update.push({ id: value.id, name });
        }
        if (update.length) changes.push({ product: legacy(p.id), title: p.title, option: option.id, update });
      }
    }

    after = page?.pageInfo?.hasNextPage ? page.pageInfo.endCursor : null;
  } while (after);

  const report = { products: changes.length, values: changes.reduce((n, c) => n + c.update.length, 0), clashes: clashes.slice(0, 50), clashCount: clashes.length };

  if (!apply) return { dryRun: true, ...report, sample: changes.slice(0, 5) };

  const problems = [];

  for (const c of changes) {
    const data = await graphql(`
      mutation rename($productId: ID!, $option: OptionUpdateInput!, $values: [OptionValueUpdateInput!]) {
        productOptionUpdate(productId: $productId, option: $option, optionValuesToUpdate: $values) { userErrors { message } }
      }`, { productId: gid("Product", c.product), option: { id: c.option }, values: c.update });
    const errors = data?.productOptionUpdate?.userErrors || [];

    if (errors.length) problems.push({ product: c.title, errors: errors.map((e) => e.message) });
  }

  log.log(`OWN STOCK lightning removed on ${changes.length - problems.length} products`);

  return { ...report, problems: problems.slice(0, 20), problemCount: problems.length };
}

async function productIds({ graphql, query }) {
  const ids = new Set();
  let after = null;

  do {
    const data = await graphql(`
      query products($after: String, $query: String) {
        products(first: 250, after: $after, query: $query) { pageInfo { hasNextPage endCursor } nodes { id } }
      }`, { after, query });

    for (const p of data?.products?.nodes || []) ids.add(p.id);
    after = data?.products?.pageInfo?.hasNextPage ? data.products.pageInfo.endCursor : null;
  } while (after);

  return ids;
}

/*
 * The fast-delivery tag on every product with a pair in stock, off the rest.
 * Only right once there is no virtual stock left: stock anywhere is then a
 * real pair, the store's or ours, and both ship within 48 hours.
 */
export async function syncFastTag({ graphql, tag = FAST_TAG, apply = false }) {
  const inStock = await productIds({ graphql, query: "inventory_total:>0" });
  const tagged = await productIds({ graphql, query: `tag:'${tag.replace(/'/g, "\\'")}'` });
  const add = [...inStock].filter((id) => !tagged.has(id));
  const remove = [...tagged].filter((id) => !inStock.has(id));

  if (!apply) return { dryRun: true, inStock: inStock.size, tagged: tagged.size, add: add.length, remove: remove.length };

  const problems = [];

  for (const id of add) {
    const data = await graphql(`mutation add($id: ID!, $tags: [String!]!) { tagsAdd(id: $id, tags: $tags) { userErrors { message } } }`, { id, tags: [tag] });
    problems.push(...(data?.tagsAdd?.userErrors || []).map((e) => e.message));
  }
  for (const id of remove) {
    const data = await graphql(`mutation remove($id: ID!, $tags: [String!]!) { tagsRemove(id: $id, tags: $tags) { userErrors { message } } }`, { id, tags: [tag] });
    problems.push(...(data?.tagsRemove?.userErrors || []).map((e) => e.message));
  }

  return { inStock: inStock.size, added: add.length, removed: remove.length, problems: problems.slice(0, 20) };
}

/*
 * Prices, policies and quantities back as the backup has them. Quantities
 * only for `location` when given (the virtual one), so the store's own
 * location and ours keep what they hold now.
 */
export async function restoreBackup({ graphql, env, clientId, name = "", location = "", apply = false }) {
  const backup = await loadBackup({ env, clientId, name });
  const variants = backup.variants || [];
  const quantities = [];

  for (const v of variants) {
    for (const [loc, quantity] of Object.entries(v.levels || {})) {
      if (!location || loc === location) quantities.push({ item: v.item, location: loc, quantity });
    }
  }

  const report = { backup: backup.name, at: backup.at, variants: variants.length, quantities: quantities.length };

  if (!apply) return { dryRun: true, ...report };

  const variantsWritten = await setVariants({
    graphql,
    byProduct: new Map([...groupBy(variants, (v) => v.product)].map(([p, vs]) => [p, vs.map((v) => ({ id: gid("ProductVariant", v.id), price: v.price, inventoryPolicy: v.policy }))]))
  });
  const quantityProblems = await setQuantities({ graphql, changes: quantities });

  return { ...report, variantsWritten: variantsWritten.written, problems: [...variantsWritten.problems, ...quantityProblems].slice(0, 20) };
}

export async function runOwnStockStep({ step, graphql, env, clientId, location = "", name = "", apply = false, log = console }) {
  switch (step) {
    case "locations": return { locations: await listLocations({ graphql }) };
    case "backup": {
      const variants = await readVariants({ graphql, log });
      return { variants: variants.length, saved: await saveBackup({ env, clientId, variants }) };
    }
    case "clear": return clearVirtualStock({ graphql, location, apply, log });
    case "sellout": return stopSellingWithoutStock({ graphql, apply, log });
    case "draft": {
      const pages = [...groupBy(await readVariants({ graphql, log }), (v) => v.product)].map(([id, vs]) => ({
        id, status: vs[0].productStatus, sku: vs.find((v) => v.sku)?.sku || "", sellable: vs.some((v) => v.sellable)
      }));
      // Loaded here: deliveryLabels.js uses this file as well.
      const { draftSoldOut, draftStore } = await import("./deliveryLabels.js");
      return draftSoldOut({ graphql, pages, store: draftStore({ env, clientId }), apply });
    }
    case "lightning": return removeLightning({ graphql, apply, log });
    case "tag": return syncFastTag({ graphql, apply });
    case "restore": return restoreBackup({ graphql, env, clientId, name, location, apply });
    default: throw new Error("step is locations, backup, clear, sellout, draft, lightning, tag or restore");
  }
}
