/*
 * The writing half. Everything here does exactly what the plan says and
 * decides nothing.
 *
 * Dry by default. A dry run performs no mutation and returns the operations
 * it would have sent, variables and all, so a plan can be read before a shop
 * is touched. Nothing switches that off but an explicit apply.
 *
 * The GraphQL client is handed in rather than built here, so this uses the
 * same connection, retries and error logging as the rest of the service.
 */
import { isStandardVariant, hasDeliveryOption, EXPRESS, DELIVERY_OPTION } from "./delivery.js";

const ONLINE_STORE = "Online Store";

/* ------------------------------------------------------------------ *
 * Pictures
 * ------------------------------------------------------------------ */

/*
 * The picture URL as Shopify will be handed it.
 *
 * WARNING - the padding here does nothing, and it was measured rather than
 * read: fit, bg, w and h are imgix parameters, and cdn.shopify.com ignores
 * any parameter it does not know. A 1080x1080 square comes back 1080x1080
 * square however politely we ask for 1200x900 on white.
 *
 * It is kept because it costs nothing and a source that does understand them
 * would be served correctly. What it must NOT be taken for is a guarantee
 * that every picture arrives the same shape. They do not: most are 1.67
 * wide, a few are square and a few are twice as wide as they are tall, and
 * in a card with a fixed frame that is the difference between a shoe sitting
 * neatly in the middle and one filling the whole tile.
 *
 * Shopify's own width/height/crop parameters cannot fix it either. They crop
 * instead of padding and never enlarge, so a small square stays a square.
 * Evening that out belongs in the storefront's theme, where one fixed ratio
 * with the image contained on white settles every product at once.
 */
export function productImageUrl(pictureUrl, { width = 1200, height = 900 } = {}) {
  const raw = String(pictureUrl || "").trim();

  if (!raw) return null;

  try {
    const url = new URL(raw);

    url.searchParams.set("fit", "fill");
    url.searchParams.set("bg", "FFFFFF");
    url.searchParams.set("w", String(width));
    url.searchParams.set("h", String(height));

    return url.toString();
  } catch {
    return raw;
  }
}

/* ------------------------------------------------------------------ *
 * The operations
 * ------------------------------------------------------------------ */

const CREATE_PRODUCT = `
  mutation createProduct($product: ProductCreateInput!, $media: [CreateMediaInput!]) {
    productCreate(product: $product, media: $media) {
      product {
        id
        handle
        options { id name optionValues { id name } }
        variants(first: 100) { nodes { id title sku inventoryItem { id } } }
      }
      userErrors { field message }
    }
  }
`;

const CREATE_VARIANTS = `
  mutation createVariants($productId: ID!, $variants: [ProductVariantsBulkInput!]!) {
    productVariantsBulkCreate(productId: $productId, variants: $variants, strategy: REMOVE_STANDALONE_VARIANT) {
      productVariants { id title sku inventoryItem { id } }
      userErrors { field message }
    }
  }
`;

const UPDATE_VARIANTS = `
  mutation updateVariants($productId: ID!, $variants: [ProductVariantsBulkInput!]!) {
    productVariantsBulkUpdate(productId: $productId, variants: $variants) {
      productVariants { id price }
      userErrors { field message }
    }
  }
`;

const SET_QUANTITIES = `
  mutation setQuantities($input: InventorySetQuantitiesInput!) {
    inventorySetQuantities(input: $input) {
      inventoryAdjustmentGroup { createdAt }
      userErrors { field message }
    }
  }
`;

/*
 * Stocking an item at our location, and turning tracking on.
 *
 * Needed only for a variant we did not create: the store made the product,
 * so the item has a level at their location and none at ours, and setting a
 * quantity where there is no level is an error rather than a create.
 *
 * The old Make scenario did exactly this with the REST connect endpoint and
 * a PUT setting inventory_management to shopify. Both are one mutation here.
 * Without them a store that carries its own stock silently refuses every
 * quantity we send.
 */
const ACTIVATE = `
  mutation activate($inventoryItemId: ID!, $locationId: ID!) {
    inventoryActivate(inventoryItemId: $inventoryItemId, locationId: $locationId) {
      inventoryLevel { id }
      userErrors { field message }
    }
  }
`;

/*
 * The same two, twenty sizes to a call. The first fill of a shop is tens of
 * thousands of sizes, and one call per size makes that most of a day.
 */
const CONNECT_BATCH = 20;

const TRACKED = `
  query tracked($ids: [ID!]!) {
    nodes(ids: $ids) { ... on InventoryItem { id tracked } }
  }
`;

function connectBatch(items, untracked, locationId) {
  const variables = { locationId };
  const lines = items.map((item, i) => {
    variables[`i${i}`] = item.gid;

    const track = untracked.has(item.gid)
      ? `t${i}: inventoryItemUpdate(id: $i${i}, input: { tracked: true }) { userErrors { field message } }\n    `
      : "";

    return `${track}a${i}: inventoryActivate(inventoryItemId: $i${i}, locationId: $locationId) { userErrors { field message } }`;
  });

  return {
    query: `mutation connect($locationId: ID!, ${items.map((_, i) => `$i${i}: ID!`).join(", ")}) {\n    ${lines.join("\n    ")}\n  }`,
    variables
  };
}

const TRACK = `
  mutation track($id: ID!) {
    inventoryItemUpdate(id: $id, input: { tracked: true }) {
      inventoryItem { id tracked }
      userErrors { field message }
    }
  }
`;

/*
 * The flag a store's theme reads, per variant.
 *
 * FastCop's is a boolean at custom.kickzcaviar: true while we supply the
 * pair, false the moment we stop. Shopify takes twenty-five at a time.
 */
const SET_METAFIELDS = `
  mutation setFlags($metafields: [MetafieldsSetInput!]!) {
    metafieldsSet(metafields: $metafields) {
      metafields { id key value }
      userErrors { field message code }
    }
  }
`;

const PUBLISH = `
  mutation publish($id: ID!, $input: [PublicationInput!]!) {
    publishablePublish(id: $id, input: $input) {
      userErrors { field message }
    }
  }
`;

const SET_STATUS = `
  mutation setStatus($product: ProductUpdateInput!) {
    productUpdate(product: $product) {
      product { id status }
      userErrors { field message }
    }
  }
`;

const PUBLICATIONS = `
  query publications {
    publications(first: 25) { nodes { id name } }
  }
`;

/*
 * The options a page already has, with their ids.
 *
 * A page we did not build names its size option in its own language -
 * UNION's says "Maat", another shop's will say "Size" - and reordering one
 * needs the id of the option and of every value, which only the page can
 * say. Asked once per page, and only on the repair path.
 */
const PRODUCT_OPTIONS = `
  query productOptions($id: ID!) {
    product(id: $id) {
      id
      options { id name position optionValues { id name } }
    }
  }
`;

/*
 * Putting an option's values back in order.
 *
 * FIXED - this used productOptionUpdate, which changes what the values ARE
 * and has no notion of where they sit. The order of an option is its own
 * mutation, and it takes the values in the order they should end up in.
 */
const REORDER_OPTION_VALUES = `
  mutation reorderOptionValues($productId: ID!, $options: [OptionReorderInput!]!) {
    productOptionsReorder(productId: $productId, options: $options) {
      product { id options { id name optionValues { id name } } }
      userErrors { field message }
    }
  }
`;

/* ------------------------------------------------------------------ *
 * The writer
 * ------------------------------------------------------------------ */

/*
 * Which of a page's options is the size.
 *
 * By name in the handful of languages our stores write, and otherwise by
 * being the only option there is - a shoe page with one option has no other
 * candidate. Anything else is left alone rather than guessed at: putting
 * sizes into a colour option is worse than not reordering.
 */
const SIZE_OPTION_NAMES = /^(maat|maten|size|sizes|taille|tailles|gr[oö](ss|ß)e|grootte|talla|tamanho|misura)$/i;

const LETTER_SIZE = /^(XXS|XS|S|M|L|XL|XXL|XXXL|2XL|3XL|OS|ONE SIZE)$/i;
const GARMENT = /\b(jacket|hoodie|t-shirt|tee|pants|shorts|sweatpants?|sweater|crewneck|track top|full set)\b/i;

export function productTypeFor(entry) {
  const sizes = (entry.sizes || []).map((s) => String(s).trim());

  return GARMENT.test(entry.title || "") || (sizes.length && sizes.every((s) => LETTER_SIZE.test(s)))
    ? "Clothing"
    : "Sneakers";
}

function sizeOptionOf(product) {
  const options = product?.options || [];

  return (
    options.find((option) => SIZE_OPTION_NAMES.test(String(option.name || "").trim())) ||
    (options.length === 1 ? options[0] : null)
  );
}

function collectErrors(payload, key) {
  const errors = payload?.[key]?.userErrors || [];

  if (!errors.length) return null;

  return errors.map((e) => `${(e.field || []).join(".")}: ${e.message}`).join("; ");
}

/*
 * What the store has right now, for the style codes about to be touched.
 *
 * Read from Shopify itself and not from store_listings, and that distinction
 * is not academic. store_listings is a copy, refreshed by the inbound sync,
 * and it is empty for a store we have never read. Planning a create against
 * an empty copy makes a second page for every pair that already has one.
 *
 * Which is exactly what happened on the first live try: three attempts, three
 * products, because the plan was handed an empty catalogue every time. Two
 * survived and had to be deleted by hand.
 *
 * Also the live prices, which the margin gate needs when we are not the ones
 * setting them. A price the store changed this morning is not in last night's
 * copy.
 */
export async function readCurrentListings(graphql, skus) {
  const rows = [];

  for (const sku of [...new Set(skus)]) {
    const data = await graphql(
      `query($q: String!) {
         products(first: 5, query: $q) {
           nodes {
             id
             variants(first: 100) {
               nodes {
                 id
                 sku
                 price
                 inventoryQuantity
                 selectedOptions { name value }
                 inventoryItem { id }
               }
             }
           }
         }
       }`,
      { q: `sku:${sku}` }
    );

    for (const product of data?.products?.nodes || []) {
      for (const variant of product.variants?.nodes || []) {
        if (String(variant.sku || "").trim().toUpperCase() !== sku) continue;
        if (isStandardVariant(variant)) continue;

        rows.push({
          sku,
          // The size is whichever option carries it, whatever the shop named
          // that option - "Maat" here, "Size" in a store that is not ours.
          size: (variant.selectedOptions || [])[0]?.value || "",
          productId: product.id,
          variantId: variant.id,
          inventoryItemId: variant.inventoryItem?.id || null,
          price: Number(variant.price) || 0,
          quantity: Number(variant.inventoryQuantity) || 0
        });
      }
    }
  }

  return rows;
}

export function createShopifyWriter({ graphql, locationId, apply = false, expressOption = false, barcodeFor = null }) {
  /*
    barcodeFor(sku, size) -> EAN or undefined, for stores in BARCODE_STORES
    (barcodes.js). Looked up before the writer is made: this decides nothing.
  */
  const barcodeOf = (sku, size) => {
    const code = barcodeFor ? barcodeFor(sku, size) : null;
    return code ? { barcode: code } : {};
  };

  /*
    Stores with "Express Option?" get every size twice (delivery.js). What
    this writer creates for them is always the Express side; Standard is
    standardWriter.js's.
  */
  const expressValue = (optionName = DELIVERY_OPTION) => ({ optionName, name: EXPRESS });

  const done = [];
  const wouldDo = [];
  const problems = [];

  const locationGid = String(locationId || "").startsWith("gid://")
    ? locationId
    : `gid://shopify/Location/${locationId}`;

  /*
   * The store's own shelf, as opposed to ours.
   *
   * Shopify will not let a variant exist at no location at all, so a size
   * we do not supply has to stand somewhere - and the shop's own location
   * is where "we have none of this" is simply true. Ours is for what we
   * actually hold.
   *
   * Looked up once and remembered. Null means the shop has only our
   * location, and then the ladder has nowhere else to go: the caller falls
   * back to putting it on ours, which is what it always did.
   */
  let theirLocationGid;

  async function theirShelf() {
    if (theirLocationGid !== undefined) return theirLocationGid;

    const data = await graphql(`
      {
        locations(first: 20, includeInactive: false) {
          nodes { id name }
        }
      }`).catch(() => null);

    const other = (data?.locations?.nodes || []).find((node) => node.id !== locationGid);

    theirLocationGid = other?.id || null;

    return theirLocationGid;
  }

  async function run(label, query, variables, resultKey) {
    if (!apply) {
      wouldDo.push({ label, variables });
      return null;
    }

    const data = await graphql(query, variables);
    const failure = collectErrors(data, resultKey);

    if (failure) {
      problems.push({ label, failure });
      return null;
    }

    done.push(label);

    return data?.[resultKey] || null;
  }

  let onlineStoreId = null;

  /*
   * Which publication is the Online Store.
   *
   * Needs read_publications on the app, and a token without it refuses the
   * query outright. That used to take the whole run down at the last step,
   * after the product and all its variants were already made.
   *
   * It is recorded as a problem instead, because the consequence is specific
   * and worth naming: the product exists, is complete, and is visible to
   * nobody. A shop that stays empty while every log line says success is the
   * worst way for this to fail.
   */
  async function onlineStorePublicationId() {
    if (onlineStoreId || !apply) return onlineStoreId;

    try {
      const data = await graphql(PUBLICATIONS, {});
      const nodes = data?.publications?.nodes || [];

      onlineStoreId = nodes.find((n) => n.name === ONLINE_STORE)?.id || null;

      if (!onlineStoreId) {
        problems.push({
          label: "publicatiekanaal zoeken",
          failure: `geen kanaal met de naam "${ONLINE_STORE}" gevonden`
        });
      }
    } catch (err) {
      problems.push({
        label: "publicatiekanaal zoeken",
        failure: `${err.message} - het product staat er wel maar is voor niemand zichtbaar`
      });
    }

    return onlineStoreId;
  }

  /*
   * A product, born complete.
   *
   * The whole size ladder goes in as option values in one call, in order.
   * Shopify sorts variants by the order of those values, and a value added
   * later lands at the end - which is how a page ends up showing 44 before
   * 38. Creating the ladder whole is the only way to avoid that entirely.
   *
   * Sizes we can fill carry stock and the rest are created at zero, so the
   * page shows them sold out. That also gives dropshipping somewhere to land
   * later without touching the ordering again.
   */
  async function createProduct(entry, { photos = [], pictureUrl } = {}) {
    /*
      Real photographs first, several of them, from a store that shoots its
      own stock. The StockX thumbnail only fills in when there are none, and
      then as one image rather than a gallery.
    */
    /*
      A store that chose its own photos gets none of ours, and a draft: the
      page is there to be finished, not to be shown.
    */
    const images = entry.draft
      ? []
      : photos.length ? photos : [productImageUrl(pictureUrl)].filter(Boolean);

    const created = await run(
      `product aanmaken ${entry.sku}`,
      CREATE_PRODUCT,
      {
        product: {
          title: entry.title,
          vendor: entry.brand || undefined,
          /*
            A store with "Express Option?" (UNION) filters on Sneakers /
            Clothing, which reads the product type. Letter sizes or a
            garment in the name make it Clothing; everything else is a shoe.
          */
          productType: expressOption ? productTypeFor(entry) : undefined,
          status: entry.draft ? "DRAFT" : "ACTIVE",
          productOptions: [
            { name: "Maat", values: entry.sizes.map((size) => ({ name: String(size) })) },
            ...(expressOption ? [{ name: DELIVERY_OPTION, values: [{ name: EXPRESS }, { name: "Standard" }] }] : [])
          ]
        },
        media: images.length
          ? images.map((src) => ({ originalSource: src, mediaContentType: "IMAGE", alt: entry.title }))
          : undefined
      },
      "productCreate"
    );

    const productId = created?.product?.id || null;

    const filled = new Map(entry.variants.map((v) => [String(v.size), v]));

    /*
      A page with none of our pairs at all (a product we source, pagePrices)
      falls back to its dearest market price, as the autopricing pages do:
      a sold-out size at nought reads as "from 0" on the card.
    */
    const lowestFilledPrice = entry.variants.reduce(
      (lowest, variant) => (lowest === null || variant.price < lowest ? variant.price : lowest),
      null
    ) ?? (entry.openPrices?.size ? Math.max(...entry.openPrices.values()) : 0);

    const theirs = await theirShelf();

    const variants = entry.sizes.map((size) => {
      const held = filled.get(String(size));

      return {
        optionValues: [
          { optionName: "Maat", name: String(size) },
          ...(expressOption ? [expressValue()] : [])
        ],
        /*
          A size we cannot fill still needs a price, and it was taking the
          first filled one, which is whichever consignor happened to be first
          in the list. The lowest is at least a rule: the page reads as the
          cheapest we could do it for, and nobody can buy it anyway because
          the policy below refuses it.
        */
        /*
          A size we hold none of: what autopricing asks for it when the
          market knows it (pagePrices.js), else as below.
        */
        price: String(held ? held.price : entry.openPrices?.get(String(size)) ?? lowestFilledPrice),
        inventoryItem: { sku: entry.sku, tracked: true },
        ...barcodeOf(entry.sku, size),
        /*
          Sold out has to mean sold out. Most of these shops let a customer
          buy what is not in stock, which is fine for their own goods and
          wrong for consignment: the pair is in somebody else's hands.
        */
        /*
          CHANGED - unless the store sells its own products when they are
          out of stock (06-12-2026): then a page we make does the same, and
          a size sold without a pair is one we source (consignmentRun).
        */
        inventoryPolicy: entry.continueSellingWhenOutOfStock && !expressOption ? "CONTINUE" : "DENY",
        /*
          The shop's shelf carries the whole ladder at nothing; ours carries
          only what we hold.

          The field shape is worth a note: on a variant this is an
          InventoryLevelInput wanting availableQuantity, while
          inventorySetQuantities takes name and quantity. Two shapes for one
          idea, and reading either alone gives no hint the other differs.

          FIXED - every size went on OUR shelf, zero included. A level is
          what puts a variant there, so a page with 27 sizes of which we
          hold three put 27 rows on it. For UNION Amsterdam, whose whole
          catalogue we built, that came to 27.881 rows against 4.083 real
          ones - and the push reads our location in full before it decides
          anything, so it ran out of Shopify's rate limit and stopped
          syncing on 28-09-2026. A shop too big to read is a shop that can
          never get smaller.

          The size still shows, and still shows as sold out: that is the
          variant, which exists either way. What changes is whose shelf it
          stands on, and "none of this" is true on theirs.

          Both locations at once on purpose. Shopify refuses to leave a
          variant at no location at all, so letting it pick would hand that
          choice to Shopify - and on a shop with several of its own, to
          whichever one it fancies.
        */
        inventoryQuantities: [
          ...(theirs ? [{ locationId: theirs, availableQuantity: 0 }] : []),
          ...(held && held.quantity > 0
            ? [{ locationId: locationGid, availableQuantity: held.quantity }]
            : theirs ? [] : [{ locationId: locationGid, availableQuantity: 0 }])
        ]
      };
    });

    await run(
      `maten zetten ${entry.sku} (${variants.length})`,
      CREATE_VARIANTS,
      { productId: productId || "gid://shopify/Product/DRY", variants },
      "productVariantsBulkCreate"
    );

    /*
      A product made through the API is published nowhere at all. Skip this
      and the shop stays empty while everything looks right from our side.
    */
    const publicationId = await onlineStorePublicationId();

    if (publicationId || !apply) {
      await run(
        `publiceren ${entry.sku}`,
        PUBLISH,
        {
          id: productId || "gid://shopify/Product/DRY",
          input: [{ publicationId: publicationId || "gid://shopify/Publication/DRY" }]
        },
        "publishablePublish"
      );
    }

    return productId;
  }

  /*
   * A page the store switched off in its catalogue: to draft, never
   * deleted. Draft keeps the handle, the photos and the history, and the
   * store can put it back with one click in Shopify.
   */
  async function setDraft(entry) {
    const result = await run(
      `uitzetten ${entry.sku}`,
      SET_STATUS,
      { product: { id: entry.productId, status: "DRAFT" } },
      "productUpdate"
    );

    return Boolean(result?.product?.id) || !apply;
  }

  // The repair path: a size the page did not have yet.
  async function addSizes(entry) {
    /*
      Which option carries the size on THIS page.

      FIXED - this sent the name "Maat" and, for the reorder, no id at all.
      Shopify refused the whole request rather than returning a userError, so
      it threw, and because the sizes are added before the prices and the
      quantities, one page in a Dutch-named shop cost UNION every write of
      every run for a week.
    */
    const page = await graphql(PRODUCT_OPTIONS, { id: entry.productId }).catch(() => null);
    const option = sizeOptionOf(page?.product);

    if (!option) {
      problems.push({
        label: `maten bijzetten ${entry.sku}`,
        failure: "deze pagina heeft geen maat-optie die we herkennen"
      });

      return;
    }

    /*
      On the shop's own shelf at nothing, for the same reason the whole
      ladder goes there when a page is built: a variant has to stand
      somewhere, and left unsaid Shopify picks. Ours is added by
      plan.activate the moment there is stock to put on it.
    */
    const theirs = await theirShelf();

    /*
      A page with a delivery option wants a value for it on every variant,
      and anything our stock goes on is the Express one.
    */
    const deliveryOption = hasDeliveryOption(page?.product)
      ? page.product.options.find((o) => /^(levering|delivery)$/i.test(String(o.name || "").trim()))
      : null;

    await run(
      `maten bijzetten ${entry.sku} (${entry.sizes.length})`,
      CREATE_VARIANTS,
      {
        productId: entry.productId,
        variants: entry.sizes.map((size) => ({
          optionValues: [
            { optionName: option.name, name: String(size) },
            ...(deliveryOption ? [expressValue(deliveryOption.name)] : [])
          ],
          inventoryItem: { sku: entry.sku, tracked: true },
          ...barcodeOf(entry.sku, size),
          inventoryPolicy: "DENY",
          ...(theirs ? { inventoryQuantities: [{ locationId: theirs, availableQuantity: 0 }] } : {})
        }))
      },
      "productVariantsBulkCreate"
    );

    /*
      And then put the ladder back in order, because the new value was
      appended. Without this the page shows the new size last, whatever its
      number, which is the thing the whole create-it-whole approach avoids.
    */
    /*
      And then put the ladder back in order, because the new value was
      appended. Without this the page shows the new size last, whatever its
      number, which is the thing the whole create-it-whole approach avoids.

      Read again first: the values that were just created have ids nobody
      knew a moment ago, and a reorder names every value by id.

      Never fatal. The sizes are on the page by now and can be sold; an order
      that reads wrong is a page that looks untidy, and that is not worth a
      shop's whole round.
    */
    try {
      const after = await graphql(PRODUCT_OPTIONS, { id: entry.productId });
      const current = sizeOptionOf(after?.product);

      const idByName = new Map(
        (current?.optionValues || []).map((value) => [String(value.name).trim(), value.id])
      );

      const values = entry.reorderTo
        .map((size) => idByName.get(String(size).trim()))
        .filter(Boolean)
        .map((id) => ({ id }));

      if (current?.id && values.length) {
        await run(
          `maten opnieuw ordenen ${entry.sku}`,
          REORDER_OPTION_VALUES,
          { productId: entry.productId, options: [{ id: current.id, values }] },
          "productOptionsReorder"
        );
      }
    } catch (error) {
      problems.push({
        label: `maten opnieuw ordenen ${entry.sku}`,
        failure: error instanceof Error ? error.message : String(error)
      });
    }
  }

  /*
   * Make room for our stock on a variant the store already sells.
   *
   * Idempotent by nature: activating an item that is already at the location
   * gives back the level it has. Called only for variants the caller knows
   * were not on our location, so on a dropship store this does nothing at
   * all.
   */
  async function activateOne(item) {
    await run(
      `voorraad aanzetten op onze locatie ${item.sku} ${item.size}`,
      TRACK,
      { id: item.gid },
      "inventoryItemUpdate"
    );

    await run(
      `onze locatie koppelen ${item.sku} ${item.size}`,
      ACTIVATE,
      { inventoryItemId: item.gid, locationId: locationGid },
      "inventoryActivate"
    );
  }

  /*
   * In batches when it writes, and whatever a batch did not do goes one by
   * one after all, so a bad size is named and costs nobody else theirs.
   */
  async function activateAtOurLocation(items) {
    const list = items.map((item) => ({
      ...item,
      gid: String(item.inventoryItemId).startsWith("gid://")
        ? item.inventoryItemId
        : `gid://shopify/InventoryItem/${item.inventoryItemId}`
    }));

    for (let at = 0; at < list.length; at += CONNECT_BATCH) {
      const batch = list.slice(at, at + CONNECT_BATCH);
      let left = batch;

      if (apply && batch.length > 1) {
        try {
          const read = await graphql(TRACKED, { ids: batch.map((item) => item.gid) });
          const tracked = new Set((read?.nodes || []).filter((node) => node?.tracked).map((node) => node.id));
          const untracked = new Set(batch.map((item) => item.gid).filter((gid) => !tracked.has(gid)));

          const { query, variables } = connectBatch(batch, untracked, locationGid);
          const answer = await graphql(query, variables);

          const ok = (key) => Boolean(answer?.[key]) && !answer[key].userErrors?.length;

          left = batch.filter((item, i) => !ok(`a${i}`) || (untracked.has(item.gid) && !ok(`t${i}`)));

          for (const item of batch) {
            if (!left.includes(item)) done.push(`onze locatie koppelen ${item.sku} ${item.size}`);
          }
        } catch {
          left = batch;
        }
      }

      for (const item of left) await activateOne(item);
    }
  }

  /*
   * Quantities, in helpings Shopify will take.
   *
   * inventorySetQuantities accepts 250 at a time. This sent them all in one
   * mutation, which was invisible while the only store was UNION with its
   * twenty-two variants, and would have failed on the first real store: a
   * shop with twelve hundred changes would have had the whole lot rejected,
   * and a rejected batch means nothing moved at all.
   */
  function quantityInput(batch) {
    return {
      input: {
        name: "available",
        reason: "correction",
        ignoreCompareQuantity: true,
        quantities: batch.map((change) => ({
          inventoryItemId: String(change.inventoryItemId).startsWith("gid://")
            ? change.inventoryItemId
            : `gid://shopify/InventoryItem/${change.inventoryItemId}`,
          locationId: locationGid,
          quantity: change.to
        }))
      }
    };
  }

  /*
   * Quantities, in batches, and a refused batch taken apart.
   *
   * FIXED - Shopify refuses the whole call over one bad line, so a single
   * variant belonging to a page somebody deleted cost 249 pairs their stock
   * and said so in one sentence about item number two. A batch that comes
   * back refused is now halved and tried again, down to the single pair that
   * is actually wrong, which is the only one left unwritten.
   */
  async function setQuantities(changes) {
    if (!changes.length) return;

    async function write(batch, depth = 0) {
      if (!batch.length) return;

      const label = batch.length === 1
        ? `aantal zetten ${batch[0].sku || ""} ${batch[0].size || ""}`.trim()
        : `aantallen zetten (${batch.length} van ${changes.length})`;

      const before = problems.length;
      let refused = false;

      try {
        const answer = await run(label, SET_QUANTITIES, quantityInput(batch), "inventorySetQuantities");

        // run() keeps a userError as a problem and hands back null; one bad
        // line in the batch is exactly that case.
        refused = answer === null && apply;
      } catch (error) {
        problems.push({ label, failure: error instanceof Error ? error.message : String(error) });
        refused = true;
      }

      if (!refused || batch.length === 1 || depth > 10) return;

      // Forget what the whole batch said; what matters is which single pair
      // turns out to be wrong.
      problems.length = before;

      const half = Math.ceil(batch.length / 2);

      await write(batch.slice(0, half), depth + 1);
      await write(batch.slice(half), depth + 1);
    }

    for (let i = 0; i < changes.length; i += 250) {
      await write(changes.slice(i, i + 250));
    }
  }

  /*
   * Set the store's own flag on a list of variants.
   *
   * Each entry says which variant and what it should become. The caller only
   * passes the ones whose value is actually wrong, so a store that is
   * already correct costs nothing.
   */
  async function setFlags(entries, flag) {
    if (!entries.length || !flag) return;

    for (let i = 0; i < entries.length; i += 25) {
      const batch = entries.slice(i, i + 25);

      await run(
        `winkelvlag zetten (${batch.length})`,
        SET_METAFIELDS,
        {
          metafields: batch.map((entry) => ({
            ownerId: String(entry.variantId).startsWith("gid://")
              ? entry.variantId
              : `gid://shopify/ProductVariant/${entry.variantId}`,
            namespace: flag.namespace,
            key: flag.key,
            type: flag.type,
            value: String(entry.value)
          }))
        },
        "metafieldsSet"
      );
    }
  }

  async function setPrices(changes) {
    const byProduct = new Map();

    for (const change of changes) {
      if (!byProduct.has(change.sku)) byProduct.set(change.sku, []);
      byProduct.get(change.sku).push(change);
    }

    for (const [sku, group] of byProduct) {
      await run(
        `prijzen zetten ${sku} (${group.length})`,
        UPDATE_VARIANTS,
        {
          productId: group[0].productId || "gid://shopify/Product/DRY",
          variants: group.map((change) => ({
            id: String(change.variantId).startsWith("gid://")
              ? change.variantId
              : `gid://shopify/ProductVariant/${change.variantId}`,
            price: String(change.to)
          }))
        },
        "productVariantsBulkUpdate"
      );
    }
  }

  /*
   * Something went wrong that is worth reporting but not worth stopping for.
   *
   * Written from outside the writer, by the step that caught it, so the
   * report says which page failed instead of the run ending with nothing.
   */
  function note(problem) {
    problems.push(problem);
  }

  return {
    createProduct,
    setDraft,
    addSizes,
    activateAtOurLocation,
    note,
    setFlags,
    setQuantities,
    setPrices,
    get report() {
      return { apply, done, wouldDo, problems };
    }
  };
}

/*
 * A whole plan, in the order that keeps a page correct at every moment.
 *
 * Products first, so a quantity never arrives before the variant it belongs
 * to. Then the sizes added to pages that already existed. Then prices, then
 * stock, and the clearing last - a pair that moved from one page to another
 * is then never at zero on both at once.
 */
export async function applyPlan(plan, writer, { photosBySku = new Map(), picturesBySku = new Map() } = {}) {
  /*
    One page at a time, and one page that refuses is one page.

    FIXED - a single product whose size option Shopify would not accept threw
    out of here, and because pages come before prices and quantities, nothing
    at all was written. UNION went a week without a single update over one
    page. A page that fails is now a line in the report and the shop still
    gets its stock.
  */
  /*
    What became of each page made or switched off, by style code, so the
    store's choice in its catalogue can be marked done or failed.
  */
  const outcomes = new Map();
  const failedSince = (before) => writer.report.problems.slice(before).map((p) => p.failure).join("; ");

  for (const entry of plan.createProducts) {
    const before = writer.report.problems.length;

    try {
      const productId = await writer.createProduct(entry, {
        photos: photosBySku.get(entry.sku) || [],
        pictureUrl: picturesBySku.get(entry.sku)
      });

      outcomes.set(entry.sku, productId
        ? { ok: true, productId }
        : { ok: false, error: failedSince(before) || "Shopify did not make the page" });
    } catch (error) {
      const failure = error instanceof Error ? error.message : String(error);

      writer.note({ label: `pagina maken ${entry.sku}`, failure });
      outcomes.set(entry.sku, { ok: false, error: failure });
    }
  }

  for (const entry of plan.deactivateProducts || []) {
    const before = writer.report.problems.length;

    try {
      const ok = await writer.setDraft(entry);
      outcomes.set(entry.sku, ok ? { ok: true } : { ok: false, error: failedSince(before) || "Shopify did not take it" });
    } catch (error) {
      const failure = error instanceof Error ? error.message : String(error);

      writer.note({ label: `uitzetten ${entry.sku}`, failure });
      outcomes.set(entry.sku, { ok: false, error: failure });
    }
  }

  for (const entry of plan.addSizes) {
    try {
      await writer.addSizes(entry);
    } catch (error) {
      writer.note({
        label: `maten bijzetten ${entry.sku}`,
        failure: error instanceof Error ? error.message : String(error)
      });
    }
  }

  /*
    Anything the store made itself has to be stocked at our location before a
    quantity means anything there. The plan says which, because only the
    reader knows what was already on our shelf.
  */
  if (plan.activate?.length) {
    await writer.activateAtOurLocation(plan.activate);
  }

  await writer.setPrices(plan.setPrices);
  await writer.setQuantities(plan.setQuantities);
  await writer.setQuantities(plan.clearQuantities);

  return { ...writer.report, outcomes };
}
