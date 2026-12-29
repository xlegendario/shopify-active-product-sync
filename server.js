import { readOrderLocations } from "./orderLocations.js";
import express from "express";
import crypto from "node:crypto";
import cron from "node-cron";
import { createClient } from "@supabase/supabase-js";

import { runConsignmentForAll, runChosenNow, backfillPhotosForAll } from "./consignmentRun.js";
import { holidayChanged } from "./holiday.js";
import { normalizeSize } from "./sizes.js";
import { autopriceMerchant } from "./autopriceRun.js";
import { normalizeMerchantVariantSku, productSkuFor } from "./merchantSkus.js";
import { runOwnStockStep, syncFastTag } from "./ownStockSwitch.js";
import { networkOn, priceNetwork, stockOnly } from "./supplierNetwork.js";
import { draftStore } from "./deliveryLabels.js";
import { startBands } from "./autoprice.js";
import { previewMerchant } from "./autopricePreview.js";
import { storeProPrices, storeGoatPrices, supabase as marketDb, refreshMarketPrices, readDewuFee } from "./marketPrices.js";
import { describeStore, createDescriptionWriter } from "./productDescriptions.js";
import { translateStore, createDutchWriter } from "./dutchDescriptions.js";
import { photoSources } from "./storePhotos.js";
import { fillModels, sortCollections, soldUnits } from "./storefrontOrder.js";
import { runTrends, supabaseRest } from "./trends.js";
import { barcodesOn, backfillStoreBarcodes, supabaseBarcodeDb } from "./barcodes.js";
import { createStockxClient } from "./stockxSizes.js";

const app = express();

app.use(express.json({ limit: "2mb" }));

const PORT = process.env.PORT || 10000;

const AIRTABLE_TOKEN = process.env.AIRTABLE_TOKEN || "";
const AIRTABLE_BASE_ID = process.env.AIRTABLE_BASE_ID || "";

const AIRTABLE_MERCHANTS_TABLE_NAME =
  process.env.AIRTABLE_MERCHANTS_TABLE_NAME || "Merchants";

const AIRTABLE_STORE_LISTINGS_TABLE_NAME =
  process.env.AIRTABLE_STORE_LISTINGS_TABLE_NAME || "Store Listings";

const AIRTABLE_SYNC_ERRORS_TABLE_NAME =
  process.env.AIRTABLE_SYNC_ERRORS_TABLE_NAME || "Sync Errors";

const AIRTABLE_RISKY_PRODUCT_MATCHES_TABLE_NAME =
  process.env.AIRTABLE_RISKY_PRODUCT_MATCHES_TABLE_NAME || "Risky Product Matches";

/*
 * Off unless asked for (26-11-2026).
 *
 * The risky-match rows were a copy: every store_listings row in Supabase
 * already carries match_risk_level and retailed_status, which is where the
 * portals read them. The copy held ~7,800 Airtable records nobody opened,
 * in a base that went over its record limit, and every nightly pass spent
 * Airtable's five requests a second keeping it current. Set
 * RISKY_MATCHES_IN_AIRTABLE=on to bring the table and its corrections back.
 */
const RISKY_MATCHES_IN_AIRTABLE =
  String(process.env.RISKY_MATCHES_IN_AIRTABLE || "").toLowerCase() === "on";

const AIRTABLE_MERCHANT_ACTIVE_FIELD =
  process.env.AIRTABLE_MERCHANT_ACTIVE_FIELD || "Test Active?";

const AIRTABLE_SHOPIFY_URL_FIELD =
  process.env.AIRTABLE_SHOPIFY_URL_FIELD || "Shopify Store URL";

const AIRTABLE_SHOPIFY_TOKEN_FIELD =
  process.env.AIRTABLE_SHOPIFY_TOKEN_FIELD || "Shopify Token";

const AIRTABLE_SHOPIFY_LOCATION_ID_FIELD =
  process.env.AIRTABLE_SHOPIFY_LOCATION_ID_FIELD || "Shopify Location ID";

const AIRTABLE_STOCK_SYNC_FIELD =
  process.env.AIRTABLE_STOCK_SYNC_FIELD || "Sync Stock?";

const AIRTABLE_STOCK_LEVELS_TABLE_NAME =
  process.env.AIRTABLE_STOCK_LEVELS_TABLE_NAME || "Stock Levels";

const SHOPIFY_API_VERSION = process.env.SHOPIFY_API_VERSION || "2026-01";

// How often a throttled call may wait and ask again before giving up.
const SHOPIFY_THROTTLE_RETRIES = Number(process.env.SHOPIFY_THROTTLE_RETRIES || 8);

/*
  The secret in the webhook address itself.

  CHANGED from the app's client secret, which cannot work here.

  Shopify signs a webhook with the secret of the app that created the
  subscription, and there is no single app: a custom app belongs to one
  store, so seven distribution links are seven apps with seven secrets, and
  the five stores that built the app inside their own admin have secrets we
  will never hold. One SHOPIFY_CLIENT_SECRET could therefore verify exactly
  one store and would silently reject the other eleven.

  So the address carries the proof instead. Each store is registered at
  .../webhooks/shopify/products/<secret>, an address only Shopify and this
  service know, and an arriving call has to name it. One value, every store,
  nothing to collect from a Partner dashboard.

  It is weaker than a signature per message, and that is affordable here
  because a webhook is only ever a hint: nothing is written from what it
  says. The product is read back from Shopify with our own token first, and
  a delete is confirmed against Shopify before anything is switched off.
*/
const WEBHOOK_SECRET = process.env.WEBHOOK_SECRET || "";

const WEBHOOK_BASE_URL = (process.env.WEBHOOK_BASE_URL || "").replace(/\/$/, "");
const BATCH_SIZE = parseInt(process.env.BATCH_SIZE || "100", 10);

const RETAILED_API_BASE =
  process.env.RETAILED_API_BASE || "https://app.retailed.io/api/v1/scraper/stockx/search";

const RETAILED_API_KEY = process.env.RETAILED_API_KEY || "";
/*
 * How long a request may take before it is given up on.
 *
 * RAISED from 15 seconds, which was too tight for a loaded Airtable base and
 * made things worse rather than safer: the answer was still coming, the
 * abort threw it away, and the retry asked the same question again. Measured
 * during the webhook storm, Airtable took 12 to 19 seconds for reads that
 * normally take half a second.
 */
const HTTP_TIMEOUT_MS = parseInt(process.env.HTTP_TIMEOUT_MS || "30000", 10);

const SUPABASE_URL = process.env.SUPABASE_URL || "";
const SUPABASE_SERVICE_ROLE_KEY = process.env.SUPABASE_SERVICE_ROLE_KEY || "";

console.log("SUPABASE CONFIG", {
  url: SUPABASE_URL,
  hasKey: Boolean(SUPABASE_SERVICE_ROLE_KEY),
  keyPrefix: SUPABASE_SERVICE_ROLE_KEY.slice(0, 10)
});

const supabase = createClient(SUPABASE_URL, SUPABASE_SERVICE_ROLE_KEY);

let isSyncRunning = false;
let activeSyncStartedAt = null;

// The consignment push keeps its own, so the long catalogue pass cannot
// swallow it.
let isConsignmentRunning = false;

function assertEnv() {
  const missing = [];

  if (!AIRTABLE_TOKEN) missing.push("AIRTABLE_TOKEN");
  if (!AIRTABLE_BASE_ID) missing.push("AIRTABLE_BASE_ID");
  if (!SUPABASE_URL) missing.push("SUPABASE_URL");
  if (!SUPABASE_SERVICE_ROLE_KEY) missing.push("SUPABASE_SERVICE_ROLE_KEY");

  if (missing.length > 0) {
    throw new Error(`Missing environment variables: ${missing.join(", ")}`);
  }
}

function createSyncId() {
  return `sync_${new Date().toISOString()}`;
}

function normalizeShopifyDomain(value) {
  return String(value || "")
    .trim()
    .replace(/^https?:\/\//, "")
    .replace(/\/$/, "");
}

function getNumericId(gid) {
  return String(gid || "").split("/").pop();
}

function airtableEscape(value) {
  return String(value || "").replace(/'/g, "\\'");
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function fetchWithRetry(url, options = {}, retries = 2) {
  let lastError;

  for (let attempt = 0; attempt <= retries; attempt += 1) {
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), HTTP_TIMEOUT_MS);

    try {
      const response = await fetch(url, {
        ...options,
        signal: controller.signal
      });

      clearTimeout(timeout);

      if (
        response.status === 429 ||
        response.status >= 500
      ) {
        const text = await response.text();
        throw new Error(`HTTP ${response.status}: ${text.slice(0, 500)}`);
      }

      return response;
    } catch (error) {
      clearTimeout(timeout);
      lastError = error;

      if (attempt < retries) {
        const delay = [1000, 3000, 7000][attempt] || 7000;
        console.warn(`Retrying request in ${delay}ms`, {
          url,
          attempt: attempt + 1,
          error: error.message
        });
        await sleep(delay);
      }
    }
  }

  throw lastError;
}

async function airtableRequest(path, options = {}) {
  const url = `https://api.airtable.com/v0/${AIRTABLE_BASE_ID}/${path}`;

  const response = await fetchWithRetry(url, {
    ...options,
    headers: {
      Authorization: `Bearer ${AIRTABLE_TOKEN}`,
      "Content-Type": "application/json",
      ...(options.headers || {})
    }
  }, 3);

  const data = await response.json();

  if (!response.ok) {
    throw new Error(`Airtable error: ${JSON.stringify(data)}`);
  }

  return data;
}

async function fetchAllAirtableRecords(tableName, filterByFormula = "", fields = []) {
  const table = encodeURIComponent(tableName);
  const records = [];

  let urlPath = table;
  const params = new URLSearchParams();

  if (filterByFormula) {
    params.set("filterByFormula", filterByFormula);
  }

  // Only these fields, when given: the order logs are wide and long.
  for (const field of fields) params.append("fields[]", field);

  let offset = null;

  do {
    const pageParams = new URLSearchParams(params);

    if (offset) {
      pageParams.set("offset", offset);
    }

    const path = `${urlPath}?${pageParams.toString()}`;
    const data = await airtableRequest(path);

    records.push(...(data.records || []));
    offset = data.offset || null;
  } while (offset);

  return records;
}

async function updateAirtableRecord(tableName, recordId, fields) {
  const table = encodeURIComponent(tableName);

  return airtableRequest(`${table}/${recordId}`, {
    method: "PATCH",
    body: JSON.stringify({ fields })
  });
}

async function createAirtableRecord(tableName, fields) {
  const table = encodeURIComponent(tableName);

  return airtableRequest(table, {
    method: "POST",
    body: JSON.stringify({ fields })
  });
}

function chunkArray(array, size) {
  const chunks = [];

  for (let i = 0; i < array.length; i += size) {
    chunks.push(array.slice(i, i + size));
  }

  return chunks;
}

async function logSyncError({ merchant, syncId, product, error }) {
  try {
    await createAirtableRecord(AIRTABLE_SYNC_ERRORS_TABLE_NAME, {
      "Merchant Record ID": merchant.recordId,
      "Sync ID": syncId,
      "Shopify Product ID": String(product?.legacyResourceId || getNumericId(product?.id)),
      "Shopify Product Name": product?.title || "",
      "Error Message": error instanceof Error ? error.message : String(error),
      "Resolved?": false
    });
  } catch (logError) {
    console.error("Failed to log sync error:", logError);
  }
}

function getRiskIssue({ sku, retailedStatus, matchRiskLevel, pictureUrl, stockxMatched }) {
  const issueTypes = [];
  const issueNotes = [];

  const hasSku = Boolean(sku && String(sku).trim());

  if (!hasSku) {
    issueTypes.push("Missing SKU");
    issueNotes.push("SKU is missing.");

    if (matchRiskLevel !== "Low") {
      issueTypes.push(`${matchRiskLevel} Risk Match`);
      issueNotes.push(`Match risk level is ${matchRiskLevel}.`);
    }
  }

  // NEW — there was no reason expressing "this product is not in the
  // catalog", because that was never established. Products with a SKU that
  // means nothing therefore came out as Low and stayed invisible.
  if (hasSku && stockxMatched === false) {
    issueTypes.push("No StockX Match");
    issueNotes.push("No exact StockX match for this SKU.");
  }

  if (retailedStatus !== "ok") {
    issueTypes.push(
      retailedStatus === "not_found" ? "Retailed Not Found" : "Retailed Failed"
    );
    issueNotes.push(`Retailed status is ${retailedStatus}.`);
  }

  if (!pictureUrl) {
    issueTypes.push("Missing Image");
    issueNotes.push("Retailed image is missing.");
  }

  return {
    isRisky: issueTypes.length > 0,
    issueTypes,
    issueNotes: issueNotes.join(" ")
  };
}

async function findRiskyProductMatch({ merchantRecordId, productId }) {
  const formula = `AND(
    {Merchant Record ID} = '${airtableEscape(merchantRecordId)}',
    {Shopify Product ID} = '${airtableEscape(productId)}'
  )`;

  const records = await fetchAllAirtableRecords(
    AIRTABLE_RISKY_PRODUCT_MATCHES_TABLE_NAME,
    formula
  );

  return records[0] || null;
}

function sameRiskyFields(before = {}, after = {}) {
  const text = (value) =>
    Array.isArray(value) ? value.map(String).sort().join("|") : String(value ?? "");

  const keys = [
    "Shopify Product Name",
    "StockX Product Name",
    "Brand",
    "SKU",
    "SKU (Soft)",
    "Match Risk Level",
    "Retailed Status",
    "Issue Type",
    "Issue Notes"
  ];

  if (keys.some((key) => text(before[key]) !== text(after[key]))) return false;

  // A picture we would set but the record has none of yet is a change.
  if (after.Picture && !(before.Picture || []).length) return false;

  return true;
}

async function upsertRiskyProductMatch({
  merchant,
  product,
  productSku,
  retailed,
  retailedStatus,
  matchRiskLevel,
  stockxMatched,
  riskyMap
}) {
  if (!RISKY_MATCHES_IN_AIRTABLE) return { action: "skipped" };

  const productId = String(product.legacyResourceId || getNumericId(product.id));
  const stockxProductName = buildStockxName(retailed);
  const pictureUrl = retailed?.image || "";

  const riskIssue = getRiskIssue({
    sku: productSku,
    retailedStatus,
    matchRiskLevel,
    pictureUrl,
    stockxMatched
  });

  if (!riskIssue.isRisky) {
    const existing = riskyMap?.get(productId) || null;
  
    if (existing) {
      await airtableRequest(
        `${encodeURIComponent(AIRTABLE_RISKY_PRODUCT_MATCHES_TABLE_NAME)}/${existing.id}`,
        {
          method: "DELETE"
        }
      );
  
      riskyMap.delete(productId);
  
      return { action: "deleted" };
    }
  
    return { action: "skipped" };
  }

  const fields = {
    "Client": [merchant.recordId],
    "Merchant Record ID": merchant.recordId,
    "Shopify Product ID": productId,
    "Shopify Product Name": product.title || "",
    "StockX Product Name": stockxProductName,
    "Brand": retailed?.brand || "",
    "SKU": productSku || "",
    "SKU (Soft)": !productSku && retailed?.sku ? retailed.sku : "",
    "Match Risk Level": matchRiskLevel,
    "Retailed Status": retailedStatus,
    "Issue Type": riskIssue.issueTypes,
    "Issue Notes": riskIssue.issueNotes,
    "Correction Synced?": false
  };

  if (pictureUrl) {
    fields.Picture = [
      {
        url: pictureUrl,
        filename: `${stockxProductName || product.title || productId}.webp`
      }
    ];
  }

  const existing = riskyMap?.get(productId) || null;

  /*
   * Unchanged since last night: leave it. This used to rewrite every risky
   * record on every pass - picture attachment included, which Airtable then
   * fetches again - at five requests a second for the whole base.
   */
  if (existing && sameRiskyFields(existing.fields, fields)) {
    return { action: "unchanged", recordId: existing.id };
  }

  if (existing) {
    await updateAirtableRecord(
      AIRTABLE_RISKY_PRODUCT_MATCHES_TABLE_NAME,
      existing.id,
      fields
    );
  
    riskyMap.set(productId, { id: existing.id, fields });
  
    return { action: "updated", recordId: existing.id };
  }
  
  const created = await createAirtableRecord(
    AIRTABLE_RISKY_PRODUCT_MATCHES_TABLE_NAME,
    fields
  );
  
  riskyMap.set(productId, { id: created.id, fields });
  
  return { action: "created", recordId: created.id };
}

async function fetchActiveMerchants() {
  const formula = `{${AIRTABLE_MERCHANT_ACTIVE_FIELD}} = 1`;
  const records = await fetchAllAirtableRecords(AIRTABLE_MERCHANTS_TABLE_NAME, formula);

  const merchants = [];

  for (const record of records) {
    const fields = record.fields || {};

    const rawShopifyUrl = fields[AIRTABLE_SHOPIFY_URL_FIELD];
    const shopifyToken = fields[AIRTABLE_SHOPIFY_TOKEN_FIELD];
    const shopifyDomain = normalizeShopifyDomain(rawShopifyUrl);

    if (!shopifyDomain || !shopifyToken) {
      console.warn("Skipping merchant missing Shopify URL/token", {
        recordId: record.id,
        rawShopifyUrl,
        hasToken: Boolean(shopifyToken)
      });
      continue;
    }

    merchants.push({
      recordId: record.id,
      name: fields["Store Name"] || record.id,
      shopifyDomain,
      shopifyToken,

      /*
        The record as it stands, kept alongside the four things this file has
        always used. The consignment push reads its margin settings, its
        location and its three sync checkboxes from here rather than fetching
        the same row again.
      */
      fields
    });
  }

  return merchants;
}

/*
 * Shopify, at the pace Shopify allows.
 *
 * FIXED - a throttle was treated as a failure, and that cost a whole store.
 *
 * Shopify's GraphQL runs on a leaky bucket: every answer says how much
 * budget is left and how fast it refills, and asking past empty comes back
 * as a 200 with "Throttled" among the errors. This threw on any error at
 * all, so the store's run ended there.
 *
 * It was invisible until UNION: 13.323 inventory levels on our location is
 * 54 pages in a row, which empties the bucket every time. Five of six stores
 * were updated for hours while UNION quietly failed on every single run.
 *
 * Now a throttle is what it actually is - a wait. The budget in the answer
 * says how long, so this waits exactly that and asks again instead of
 * guessing at a delay.
 */
async function shopifyGraphQL(merchant, query, variables = {}, attempt = 0) {
  const url = `https://${merchant.shopifyDomain}/admin/api/${SHOPIFY_API_VERSION}/graphql.json`;

  const response = await fetchWithRetry(url, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "X-Shopify-Access-Token": merchant.shopifyToken
    },
    body: JSON.stringify({ query, variables })
  }, 3);

  const text = await response.text();

  let data;
  try {
    data = JSON.parse(text);
  } catch {
    throw new Error(`Shopify non-JSON response from ${merchant.shopifyDomain}: ${text.slice(0, 500)}`);
  }

  const throttled = (data.errors || []).some((e) =>
    String(e?.message || "").toLowerCase().includes("throttl")
  );

  if (throttled && attempt < SHOPIFY_THROTTLE_RETRIES) {
    const status = data?.extensions?.cost?.throttleStatus;

    /*
      Enough budget to get through the next page, worked out from what the
      shop just told us rather than from a number somebody picked. Falls back
      to two seconds when the answer carries no budget at all.
    */
    const needed = status
      ? Math.ceil(((status.maximumAvailable / 2 - status.currentlyAvailable) / status.restoreRate) * 1000)
      : 2000;

    const wait = Math.min(Math.max(needed, 1000), 10000);

    console.warn("Shopify throttled, waiting", {
      merchant: merchant.name,
      waitMs: wait,
      attempt: attempt + 1,
      budgetLeft: status?.currentlyAvailable
    });

    await sleep(wait);

    return shopifyGraphQL(merchant, query, variables, attempt + 1);
  }

  if (!response.ok || data.errors) {
    throw new Error(`Shopify error for ${merchant.shopifyDomain}: ${JSON.stringify(data.errors || data)}`);
  }

  return data;
}

function toShopifyGid(type, id) {
  const cleanId = String(id || "").trim();

  if (!cleanId) return "";

  if (cleanId.startsWith("gid://shopify/")) {
    return cleanId;
  }

  return `gid://shopify/${type}/${cleanId}`;
}

function normalizeStockKey(sku, size) {
  return `${String(sku || "").trim().toUpperCase()}|||${String(size || "").trim().toUpperCase()}`;
}

function numberFromAirtable(value) {
  const raw = Array.isArray(value) ? value[0] : value;
  const n = Number(raw);
  return Number.isFinite(n) ? n : 0;
}

async function fetchStockSyncMerchants() {
  const formula = `{${AIRTABLE_STOCK_SYNC_FIELD}} = 1`;

  const records = await fetchAllAirtableRecords(
    AIRTABLE_MERCHANTS_TABLE_NAME,
    formula
  );

  const merchants = [];

  for (const record of records) {
    const fields = record.fields || {};

    const rawShopifyUrl = fields[AIRTABLE_SHOPIFY_URL_FIELD];
    const shopifyToken = fields[AIRTABLE_SHOPIFY_TOKEN_FIELD];
    const shopifyDomain = normalizeShopifyDomain(rawShopifyUrl);
    const locationId = String(fields[AIRTABLE_SHOPIFY_LOCATION_ID_FIELD] || "").trim();
    const storeName = String(fields["Store Name"] || "").trim();

    /*
      Not for stores with Express and Standard per size (delivery.js): this
      push matches on sku+size and would put our stock on both variants.
      Their stock goes through the consignment run, which knows the
      difference.
    */
    if (fields["Express Option?"]) continue;

    if (!shopifyDomain || !shopifyToken || !locationId || !storeName) {
      console.warn("Skipping stock sync merchant missing required fields", {
        recordId: record.id,
        storeName,
        hasShopifyDomain: Boolean(shopifyDomain),
        hasToken: Boolean(shopifyToken),
        hasLocationId: Boolean(locationId)
      });
      continue;
    }

    merchants.push({
      recordId: record.id,
      name: storeName,
      shopifyDomain,
      shopifyToken,
      locationId,
      locationGid: toShopifyGid("Location", locationId)
    });
  }

  return merchants;
}

async function fetchStockLevelRows() {
  const records = await fetchAllAirtableRecords(
    AIRTABLE_STOCK_LEVELS_TABLE_NAME
  );

  return records
    .map((record) => {
      const fields = record.fields || {};

      return {
        recordId: record.id,
        sku: String(fields["SKU"] || "").trim().toUpperCase(),
        size: String(fields["Size"] || "").trim(),
        stockLevel: numberFromAirtable(fields["Stock Level"])
      };
    })
    .filter((row) => row.sku && row.size);
}

async function fetchAllStoreListingsForMerchant(merchantName) {
  const allRows = [];
  const pageSize = 1000;

  for (let from = 0; ; from += pageSize) {
    const to = from + pageSize - 1;

    const { data, error } = await supabase
      .from("store_listings")
      .select(`
        id,
        merchant_name,
        sku,
        size,
        shopify_variant_id,
        shopify_inventory_item_id,
        status
      `)
      .eq("merchant_name", merchantName)
      .eq("status", "active")
      .not("sku", "is", null)
      .not("shopify_inventory_item_id", "is", null)
      .range(from, to);

    if (error) {
      throw new Error(`Supabase store_listings lookup error: ${error.message}`);
    }

    allRows.push(...(data || []));

    if (!data || data.length < pageSize) {
      break;
    }
  }

  return allRows;
}

async function shopifyInventoryItemUpdateTracked(merchant, inventoryItemGid) {
  const mutation = `
    mutation InventoryItemUpdate($id: ID!) {
      inventoryItemUpdate(
        id: $id,
        input: {
          tracked: true
        }
      ) {
        inventoryItem {
          id
          tracked
        }
        userErrors {
          field
          message
        }
      }
    }
  `;

  const result = await shopifyGraphQL(merchant, mutation, {
    id: inventoryItemGid
  });

  const errors =
    result.data?.inventoryItemUpdate?.userErrors || [];

  if (errors.length) {
    throw new Error(`inventoryItemUpdate errors: ${JSON.stringify(errors)}`);
  }

  return result.data.inventoryItemUpdate.inventoryItem;
}

async function shopifyInventoryActivate(merchant, inventoryItemGid, available) {
  const mutation = `
    mutation ActivateInventoryItem(
      $inventoryItemId: ID!,
      $locationId: ID!,
      $available: Int
    ) {
      inventoryActivate(
        inventoryItemId: $inventoryItemId,
        locationId: $locationId,
        available: $available
      ) {
        inventoryLevel {
          id
        }
        userErrors {
          field
          message
        }
      }
    }
  `;

  const result = await shopifyGraphQL(merchant, mutation, {
    inventoryItemId: inventoryItemGid,
    locationId: merchant.locationGid,
    available
  });

  const errors =
    result.data?.inventoryActivate?.userErrors || [];

  if (errors.length) {
    const message = JSON.stringify(errors);

    if (
      message.toLowerCase().includes("already") ||
      message.toLowerCase().includes("active")
    ) {
      return {
        alreadyActive: true
      };
    }

    throw new Error(`inventoryActivate errors: ${message}`);
  }

  return {
    alreadyActive: false
  };
}

async function shopifyInventorySetQuantities(merchant, quantities) {
  if (!quantities.length) {
    return null;
  }

  const mutation = `
    mutation InventorySetQuantities($input: InventorySetQuantitiesInput!) {
      inventorySetQuantities(input: $input) {
        inventoryAdjustmentGroup {
          createdAt
          reason
        }
        userErrors {
          field
          message
        }
      }
    }
  `;

  const result = await shopifyGraphQL(merchant, mutation, {
    input: {
      name: "available",
      reason: "correction",
      ignoreCompareQuantity: true,
      quantities
    }
  });

  const errors =
    result.data?.inventorySetQuantities?.userErrors || [];

  if (errors.length) {
    throw new Error(`inventorySetQuantities errors: ${JSON.stringify(errors)}`);
  }

  return result.data.inventorySetQuantities.inventoryAdjustmentGroup;
}

const ACTIVE_PRODUCTS_QUERY = `
    query GetProducts($cursor: String) {
      products(first: 250, after: $cursor, query: "status:active") {
        edges {
          node {
            id
            legacyResourceId
            title
            handle
            status
            variants(first: 250) {
              edges {
                node {
                  id
                  legacyResourceId
                  title
                  sku
                  price
                  inventoryQuantity
                  inventoryItem {
                    id
                    legacyResourceId
                  }
                  selectedOptions {
                    name
                    value
                  }
                }
              }
            }
          }
        }
        pageInfo {
          hasNextPage
          endCursor
        }
      }
    }
  `;

// The same product shape, but for every status: a product that went to draft
// since last night has to be seen to be switched off.
const CHANGED_PRODUCTS_QUERY = ACTIVE_PRODUCTS_QUERY
  .replace("query GetProducts($cursor: String)", "query GetChangedProducts($cursor: String, $q: String)")
  .replace('query: "status:active"', "query: $q");

/*
 * Products changed since a moment, 250 at a time.
 *
 * Shopify moves a product's updated_at on every change we care about - a
 * price, a variant, a SKU, a title, a status - so this is exactly the part of
 * a catalogue that can differ from what we hold. Deletions are the one thing
 * it cannot show; the weekly full pass takes care of those.
 */
async function* fetchProductPagesChangedSince(merchant, sinceIso) {
  let cursor = null;
  let hasNextPage = true;

  while (hasNextPage) {
    const result = await shopifyGraphQL(merchant, CHANGED_PRODUCTS_QUERY, {
      cursor,
      q: `updated_at:>'${sinceIso}'`
    });
    const connection = result.data.products;

    yield connection.edges.map((edge) => edge.node);

    hasNextPage = connection.pageInfo.hasNextPage;
    cursor = connection.pageInfo.endCursor;
  }
}

async function fetchActiveProducts(merchant) {
  const query = ACTIVE_PRODUCTS_QUERY;

  const products = [];

  for await (const page of fetchActiveProductPages(merchant, query)) {
    products.push(...page);
  }

  return products;
}

/*
 * The store's active products, 250 at a time.
 *
 * CHANGED - the nightly pass used to read a store's whole catalogue into
 * memory before touching the first product. ALC has some 348,000 variants,
 * and on 06-10-2026 the service ran out of memory part way through it and
 * restarted, losing the pass. A page is now handled and let go before the
 * next is read, so memory stays the same however big the store.
 */
async function* fetchActiveProductPages(merchant, query = ACTIVE_PRODUCTS_QUERY) {
  let cursor = null;
  let hasNextPage = true;

  while (hasNextPage) {
    const result = await shopifyGraphQL(merchant, query, { cursor });
    const connection = result.data.products;

    yield connection.edges.map((edge) => edge.node);

    hasNextPage = connection.pageInfo.hasNextPage;
    cursor = connection.pageInfo.endCursor;
  }
}

async function fetchProductVariants(merchant, productGid) {
  const query = `
    query GetProductVariants($id: ID!) {
      product(id: $id) {
        id
        legacyResourceId
        title
        handle
        status
        variants(first: 250) {
          edges {
            node {
              id
              legacyResourceId
              title
              sku
              price
              inventoryQuantity
              inventoryItem {
                id
                legacyResourceId
              }
              selectedOptions {
                name
                value
              }
            }
          }
        }
      }
    }
  `;

  const result = await shopifyGraphQL(merchant, query, { id: productGid });
  return result.data.product;
}

const KC_PORTAL_BASE_URL = process.env.KC_PORTAL_BASE_URL || "";
const KC_PORTAL_SECRET = process.env.COUNTER_OFFERS_SECRET || "";

// Within one run each SKU is looked up once. Nine stores share much of
// their catalog: 318,000 active rows cover 11,000 unique SKUs, so without
// this cache the same question would go over the wire nearly thirty times.
const skuResolveCache = new Map();

function resetSkuResolveCache() {
  skuResolveCache.clear();
}

/**
 * Asks the portal what a SKU is.
 *
 * The portal is the only place allowed to create a SKU Master record, and
 * only on an exact StockX match. This bot therefore no longer establishes
 * identity itself; it asks for it.
 *
 * Returns:
 *   { ok: true,  product_name, brand, image }
 *   { ok: false, reason: "not_found" }       the SKU does not exist
 *   { ok: false, reason: "lookup_failed" }   an outage, says nothing about it
 *   { ok: false, reason: "not_configured" }  no portal URL or secret
 */
async function resolveSkuViaPortal(sku) {
  const clean = String(sku || "").toUpperCase().trim();

  if (!clean) return { ok: false, reason: "not_found" };
  if (skuResolveCache.has(clean)) return skuResolveCache.get(clean);

  if (!KC_PORTAL_BASE_URL || !KC_PORTAL_SECRET) {
    return { ok: false, reason: "not_configured" };
  }

  let uitkomst;

  try {
    const response = await fetchWithRetry(
      `${KC_PORTAL_BASE_URL.replace(/\/+$/, "")}/api/internal/resolve-sku`,
      {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "x-kc-secret": KC_PORTAL_SECRET
        },
        body: JSON.stringify({ sku: clean })
      },
      2
    );

    const data = await response.json();
    const gevonden = data?.results?.[clean];

    uitkomst = gevonden || { ok: false, reason: "lookup_failed" };
  } catch (error) {
    console.warn("resolve-sku call failed", { sku: clean, error: error.message });

    // An outage is no proof the SKU does not exist, so this deliberately
    // does NOT go into the cache: the next run tries again.
    return { ok: false, reason: "lookup_failed" };
  }

  skuResolveCache.set(clean, uitkomst);

  return uitkomst;
}

async function searchRetailed(query) {
  if (!query) return null;

  const url = `${RETAILED_API_BASE}?query=${encodeURIComponent(query)}`;

  try {
    const headers = {
      "x-api-key": RETAILED_API_KEY
    };

    console.log("Retailed lookup:", { query, url, hasApiKey: Boolean(RETAILED_API_KEY) });

    const response = await fetchWithRetry(url, {
      method: "GET",
      headers
    }, 2);

    const data = await response.json();

    console.log("Retailed response preview:", JSON.stringify(data).slice(0, 500));

    if (!response.ok) {
      throw new Error(`Retailed error: ${JSON.stringify(data)}`);
    }

    const first =
      (Array.isArray(data) && data[0]) ||
      data?.data?.[0] ||
      data?.results?.[0] ||
      data?.products?.[0] ||
      null;

    if (!first) return null;

    return {
      sku: first.sku || "",
      name: first.name || "",
      colorway: first.colorway || "",
      brand: first.brand || "",
      image: first.image || ""
    };
  } catch (error) {
    console.warn("Retailed lookup failed, continuing without Retailed data", {
      query,
      error: error.message
    });

    return null;
  }
}

function buildStockxName(retailed) {
  if (!retailed) return "";

  return [retailed.name, retailed.colorway]
    .filter(Boolean)
    .join(" ")
    .trim();
}

function calculateMatchRisk({ sku, stockxMatched }) {
  const hasSku = Boolean(sku && String(sku).trim());

  if (!hasSku) return "High";

  // CHANGED — this only asked whether the SKU field was filled in, so
  // everything with a SKU came out as "Low". That read as "checked" while
  // nothing had ever been compared. What counts now is whether the portal
  // found an exact StockX match.
  //
  // NEW — a caller that forgets the flag no longer passes silently.
  //
  // "not matched" and "never asked" are two different things, and this
  // function used to answer "High" to both. One caller did forget it, and
  // for days every listing it wrote came out High while its SKU resolved
  // perfectly - 205,943 of them - which quietly stopped those orders from
  // ever being allocated or reaching a seller.
  //
  // It still answers "High", because that is the safe direction: better a
  // product held for review than a wrong match sold on. But it says so, and
  // loudly, so the next missing argument is found in the log instead of in
  // the data six days later.
  if (typeof stockxMatched !== "boolean") {
    console.error(
      "[match-risk] stockxMatched missing — the caller did not say whether " +
      "this SKU was matched. Treating as High, but this is a bug, not a " +
      "verdict.",
      { sku }
    );

    return "High";
  }

  if (!stockxMatched) return "High";

  return "Low";
}

function mapToSupabaseStoreListing({
  merchant,
  syncId,
  product,
  variant,
  retailed,
  retailedStatus,
  productSku,
  handSku = "",
  handSkuDoubtful = false,
  stockxMatched
}) {
  const stockxProductName = buildStockxName(retailed);

  // FIXED - stockxMatched was not passed in here, while calculateMatchRisk
  // reads exactly two things: the sku and that flag. Undefined is falsy, so
  // every listing written through this function came out "High" no matter
  // how cleanly the SKU matched. 205,943 active listings with a perfectly
  // good SKU were sitting on High because of it, and an order from such a
  // listing inherits the level - which autoAllocateBestUnit refuses to
  // touch, so it never allocates and never reaches a seller.
  //
  // The three arguments below it used to pass - shopifyProductName,
  // stockxProductName and brand - were not read by that function at all.
  // They are the fingerprint of the change that caused this: the signature
  // was narrowed and this caller was never brought along. Removed, so the
  // two now say the same thing.
  const matchRiskLevel = handSkuDoubtful ? "High" : calculateMatchRisk({
    sku: productSku || handSku,
    stockxMatched
  });

  return {
    merchant_record_id: merchant.recordId,
    merchant_name: merchant.name,

    shopify_product_id: String(product.legacyResourceId || getNumericId(product.id)),
    shopify_variant_id: String(variant.legacyResourceId || getNumericId(variant.id)),
    shopify_inventory_item_id: String(
      variant.inventoryItem?.legacyResourceId || getNumericId(variant.inventoryItem?.id)
    ),

    shopify_product_name: product.title || "",
    size: normalizeSize(variant.title),
    sku: productSku || handSku || null,

    /*
      The store's own SKU, kept beside the one we use.

      The upsert never took theirs on an update, so a hand-made correction
      would survive - and a store that corrected its own mistake would not.
      We kept searching on the old code and shipped the wrong pair.

      With this remembered, the two are different things: unchanged since
      last run means the correction stands, changed means the store moved it
      and theirs wins. See upsert_store_listings_keep_sku.
    */
    shopify_sku: productSku || null,

    stockx_product_name: stockxProductName || null,
    brand: retailed?.brand || null,
    picture_url: retailed?.image || null,

    retailed_status: retailedStatus,
    match_risk_level: matchRiskLevel,

    status: "active",

    // What the shop itself asks for this variant right now, for My Shelf.
    store_price: Number(variant.price) > 0 ? Number(variant.price) : null,

    last_seen_sync_id: syncId,
    last_shopify_sync_at: new Date().toISOString(),
    updated_at: new Date().toISOString()
  };
}

/*
 * Write what changed, and nothing else.
 *
 * CHANGED - every call used to rewrite every row it was handed, changed or
 * not, with fresh timestamps. store_listings carries nine indexes, so each
 * webhook rewrote a product nine times over and each nightly pass rewrote
 * whole catalogues - some 350,000 rows a night - for nothing. On 05-10-2026
 * a webhook flood on top of that took the database down for an hour.
 *
 * upsert_store_listings_changed compares the content (names, size, SKU,
 * picture, match, status) and leaves a row alone when nothing in it moved.
 * Timestamps are not part of that comparison, so they now mean "last real
 * change". The cleanup below no longer leans on them being touched.
 *
 * Returns how many rows were actually written.
 */
async function upsertStoreListingsSupabase(rows) {
  if (!rows.length) return 0;

  let written = 0;

  for (const chunk of chunkArray(rows, 500)) {
    const { data, error } = await supabase.rpc(
      "upsert_store_listings_changed",
      { rows: chunk }
    );

    if (error) {
      throw new Error(`Supabase upsert error: ${error.message}`);
    }

    written += Number(data) || 0;
  }

  await syncCatalogueFromRows(rows);

  return written;
}

/*
 * The catalogue My Shelf reads: one row per product per store.
 *
 * store_listings is a row per variant, 1.2 million of them, and grouping a
 * big store's rows per page view took 108 seconds for ALC. So every write of
 * listing rows also writes their product's summary, here, where all paths
 * meet - webhooks, the nightly pass and the changes pass alike. A product's
 * variants always arrive together, so the summary is never of half a
 * product. Only real changes are written.
 *
 * Never allowed to fail the sync: the catalogue is a view for the portal,
 * and the listings it summarises matter more.
 */
function catalogueSku(value) {
  return String(value || "").toUpperCase().replace(/\s+/g, "");
}

async function syncCatalogueFromRows(rows) {
  const products = new Map();

  for (const row of rows) {
    const key = `${row.merchant_record_id}|${row.shopify_product_id}`;
    const entry = products.get(key) || {
      merchant_record_id: row.merchant_record_id,
      shopify_product_id: String(row.shopify_product_id),
      sku: catalogueSku(row.sku),
      name: row.shopify_product_name || row.stockx_product_name || null,
      brand: row.brand || null,
      picture_url: row.picture_url || null,
      status: "inactive",
      sizes: 0,
      price_low: null,
      price_high: null
    };

    if (row.status === "active") {
      entry.status = "active";
      entry.sizes += 1;
    }

    const price = Number(row.store_price);

    if (price > 0) {
      entry.price_low = entry.price_low === null ? price : Math.min(entry.price_low, price);
      entry.price_high = entry.price_high === null ? price : Math.max(entry.price_high, price);
    }

    products.set(key, entry);
  }

  if (!products.size) return;

  try {
    for (const chunk of chunkArray([...products.values()], 500)) {
      const { error } = await supabase.rpc("upsert_catalogue_products_changed", { rows: chunk });

      if (error) throw new Error(error.message);
    }
  } catch (error) {
    console.error("Catalogue write failed (listings are fine):", error.message);
  }
}

async function deactivateCatalogueProducts(merchant, productIds) {
  if (!productIds.length) return;

  try {
    for (const chunk of chunkArray(productIds.map(String), 500)) {
      const { error } = await supabase.rpc("deactivate_catalogue_products", {
        p_merchant: merchant.recordId,
        p_product_ids: chunk
      });

      if (error) throw new Error(error.message);
    }
  } catch (error) {
    console.error("Catalogue deactivate failed (listings are fine):", error.message);
  }
}

/*
 * Every row this store has today: id, variant and status.
 *
 * Read once at the start of a pass, so the cleanup can work by absence -
 * a variant the pass no longer sees in Shopify - instead of by a timestamp
 * every row had to have rewritten. Paged on the (merchant, product, variant)
 * index; a product's variants can straddle a page edge, so a page starts at
 * the last product seen and the overlap is dropped by id.
 */
const PRELOAD_PAGE = 1000;

// Rows the nightly pass gathers before writing them in one call.
const PASS_WRITE_BATCH = 500;

/*
 * Also what each SKU resolved to last time.
 *
 * Looking a style code up through the portal costs about 0.84 seconds -
 * measured on 06-10-2026, nearly all of the 1.9 seconds a product took - and
 * the pass asked again every night for SKUs it had resolved the night before.
 * ALC alone has tens of thousands, which is why it never finished. The answer
 * is already on the store's rows: name, brand, picture and whether it was
 * found. Kept per SKU, not per row, so it stays small.
 */
async function loadStoreListingIndex(merchant) {
  const rows = new Map();
  const knownSkus = new Map();
  const handSkus = new Map();
  let from = "";

  for (;;) {
    const { data, error } = await supabase
      .from("store_listings")
      .select(
        "id,shopify_product_id,shopify_variant_id,status," +
          "shopify_sku,sku,stockx_product_name,brand,picture_url,retailed_status"
      )
      .eq("merchant_record_id", merchant.recordId)
      .gte("shopify_product_id", from)
      .order("shopify_product_id", { ascending: true })
      .order("shopify_variant_id", { ascending: true })
      .limit(PRELOAD_PAGE);

    if (error) throw new Error(`Supabase listing preload error: ${error.message}`);

    const fresh = (data || []).filter((row) => !rows.has(row.id));

    for (const row of data || []) {
      rows.set(row.id, {
        id: row.id,
        shopify_product_id: row.shopify_product_id,
        shopify_variant_id: row.shopify_variant_id,
        status: row.status
      });

      rememberHandSku(handSkus, row);

      const sku = String(row.shopify_sku || "").toUpperCase().trim();
      const seen = knownSkus.get(sku);

      // A found answer beats a miss for the same SKU.
      if (sku && (!seen || (seen.retailedStatus !== "ok" && row.retailed_status === "ok"))) {
        knownSkus.set(sku, {
          retailedStatus: row.retailed_status,
          name: row.stockx_product_name || "",
          brand: row.brand || "",
          image: row.picture_url || ""
        });
      }
    }

    if (!data || data.length < PRELOAD_PAGE) break;

    const last = data[data.length - 1].shopify_product_id;

    // A page that is one product and nothing new cannot move on: stop.
    if (!fresh.length || last === from) break;

    from = last;
  }

  return { rows, knownSkus, handSkus };
}

/*
 * A product the store left without a SKU, where we filled one in by hand
 * (fill-skus, match-by-name). The upsert keeps that SKU, but the sync only
 * ever resolved the store's own, so the product stayed nameless and High for
 * good - and every order on it came in without a product name and on High
 * (ORD-032340, Madonnina's Jordan 5 Wolf Grey). Kept per product.
 */
function rememberHandSku(handSkus, row) {
  const hand = String(row.sku || "").toUpperCase().trim();

  if (!hand || String(row.shopify_sku || "").trim()) return;

  handSkus.set(String(row.shopify_product_id), hand);
}

/*
 * A hand SKU is our guess, not the store's word, so it only counts as a
 * match when the StockX name says nothing the store's title does not: every
 * word of it must be in the title, apart from the ones that never tell two
 * pairs apart. "Hank OG Sole Canvas Low Purple" filled with the code of the
 * Black one stays High, with the name on it for whoever looks.
 */
const NAME_FILLER = new Set(["retro", "og", "sp", "se", "qs", "x", "and", "the", "of", "essentials"]);

function nameWords(name) {
  return String(name || "")
    .toLowerCase()
    .replace(/['’]/g, "")
    .split(/[^a-z0-9.]+/)
    .filter(Boolean);
}

function handSkuNameAgrees(shopifyTitle, stockxName) {
  const title = new Set(nameWords(shopifyTitle));

  return nameWords(stockxName).every(
    (word) => title.has(word) || NAME_FILLER.has(word) || /^(19|20)\d\d$/.test(word)
  );
}

async function lookupHandSku(merchant, productId) {
  const { data, error } = await supabase
    .from("store_listings")
    .select("shopify_product_id,shopify_sku,sku")
    .eq("merchant_record_id", merchant.recordId)
    .eq("shopify_product_id", productId)
    .is("shopify_sku", null)
    .not("sku", "is", null)
    .limit(1);

  if (error) {
    console.warn("hand SKU lookup failed", { merchant: merchant.name, productId, error: error.message });
    return "";
  }

  const handSkus = new Map();

  for (const row of data || []) rememberHandSku(handSkus, row);

  return handSkus.get(String(productId)) || "";
}

/*
 * Switch off what this pass did not see.
 *
 * The rows come from the preload, the "seen" set from the pass itself. A row
 * that was active, belongs to no variant the pass read from Shopify, and was
 * not changed since the pass began (a webhook mid-pass writes updated_at on
 * a real change) goes inactive. In batches of a few hundred ids, each update
 * well inside the statement limit however big the store.
 */
const CLEANUP_BATCH = 500;

// A minute of slack for rows written in the same instant the pass began.
const CLEANUP_SAFETY_MS = 60 * 1000;

async function deactivateUnseenListings(preloaded, seenVariantIds, passStartedAt, merchant = null) {
  const cutoff = new Date(passStartedAt - CLEANUP_SAFETY_MS).toISOString();

  // A product none of whose variants the pass saw is gone from the store.
  if (merchant) {
    const seenProducts = new Set();
    const allProducts = new Set();

    for (const row of preloaded.rows.values()) {
      allProducts.add(String(row.shopify_product_id));
      if (seenVariantIds.has(String(row.shopify_variant_id))) seenProducts.add(String(row.shopify_product_id));
    }

    await deactivateCatalogueProducts(
      merchant,
      [...allProducts].filter((id) => !seenProducts.has(id))
    );
  }

  const unseen = [...preloaded.rows.values()]
    .filter((row) => row.status === "active" && !seenVariantIds.has(String(row.shopify_variant_id)))
    .map((row) => row.id);

  let total = 0;

  for (const ids of chunkArray(unseen, CLEANUP_BATCH)) {
    const { data, error } = await supabase
      .from("store_listings")
      .update({ status: "inactive", updated_at: new Date().toISOString() })
      .in("id", ids)
      .eq("status", "active")
      .lt("updated_at", cutoff)
      .select("id");

    if (error) throw new Error(`Supabase inactive cleanup error: ${error.message}`);

    total += data?.length || 0;
  }

  return total;
}



/*
  NOTE - the size of a store_listings row is normalizeSize, shared with the
  matching side in sizes.js.

  This used to be a local extractSize that took the first number it could
  find and nothing else. So "38 2/3" was written as "38", on top of the real
  38, and every third size in the table was a lie: across FastCop and
  Mentastore not one of 40.769 rows held a fraction while both shops plainly
  sell them. "US 9" came out as "9", which is a different shoe.

  Rows written before this stay wrong until their store comes round again in
  the nightly pass.
*/

async function fetchExistingSupabaseProduct({ merchant, product }) {
  const productId = String(product.legacyResourceId || getNumericId(product.id));

  const { data, error } = await supabase
    .from("store_listings")
    .select("stockx_product_name, brand, picture_url, retailed_status, match_risk_level")
    .eq("merchant_record_id", merchant.recordId)
    .eq("shopify_product_id", productId)
    .limit(1)
    .maybeSingle();

  if (error) {
    throw new Error(`Supabase existing product lookup error: ${error.message}`);
  }

  return data || null;
}

async function fetchExistingSupabaseSkuMaster(productSku) {
  const sku = String(productSku || "").trim();

  if (!sku) return null;

  const { data, error } = await supabase
    .from("store_listings")
    .select("stockx_product_name, brand, picture_url, retailed_status")
    .eq("sku", sku)
    .eq("retailed_status", "ok")
    .not("stockx_product_name", "is", null)
    .not("picture_url", "is", null)
    .limit(1)
    .maybeSingle();

  if (error) {
    throw new Error(`Supabase SKU master lookup error: ${error.message}`);
  }

  return data || null;
}

/*
 * One product, all the way through: resolve its style code, judge the match,
 * and write its variants into store_listings.
 *
 * Lifted out of syncMerchant's loop unchanged. The nightly pass over the
 * whole catalogue and the webhook that fires when a single product changes
 * have to reach the same rows, and the only way to be sure of that is for
 * both to call this rather than each keeping its own copy - the one mistake
 * this codebase keeps making.
 *
 * Throws on failure. The caller decides whether that costs one product or
 * the whole store.
 */
/*
 * A SKU not found last time is asked again on one day of the week, spread by
 * the SKU itself, so a style that reached StockX since is picked up within a
 * week without the whole catalogue asking every night.
 */
function retryMissToday(sku) {
  let hash = 0;

  for (const char of sku) hash = (hash * 31 + char.charCodeAt(0)) >>> 0;

  return hash % 7 === new Date().getUTCDay();
}

async function syncOneProduct({
  merchant,
  syncId,
  product,
  riskyMap,
  skipRiskyMatches = false,
  knownSkus = null,
  handSkus = null,
  deferWrite = false
}) {
  let variantsCounted = 0;
  let retailedMiss = 0;

  const fullProduct = product;
  const variants = fullProduct.variants.edges.map((edge) => edge.node);

  const firstVariantSku = productSkuFor(merchant, variants);

  // No SKU from the store: the one we filled in by hand, if there is one.
  const productId = String(fullProduct.legacyResourceId || getNumericId(fullProduct.id));
  const handSku = firstVariantSku
    ? ""
    : handSkus
      ? handSkus.get(productId) || ""
      : await lookupHandSku(merchant, productId);

  const lookupSku = firstVariantSku || handSku;

  const retailedQuery = lookupSku || fullProduct.title;

  let retailed = null;
  let retailedStatus = "ok";
  let stockxMatched = false;

  // CHANGED — this held two caches and an unchecked Retailed
  // search. One cache read from store_listings of the same store, the
  // other from store_listings of any other store — despite its name,
  // fetchExistingSupabaseSkuMaster. A wrong match at one of the nine
  // stores was thereby inherited by all the others.
  //
  // It now goes to the portal, which uses SKU Master as its source and
  // only establishes anything on an exact StockX match.
  const known = knownSkus?.get(String(lookupSku || "").toUpperCase().trim()) || null;

  let opgelost;

  if (known?.retailedStatus === "ok" && known.name) {
    opgelost = { ok: true, product_name: known.name, brand: known.brand, image: known.image };
  } else if (known?.retailedStatus === "not_found" && !retryMissToday(lookupSku)) {
    opgelost = { ok: false, reason: "not_found" };
  } else {
    opgelost = await resolveSkuViaPortal(lookupSku);
  }

  if (opgelost.ok) {
    retailed = {
      name: opgelost.product_name,
      colorway: "",
      brand: opgelost.brand || "",
      image: opgelost.image || ""
    };

    retailedStatus = "ok";
    stockxMatched = true;
  } else if (opgelost.reason === "not_configured") {
    // Fallback so a forgotten environment variable does not take the
    // sync down. Loudly, though, because while this happens nothing is
    // being verified.
    console.warn(
      "KC_PORTAL_BASE_URL or COUNTER_OFFERS_SECRET missing — " +
      "falling back to the old, unverified Retailed search",
      { product: fullProduct.title }
    );

    retailed = await searchRetailed(retailedQuery);

    if (!retailedQuery) {
      retailedStatus = "not_found";
      retailedMiss = 1;
    } else if (!retailed) {
      retailedStatus = "failed";
      retailedMiss = 1;
    }

    stockxMatched = Boolean(retailed);
  } else {
    // No exact match, or the lookup failed. Either way no name and no
    // picture: better empty and visible as High than some other model
    // travelling onward as fact.
    retailed = null;
    retailedStatus = opgelost.reason === "lookup_failed" ? "failed" : "not_found";
    retailedMiss = 1;
  }

  const stockxProductName = buildStockxName(retailed);

  const handSkuDoubtful =
    Boolean(handSku) && stockxMatched && !handSkuNameAgrees(fullProduct.title, stockxProductName);

  const productMatchRiskLevel = handSkuDoubtful ? "High" : calculateMatchRisk({
    sku: lookupSku,
    stockxMatched,
    shopifyProductName: fullProduct.title || "",
    stockxProductName,
    brand: retailed?.brand || ""
  });

  /*
    The risky-match row, unless we are here because one product changed.

    It is one Airtable read and often a write, per product. The nightly pass
    can afford that because it is pacing itself through a whole catalogue.
    The webhook path cannot: a store editing five hundred products sends five
    hundred of these, and Airtable allows five requests a second across the
    whole base - the portal included. That is what took the base from
    answering in half a second to answering in nineteen, which timed out, which
    retried, which made it worse.

    Nothing is lost by skipping it here. The nightly pass walks every product
    of every store and rebuilds these rows from scratch.
  */
  const riskyResult = skipRiskyMatches
    ? { action: "skipped" }
    : await upsertRiskyProductMatch({
        merchant,
        product: fullProduct,
        productSku: lookupSku,
        retailed,
        retailedStatus,
        matchRiskLevel: productMatchRiskLevel,
        stockxMatched,
        riskyMap
      });

  const riskyAction = riskyResult.action;

  const supabaseRows = [];

  for (const variant of variants) {
    variantsCounted += 1;

    supabaseRows.push(
      mapToSupabaseStoreListing({
        merchant,
        syncId,
        product: fullProduct,
        variant,
        retailed,
        retailedStatus,
        productSku: firstVariantSku,
        handSku,
        handSkuDoubtful,
        stockxMatched
      })
    );
  }

  // The nightly pass collects rows from many products and writes them in
  // bulk; a webhook writes its one product straight away.
  if (deferWrite) {
    return {
      variantsCounted,
      retailedMiss,
      riskyAction,
      rowsUpserted: 0,
      pendingRows: supabaseRows,
      variantIds: supabaseRows.map((row) => row.shopify_variant_id)
    };
  }

  const written = await upsertStoreListingsSupabase(supabaseRows);

  // Only worth a line when something actually changed.
  if (written) {
    console.log("Supabase listing changed", {
      product: fullProduct.title,
      rows: written,
      retailedStatus,
      matchRiskLevel: productMatchRiskLevel
    });
  }

  return {
    variantsCounted,
    retailedMiss,
    riskyAction,
    rowsUpserted: written,
    variantIds: supabaseRows.map((row) => row.shopify_variant_id)
  };
}

async function syncMerchant(merchant, runId) {
  const syncId = `${runId}_${merchant.recordId}`;

  // Before the first read: anything written after this was seen.
  const passStartedAt = Date.now();

  console.log("Syncing merchant", {
    merchantRecordId: merchant.recordId,
    merchantName: merchant.name,
    shopifyDomain: merchant.shopifyDomain,
    syncId
  });

  // What the store has on our side now, so the cleanup can work by absence.
  const preloaded = await loadStoreListingIndex(merchant);
  const seenVariantIds = new Set();

  // Rows waiting to be written, a few products' worth at a time.
  const pendingRows = [];

  const existingRiskyRecords = RISKY_MATCHES_IN_AIRTABLE
    ? await fetchAllAirtableRecords(
        AIRTABLE_RISKY_PRODUCT_MATCHES_TABLE_NAME,
        `{Merchant Record ID} = '${airtableEscape(merchant.recordId)}'`
      )
    : [];
  
  const riskyMap = new Map();
  
  for (const record of existingRiskyRecords) {
    const productId = record.fields["Shopify Product ID"];
    if (productId) {
      riskyMap.set(productId, record);
    }
  }

  let productsProcessed = 0;
  let variantsProcessed = 0;
  let created = 0;
  let updated = 0;
  let retailedMisses = 0;
  let riskyCreated = 0;
  let riskyUpdated = 0;
  
  let failedProducts = 0;

  for await (const page of fetchActiveProductPages(merchant)) {
  for (const product of page) {
    try {
      productsProcessed += 1;

      const outcome = await syncOneProduct({
        merchant,
        syncId,
        product,
        riskyMap,
        knownSkus: preloaded.knownSkus,
        handSkus: preloaded.handSkus,
        deferWrite: true
      });

      variantsProcessed += outcome.variantsCounted;
      retailedMisses += outcome.retailedMiss;

      pendingRows.push(...(outcome.pendingRows || []));

      if (pendingRows.length >= PASS_WRITE_BATCH) {
        updated += await upsertStoreListingsSupabase(pendingRows.splice(0));
      }

      for (const id of outcome.variantIds || []) seenVariantIds.add(String(id));

      if (outcome.riskyAction === "created") riskyCreated += 1;
      if (outcome.riskyAction === "updated") riskyUpdated += 1;
    } catch (error) {
      failedProducts += 1;
  
      console.error("Product sync failed:", {
        merchantRecordId: merchant.recordId,
        productId: product.id,
        productTitle: product.title,
        error: error.message
      });
  
      await logSyncError({
        merchant,
        syncId,
        product,
        error
      });
    }
  }
  }

  try {
    if (pendingRows.length) updated += await upsertStoreListingsSupabase(pendingRows.splice(0));
  } catch (error) {
    failedProducts += 1;
    console.error("Final listing write failed:", { merchant: merchant.name, error: error.message });
  }

  let deactivated = 0;

  if (failedProducts === 0) {
    deactivated = await deactivateUnseenListings(preloaded, seenVariantIds, passStartedAt, merchant);
  } else {
    console.warn("Skipping Supabase inactive cleanup because products failed", {
      merchantRecordId: merchant.recordId,
      syncId,
      failedProducts
    });
  }

  console.log("SYNC FINISHED", {
    merchant: merchant.name,
    syncId,
    productsProcessed,
    variantsProcessed,
    created,
    updated,
    deactivated,
    retailedMisses,
    riskyCreated,
    riskyUpdated,
    failedProducts
  });

  await updateAirtableRecord(AIRTABLE_MERCHANTS_TABLE_NAME, merchant.recordId, {
    "Last Sync ID": syncId,
    "Last Shopify Sync At": new Date().toISOString(),
    // A full read covers the changes too; the next night starts from here.
    "Last Incremental Sync At": new Date(passStartedAt).toISOString()
  });

  return {
    merchantRecordId: merchant.recordId,
    merchantName: merchant.name,
    syncId,
    productsProcessed,
    variantsProcessed,
    created,
    updated,
    deactivated,
    retailedMisses,
    riskyCreated,
    riskyUpdated,
    failedProducts
  };
}

/*
 * The catalogue pass over every store.
 *
 * Called two ways, and the difference matters.
 *
 * /run asks for all of them and waits however long it takes. That is the
 * button to press when something has to be right now.
 *
 * The nightly schedule asks for as many as fit in a budget, oldest first.
 * It has to, because this is a full read: deactivation works by absence, so
 * a store is only known to have lost a listing once we have seen everything
 * it still has. Measured at 1.9 seconds a product, and the ten active stores
 * hold some forty-four thousand between them, which is a day - not a night.
 *
 * So a night does what fits and the rest waits its turn, and the webhooks
 * carry the hours in between. A store that was read last week is not stale
 * in the meantime; it has been told us about every change as it happened.
 * This pass is the reconciliation that catches what a webhook missed, not
 * the way the data arrives.
 */
/*
 * The nightly pass for a store we read in full within the last week: only
 * what changed since the last pass.
 *
 * The webhooks keep store_listings current through the day; this is the net
 * under them, for whatever a webhook missed. Reading a whole catalogue for
 * that every night was what made the pass grow with every store we signed.
 *
 * What a product's SKU resolved to last time is read for the page from
 * store_listings, so a product that only changed its price does not go to
 * the portal again. Risky-match records are left to the weekly full pass,
 * as the webhooks leave them.
 */
async function syncMerchantChanges(merchant, runId, sinceIso) {
  const syncId = `${runId}_${merchant.recordId}_changes`;
  const passStartedAt = new Date();

  let productsProcessed = 0;
  let updated = 0;
  let deactivated = 0;
  let failedProducts = 0;
  const pendingRows = [];

  for await (const page of fetchProductPagesChangedSince(merchant, sinceIso)) {
    const ids = page.map((product) => String(product.legacyResourceId || getNumericId(product.id)));

    const knownSkus = new Map();
    const handSkus = new Map();
    const productsWeHold = new Set();

    for (const chunk of chunkArray(ids, 100)) {
      const { data, error } = await supabase
        .from("store_listings")
        .select("shopify_product_id,shopify_sku,sku,stockx_product_name,brand,picture_url,retailed_status,status")
        .eq("merchant_record_id", merchant.recordId)
        .in("shopify_product_id", chunk);

      if (error) throw new Error(`Supabase changed-products lookup error: ${error.message}`);

      for (const row of data || []) {
        if (row.status === "active") productsWeHold.add(String(row.shopify_product_id));

        rememberHandSku(handSkus, row);

        const sku = String(row.shopify_sku || "").toUpperCase().trim();
        const seen = knownSkus.get(sku);

        if (sku && (!seen || (seen.retailedStatus !== "ok" && row.retailed_status === "ok"))) {
          knownSkus.set(sku, {
            retailedStatus: row.retailed_status,
            name: row.stockx_product_name || "",
            brand: row.brand || "",
            image: row.picture_url || ""
          });
        }
      }
    }

    for (const product of page) {
      const productId = String(product.legacyResourceId || getNumericId(product.id));

      try {
        productsProcessed += 1;

        if (product.status !== "ACTIVE") {
          // Only touch what we still list as active.
          if (productsWeHold.has(productId)) {
            deactivated += await deactivateProductListings(merchant, productId);
          }

          continue;
        }

        const outcome = await syncOneProduct({
          merchant,
          syncId,
          product,
          riskyMap: new Map(),
          skipRiskyMatches: true,
          knownSkus,
          handSkus,
          deferWrite: true
        });

        pendingRows.push(...(outcome.pendingRows || []));

        if (pendingRows.length >= PASS_WRITE_BATCH) {
          updated += await upsertStoreListingsSupabase(pendingRows.splice(0));
        }
      } catch (error) {
        failedProducts += 1;

        console.error("Changed product sync failed:", {
          merchant: merchant.name,
          productId,
          error: error.message
        });
      }
    }
  }

  if (pendingRows.length) updated += await upsertStoreListingsSupabase(pendingRows.splice(0));

  // Only moved on when everything landed, so a failed product is read again
  // next night rather than forgotten.
  if (failedProducts === 0) {
    await updateAirtableRecord(AIRTABLE_MERCHANTS_TABLE_NAME, merchant.recordId, {
      "Last Incremental Sync At": passStartedAt.toISOString()
    });
  }

  const result = {
    merchantRecordId: merchant.recordId,
    merchantName: merchant.name,
    mode: "changes",
    since: sinceIso,
    productsProcessed,
    updated,
    deactivated,
    failedProducts
  };

  console.log("CHANGES SYNC FINISHED", result);

  return result;
}

// A store is read in full when its last full pass is older than this.
const FULL_PASS_EVERY_MS = Number(process.env.FULL_PASS_EVERY_DAYS || 7) * 24 * 60 * 60 * 1000;

// Overlap when reading changes, so a product saved in the same minute the
// last pass began is not missed.
const CHANGES_OVERLAP_MS = 60 * 60 * 1000;

async function syncAllMerchants({ budgetMs = 0, maxMerchants = 0, oldestFirst = false, onlyClientId = "" } = {}) {
  // A new run starts with a clean cache: a SKU that was not found last
  // time may exist by now.
  resetSkuResolveCache();

  assertEnv();

  const runId = createSyncId();
  const startedAt = Date.now();

  let merchants = await fetchActiveMerchants();

  if (onlyClientId) {
    merchants = merchants.filter((merchant) => merchant.fields?.["Client ID"] === onlyClientId);

    if (!merchants.length) {
      throw new Error(`No active merchant with Client ID ${onlyClientId}`);
    }
  }

  /*
    Longest unseen goes first.

    Read from the store's own Last Shopify Sync At, which syncMerchant
    already writes, so the rotation needs nothing to remember and cannot
    drift out of step with what actually happened. A store that has never
    been read has no date and sorts to the very front.
  */
  if (oldestFirst) {
    merchants = [...merchants].sort((a, b) => {
      const left = Date.parse(a.fields?.["Last Shopify Sync At"] || "") || 0;
      const right = Date.parse(b.fields?.["Last Shopify Sync At"] || "") || 0;

      return left - right;
    });
  }

  if (maxMerchants > 0) merchants = merchants.slice(0, maxMerchants);

  const results = [];
  const failed = [];

  /*
    One store per turn, and one store's trouble stays that store's trouble.

    This had no guard at all: syncMerchant threw and the whole run ended
    there. With two shops that was survivable, because the one that broke was
    usually the one being worked on. With twenty it means a single expired
    token, a shop that is briefly down, or one 500 from Shopify silently costs
    every store after it in the list a night's sync - and nobody notices,
    because deactivation works by absence, so those stores simply keep
    yesterday's listings and look fine.

    A store that throws is recorded and skipped. Its store_listings are left
    exactly as they were, which is the safe half of the trade: stale beats
    wrongly emptied, and syncMerchant already refuses to deactivate when
    products failed for the same reason.
  */
  const notReached = [];

  /*
   * First, every store whose full pass is recent: only what changed. Quick,
   * so every store is current every night whatever the budget.
   *
   * Then the stores due a full pass, longest-unseen first, within the
   * budget - one a week each, which is what catches deletions.
   */
  const fullDue = [];

  for (const merchant of merchants) {
    const lastFull = Date.parse(merchant.fields?.["Last Shopify Sync At"] || "") || 0;
    const lastChanges = Date.parse(merchant.fields?.["Last Incremental Sync At"] || "") || 0;

    if (!oldestFirst || !lastFull || Date.now() - lastFull > FULL_PASS_EVERY_MS) {
      fullDue.push(merchant);
      continue;
    }

    const since = new Date(Math.max(lastFull, lastChanges) - CHANGES_OVERLAP_MS).toISOString();

    try {
      results.push(await syncMerchantChanges(merchant, runId, since));
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);

      console.error("MERCHANT CHANGES SYNC FAILED", { merchantName: merchant.name, runId, error: message });
      failed.push({ merchantRecordId: merchant.recordId, merchantName: merchant.name, error: message });
    }
  }

  for (const merchant of fullDue) {
    /*
      Stop before starting another store rather than in the middle of one.

      A store cut off halfway has seen part of its catalogue, and
      syncMerchant would then deactivate everything it did not reach. The
      budget is therefore a gate on starting, never an interruption.
    */
    if (budgetMs > 0 && Date.now() - startedAt > budgetMs && results.length) {
      notReached.push(merchant.name);
      continue;
    }

    try {
      const result = await syncMerchant(merchant, runId);
      results.push(result);
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);

      console.error("MERCHANT SYNC FAILED", {
        merchantRecordId: merchant.recordId,
        merchantName: merchant.name,
        shopifyDomain: merchant.shopifyDomain,
        runId,
        error: message
      });

      failed.push({
        merchantRecordId: merchant.recordId,
        merchantName: merchant.name,
        error: message
      });

      /*
        Logged against a named pseudo-product rather than a blank one, so a
        whole-store failure is legible in Sync Errors next to the per-product
        rows instead of looking like a row that lost its product.
      */
      await logSyncError({
        merchant,
        syncId: `${runId}_${merchant.recordId}`,
        product: { title: `(hele winkel) ${merchant.name}` },
        error
      });
    }
  }

  if (notReached.length) {
    console.log("OUT OF TIME, these stores wait for the next run", {
      runId,
      minutes: Math.round((Date.now() - startedAt) / 60000),
      notReached
    });
  }

  return {
    runId,
    minutes: Math.round((Date.now() - startedAt) / 60000),
    merchantsSynced: results.length,
    merchantsFailed: failed.length,
    merchantsNotReached: notReached,
    results,
    failed
  };
}

async function pushStockLevelsToShopify({
  dryRun = false,
  activateInventory = true,
  setTracked = true
} = {}) {
  assertEnv();

  const runId = `stock_push_${new Date().toISOString()}`;
  const merchants = await fetchStockSyncMerchants();
  const stockLevelRows = await fetchStockLevelRows();

  const stockMap = new Map();

  for (const stock of stockLevelRows) {
    stockMap.set(
      normalizeStockKey(stock.sku, stock.size),
      stock
    );
  }

  const results = [];

  for (const merchant of merchants) {
    console.log("Starting stock level push merchant", {
      merchant: merchant.name,
      recordId: merchant.recordId,
      dryRun
    });

    const listings = await fetchAllStoreListingsForMerchant(merchant.name);

    const updates = [];

    for (const listing of listings) {
      const key = normalizeStockKey(listing.sku, listing.size);
      const stock = stockMap.get(key);

      if (!stock) continue;

      const inventoryItemId = String(listing.shopify_inventory_item_id || "").trim();

      if (!inventoryItemId) continue;

      updates.push({
        listing_id: listing.id,
        sku: listing.sku,
        size: listing.size,
        shopify_variant_id: listing.shopify_variant_id,
        shopify_inventory_item_id: inventoryItemId,
        inventoryItemGid: toShopifyGid("InventoryItem", inventoryItemId),
        available: Math.max(0, Math.floor(Number(stock.stockLevel || 0)))
      });
    }

    if (dryRun) {
      results.push({
        merchantRecordId: merchant.recordId,
        merchantName: merchant.name,
        listingsScanned: listings.length,
        updatesFound: updates.length,
        sample: updates.slice(0, 10).map((item) => ({
          sku: item.sku,
          size: item.size,
          available: item.available,
          shopify_inventory_item_id: item.shopify_inventory_item_id
        }))
      });

      continue;
    }

    let trackedUpdated = 0;
    let activated = 0;
    let setQuantity = 0;
    let failed = 0;
    const errors = [];

    const uniqueByInventoryItem = new Map();

    for (const update of updates) {
      uniqueByInventoryItem.set(update.shopify_inventory_item_id, update);
    }

    if (setTracked || activateInventory) {
      console.log("Starting activate/tracked phase", {
        merchant: merchant.name,
        count: uniqueByInventoryItem.size
      });
    
      for (const update of uniqueByInventoryItem.values()) {
        console.log("Activate/tracked item", {
          sku: update.sku,
          size: update.size,
          inventoryItemId: update.shopify_inventory_item_id
        });
        try {
          if (setTracked) {
            await shopifyInventoryItemUpdateTracked(
              merchant,
              update.inventoryItemGid
            );

            trackedUpdated += 1;
          }

          if (activateInventory) {
            await shopifyInventoryActivate(
              merchant,
              update.inventoryItemGid,
              update.available
            );

            activated += 1;
          }
        } catch (error) {
          failed += 1;

          errors.push({
            sku: update.sku,
            size: update.size,
            inventory_item_id: update.shopify_inventory_item_id,
            stage: "activate_or_track",
            error: error.message
          });

          console.error("Stock push activate/track failed", {
            merchant: merchant.name,
            update,
            error: error.message
          });
        }

        await sleep(150);
      }
    }

    const quantityInputs = updates.map((update) => ({
      inventoryItemId: update.inventoryItemGid,
      locationId: merchant.locationGid,
      quantity: update.available
    }));

    console.log("Starting quantity phase", {
      merchant: merchant.name,
      count: quantityInputs.length
    });
    
    for (const chunk of chunkArray(quantityInputs, 100)) {
      console.log("Sending quantity batch", {
        merchant: merchant.name,
        batchSize: chunk.length
      });
      try {
        await shopifyInventorySetQuantities(merchant, chunk);

        setQuantity += chunk.length;
        console.log("Quantity batch success", {
          merchant: merchant.name,
          batchSize: chunk.length,
          totalSetQuantity: setQuantity
        });
      } catch (error) {
        failed += chunk.length;

        errors.push({
          stage: "set_quantities",
          count: chunk.length,
          error: error.message
        });

        console.error("Stock push set quantities failed", {
          merchant: merchant.name,
          count: chunk.length,
          error: error.message
        });
      }

      await sleep(500);
    }

    results.push({
      merchantRecordId: merchant.recordId,
      merchantName: merchant.name,
      listingsScanned: listings.length,
      updatesFound: updates.length,
      uniqueInventoryItems: uniqueByInventoryItem.size,
      trackedUpdated,
      activated,
      setQuantity,
      failed,
      errors: errors.slice(0, 25)
    });
  }

  return {
    runId,
    dryRun,
    merchantsProcessed: results.length,
    stockLevelsScanned: stockLevelRows.length,
    results
  };
}

app.get("/", (_req, res) => {
  res.json({
    success: true,
    message: "Shopify Store Listings Sync is running"
  });
});

app.get("/health", (_req, res) => {
  res.json({
    success: true,
    status: "ok"
  });
});

app.get("/test-merchants", async (_req, res) => {
  try {
    assertEnv();

    const merchants = await fetchActiveMerchants();

    res.json({
      success: true,
      count: merchants.length,
      merchants: merchants.map((merchant) => ({
        recordId: merchant.recordId,
        name: merchant.name,
        shopifyDomain: merchant.shopifyDomain,
        hasToken: Boolean(merchant.shopifyToken)
      }))
    });
  } catch (error) {
    res.status(500).json({
      success: false,
      error: error.message
    });
  }
});

app.get("/run", async (_req, res) => {
  if (isSyncRunning) {
    return res.status(409).json({
      success: false,
      message: "Sync is already running",
      activeSyncStartedAt
    });
  }

  isSyncRunning = true;
  activeSyncStartedAt = new Date().toISOString();

  try {
    const result = await syncAllMerchants();

    res.json({
      success: true,
      message: "Sync completed successfully",
      ...result
    });
  } catch (error) {
    console.error("Sync error:", error);

    res.status(500).json({
      success: false,
      error: error.message
    });
  } finally {
    isSyncRunning = false;
    activeSyncStartedAt = null;
  }
});

app.get("/run-test", async (_req, res) => {
  if (isSyncRunning) {
    return res.status(409).json({
      success: false,
      message: "Sync is already running",
      activeSyncStartedAt
    });
  }

  isSyncRunning = true;
  activeSyncStartedAt = new Date().toISOString();

  try {
    assertEnv();

    const merchants = await fetchActiveMerchants();

    if (!merchants.length) {
      return res.json({
        success: false,
        message: "No active merchants"
      });
    }

    const merchant = merchants[0];
    const runId = createSyncId();
    const syncId = `${runId}_${merchant.recordId}`;

    console.log("TEST RUN", { merchant: merchant.name, syncId });

    const products = await fetchActiveProducts(merchant);
    const testProducts = products.slice(0, 5);
    
    const existingRiskyRecords = RISKY_MATCHES_IN_AIRTABLE
      ? await fetchAllAirtableRecords(
          AIRTABLE_RISKY_PRODUCT_MATCHES_TABLE_NAME,
          `{Merchant Record ID} = '${airtableEscape(merchant.recordId)}'`
        )
      : [];
    
    const riskyMap = new Map();
    
    for (const record of existingRiskyRecords) {
      const productId = record.fields["Shopify Product ID"];
      if (productId) {
        riskyMap.set(String(productId), record);
      }
    }
    
    let variantsProcessed = 0;
    let created = 0;
    let updated = 0;
    let duplicatesDeletedTotal = 0;

    let riskyCreated = 0;
    let riskyUpdated = 0;
    let retailedMisses = 0;
    
    for (const product of testProducts) {
      const fullProduct = product;
      const variants = fullProduct.variants.edges.map((e) => e.node);
    
          const firstVariantSku = productSkuFor(merchant, variants);
      
      const retailedQuery = firstVariantSku || fullProduct.title;
    
      let retailed = null;
      let retailedStatus = "ok";
      let stockxMatched = false;

      // CHANGED — this held two caches and an unchecked Retailed
      // search. One cache read from store_listings of the same store, the
      // other from store_listings of any other store — despite its name,
      // fetchExistingSupabaseSkuMaster. A wrong match at one of the nine
      // stores was thereby inherited by all the others.
      //
      // It now goes to the portal, which uses SKU Master as its source and
      // only establishes anything on an exact StockX match.
      const opgelost = await resolveSkuViaPortal(firstVariantSku);

      if (opgelost.ok) {
        retailed = {
          name: opgelost.product_name,
          colorway: "",
          brand: opgelost.brand || "",
          image: opgelost.image || ""
        };

        retailedStatus = "ok";
        stockxMatched = true;
      } else if (opgelost.reason === "not_configured") {
        // Fallback so a forgotten environment variable does not take the
        // sync down. Loudly, though, because while this happens nothing is
        // being verified.
        console.warn(
          "KC_PORTAL_BASE_URL or COUNTER_OFFERS_SECRET missing — " +
          "falling back to the old, unverified Retailed search",
          { product: fullProduct.title }
        );

        retailed = await searchRetailed(retailedQuery);

        if (!retailedQuery) {
          retailedStatus = "not_found";
          retailedMisses += 1;
        } else if (!retailed) {
          retailedStatus = "failed";
          retailedMisses += 1;
        }

        stockxMatched = Boolean(retailed);
      } else {
        // No exact match, or the lookup failed. Either way no name and no
        // picture: better empty and visible as High than some other model
        // travelling onward as fact.
        retailed = null;
        retailedStatus = opgelost.reason === "lookup_failed" ? "failed" : "not_found";
        retailedMisses += 1;
      }

      const stockxProductName = buildStockxName(retailed);
    
      const productMatchRiskLevel = calculateMatchRisk({
        sku: firstVariantSku,
        stockxMatched,
        shopifyProductName: fullProduct.title || "",
        stockxProductName,
        brand: retailed?.brand || ""
      });
    
      const riskyResult = await upsertRiskyProductMatch({
        merchant,
        product: fullProduct,
        productSku: firstVariantSku,
        retailed,
        retailedStatus,
        matchRiskLevel: productMatchRiskLevel,
        stockxMatched,
        riskyMap
      });
    
      if (riskyResult.action === "created") riskyCreated += 1;
      if (riskyResult.action === "updated") riskyUpdated += 1;
    
      const supabaseRows = [];
    
      for (const variant of variants) {
        variantsProcessed += 1;
    
        supabaseRows.push(
          mapToSupabaseStoreListing({
            merchant,
            syncId,
            product: fullProduct,
            variant,
            retailed,
            retailedStatus,
            productSku: firstVariantSku,
            stockxMatched
          })
        );
      }
    
      const written = await upsertStoreListingsSupabase(supabaseRows);
    
      updated += written;
    
      console.log("TEST Supabase product completed", {
        product: fullProduct.title,
        rows: written,
        retailedStatus,
        matchRiskLevel: productMatchRiskLevel,
        riskyAction: riskyResult.action
      });
    }
    await updateAirtableRecord(AIRTABLE_MERCHANTS_TABLE_NAME, merchant.recordId, {
      "Last Sync ID": syncId,
      "Last Shopify Sync At": new Date().toISOString()
    });

    res.json({
      success: true,
      message: "Test run completed",
      merchant: merchant.name,
      productsProcessed: testProducts.length,
      variantsProcessed,
      created,
      updated,
      duplicatesDeleted: duplicatesDeletedTotal,
      riskyCreated,
      riskyUpdated
    });
  } catch (error) {
    console.error("Test run error:", error);

    res.status(500).json({
      success: false,
      error: error.message
    });
  } finally {
    isSyncRunning = false;
    activeSyncStartedAt = null;
  }
});

async function applyPendingRiskyCorrections() {
  if (!RISKY_MATCHES_IN_AIRTABLE) return 0;

  const formula = `AND(
    {Match Risk Level} = 'Low',
    OR(
      {Correction Synced?} = FALSE(),
      {Correction Synced?} = BLANK()
    )
  )`;

  const records = await fetchAllAirtableRecords(
    AIRTABLE_RISKY_PRODUCT_MATCHES_TABLE_NAME,
    formula
  );

  console.log("Pending risky corrections:", records.length);

  let updatedRows = 0;

  for (const record of records) {
    const fields = record.fields || {};

    const merchantRecordId = fields["Merchant Record ID"];
    const shopifyProductId = String(fields["Shopify Product ID"] || "");

    if (!merchantRecordId || !shopifyProductId) continue;

    const pictureUrl =
      Array.isArray(fields.Picture) && fields.Picture[0]
        ? fields.Picture[0].url
        : "";

    const updateFields = {
      match_risk_level: "Low",
      retailed_status: "ok",
      updated_at: new Date().toISOString()
    };

    if (fields["StockX Product Name"]) {
      updateFields.stockx_product_name = fields["StockX Product Name"];
    }

    if (fields.Brand) {
      updateFields.brand = fields.Brand;
    }

    if (fields.SKU) {
      updateFields.sku = fields.SKU;
    } else if (fields["SKU (Soft)"]) {
      updateFields.sku = fields["SKU (Soft)"];
    }

    if (pictureUrl) {
      updateFields.picture_url = pictureUrl;
    }

    const { data, error } = await supabase
      .from("store_listings")
      .update(updateFields)
      .eq("merchant_record_id", merchantRecordId)
      .eq("shopify_product_id", shopifyProductId)
      .select("id");

    if (error) {
      throw new Error(`Supabase correction update error: ${error.message}`);
    }

    updatedRows += data?.length || 0;

    await updateAirtableRecord(
      AIRTABLE_RISKY_PRODUCT_MATCHES_TABLE_NAME,
      record.id,
      {
        "Correction Synced?": true,
        "Last Sent To Supabase At": new Date().toISOString()
      }
    );

    console.log("Applied risky correction", {
      productId: shopifyProductId,
      updated: data?.length || 0
    });
  }

  return updatedRows;
}

app.get("/apply-risky-corrections", async (_req, res) => {
  try {
    assertEnv();

    const correctedRows = await applyPendingRiskyCorrections();

    res.json({
      success: true,
      message: "Pending risky corrections applied",
      correctedRows
    });
  } catch (error) {
    console.error("Apply risky corrections error:", error);

    res.status(500).json({
      success: false,
      error: error.message
    });
  }
});

app.get("/run-stock-level-push", async (req, res) => {
  if (isSyncRunning) {
    return res.status(409).json({
      success: false,
      message: "Sync is already running",
      activeSyncStartedAt
    });
  }

  isSyncRunning = true;
  activeSyncStartedAt = new Date().toISOString();

  try {
    const dryRun =
      String(req.query.dry_run || "").toLowerCase() === "true" ||
      String(req.query.dry_run || "") === "1";

    const activateInventory =
      String(req.query.activate || "true").toLowerCase() !== "false";

    const setTracked =
      String(req.query.tracked || "true").toLowerCase() !== "false";

    const result = await pushStockLevelsToShopify({
      dryRun,
      activateInventory,
      setTracked
    });

    res.json({
      success: true,
      message: dryRun
        ? "Stock level push dry run completed"
        : "Stock levels pushed to Shopify",
      ...result
    });
  } catch (error) {
    console.error("Stock level push error:", error);

    res.status(500).json({
      success: false,
      error: error.message
    });
  } finally {
    isSyncRunning = false;
    activeSyncStartedAt = null;
  }
});

/*
 * The consignment push.
 *
 * Every store with Consignment Sync ticked gets our consignment stock, at
 * the store's own selling price, on the Lojiq location in that store. What
 * we no longer hold goes back to zero on that same location, which is the
 * half the old scenario could not do.
 *
 * Dry by default. Add ?apply=1 to let it write.
 *
 * It borrows the same isSyncRunning latch as the product sync, because both
 * talk to the same stores and the same Shopify budget, and two of them at
 * once would only slow each other down.
 */
/*
 * The consignment push itself.
 *
 * Separated from the route so the nightly clock and the URL run the same
 * thing rather than two things that resemble each other.
 */
async function consignmentInputs() {
  assertEnv();

  const merchants = await fetchActiveMerchants();

  return {
    merchants,

    /*
      Photographs come from the merchants who shoot their own stock, and
      those are looked up by store name, so the whole active list goes in
      rather than only the ones being written to.
    */
    photoSourceMerchants: merchants.map((merchant) => ({
      name: merchant.name,
      storeUrl: merchant.shopifyDomain,
      token: merchant.shopifyToken
    })),

    /*
      The modules in this branch expect a client that hands back the data and
      throws on trouble. shopifyGraphQL already throws; this only peels off
      the envelope.
    */
    graphqlFor: (merchant) => (query, variables) =>
      shopifyGraphQL(merchant, query, variables).then((body) => body.data),

    supabaseUrl: SUPABASE_URL,
    supabaseKey: SUPABASE_SERVICE_ROLE_KEY
  };
}

/*
 * Why a pair did not make it, in words rather than in a key.
 */
const REJECTION_WORDS = {
  margin_too_thin: "de prijs van de winkel laat te weinig marge over",
  no_price_in_store: "de winkel verkoopt dit paar niet",
  no_margin_method_configured: "deze winkel heeft geen margeregel ingevuld",
  no_vat_rate_configured: "deze winkel heeft geen btw-tarief ingevuld"
};

/*
 * The outcome, written back onto the merchant.
 *
 * The numbers existed only in the log, which scrolls. They belong on the row
 * the settings live on, so "how much of our stock does this store actually
 * take" is a column instead of a question.
 *
 * Six writes every half hour, and never on the webhook path - that is the one
 * that has to stay clear of Airtable.
 */
async function recordConsignmentOutcome(results) {
  for (const result of results || []) {
    if (!result?.merchantRecordId || result.skipped || result.error) continue;

    const reasons = Object.entries(result.rejectedReasons || {})
      .sort((a, b) => b[1] - a[1])
      .map(([reason, count]) => `${count}x ${REJECTION_WORDS[reason] || reason}`)
      .join("\n");

    try {
      await updateAirtableRecord(AIRTABLE_MERCHANTS_TABLE_NAME, result.merchantRecordId, {
        "Consignment Listed": Number(result.wanted || 0),
        "Consignment Rejected": Number(result.rejected || 0),
        "Consignment Last Run": new Date().toISOString(),
        "Consignment Detail": reasons || "alles kwam door de poort"
      });
    } catch (error) {
      // Never worth failing a finished run over: the stock is already right.
      console.warn("Could not write the consignment outcome back", {
        merchant: result.merchantName,
        error: error instanceof Error ? error.message : String(error)
      });
    }
  }
}

/*
 * One store, one writer at a time.
 *
 * The half-hourly run and a quick run (quickAdds below) may both want the
 * same store; two at once would each see the page missing and each make
 * one. So every run takes the store's turn first, and a quick run that
 * arrives while the full run is busy in that store waits for that store
 * only - not for the whole pass.
 */
const storeTurns = new Map();

function lockStore(merchant, work) {
  const key = merchant.recordId;
  const before = storeTurns.get(key) || Promise.resolve();
  const run = before.then(work);
  const settled = run.catch(() => {});

  storeTurns.set(key, settled);
  settled.then(() => {
    if (storeTurns.get(key) === settled) storeTurns.delete(key);
  });

  return run;
}

async function pushConsignment({ apply }) {
  const result = await runConsignmentForAll({
    ...(await consignmentInputs()),
    apply,
    lockStore,
    onProgress: (step) => console.log("CONSIGNMENT PUSH", step)
  });

  await recordConsignmentOutcome(result.results);

  return result;
}

/*
 * Pictures onto products that were created before anyone had one.
 *
 * Separate from the push because it is a repair, not the daily work, and
 * because it walks a store's whole catalogue where the push only looks at
 * our own shelf.
 */
async function backfillPhotos({ apply }) {
  return backfillPhotosForAll({ ...(await consignmentInputs()), apply });
}

/*
 * Our consignment stock into every store that asked for it.
 *
 * Every store with Consignment Sync ticked gets our stock, at that store's
 * own selling price, on the Lojiq location inside it. What we no longer hold
 * goes back to zero on that same location.
 *
 * Dry by default. Add ?apply=1 to let it write.
 *
 * It has its own latch rather than sharing the catalogue pass's. They touch
 * different things - this writes to stores, that reads from them - and the
 * pass runs for hours, which would have swallowed every half-hourly push
 * inside it.
 */
app.get("/run-consignment-push", async (req, res) => {
  if (isConsignmentRunning) {
    return res.status(409).json({
      success: false,
      message: "A consignment push is already running"
    });
  }

  const apply = req.query.apply === "1" || req.query.apply === "true";

  isConsignmentRunning = true;

  try {
    const result = await pushConsignment({ apply });

    res.json({
      success: true,
      message: apply ? "Consignment push completed" : "Consignment push dry run completed",
      ...result
    });
  } catch (error) {
    console.error("Consignment push error:", error);

    res.status(500).json({ success: false, error: error.message });
  } finally {
    isConsignmentRunning = false;
  }
});

/* ------------------------------------------------------------------ *
 * Webhooks
 *
 * The nightly pass reads every active product of every store, because
 * deactivation works by absence: a listing is only known to be gone once a
 * full pass has failed to see it. That is the right way to be certain, and
 * it is the wrong way to be current - a price changed at nine in the morning
 * waits until the small hours to reach us.
 *
 * Webhooks are the other half. Shopify tells us the moment a product is
 * created, changed or deleted, and we redo that one product. The full pass
 * stays exactly as it is, as the thing that catches whatever the webhooks
 * missed - a delivery that failed while we were deploying, a change made
 * while the app was uninstalled.
 *
 * Deliberately narrow: one product per call, the same syncOneProduct the
 * nightly pass runs, no second copy of the rule.
 * ------------------------------------------------------------------ */

const WEBHOOK_TOPICS = ["PRODUCTS_CREATE", "PRODUCTS_UPDATE", "PRODUCTS_DELETE"];

/*
  Did this arrive at the address only Shopify was given?

  Compared byte for byte in constant time. A plain === on a secret leaks its
  contents through how long it takes to fail.
*/
function verifyWebhookSecret(given) {
  if (!WEBHOOK_SECRET) return false;

  const a = Buffer.from(String(given || ""), "utf8");
  const b = Buffer.from(WEBHOOK_SECRET, "utf8");

  if (a.length !== b.length) return false;

  return crypto.timingSafeEqual(a, b);
}

/*
  Which of our stores this shop is.

  Only stores that are switched on, so a shop turned off in Merchants stops
  writing here even if its webhook subscriptions outlive the decision.
  Answered from a fresh read rather than a cache, because a token that was
  just replaced has to take effect at once.
*/
/*
 * The merchant list, kept for a minute at a time.
 *
 * FIXED - this read Airtable fresh on every single webhook, with a comment
 * saying a replaced token had to take effect at once. That reasoning holds
 * for one webhook an hour and falls apart at the real rate: SOSU alone sent
 * hundreds of products/update in a burst, each one asking Airtable for the
 * same eleven rows. Airtable allows five requests a second per base, so the
 * reads timed out, the handlers piled up waiting, and the service ran out of
 * memory at 512MB.
 *
 * A minute is short enough that a new token is picked up while you are still
 * looking at the screen, and long enough that a burst of five hundred costs
 * one read instead of five hundred.
 */
const MERCHANT_CACHE_MS = Number(process.env.MERCHANT_CACHE_MS || 60000);

let merchantCache = { at: 0, merchants: [], loading: null };

async function cachedActiveMerchants() {
  if (Date.now() - merchantCache.at < MERCHANT_CACHE_MS) return merchantCache.merchants;

  // One read even when fifty callers arrive at once.
  if (!merchantCache.loading) {
    merchantCache.loading = fetchActiveMerchants()
      .then((merchants) => {
        merchantCache = { at: Date.now(), merchants, loading: null };
        return merchants;
      })
      .catch((error) => {
        merchantCache.loading = null;
        throw error;
      });
  }

  return merchantCache.loading;
}

async function findMerchantByDomain(domain) {
  const wanted = normalizeShopifyDomain(domain);

  if (!wanted) return null;

  const merchants = await cachedActiveMerchants();

  return merchants.find((merchant) => merchant.shopifyDomain === wanted) || null;
}

/*
  The product again, in the shape the rest of this file speaks.

  The webhook payload is the REST shape - option1, inventory_item_id, ids as
  numbers - and mapToSupabaseStoreListing reads the GraphQL one. Translating
  between them would be a second place where the same product is described,
  and those two descriptions would drift. So it is asked again, once, and
  everything downstream sees precisely what the nightly pass sees.
*/
async function fetchOneProduct(merchant, productId) {
  const query = `
    query GetProduct($id: ID!) {
      product(id: $id) {
        id
        legacyResourceId
        title
        handle
        status
        variants(first: 250) {
          edges {
            node {
              id
              legacyResourceId
              title
              sku
              price
              inventoryQuantity
              inventoryItem {
                id
                legacyResourceId
              }
              selectedOptions {
                name
                value
              }
            }
          }
        }
      }
    }
  `;

  const result = await shopifyGraphQL(merchant, query, {
    id: toShopifyGid("Product", productId)
  });

  return result.data?.product || null;
}

/*
  Everything this store has for one Shopify product, switched off.

  Used for a delete, and for an update that turns a product to draft or
  archived - the nightly pass only reads status:active, so from its point of
  view those are gone too. Rows are kept rather than removed, because an
  order that came from one still points at it.
*/
async function deactivateProductListings(merchant, productId) {
  await deactivateCatalogueProducts(merchant, [productId]);

  const { data, error } = await supabase
    .from("store_listings")
    .update({
      status: "inactive",
      updated_at: new Date().toISOString()
    })
    .eq("merchant_record_id", merchant.recordId)
    .eq("shopify_product_id", String(productId))
    .eq("status", "active")
    .select("id");

  if (error) {
    throw new Error(`Supabase webhook deactivate error: ${error.message}`);
  }

  return data?.length || 0;
}

/*
  The work behind one webhook, run after the answer has already gone back.

  Shopify gives five seconds and retries anything slower, so a slow portal
  lookup would otherwise turn one change into eight identical ones.
*/
async function handleProductWebhook({ merchant, topic, productId }) {
  if (!productId) return;

  /*
    A sync id that says where the row came from.

    It is deliberately not a run id. The nightly pass deactivates by "not
    stamped with tonight's id", so a webhook-stamped row is picked up by the
    next full pass and re-stamped - which is correct, since that pass sees it
    anyway. What must never happen is a webhook borrowing a run's id, because
    then a row nobody looked at would look inspected.
  */
  const syncId = `webhook_${new Date().toISOString()}_${merchant.recordId}`;

  /*
    Every topic, delete included, is checked against Shopify before anything
    is switched off.

    A delete used to be taken at its word, which was the one thing a forged
    call could have done damage with: name a product id and its listings go
    dark. Now the answer comes from Shopify with our own token, so a call
    that claims a deletion that did not happen changes nothing.

    It also covers the honest case of a webhook arriving twice, or late,
    after the product came back.
  */
  const product = await fetchOneProduct(merchant, productId);

  /*
    Gone between the webhook and this read, or never visible to our token.
    Treated as a delete, because from here it is indistinguishable from one.
  */
  if (!product) {
    const count = await deactivateProductListings(merchant, productId);

    console.log("WEBHOOK product not readable, treated as gone", {
      merchant: merchant.name,
      productId,
      deactivated: count
    });

    return;
  }

  if (product.status !== "ACTIVE") {
    const count = await deactivateProductListings(merchant, productId);

    console.log("WEBHOOK product no longer active", {
      merchant: merchant.name,
      productId,
      status: product.status,
      deactivated: count
    });

    return;
  }

  /*
    No Airtable at all on this path.

    This used to look the product's risky-match row up first, which is one
    read per webhook. At the rate a busy store sends them that alone
    saturated the base for every other service using it. The nightly pass
    rebuilds those rows anyway.
  */
  const outcome = await syncOneProduct({
    merchant,
    syncId,
    product,
    riskyMap: new Map(),
    skipRiskyMatches: true
  });

  console.log("WEBHOOK product synced", {
    merchant: merchant.name,
    productId,
    topic,
    variants: outcome.variantsCounted,
    rows: outcome.rowsUpserted
  });
}

/*
  The endpoint.

  Answers 200 to anything it recognises, immediately, and does the work
  after. A 500 makes Shopify retry, which for a store whose portal lookup is
  failing means the same product arriving again and again; the log is the
  place to see that, not the retry queue.
*/
/* ------------------------------------------------------------------ *
 * The queue
 *
 * FIXED - every arriving webhook started its own handler immediately, and a
 * handler is four network calls deep: Airtable for the merchant, Airtable for
 * the risky rows, the portal for the style code, Shopify for the product.
 *
 * That is fine one at a time and fatal in a burst. A store that edits five
 * hundred products in a minute put five hundred of those in flight at once,
 * each holding its payload and its half-finished promises in memory, all
 * fighting for the same rate limits. Everything timed out, nothing finished,
 * and the service died at 512MB.
 *
 * So the endpoint now only writes the change down and answers, and one
 * worker walks the list. Two things fall out of that for free.
 *
 * The same product changed five times while it waited is one entry, because
 * the list is keyed by shop and product: only the newest state matters, and
 * it is read back from Shopify anyway.
 *
 * And the queue has a ceiling. Past it the oldest are dropped with a count in
 * the log rather than eating the memory, because the nightly pass reads every
 * store in full and will pick up whatever was lost.
 * ------------------------------------------------------------------ */

const WEBHOOK_QUEUE_MAX = Number(process.env.WEBHOOK_QUEUE_MAX || 5000);

// How long a product must be left alone before its webhook is handled.
const WEBHOOK_SETTLE_MS = Number(process.env.WEBHOOK_SETTLE_MS || 45000);

const webhookQueue = new Map();

/*
 * How many at a time.
 *
 * One was not enough, measured on the real rate: arrivals ran at about 340 a
 * minute and one worker managed 155, so the queue grew two to one and would
 * have started dropping within twenty minutes.
 *
 * Each item is waiting on the network, not on this machine - a style code
 * from the portal, a product from Shopify, a write to Supabase - so four in
 * parallel is four times the work and no more CPU. Deliberately not higher:
 * the point of a queue is to have a ceiling, and Airtable is no longer on
 * this path so the only limits left are per-store ones that spread out by
 * themselves.
 */
const WEBHOOK_WORKERS = Number(process.env.WEBHOOK_WORKERS || 4);

let webhookWorkers = 0;

// Webhooks received per shop and topic since the process started, so a
// flood can be traced to the store sending it.
const webhookArrivals = new Map();

/*
 * What a product looked like last time we synced it, as far as we care.
 *
 * Shopify sends products/update for every change, a price included, and some
 * stores run apps that touch prices all day: on 05-10-2026 DripOrDrop sent
 * 26,000 in two hours, APLUG 7,800, ALC 5,200. store_listings holds none of
 * what a price change touches except the price itself, so a full sync - a
 * product read from Shopify, a SKU lookup, an upsert - was spent on each.
 *
 * The fingerprint is the title, the status and per variant its id, SKU and
 * title. When a webhook's payload matches the last one we synced, only the
 * prices can have moved, and those come straight out of the payload into a
 * buffer that is written in bulk. Kept as a short hash per product, so a
 * store of fifty thousand products costs a few megabytes.
 *
 * Unknown after a restart, so the first webhook per product does a full sync
 * once and fills it in.
 */
const productFingerprints = new Map();

function productFingerprint(payload) {
  const variants = (payload?.variants || [])
    .map((variant) => [String(variant.id), String(variant.sku || ""), String(variant.title || "")])
    .sort((a, b) => a[0].localeCompare(b[0]));

  return crypto
    .createHash("sha1")
    .update(JSON.stringify([String(payload?.status || ""), String(payload?.title || ""), variants]))
    .digest("base64");
}

/*
 * Prices waiting to be written, newest per variant, flushed every few
 * seconds in one call per store through set_store_prices.
 */
const priceBuffer = new Map();
const PRICE_FLUSH_MS = Number(process.env.PRICE_FLUSH_MS || 5000);
let pricesWritten = 0;
let priceFlushFailed = 0;

function bufferPrices(shop, payload) {
  for (const variant of payload?.variants || []) {
    const price = Number(variant.price);

    if (!(price > 0) || !variant.id) continue;

    priceBuffer.set(`${shop}|${variant.id}`, {
      shop,
      productId: String(payload.id),
      variantId: String(variant.id),
      price
    });
  }
}

async function flushPriceBuffer() {
  if (!priceBuffer.size) return;

  const entries = [...priceBuffer.values()];
  priceBuffer.clear();

  const byShop = new Map();

  for (const entry of entries) {
    if (!byShop.has(entry.shop)) byShop.set(entry.shop, []);
    byShop.get(entry.shop).push(entry);
  }

  for (const [shop, list] of byShop) {
    try {
      const merchant = await findMerchantByDomain(shop);

      if (!merchant) continue;

      for (const chunk of chunkArray(list, 500)) {
        const { data, error } = await supabase.rpc("set_store_prices", {
          rows: chunk.map((entry) => ({
            merchant_record_id: merchant.recordId,
            product_id: entry.productId,
            variant_id: entry.variantId,
            price: entry.price
          }))
        });

        if (error) throw new Error(error.message);

        pricesWritten += Number(data) || 0;
      }
    } catch (error) {
      priceFlushFailed += 1;
      console.error("Price flush failed", { shop, prices: list.length, error: error.message });
    }
  }
}

setInterval(() => {
  flushPriceBuffer().catch((error) => console.error("Price flush crashed", error.message));
}, PRICE_FLUSH_MS);
let webhookDropped = 0;
let webhookDone = 0;
let webhookPriceOnly = 0;
let webhookFailed = 0;

async function drainWebhookQueue() {
  if (webhookWorkers >= WEBHOOK_WORKERS) return;

  webhookWorkers += 1;

  try {
    while (webhookQueue.size) {
      const [key, item] = webhookQueue.entries().next().value;

      /*
       * Let a product settle before reading it.
       *
       * A store editing a product, or our own push setting its prices and
       * stock, sends several webhooks for it within seconds. A re-sent one
       * moves to the back with a fresh time, so waiting until the oldest is
       * WEBHOOK_SETTLE_MS old turns a burst into one read of the end state.
       */
      const wait = (item.queuedAt || 0) + WEBHOOK_SETTLE_MS - Date.now();

      if (wait > 0) {
        await sleep(Math.min(wait, 5000));
        continue;
      }

      webhookQueue.delete(key);

      try {
        const merchant = await findMerchantByDomain(item.shop);

        if (!merchant) {
          console.warn("WEBHOOK for a shop we do not sync", { shop: item.shop, topic: item.topic });
          continue;
        }

        await handleProductWebhook({ merchant, topic: item.topic, productId: item.productId });

        if (item.fingerprint) productFingerprints.set(key, item.fingerprint);

        webhookDone += 1;
      } catch (error) {
        webhookFailed += 1;

        console.error("WEBHOOK failed", {
          shop: item.shop,
          topic: item.topic,
          productId: item.productId,
          waiting: webhookQueue.size,
          error: error instanceof Error ? error.message : String(error)
        });
      }
    }
  } finally {
    webhookWorkers -= 1;
  }
}

app.post("/webhooks/shopify/products/:secret", (req, res) => {
  if (!verifyWebhookSecret(req.params.secret)) {
    console.warn("WEBHOOK rejected: wrong address", {
      shop: req.get("X-Shopify-Shop-Domain") || "",
      topic: req.get("X-Shopify-Topic") || "",
      configured: Boolean(WEBHOOK_SECRET)
    });

    return res.status(401).send("unauthorized");
  }

  const shop = req.get("X-Shopify-Shop-Domain") || "";
  const topic = req.get("X-Shopify-Topic") || "";
  const payload = req.body;
  const productId = String(payload?.id || "");

  res.status(200).send("ok");

  if (!productId) return;

  /*
    Only the shop, the topic and the number are kept.

    Never the payload. A Shopify product message runs to tens of kilobytes
    and the handler reads the product back from Shopify anyway, so holding
    five thousand of them would be hundreds of megabytes of something nobody
    looks at - which is how the service died in the first place.

    Only the newest state of a product is kept. Re-adding it also moves it to
    the back of the list, which is right: a product still being edited should
    not be read while the editing is going on.
  */
  const key = `${shop}|${productId}`;

  const arrivalKey = `${shop} ${topic}`;
  webhookArrivals.set(arrivalKey, (webhookArrivals.get(arrivalKey) || 0) + 1);

  /*
   * Nothing we track changed: take the prices and stop here. A delete has no
   * variants to compare, so it always goes the full way.
   */
  let fingerprint = null;

  if (!/delete/i.test(topic) && Array.isArray(payload?.variants)) {
    fingerprint = productFingerprint(payload);

    if (productFingerprints.get(key) === fingerprint) {
      bufferPrices(shop, payload);
      webhookPriceOnly += 1;
      return;
    }
  } else {
    productFingerprints.delete(key);
  }

  webhookQueue.delete(key);
  webhookQueue.set(key, { shop, topic, productId, fingerprint, queuedAt: Date.now() });

  while (webhookQueue.size > WEBHOOK_QUEUE_MAX) {
    const oldest = webhookQueue.keys().next().value;

    webhookQueue.delete(oldest);
    webhookDropped += 1;

    if (webhookDropped % 250 === 1) {
      console.warn("WEBHOOK queue full, dropping the oldest", {
        max: WEBHOOK_QUEUE_MAX,
        droppedSoFar: webhookDropped,
        note: "the nightly catalogue pass reads every store in full and will catch these"
      });
    }
  }

  // Start another while there is room; a running worker picks up the rest.
  while (webhookWorkers < WEBHOOK_WORKERS && webhookQueue.size > webhookWorkers) {
    drainWebhookQueue();
  }
});

/*
 * What the queue is doing, for when the log is a wall of noise.
 */
app.get("/webhooks/status", (_req, res) => {
  res.json({
    waiting: webhookQueue.size,
    workers: webhookWorkers,
    workerMax: WEBHOOK_WORKERS,
    done: webhookDone,
    failed: webhookFailed,
    dropped: webhookDropped,
    priceOnly: webhookPriceOnly,
    pricesWaiting: priceBuffer.size,
    pricesWritten,
    priceFlushFailed,
    fingerprints: productFingerprints.size,
    queueMax: WEBHOOK_QUEUE_MAX,
    arrivals: Object.fromEntries(
      [...webhookArrivals.entries()].sort((a, b) => b[1] - a[1]).slice(0, 15)
    ),
    merchantCacheAgeMs: merchantCache.at ? Date.now() - merchantCache.at : null
  });
});

/*
  Tell the stores where to send them.

  Run once per store, and again whenever the address changes. Shopify treats
  the same topic and address as one subscription, so running it twice does
  not make two.
*/
async function registerWebhooksForMerchant(merchant) {
  const address = `${WEBHOOK_BASE_URL}/webhooks/shopify/products/${WEBHOOK_SECRET}`;

  const existing = await shopifyGraphQL(
    merchant,
    `query {
       webhookSubscriptions(first: 50) {
         nodes {
           id
           topic
           endpoint {
             __typename
             ... on WebhookHttpEndpoint { callbackUrl }
           }
         }
       }
     }`
  );

  const already = new Set(
    (existing.data?.webhookSubscriptions?.nodes || [])
      .filter((node) => node.endpoint?.callbackUrl === address)
      .map((node) => node.topic)
  );

  const added = [];
  const problems = [];

  for (const topic of WEBHOOK_TOPICS) {
    if (already.has(topic)) continue;

    const result = await shopifyGraphQL(
      merchant,
      `mutation Subscribe($topic: WebhookSubscriptionTopic!, $url: URL!) {
         webhookSubscriptionCreate(
           topic: $topic
           webhookSubscription: { callbackUrl: $url, format: JSON }
         ) {
           webhookSubscription { id }
           userErrors { field message }
         }
       }`,
      { topic, url: address }
    );

    const errors = result.data?.webhookSubscriptionCreate?.userErrors || [];

    if (errors.length) {
      problems.push({ topic, error: errors.map((e) => e.message).join("; ") });
      continue;
    }

    added.push(topic);
  }

  return {
    merchantName: merchant.name,
    address,
    alreadyThere: [...already],
    added,
    problems
  };
}

app.get("/register-webhooks", async (_req, res) => {
  if (!WEBHOOK_BASE_URL) {
    return res.status(400).json({
      success: false,
      error: "WEBHOOK_BASE_URL is not set, so there is no address to register."
    });
  }

  if (!WEBHOOK_SECRET) {
    return res.status(400).json({
      success: false,
      error: "WEBHOOK_SECRET is not set, so arriving webhooks could not be told apart from anyone else's."
    });
  }

  try {
    const merchants = await fetchActiveMerchants();
    const results = [];

    for (const merchant of merchants) {
      try {
        results.push(await registerWebhooksForMerchant(merchant));
      } catch (error) {
        results.push({
          merchantName: merchant.name,
          error: error instanceof Error ? error.message : String(error)
        });
      }
    }

    /*
      The address is deliberately not echoed back. It carries the secret, and
      an answer gets pasted into a chat window without thinking twice.
    */
    res.json({ success: true, results: results.map(({ address, ...rest }) => rest) });
  } catch (error) {
    res.status(500).json({ success: false, error: error.message });
  }
});

/* ------------------------------------------------------------------ *
 * The clock
 *
 * Two jobs on two very different rhythms, and the reason they differ is
 * worth writing down.
 *
 * The consignment push is small and urgent. Stock moves all day: a consignor
 * withdraws a pair, somebody else sends one in, a sale takes one away. Each
 * round is two reads per store and a handful of writes, so it can afford to
 * run every half hour, and the cost of being late is a pair for sale that we
 * do not have.
 *
 * The catalogue pass is enormous and patient. It reads every active product
 * of a store because deactivation works by absence, and at the measured pace
 * the ten active stores are a day's work rather than a night's. So it runs
 * at night, takes the stores it has not seen for longest, and stops when its
 * budget is spent. The webhooks carry the hours in between, which is what
 * makes that acceptable: a store tells us about a change as it happens, and
 * this pass is the reconciliation that catches what a delivery missed.
 *
 * Nothing here starts unless SYNC_CRON_ENABLED is true, and the push writes
 * nothing unless CONSIGNMENT_APPLY is true. Deploying this changes nothing
 * on its own, which is the point: the schedules can be watched running dry
 * against real stores before anything is allowed to touch them.
 * ------------------------------------------------------------------ */

const CRON_ENABLED = String(process.env.SYNC_CRON_ENABLED || "").toLowerCase() === "true";

const CONSIGNMENT_APPLY =
  String(process.env.CONSIGNMENT_APPLY || "").toLowerCase() === "true";

/*
 * How long a night's catalogue pass may take.
 *
 * Only checked before starting another store, never in the middle of one: a
 * store read halfway would have everything it did not reach marked inactive.
 * So the real end time is this plus however long the last store takes.
 */
const PRODUCT_BUDGET_MINUTES = Number(process.env.PRODUCT_SYNC_BUDGET_MINUTES || 300);

/* ------------------------------------------------------------------ *
 * Autopricing
 * ------------------------------------------------------------------ */

const AUTOPRICE_SECRET = process.env.AUTOPRICE_SECRET || "";
const AUTOPRICE_DISCORD_WEBHOOK = process.env.AUTOPRICE_DISCORD_WEBHOOK || "";

const autopriceDb = () =>
  marketDb({ supabaseUrl: process.env.SUPABASE_URL, supabaseKey: process.env.SUPABASE_SERVICE_ROLE_KEY });

async function autopriceAlert(message) {
  console.log("AUTOPRICE ALERT " + message);

  if (!AUTOPRICE_DISCORD_WEBHOOK) return;

  await fetch(AUTOPRICE_DISCORD_WEBHOOK, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ content: "Autopricing: " + message })
  }).catch(() => null);
}

async function refreshWoovinCandidatePrices() {
  const db = marketDb({ supabaseUrl: process.env.SUPABASE_URL, supabaseKey: process.env.SUPABASE_SERVICE_ROLE_KEY });
  const rows = await db.select("woovin_sourcing_candidates", "select=sku&order=rank.asc");
  const skus = [...new Set(rows.map((r) => String(r.sku || "").trim().toUpperCase()).filter(Boolean))];

  if (!skus.length) return { skipped: "no Woovin candidates" };

  const dewuFee = await readDewuFee({ airtableToken: process.env.AIRTABLE_TOKEN, airtableBaseId: process.env.AIRTABLE_BASE_ID });

  return refreshMarketPrices(skus, { db, dewuFee, log: console });
}

const onlySkusGiven = (skus) => String(skus || "").split(",").some((s) => s.trim());

async function autopriceAll({ onlyClientId = "", skus = "", apply = true } = {}) {
  /*
    The switch is Price Sync? in Merchants: a store where we set the prices
    also gets prices for the sizes it does not hold. A client id from the
    jobs endpoint narrows it to that one store, but never adds a store that
    has Price Sync off.
  */
  const active = await fetchActiveMerchants();
  /*
    Or Autopricing? in Merchants: the store takes autopricing with its own
    margins, whatever Price Sync? says. Its margins live in
    autoprice_settings; a store ticked for the first time gets a row there
    with its own Lojiq margins from Merchants turned into autopricing bands
    (startBands), which it then changes in the portal. A store that already
    has a row - SNEAKEREGEER with the margins it gave us - keeps it. Unticking keeps the row, so the margins are still there when
    it is ticked again.
  */
  const ticked = active.filter((m) => Boolean(m.fields["Autopricing?"]));

  if (ticked.length) {
    const rows = ticked
      .map((m) => ({ merchant_record_id: m.recordId, margin_bands: startBands(m.fields) }))
      .filter((r) => r.margin_bands.length);

    if (rows.length < ticked.length) {
      console.error("AUTOPRICE no Lojiq margins to start from for " +
        ticked.filter((m) => !rows.some((r) => r.merchant_record_id === m.recordId)).map((m) => m.name).join(", "));
    }

    await autopriceDb().insertNew("autoprice_settings", rows, "merchant_record_id").catch((error) => console.error("AUTOPRICE could not create margin rows:", error.message));
  }

  /*
    And a store with margins of its own from the Pricing tab: free
    autopricing products, or margins saved for its Lojiq Stock. The portal
    makes that row; nothing here ticks anything.
  */
  const withOwnMargins = new Set(
    (await autopriceDb().select("autoprice_settings", "select=merchant_record_id&margin_bands=neq.[]").catch(() => []))
      .map((r) => r.merchant_record_id)
  );

  const merchants = active.filter((m) =>
    (Boolean(m.fields["Price Sync?"]) || Boolean(m.fields["Autopricing?"]) || withOwnMargins.has(m.recordId)) &&
    (!onlyClientId || m.fields["Client ID"] === onlyClientId)
  );

  if (!merchants.length) return { skipped: "no active store with Price Sync? or Autopricing? on" };
  const results = [];

  for (const m of merchants) {
    /*
      skus narrows a run to a few style codes (comma separated), for trying
      the Standard writer on a handful of pages first. apply=false then shows
      what it would write.
    */
    const onlySkus = String(skus || "").split(",").map((s) => s.trim()).filter(Boolean);

    results.push(await autopriceMerchant({
      merchant: { ...m.fields, "Record ID": m.recordId },
      onlySkus: onlySkus.length ? onlySkus : null,
      graphql: (query, variables) => shopifyGraphQL(m, query, variables).then((body) => body.data),
      apply,
      // For pages built for pairs nobody holds yet (standardPages.js).
      photoSources: photoSources(active.map((x) => ({ name: x.name, storeUrl: x.shopifyDomain, token: x.shopifyToken })))
    }));
  }

  /*
    The preview for stores on the free autopricing: their whole catalogue
    priced for the portal, nothing to Shopify (autopricePreview.js). Skipped
    when the run is narrowed to a few style codes.
  */
  if (!onlySkusGiven(skus)) {
    for (const m of active.filter((x) => !onlyClientId || x.fields["Client ID"] === onlyClientId)) {
      try {
        const preview = await previewMerchant({ db: autopriceDb(), merchant: { ...m.fields, "Record ID": m.recordId } });
        if (preview) results.push({ preview });
      } catch (error) {
        console.error("AUTOPRICE PREVIEW failed for " + m.name + ":", error.message);
      }
    }
  }

  /*
    The watchdog. The Pro reads come from a browser on the VPS, and when it
    is logged out or stuck nothing here would otherwise notice: prices fall
    back to the dearer API stand-in and nobody knows why.
  */
  const [latest] = await autopriceDb().select(
    "market_products", "select=pro_checked_at&pro_checked_at=not.is.null&order=pro_checked_at.desc&limit=1"
  ).catch(() => []);

  const hours = latest ? (Date.now() - new Date(latest.pro_checked_at)) / 3600000 : null;

  if (hours === null || hours > 3) {
    await autopriceAlert(
      hours === null
        ? "the StockX Pro extension has not sent a single price yet."
        : `no StockX Pro price for ${Math.round(hours)} hours. Is the browser on the VPS still logged in?`
    );
  }

  return results;
}

function autopriceAuthorized(req) {
  return AUTOPRICE_SECRET && String(req.headers["x-autoprice-secret"] || "") === AUTOPRICE_SECRET;
}

/*
 * A pause range in ms from an env value "min-max", handed to the extension
 * with its work so the pace can be changed on Render without reloading the
 * extension on the VPS. Empty or malformed = the extension's own default.
 */
function pauseFromEnv(name) {
  const [min, max] = String(process.env[name] || "").split("-").map(Number);

  return min >= 0 && max >= min ? [min, max] : undefined;
}

// How many products one request may hand out; the extension asks for ?n=.
function batchSize(req) {
  const n = Math.floor(Number(req.query?.n));

  return n >= 1 ? Math.min(n, 50) : null;
}

/*
 * The extension asks which products to read next on StockX Pro.
 *
 * Longest-unread first, over every style in market_products. Without ?n= it
 * answers one product in the old shape, for extensions before v1.3. With
 * ?n= it hands out a batch: the extension reads them one by one, posts as
 * it goes and asks again only when every post of the batch has landed, so
 * no product is handed out twice.
 */
app.get("/autoprice/pro-next", async (req, res) => {
  if (!autopriceAuthorized(req)) return res.status(401).json({ error: "Unauthorized" });

  try {
    const db = autopriceDb();
    const n = batchSize(req);
    const minHours = Number(process.env.AUTOPRICE_PRO_EVERY_HOURS || 20);
    const cutoff = new Date(Date.now() - minHours * 3600000).toISOString();
    const rows = await db.select(
      "market_products",
      "select=sku,stockx_product_id,goat_slug,pro_checked_at&stockx_product_id=not.is.null" +
        "&or=(pro_checked_at.is.null,pro_checked_at.lt.%22" + encodeURIComponent(cutoff) + "%22)" +
        "&order=pro_checked_at.asc.nullsfirst&limit=" + (n || 1)
    );

    const pauseMs = pauseFromEnv("AUTOPRICE_PRO_PAUSE_MS");

    if (!rows.length) return res.json({ idle: true });

    if (!n) {
      return res.json({ sku: rows[0].sku, productId: rows[0].stockx_product_id, goatSlug: rows[0].goat_slug || null, pauseMs });
    }

    res.json({ items: rows.map((r) => ({ sku: r.sku, productId: r.stockx_product_id })), pauseMs });
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

/*
 * The extension asks which products to read next on goat.com.
 *
 * Its own queue since v1.3, run next to the Pro reads instead of after each
 * one: GOAT is a source for every store and for Woovin, so it is never
 * skipped, it just no longer holds the Pro reads up. Only products with a
 * StockX size list, since GOAT's US sizes are turned into EU through it.
 * How often: AUTOPRICE_GOAT_EVERY_HOURS, else the same as Pro.
 */
app.get("/autoprice/goat-next", async (req, res) => {
  if (!autopriceAuthorized(req)) return res.status(401).json({ error: "Unauthorized" });

  try {
    const db = autopriceDb();
    const n = batchSize(req) || 1;
    const minHours = Number(process.env.AUTOPRICE_GOAT_EVERY_HOURS || process.env.AUTOPRICE_PRO_EVERY_HOURS || 20);
    const cutoff = new Date(Date.now() - minHours * 3600000).toISOString();
    const rows = await db.select(
      "market_products",
      "select=sku,goat_slug,goat_checked_at&stockx_sizes=not.is.null" +
        "&or=(goat_checked_at.is.null,goat_checked_at.lt.%22" + encodeURIComponent(cutoff) + "%22)" +
        "&order=goat_checked_at.asc.nullsfirst&limit=" + n
    );

    res.json(rows.length
      ? { items: rows.map((r) => ({ sku: r.sku, goatSlug: r.goat_slug || null })), pauseMs: pauseFromEnv("AUTOPRICE_GOAT_PAUSE_MS") }
      : { idle: true });
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

/*
 * What the extension read: { sku, sizes: { "42.5": { total, buyNow, asks } } }.
 * { sku, failed: true } is a read that went wrong: old prices stay.
 */
app.post("/autoprice/stockx-pro", async (req, res) => {
  if (!autopriceAuthorized(req)) return res.status(401).json({ error: "Unauthorized" });

  try {
    const stored = await storeProPrices({ db: autopriceDb(), sku: req.body?.sku, sizes: req.body?.sizes, failed: req.body?.failed === true });
    res.json({ ok: true, stored });
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

/*
 * What the extension read on goat.com: { sku, slug, sizes: [{ us, cents }] }.
 * Empty sizes = not on GOAT; { sku, failed: true } = the read went wrong.
 */
app.post("/autoprice/goat", async (req, res) => {
  if (!autopriceAuthorized(req)) return res.status(401).json({ error: "Unauthorized" });

  try {
    const result = await storeGoatPrices({
      db: autopriceDb(), sku: req.body?.sku, slug: req.body?.slug, sizes: req.body?.sizes, failed: req.body?.failed === true
    });
    res.json({ ok: true, ...result });
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// The extension saying it is logged out or stuck.
app.post("/autoprice/alert", async (req, res) => {
  if (!autopriceAuthorized(req)) return res.status(401).json({ error: "Unauthorized" });

  await autopriceAlert(String(req.body?.message || "the extension reported a problem").slice(0, 500));
  res.json({ ok: true });
});

/*
 * Descriptions and SEO text for the active products that have none.
 *
 * Only for the stores named in DESCRIPTION_CLIENTS (Client IDs from
 * Merchants), and dry unless DESCRIPTION_APPLY is true. A store's own text is
 * never replaced: only an empty description, and only empty SEO fields.
 *
 * The stores in DESCRIPTION_DUTCH_CLIENTS also get the Dutch translation, in
 * the same run so a new product never sits on /nl in English for long.
 */
const DUTCH_CLIENTS = String(process.env.DESCRIPTION_DUTCH_CLIENTS ?? "CL-00031")
  .split(",")
  .map((id) => id.trim())
  .filter(Boolean);

const DESCRIPTION_APPLY = String(process.env.DESCRIPTION_APPLY || "").toLowerCase() === "true";

async function describeAll({ onlyClientId = "", apply = DESCRIPTION_APPLY } = {}) {
  const wanted = String(process.env.DESCRIPTION_CLIENTS || "")
    .split(",")
    .map((id) => id.trim())
    .filter(Boolean);

  const merchants = (await fetchActiveMerchants()).filter(
    (m) => wanted.includes(m.fields["Client ID"]) && (!onlyClientId || m.fields["Client ID"] === onlyClientId)
  );

  if (!merchants.length) return { skipped: "no active store in DESCRIPTION_CLIENTS" };

  const writer = process.env.ANTHROPIC_API_KEY ? createDescriptionWriter() : null;
  const reports = [];

  for (const merchant of merchants) {
    const graphql = async (query, variables) => (await shopifyGraphQL(merchant, query, variables)).data;
    const report = await describeStore({
      graphql,
      storeName: merchant.name,
      apply,
      writer
    });

    console.log(
      `DESCRIPTIONS ${merchant.name}: ${report.blank} blank, ${report.fromLibrary.length} from library, ` +
        `${report.written.length} written, ${report.skipped.length} skipped, ${report.failed.length} failed` +
        (report.cost ? `, ~$${report.cost.usd}` : "") +
        (apply ? "" : " (dry)")
    );
    for (const f of report.failed) console.warn("DESCRIPTION FAILED", merchant.name, f.handle, f.reason);

    if (DUTCH_CLIENTS.includes(merchant.fields["Client ID"])) {
      // The English texts above are already saved; a problem here must not hide them.
      report.dutch = await translateStore({
        graphql,
        storeName: merchant.name,
        apply,
        writer: process.env.ANTHROPIC_API_KEY ? createDutchWriter() : null
      }).catch((error) => ({ status: error.message, missing: 0, written: [], skipped: [], failed: [] }));

      const { dutch } = report;
      console.log(
        `DESCRIPTIONS NL ${merchant.name}: ${dutch.missing} missing or outdated, ${dutch.written.length} written, ` +
          `${dutch.failed.length} failed` +
          (dutch.cost ? `, ~$${dutch.cost.usd}` : "") +
          (dutch.status ? ` - ${dutch.status}` : "") +
          (apply ? "" : " (dry)")
      );
      for (const f of dutch.failed) console.warn("DESCRIPTION NL FAILED", merchant.name, f.handle, f.reason);
    }

    reports.push(report);
  }

  return reports;
}

/*
 * The storefront's order (storefrontOrder.js): new pages get a model, and
 * the listed collections are put back in order by sales score. Only the
 * stores in STOREFRONT_CLIENTS; it never removes or unpublishes anything.
 */
const STOREFRONT_COLLECTIONS =
  process.env.STOREFRONT_COLLECTIONS ||
  "adidas,nike,jordan,nike-jordan,new-balance,asics,maison-mihara-yasuhiro,fear-of-god,ugg,salomon,shoes,clothing,air-max";

async function storefrontScores() {
  const scores = new Map();
  for (let from = 0; ; from += 1000) {
    const { data, error } = await supabase
      .from("storefront_scores")
      .select("sku, score")
      .order("sku")
      .range(from, from + 999);
    if (error) throw new Error("storefront_scores: " + error.message);
    for (const r of data) scores.set(String(r.sku).trim().toUpperCase(), Number(r.score) || 0);
    if (data.length < 1000) return scores;
  }
}

async function storefrontAll({ onlyClientId = "", apply = process.env.STOREFRONT_APPLY !== "false" } = {}) {
  const wanted = String(process.env.STOREFRONT_CLIENTS || "CL-00031").split(",").map((id) => id.trim()).filter(Boolean);
  const merchants = (await fetchActiveMerchants()).filter(
    (m) => wanted.includes(m.fields["Client ID"]) && (!onlyClientId || m.fields["Client ID"] === onlyClientId)
  );

  if (!merchants.length) return { skipped: "no active store in STOREFRONT_CLIENTS" };

  const scores = await storefrontScores();
  const handles = STOREFRONT_COLLECTIONS.split(",").map((h) => h.trim()).filter(Boolean);
  const reports = [];

  for (const merchant of merchants) {
    const graphql = async (query, variables) => (await shopifyGraphQL(merchant, query, variables)).data;
    const models = await fillModels({ graphql, apply });
    // Own sales first; a store whose app cannot read orders still gets sorted.
    const sold = await soldUnits({ graphql }).catch((e) => {
      console.log(`STOREFRONT ${merchant.name}: no own sales (${e.message})`);
      return new Map();
    });
    const order = await sortCollections({ graphql, handles, scores, sold, apply });

    console.log(
      `STOREFRONT ${merchant.name}: ${models.set} models set, ${models.unknown.length} unknown` +
        `, collections moved: ${order.map((o) => `${o.handle} ${o.moved ?? o.skipped}`).join(", ")}` +
        (apply ? "" : " (dry)")
    );
    if (models.unknown.length) console.log("STOREFRONT no model for:", models.unknown.slice(0, 20).join(" | "));

    reports.push({ store: merchant.name, models, order });
  }

  return reports;
}

/*
 * What sells across the network, weekly (trends.js): scores into
 * storefront_scores, and for the stores in TRENDS_CLIENTS a list of shoes
 * and clothing to add (Your Shelf > Suggested). A store with "Trend Auto
 * Add?" on in Merchants gets them chosen straight away. Never removes.
 */
const TRENDS_AUTO_FIELD = process.env.TRENDS_AUTO_FIELD || "Trend Auto Add?";
const TRENDS_PORTAL_URL = process.env.TRENDS_PORTAL_URL || "https://portal.lojiq.io/portal/listings";

async function trendsNotify(store, suggestions, auto) {
  const NL = String.fromCharCode(10);
  const hook = process.env.TRENDS_DISCORD_WEBHOOK || "";
  if (!hook || !suggestions.length) return;

  const lines = suggestions.slice(0, 15).map((s) =>
    `- ${s.name || s.sku} (${s.sku}) - score ${s.score}` + (s.fast_sizes ? " - 48h" : "") + (s.lojiq_price ? ` - from EUR ${Math.round(s.lojiq_price)}` : "")
  );

  const content = (
    `**${store.name}: ${suggestions.length} trending ${suggestions.length === 1 ? "product" : "products"} not on the shelf yet**` +
    (auto ? " (Trend Auto Add? is on: all added)" : "") + NL +
    lines.join(NL) + (suggestions.length > 15 ? `${NL}...and ${suggestions.length - 15} more` : "") +
    `${NL}Review and add: ${TRENDS_PORTAL_URL} (tab Suggested)`
  ).slice(0, 1990);

  await fetch(hook, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ content }) });
}

async function trendsAll({ onlyClientId = "", apply = process.env.TRENDS_APPLY !== "false" } = {}) {
  const wanted = String(process.env.TRENDS_CLIENTS || "CL-00031").split(",").map((id) => id.trim()).filter(Boolean);
  const merchants = (await fetchActiveMerchants()).filter(
    (m) => wanted.includes(m.fields["Client ID"]) && (!onlyClientId || m.fields["Client ID"] === onlyClientId)
  );

  const result = await runTrends({
    airtable: (table, formula, fields) => fetchAllAirtableRecords(table, formula, fields),
    db: supabaseRest({ url: SUPABASE_URL, key: SUPABASE_SERVICE_ROLE_KEY }),
    stores: merchants.map((m) => ({
      recordId: m.recordId,
      name: m.name,
      autoAdd: Boolean(m.fields[TRENDS_AUTO_FIELD]),
      graphql: async (query, variables) => (await shopifyGraphQL(m, query, variables)).data
    })),
    // Sales of the stores we suggest for do not count towards their own list, nor the test store.
    skipChannels: String(process.env.TRENDS_SKIP_STORES || "UNION Amsterdam,Test Store Auto-Supply").split(",").map((s) => s.trim()).filter(Boolean),
    apply,
    apiVersion: SHOPIFY_API_VERSION,
    notify: trendsNotify
  });

  console.log(`TRENDS done: ${result.rows} rows, ${result.scored} styles scored, ${result.kept} written as ${result.source}` + (apply ? "" : " (dry)"));
  return result;
}

/*
 * Barcodes (EAN/GTIN) onto every variant that has none, for the stores in
 * BARCODE_STORES (barcodes.js). Dry unless BARCODE_APPLY is true or the
 * manual run says apply=true. Only empty barcodes are filled.
 */
const BARCODE_APPLY = String(process.env.BARCODE_APPLY || "").toLowerCase() === "true";
const BARCODE_STOCKX_PER_RUN = Number(process.env.BARCODE_STOCKX_PER_RUN || 150);

async function barcodesAll({ onlyClientId = "", apply = BARCODE_APPLY } = {}) {
  const merchants = (await fetchActiveMerchants()).filter(
    (m) => barcodesOn(m) && (!onlyClientId || m.fields["Client ID"] === onlyClientId || m.recordId === onlyClientId)
  );

  if (!merchants.length) return { skipped: "no active store in BARCODE_STORES" };

  const db = supabaseBarcodeDb({ supabaseUrl: SUPABASE_URL, supabaseKey: SUPABASE_SERVICE_ROLE_KEY });
  const stockx = createStockxClient();
  const reports = [];

  for (const merchant of merchants) {
    try {
      const report = await backfillStoreBarcodes({
        graphql: async (query, variables) => (await shopifyGraphQL(merchant, query, variables)).data,
        db,
        stockx,
        apply,
        maxStockx: BARCODE_STOCKX_PER_RUN,
        storeName: merchant.name
      });

      console.log("BARCODES " + JSON.stringify({ ...report, missingSample: undefined, failed: report.failed.slice(0, 10) }));
      reports.push(report);
    } catch (error) {
      console.error("BARCODES FAILED", { merchant: merchant.name, error: error.message });
      reports.push({ store: merchant.name, error: error.message });
    }
  }

  return reports;
}

const JOBS = {
  consignment: {
    schedule: process.env.CRON_CONSIGNMENT || "*/30 * * * *",
    what: "our consignment stock into every store that asked for it",
    run: () => pushConsignment({ apply: CONSIGNMENT_APPLY })
  },

  photos: {
    /*
      Weekly, at an hour nothing else runs. A picture appearing for a pair
      nobody had is rare, and the library already re-asks for those daily by
      itself - this only hangs what it found onto the products that are
      still blank.
    */
    schedule: process.env.CRON_PHOTOS || "0 5 * * 1",
    what: "pictures onto products that were created without any",
    run: () => backfillPhotos({ apply: CONSIGNMENT_APPLY })
  },

  autoprice: {
    /*
      Prices for the sizes a store does not hold, from the cheapest sourcing
      platform plus the store's own margin. Only stores with Price Sync? on
      in Merchants take part, and for now it writes nothing but
      autoprice_listings: Shopify comes once the numbers have been checked.
    */
    schedule: process.env.CRON_AUTOPRICE || "20 */6 * * *",
    what: "autopricing for the stores with Price Sync? on; Standard variants on Shopify where Express Option? is on",
    run: ({ client, skus, apply } = {}) =>
      autopriceAll({ onlyClientId: client || "", skus: skus || "", apply: String(apply ?? "true") !== "false" })
  },

  supplierNetwork: {
    /*
      What the stores with Supplier Network? on can sell in 2-6 working days
      and what they pay for it (supplierNetwork.js). Prices only; the
      consignment run puts them in the shop. With apply=false any store can
      be tried, the switch on or off.
    */
    schedule: process.env.CRON_SUPPLIER_NETWORK || "5 1-23/3 * * *",
    what: "the supplier network's sizes and prices",
    run: async ({ client, skus, apply } = {}) => {
      const write = String(apply ?? "true") !== "false";
      const stores = (await fetchActiveMerchants()).filter((m) =>
        (!client || m.fields["Client ID"] === client) && (networkOn(m.fields) || (client && !write)));
      const results = [];

      for (const m of stores) {
        try {
          const drafted = await draftStore({ env: process.env, clientId: m.fields["Client ID"] }).load();
          const { rows, ...report } = await priceNetwork({
            db: autopriceDb(),
            merchantId: m.recordId,
            onlySkus: onlySkusGiven(skus) ? String(skus).split(",").filter((s) => s.trim()) : null,
            // Pages this put on draft are priced as well, or they could never come back.
            extraSkus: Object.values(drafted.drafted || {}).map((p) => p.sku),
            apply: write
          });
          results.push({ store: m.name, ...report });
        } catch (error) {
          console.error("SUPPLIER NETWORK FAILED", { store: m.name, error: error.message });
          results.push({ store: m.name, error: error.message });
        }
      }

      return results;
    }
  },

  fastTags: {
    /*
      The fast-delivery tag ("Snelle levering") for stores with their own
      stock location in Merchants: on every product with a pair in stock
      (theirs or ours), off the rest. Their collection page label reads it.
      Only stores that went through the own-stock switch have the field, so
      no virtual stock is left to make every product look in stock.
    */
    schedule: process.env.CRON_FAST_TAGS || "10,40 * * * *",
    what: "the fast-delivery tag for stores with an own stock location",
    run: async ({ client } = {}) => {
      const stores = (await fetchActiveMerchants()).filter((m) =>
        String(m.fields["Shopify Own Stock Location ID"] || "").trim() && (!client || m.fields["Client ID"] === client) &&
        // For these the consignment run keeps the tag, on the store's own pairs only.
        !networkOn(m.fields) && !stockOnly(m.fields));
      const results = [];

      for (const m of stores) {
        const graphql = async (query, variables) => {
          const body = await shopifyGraphQL(m, query, variables);
          if (body.errors?.length) throw new Error(body.errors.map((e) => e.message).join("; ").slice(0, 300));
          return body.data;
        };
        results.push({ store: m.name, ...(await syncFastTag({ graphql, apply: true }).catch((e) => ({ error: e.message }))) });
      }

      return results;
    }
  },

  woovinMarket: {
    /*
      Market prices for the styles the Woovin service lists without holding
      them (woovin_sourcing_candidates, the top of Woovin's catalogue). Same
      reader and same table as autopricing, so Dewu, StockX and GOAT are kept
      fresh the same way; the Woovin service does the listing.
    */
    schedule: process.env.CRON_WOOVIN_MARKET || "50 */6 * * *",
    what: "market prices for the styles listed on Woovin without holding them",
    run: () => refreshWoovinCandidatePrices()
  },

  descriptions: {
    /*
      Every two hours: a page made by the catalogue push or by hand in
      Shopify gets its text the same morning, and a run with nothing blank
      is one cheap read per store.
    */
    schedule: process.env.CRON_DESCRIPTIONS || "40 */2 * * *",
    what: "descriptions and SEO text for active products that have none (DESCRIPTION_CLIENTS)",
    run: ({ client } = {}) => describeAll({ onlyClientId: client || "" })
  },

  storefront: {
    /*
      Nightly, after the catalogue pass: pages made during the day get their
      model and their place in the collections.
    */
    schedule: process.env.CRON_STOREFRONT || "30 3 * * *",
    what: "models for new pages and collections in order by sales score (STOREFRONT_CLIENTS)",
    run: ({ client, apply } = {}) =>
      storefrontAll({ onlyClientId: client || "", apply: apply === undefined ? process.env.STOREFRONT_APPLY !== "false" : String(apply) !== "false" })
  },

  trends: {
    /*
      Weekly, Monday morning: 180 days of orders from every store, so a week
      is fine-grained enough, and the list is waiting at the start of the
      week. Before the storefront job, so the collections sort on it at night.
    */
    schedule: process.env.CRON_TRENDS || "0 6 * * 1",
    what: "sales scores from every store into storefront_scores; trending products to add for TRENDS_CLIENTS (Suggested, or added with Trend Auto Add?)",
    run: ({ client, apply } = {}) =>
      trendsAll({ onlyClientId: client || "", apply: apply === undefined ? process.env.TRENDS_APPLY !== "false" : String(apply) !== "false" })
  },

  barcodes: {
    /*
      Nightly, after the catalogue pass and before the storefront: pages
      made during the day that still have empty barcodes get them, from
      bol_barcodes, our cache, or StockX (capped per run).
    */
    schedule: process.env.CRON_BARCODES || "15 3 * * *",
    what: "EAN/GTIN onto variants with an empty barcode (BARCODE_STORES)",
    run: ({ client, apply } = {}) =>
      barcodesAll({ onlyClientId: client || "", apply: apply === undefined ? BARCODE_APPLY : String(apply) === "true" })
  },

  orderLocations: {
    /*
      By hand only: whose stock an order was sold from, for one store.
      Reads and nothing else.
    */
    schedule: "",
    what: "the location each order of one store was assigned to (read only)",
    run: async ({ client, since } = {}) => {
      const merchant = client && (await fetchActiveMerchants()).find((m) => m.fields?.["Client ID"] === client);
      if (!merchant) throw new Error(`no active store ${client || ""}`);

      return readOrderLocations({
        since: since || "",
        graphql: async (query, variables) => {
          const body = await shopifyGraphQL(merchant, query, variables);
          if (body.errors?.length) throw new Error(body.errors.map((e) => e.message).join("; ").slice(0, 300));
          return body.data;
        }
      });
    }
  },

  products: {
    schedule: process.env.CRON_PRODUCTS || "0 1 * * *",
    what: "the catalogue pass, longest-unseen stores first, within its budget",
    /*
      With a client ID only that store, start to finish and without a budget:
      for onboarding, so a new store's store_listings is filled now instead of
      at night, and without walking every other store with it.
    */
    run: ({ client } = {}) =>
      syncAllMerchants({
        oldestFirst: true,
        budgetMs: client ? 0 : PRODUCT_BUDGET_MINUTES * 60 * 1000,
        onlyClientId: client || ""
      })
  }
};

/*
 * A job never runs twice at once.
 *
 * The half-hourly push against ten stores can outlast its half hour on the
 * first run of a store, and two of them at the same time would each try to
 * create the same products.
 */
const runningJobs = new Set();

async function runJob(name, trigger, options = {}) {
  const job = JOBS[name];

  if (!job) throw new Error(`Unknown job ${name}`);

  if (runningJobs.has(name)) {
    console.log(`SKIPPED ${name}: still running from a previous ${trigger}`);
    return { skipped: true };
  }

  runningJobs.add(name);

  const started = Date.now();

  console.log(`START ${name} (${trigger}) - ${job.what}`);

  try {
    const result = await job.run(options);

    console.log(`DONE ${name} in ${Math.round((Date.now() - started) / 1000)}s`);

    return { ok: true, result };
  } catch (error) {
    /*
      Never thrown back into the scheduler. An unhandled rejection there
      takes the whole service down, and with it the webhooks - so one bad
      night would also cost us every change the stores tried to tell us
      about while it was gone.
    */
    console.error(`FAILED ${name}:`, error.message);

    return { ok: false, error: error.message };
  } finally {
    runningJobs.delete(name);
  }
}

/*
 * Run one job now, without waiting for its hour.
 *
 * Behind the same secret the portal uses, because these write.
 */
app.post("/jobs/:job", async (req, res) => {
  const secret = String(req.headers["x-kc-secret"] || "");

  if (!KC_PORTAL_SECRET || secret !== KC_PORTAL_SECRET) {
    return res.status(401).json({ error: "Unauthorized" });
  }

  if (!JOBS[req.params.job]) {
    return res.status(404).json({ error: `Unknown job ${req.params.job}` });
  }

  const client = String(req.query.client || "").trim();
  const options = client ? { client } : {};

  // Only the autoprice job reads these: a few style codes, and a dry run.
  if (req.query.skus) options.skus = String(req.query.skus);
  if (req.query.apply) options.apply = String(req.query.apply);
  if (req.query.since) options.since = String(req.query.since);

  res.json(await runJob(req.params.job, "manual", options));
});

/*
 * The steps of moving a store onto a location of its own (ownStockSwitch.js).
 * Started here and run in the background - a backup of 30k variants takes
 * longer than a request may - with the outcome at GET /own-stock/:step.
 * A dry run unless apply=true.
 */
const ownStockRuns = new Map();

app.post("/own-stock/:step", async (req, res) => {
  if (!KC_PORTAL_SECRET || String(req.headers["x-kc-secret"] || "") !== KC_PORTAL_SECRET) {
    return res.status(401).json({ error: "Unauthorized" });
  }

  const step = req.params.step;
  const client = String(req.query.client || "").trim();
  const merchant = (await fetchActiveMerchants()).find((m) => m.fields?.["Client ID"] === client);

  if (!merchant) return res.status(404).json({ error: `no active store ${client}` });
  if (ownStockRuns.get(step)?.running) return res.status(409).json({ error: `${step} is still running` });

  const run = { running: true, started: new Date().toISOString(), client, apply: req.query.apply === "true" };
  ownStockRuns.set(step, run);
  res.json({ started: step, ...run });

  try {
    run.result = await runOwnStockStep({
      step,
      clientId: client,
      env: process.env,
      graphql: async (query, variables) => {
        const body = await shopifyGraphQL(merchant, query, variables);
        if (body.errors?.length) throw new Error(body.errors.map((e) => e.message).join("; ").slice(0, 300));
        return body.data;
      },
      location: String(req.query.location || "").trim(),
      name: String(req.query.name || "").trim(),
      apply: run.apply
    });
  } catch (error) {
    run.error = error.message;
  }

  run.running = false;
  run.finished = new Date().toISOString();
  console.log(`OWN STOCK ${step} ${client}: ` + JSON.stringify(run.error || run.result).slice(0, 1500));
});

app.get("/own-stock/:step", (req, res) => {
  if (!KC_PORTAL_SECRET || String(req.headers["x-kc-secret"] || "") !== KC_PORTAL_SECRET) {
    return res.status(401).json({ error: "Unauthorized" });
  }

  res.json(ownStockRuns.get(req.params.step) || { none: true });
});

app.get("/jobs", (_req, res) => {
  res.json({
    cronEnabled: CRON_ENABLED,
    consignmentApply: CONSIGNMENT_APPLY,
    productBudgetMinutes: PRODUCT_BUDGET_MINUTES,
    timezone: process.env.TZ || "Europe/Amsterdam",
    running: [...runningJobs],
    jobs: Object.fromEntries(
      Object.entries(JOBS).map(([name, job]) => [name, { schedule: job.schedule, what: job.what }])
    )
  });
});

/*
 * Products a store just added, into its shop within the minute.
 *
 * The portal only writes the choice (store_catalogue_choices, pending).
 * Waiting for the half-hourly run made "Add" feel broken, so once a minute
 * this looks for choices made in the last quarter of an hour and runs just
 * those products in just that store (runChosenNow). Each choice is tried
 * once here; what cannot be made yet (no pair that ships in time) stays
 * pending for the full run, as before.
 *
 * Cheap when there is nothing: one small Supabase read a minute.
 */
const QUICK_ADD_ENABLED = String(process.env.CONSIGNMENT_QUICK_ADD || "true").toLowerCase() !== "false";
const QUICK_ADD_WINDOW_MS = 15 * 60 * 1000;
const quickTried = new Map();
let quickBusy = false;

async function quickAdds() {
  if (quickBusy) return;
  quickBusy = true;

  try {
    const since = new Date(Date.now() - QUICK_ADD_WINDOW_MS).toISOString();
    const response = await fetch(
      `${SUPABASE_URL.replace(/[/]+$/, "")}/rest/v1/store_catalogue_choices` +
        `?select=merchant_record_id,sku,decided_at&choice=eq.add&status=eq.pending` +
        `&decided_at=gte.${encodeURIComponent(since)}&limit=1000`,
      { headers: { apikey: SUPABASE_SERVICE_ROLE_KEY, Authorization: `Bearer ${SUPABASE_SERVICE_ROLE_KEY}` } }
    );

    if (!response.ok) throw new Error(`Supabase ${response.status}`);

    const rows = await response.json();
    const keyOf = (row) => `${row.merchant_record_id}|${row.sku}|${row.decided_at}`;
    const current = new Set(rows.map(keyOf));

    for (const key of quickTried.keys()) if (!current.has(key)) quickTried.delete(key);

    const fresh = rows.filter((row) => !quickTried.has(keyOf(row)));
    if (!fresh.length) return;

    const byStore = new Map();
    for (const row of fresh) {
      quickTried.set(keyOf(row), Date.now());
      if (!byStore.has(row.merchant_record_id)) byStore.set(row.merchant_record_id, []);
      byStore.get(row.merchant_record_id).push(row.sku);
    }

    const inputs = await consignmentInputs();

    for (const [recordId, skus] of byStore) {
      const merchant = inputs.merchants.find((m) => m.recordId === recordId);
      if (!merchant) continue;

      const started = Date.now();

      try {
        const result = await lockStore(merchant, () => runChosenNow({
          merchant,
          skus,
          photoSourceMerchants: inputs.photoSourceMerchants,
          graphql: inputs.graphqlFor(merchant),
          supabaseUrl: inputs.supabaseUrl,
          supabaseKey: inputs.supabaseKey,
          apply: CONSIGNMENT_APPLY
        }));

        console.log("QUICK ADD", {
          merchant: merchant.name,
          products: skus.length,
          seconds: Math.round((Date.now() - started) / 1000),
          skipped: result.skipped,
          created: result.createProducts,
          sizesAdded: result.addSizes,
          quantities: result.setQuantities,
          choicesMarked: result.choicesMarked,
          problems: result.problems?.length ? result.problems : undefined,
          dry: !CONSIGNMENT_APPLY || undefined
        });
      } catch (error) {
        console.error("QUICK ADD FAILED", { merchant: merchant.name, error: error.message });
      }
    }
  } catch (error) {
    console.error("QUICK ADD CHECK FAILED", error.message);
  } finally {
    quickBusy = false;
  }
}

if (CRON_ENABLED) {
  if (QUICK_ADD_ENABLED) {
    setInterval(quickAdds, 60 * 1000);
    console.log("SCHEDULED quick adds: every minute - products a store just added, into its shop");
  }

  for (const [name, job] of Object.entries(JOBS)) {
    // By hand only.
    if (!job.schedule) continue;

    cron.schedule(job.schedule, () => runJob(name, "schedule"), {
      timezone: process.env.TZ || "Europe/Amsterdam"
    });

    console.log(`SCHEDULED ${name}: ${job.schedule} - ${job.what}`);
  }

  /*
   * A holiday takes effect the minute it is set, not at the next push.
   *
   * The push already leaves an away consignor's pairs off the shelves, but it
   * runs every half hour, so a switch thrown just after one finished leaves
   * his sizes in six shops until the next. A shop that sells one in that half
   * hour hands a label to somebody who is not home.
   *
   * Every minute, and it costs one Airtable read of the three or four sellers
   * who have a date on them - the same read the push does anyway.
   */
  let holidayKick = false;

  setInterval(async () => {
    const change = await holidayChanged().catch(() => null);

    if (change) {
      if (change.left.length) console.log(`HOLIDAY on holiday now: ${change.left.join(", ")}`);
      if (change.back.length) console.log(`HOLIDAY back from holiday: ${change.back.join(", ")}`);

      holidayKick = true;
    }

    if (!holidayKick) return;

    /*
     * Kept until a push actually starts for it: one that is already running
     * may have read the stock before the switch, so "still running" is not
     * the same as done.
     */
    const result = await runJob("consignment", "holiday change");

    if (!result?.skipped) holidayKick = false;
  }, 60 * 1000);

  console.log("SCHEDULED holiday watch: every minute - pushes when a consignor goes away or comes back");

  console.log(
    CONSIGNMENT_APPLY
      ? "Consignment push WILL WRITE to stores"
      : "Consignment push is DRY: it will decide everything and write nothing"
  );
} else {
  console.log("SYNC_CRON_ENABLED is not true, so nothing is scheduled. Routes still work.");
}

app.listen(PORT, () => {
  console.log(`Server running on port ${PORT}`);
});
