/*
 * The style code of a store's variant, for stores that glue something onto
 * it. Shared by the product sync (server.js) and the consignment run, which
 * read the same shop and must agree on what product a variant belongs to.
 */
import { normalizeSize } from "./sizes.js";

/*
 * Stores that put the size behind the style code in every variant's SKU.
 *
 * LetzKick writes "CJ9179-001-42.5". SNEAKEREGEER writes it without any
 * separator at all - "CW1590-103-375" for 37.5, "HQ8708-3623" for 36 2/3 -
 * and sometimes only the whole number, "HQ6507-35" for 35 1/2.
 *
 * Kept to a list on purpose: a real style code can end in digits, and only
 * for these stores do we know the last part is a size.
 */
export const SIZE_SUFFIX_SKU_MERCHANTS = new Set(["LetzKick", "SNEAKEREGEER"]);

/*
 * Madonnina glues the first size of the run behind an underscore, the same
 * on every variant: "DD1391-103_36" on size 45.5 too. Also "HP5054_35_1/3",
 * "205759-610_36-37", and sometimes a colour in front: "(Red)_HV0234_38.5".
 *
 * A list again: other stores use "_" for real, "001FWH701005_GRN_A".
 */
export const UNDERSCORE_SIZE_SKU_MERCHANTS = new Set(["Madonnina Resell"]);

function stripUnderscoreSize(rawSku) {
  return rawSku
    .replace(/^\([^)]*\)_/, "")
    .replace(/_\d{1,2}(?:\.5)?(?:_[12]\/3|-\d{1,2})?$/, "")
    .trim();
}

export function normalizeMerchantVariantSku(merchant, sku, variant) {
  const rawSku = String(sku || "").trim();

  if (!rawSku) return "";

  if (UNDERSCORE_SIZE_SKU_MERCHANTS.has(merchant.name)) {
    return stripUnderscoreSize(rawSku) || rawSku;
  }

  if (!SIZE_SUFFIX_SKU_MERCHANTS.has(merchant.name)) {
    return rawSku;
  }

  const sizeOption = variant?.selectedOptions?.find((option) =>
    ["size", "maat"].includes(
      String(option.name || "").trim().toLowerCase()
    )
  );

  const label = String(sizeOption?.value || variant?.title || "").trim();
  const size = normalizeSize(label);

  if (!size || !/\d/.test(size)) return rawSku;

  const whole = size.match(/^\d+/)?.[0] || "";

  // Longest first, so 35.5 is tried as "355" before "35".
  const possibleSizes = [...new Set([
    label,
    size,
    size.replace(".", ","),
    // "37.5" -> "375", "36 2/3" -> "3623": the size as a store glues it on.
    size.replace(/[\s.,/]/g, ""),
    whole
  ])]
    .filter(Boolean)
    .sort((a, b) => b.length - a.length);

  const upper = rawSku.toUpperCase();

  for (const possibleSize of possibleSizes) {
    const suffix = `-${possibleSize}`.toUpperCase();

    if (upper.endsWith(suffix) && upper.length > suffix.length) {
      return rawSku.slice(0, -suffix.length).trim();
    }
  }

  return rawSku;
}

/*
 * One SKU for the whole product, decided by its variants together.
 *
 * This used to be the first variant's alone, so a single odd variant - a
 * size whose suffix we cannot read - gave every row of the product a SKU
 * with a size still stuck to it. Now the most common reading wins.
 */
export function productSkuFor(merchant, variants) {
  const counts = new Map();

  for (const variant of variants) {
    const sku = normalizeMerchantVariantSku(merchant, variant?.sku || "", variant);

    if (sku) counts.set(sku, (counts.get(sku) || 0) + 1);
  }

  let best = "";
  let bestCount = 0;

  for (const [sku, count] of counts) {
    if (count > bestCount) {
      best = sku;
      bestCount = count;
    }
  }

  return best;
}

/*
 * The same, for the rows the consignment run reads from a shop (storeState.js).
 * One SKU per product, by its rows together; rows of other stores untouched.
 * SNEAKEREGEER (14-12-2026): with its sizes glued on, not one of its products
 * matched our stock, so nothing was ever placed on our location.
 */
export function withStoreSkus(merchant, rows) {
  if (!SIZE_SUFFIX_SKU_MERCHANTS.has(merchant?.name) && !UNDERSCORE_SIZE_SKU_MERCHANTS.has(merchant?.name)) return rows;

  const byProduct = new Map();

  for (const row of rows || []) {
    const key = row.productId || row.variantId;
    if (!byProduct.has(key)) byProduct.set(key, []);
    byProduct.get(key).push(row);
  }

  for (const group of byProduct.values()) {
    const sku = productSkuFor(merchant, group.map((row) => ({ sku: row.sku, title: row.size })));

    if (sku) group.forEach((row) => { row.sku = sku; });
  }

  return rows;
}
