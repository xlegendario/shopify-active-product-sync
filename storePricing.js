/*
 * What a store may pay, what it must ask, and whether a pair is worth listing.
 *
 * One module because it is one rule. The same arithmetic already lives in two
 * Airtable formulas, Target Buying Price and Maximum Buying Price, and those
 * decide what we pay on every order today. If this file and those formulas
 * ever disagree, a pair gets listed that earns the store less than it agreed
 * to, and nothing on screen would say so. verify-against-airtable.mjs exists
 * to make that impossible to miss: it runs both over real orders and compares.
 *
 * Three directions, all from the same numbers:
 *
 *   maximumBuyingPrice   selling price -> the most we may pay
 *   targetBuyingPrice    selling price -> what we aim to pay
 *   minimumSellingPrice  what we pay   -> the least it may be sold for
 *
 * The first is the gate when the store sets its own prices. The last is what
 * we need when Price Sync is on and we set them.
 */

const STEP = 2.5;

/* ------------------------------------------------------------------ *
 * Reading a merchant
 * ------------------------------------------------------------------ */

function num(value) {
  const first = Array.isArray(value) ? value[0] : value;
  const parsed = Number(first);

  return Number.isFinite(parsed) ? parsed : 0;
}

function text(value) {
  const first = Array.isArray(value) ? value[0] : value;

  return String(first ?? "").trim();
}

/*
 * The Firm Range ladder, read out of the merchant record once.
 *
 * In Airtable this is thirty-eight nested IFs, because a formula has no other
 * way to say it. Here it is a list, sorted, and a band is found by walking it.
 *
 * The field names are not consistent - some carry an en dash and some a plain
 * hyphen, and not even the same way between the Min and Target sets - so a
 * band is matched on its numbers rather than on its name.
 */
export function readMarginBands(merchantFields, kind) {
  const suffix = kind === "target" ? " Target Margin" : " Min Margin";

  const bands = [];

  for (const [name, value] of Object.entries(merchantFields || {})) {
    if (!name.startsWith("FR ") || !name.endsWith(suffix)) continue;

    const label = name.slice(3, name.length - suffix.length);
    const margin = num(value);

    if (label.includes("<")) {
      bands.push({ upTo: 75, margin });
      continue;
    }

    if (label.includes(">")) {
      bands.push({ upTo: Infinity, margin });
      continue;
    }

    const digits = label.match(/\d+/g) || [];

    if (digits.length !== 2) continue;

    // The band ends where the next one starts: "200–224" covers up to 225.
    bands.push({ upTo: Number(digits[1]) + 1, margin });
  }

  return bands.sort((a, b) => a.upTo - b.upTo);
}

function bandMarginFor(sellingPrice, bands) {
  const band = bands.find((entry) => sellingPrice < entry.upTo);

  return band ? band.margin : 0;
}

/*
 * The store's own VAT rate, or nothing.
 *
 * CHANGED - this used to fall back to 21 percent when the field was empty.
 * That reads as harmless and is not: the rates in the base run from 19 to 25,
 * so a guess is up to four points off, on a margin that is often ten. And a
 * store genuinely on zero looks exactly like a store nobody filled in.
 *
 * So it says nothing rather than guessing, and the caller refuses the pair.
 * A blank field then shows up as a shop that stays empty with a reason, which
 * is findable, instead of a margin quietly measured against the wrong number
 * for as long as nobody checks.
 */
export function storeVatRate(merchantFields) {
  const rate = num(merchantFields?.["VAT Rate"] ?? merchantFields?.["Client VAT Rate"]);

  return rate > 0 ? rate : null;
}

/*
 * VAT0 and VAT21 asks are quoted without the buyer's VAT, so the room for a
 * margin has to be divided back out of a VAT-inclusive selling price. Margin
 * goods carry no VAT at all and are left as they stand - and need no rate,
 * which is why a store without one can still be sold those.
 */
function vatDivisor(vatType, merchantFields) {
  const type = text(vatType).toUpperCase().replace(/\s/g, "");

  if (type !== "VAT0" && type !== "VAT21") return 1;

  const rate = storeVatRate(merchantFields);

  return rate === null ? null : 1 + rate;
}

/* ------------------------------------------------------------------ *
 * Selling price -> buying price
 * ------------------------------------------------------------------ */

/*
 * What is left for us once the store has its margin, before VAT and rounding.
 *
 * The percentage branch takes the LOWER of the two, which is the stricter of
 * them: at least the flat amount, and at least the percentage. That replaced a
 * threshold field that decided which of the two applied, and could be set to a
 * value where neither did - on one client that left a window where the
 * required margin dipped under the amount it was meant to guarantee.
 */
function roomForUs(sellingPrice, merchantFields, kind) {
  const method = text(merchantFields?.["Margin Method"] ?? merchantFields?.["Client Margin Method"]);
  const baseCosts = num(merchantFields?.["Base Costs"] ?? merchantFields?.["Client Base Costs"]);

  if (method === "Percentage") {
    const pct = num(
      kind === "target"
        ? merchantFields?.["Target Margin (%)"] ?? merchantFields?.["Client Target Margin (%)"]
        : merchantFields?.["Minimum Margin (%)"] ?? merchantFields?.["Client Minimum Margin (%)"]
    );

    const amount = num(merchantFields?.["Min Margin Amount"]);

    return Math.min(sellingPrice - amount, sellingPrice * (1 - pct)) - baseCosts;
  }

  if (method === "Firm Range") {
    const bands = readMarginBands(merchantFields, kind);

    return sellingPrice - bandMarginFor(sellingPrice, bands) - baseCosts;
  }

  return null;
}

/*
 * The cents a store's prices end in, from Merchants "Price Ending" (0.95 on
 * UNION since 18-11-2026: 104,95 and 93,95 read as one price list where 104
 * and 93 did not). Empty, zero or anything outside 0-1: whole euros, as
 * before.
 */
export function priceEnding(merchantFields) {
  const ending = Math.round(num(merchantFields?.["Price Ending"]) * 100) / 100;

  if (ending > 0 && ending < 1) return ending;

  /*
    A whole digit from 1 to 9 is the last digit of a whole-euro price:
    9 gives 129, 139, 149 (Genky Sneakers, 20-11-2026).
  */
  if (Number.isInteger(ending) && ending >= 1 && ending <= 9) return ending;

  return 0;
}

// How far apart two prices on the store's grid are: ten euros for a last
// digit, one euro for cents.
export function endingStep(ending = 0) {
  return ending >= 1 ? 10 : 1;
}

const cents = (value) => Math.round(value * 100) / 100;

// The lowest price at or above value that ends in ending (whole euros for 0).
export function upToEnding(value, ending = 0) {
  if (!ending) return Math.ceil(value);

  if (ending >= 1) return Math.ceil((value - ending - 1e-9) / 10) * 10 + ending;

  const below = Math.floor(value) - 1 + ending;

  return cents(below >= value - 1e-9 ? below : below + 1 >= value - 1e-9 ? below + 1 : below + 2);
}

// The highest price at or below value that ends in ending.
export function downToEnding(value, ending = 0) {
  if (!ending) return Math.floor(value);

  if (ending >= 1) return Math.floor((value - ending + 1e-9) / 10) * 10 + ending;

  const at = Math.floor(value) + ending;

  return cents(at <= value + 1e-9 ? at : at - 1);
}

/*
 * A price the store typed itself, put on its ending: the nearest price that
 * ends in it, so 100 becomes 99,95 and 129,50 becomes 129,95 (Dario,
 * 18-11-2026: a whole number in Custom Price still shows as ,95).
 */
export function nearestEnding(value, ending = 0) {
  const price = Number(value);

  if (!ending || !(price > 0)) return price;

  const down = downToEnding(price, ending);
  const up = upToEnding(price, ending);

  return price - down <= up - price ? down : up;
}

function toStepUp(value) {
  return Math.ceil(value / STEP) * STEP;
}

function buyingPrice({ sellingPrice, vatType, merchantFields, kind }) {
  const selling = Number(sellingPrice);

  if (!Number.isFinite(selling) || selling <= 0) return null;

  const room = roomForUs(selling, merchantFields, kind);

  if (room === null) return null;

  const divisor = vatDivisor(vatType, merchantFields);

  if (divisor === null) return null;

  return toStepUp(room / divisor);
}

// The gate. Pay more than this and the store does not make its margin.
export function maximumBuyingPrice({ sellingPrice, vatType, merchantFields }) {
  return buyingPrice({ sellingPrice, vatType, merchantFields, kind: "min" });
}

// What we aim for, which is the same shape with the target percentages.
export function targetBuyingPrice({ sellingPrice, vatType, merchantFields }) {
  return buyingPrice({ sellingPrice, vatType, merchantFields, kind: "target" });
}

/* ------------------------------------------------------------------ *
 * Buying price -> selling price
 * ------------------------------------------------------------------ */

/*
 * The least a pair may be sold for, given what it costs us.
 *
 * Only needed when Price Sync is on and we set the price ourselves. With it
 * off the store already has a price and maximumBuyingPrice answers directly.
 *
 * The percentage side falls out in closed form BECAUSE the rule takes the
 * lower of the two: both conditions have to hold, so both are solved and the
 * higher answer wins. With the old threshold this needed a branch and a check
 * that the answer landed on the right side of it.
 *
 * Firm Range has no closed form, since the required margin steps with the
 * price. The bands are walked from the bottom: the first one whose answer
 * lands inside it is the answer.
 */
/*
 * The store's own margins, from the Pricing tab in the portal
 * (autoprice_settings.margin_bands, with lojiq_stock on).
 *
 * Not a Merchants field: the consignment run reads them from Supabase and
 * puts them on the merchant's fields under this name, so every price below
 * that takes merchantFields can see them. Dario, 06-12-2026: one set of
 * margins for Lojiq Stock and autopricing alike. The Firm Range in Merchants
 * stays the agreement (the order limit); a store without its own margins is
 * priced on it as before.
 */
export const STORE_MARGINS = "Store Margins (portal)";

export function readStoreMargins(raw) {
  return (Array.isArray(raw) ? raw : [])
    .map((b) => {
      const stock = b?.stock === null || b?.stock === undefined ? NaN : Number(b.stock);

      return {
        from: Number(b?.from),
        margin: Number(b?.margin),
        ...(Number.isFinite(stock) && stock >= 0 ? { stock } : {})
      };
    })
    .filter((b) => Number.isFinite(b.from) && b.from >= 0 && Number.isFinite(b.margin) && b.margin >= 0)
    .sort((a, b) => a.from - b.from);
}

/*
 * The bands our own stock sells on. A store may set a margin of its own for
 * Lojiq Stock (`stock` on a band, Dario 17-12-2026: SNEAKEREGEER wants sharper
 * market prices and its margin on our pairs as it is). `margin` stays what
 * every market price is built with; without `stock` the two are the same.
 */
export function stockBands(bands) {
  return bands.map((b) => ({ from: b.from, margin: b.stock ?? b.margin }));
}

/*
 * A band is { from, margin }: from a basis of `from` euros upwards, add
 * `margin`, then the store's price ending. Below the first band, the first.
 */
export function storeBandPrice({ basis, bands, merchantFields }) {
  if (!(basis > 0) || !bands?.length) return null;

  const band = [...bands].reverse().find((b) => basis >= b.from) || bands[0];

  return upToEnding(basis + band.margin, priceEnding(merchantFields));
}

/*
 * What a pair of ours sells for in this store: its own margins when it set
 * them in the portal, else the least the Firm Range allows.
 *
 * The basis is what the store pays for the pair with VAT, the Lojiq price the
 * portal shows - the same basis autopricing picks its bands on.
 */
export function sellingPriceFor({ buyingPrice, vatType, merchantFields }) {
  const bands = merchantFields?.[STORE_MARGINS];

  if (!Array.isArray(bands) || !bands.length) return minimumSellingPrice({ buyingPrice, vatType, merchantFields });

  const paid = Number(buyingPrice);
  const divisor = vatDivisor(vatType, merchantFields);

  if (!Number.isFinite(paid) || paid <= 0 || divisor === null) return null;

  return storeBandPrice({ basis: Math.round(paid * divisor * 100) / 100, bands: stockBands(bands), merchantFields });
}

export function minimumSellingPrice({ buyingPrice: cost, vatType, merchantFields, round = true }) {
  const paid = Number(cost);

  if (!Number.isFinite(paid) || paid <= 0) return null;

  const method = text(merchantFields?.["Margin Method"] ?? merchantFields?.["Client Margin Method"]);
  const baseCosts = num(merchantFields?.["Base Costs"] ?? merchantFields?.["Client Base Costs"]);
  const divisor = vatDivisor(vatType, merchantFields);

  if (divisor === null) return null;

  const grossed = paid * divisor + baseCosts;

  let raw = null;

  if (method === "Percentage") {
    const pct = num(merchantFields?.["Minimum Margin (%)"] ?? merchantFields?.["Client Minimum Margin (%)"]);
    const amount = num(merchantFields?.["Min Margin Amount"]);

    const byAmount = grossed + amount;
    const byPercentage = pct > 0 && pct < 1 ? grossed / (1 - pct) : grossed;

    raw = Math.max(byAmount, byPercentage);
  } else if (method === "Firm Range") {
    const bands = readMarginBands(merchantFields, "min");

    for (const band of bands) {
      const candidate = grossed + band.margin;

      if (candidate < band.upTo) {
        raw = candidate;
        break;
      }
    }

    // Above every band, so the top band's margin is the one that applies.
    if (raw === null && bands.length) {
      raw = grossed + bands[bands.length - 1].margin;
    }
  }

  if (raw === null) return null;

  if (!round) return raw;

  /*
    Rounded to whole euros, and then settled against the forward rule rather
    than trusted.

    Rounding is where an inverse quietly stops being one. Two things pull in
    opposite directions here: the arithmetic above ignores that the forward
    rule rounds its allowance UP to a 2.5 step, which makes it slightly
    generous, while rounding the price itself up makes it slightly strict.
    Neither is worth reasoning about in the abstract.

    So it walks. Up while the gate refuses, then down for as long as it still
    agrees. What comes back is the lowest whole euro the forward rule accepts,
    which makes the two exact inverses of each other by construction.
  */
  /*
    A store with a Price Ending walks the same way on its own grid: 103,95,
    104,95, ... - so the answer is the lowest such price the gate accepts.
  */
  const ending = priceEnding(merchantFields);
  let selling = upToEnding(raw, ending);

  const accepts = (price) => {
    const allowed = maximumBuyingPrice({ sellingPrice: price, vatType, merchantFields });

    return allowed !== null && allowed >= paid;
  };

  const step = endingStep(ending);

  for (let tries = 0; tries < 25 && !accepts(selling); tries += 1) selling = cents(selling + step);

  while (selling > step && accepts(cents(selling - step))) selling = cents(selling - step);

  return selling;
}

/*
 * Is this pair worth listing at all.
 *
 * With Price Sync off the selling price is the store's own, read live from
 * Shopify rather than from our copy of its catalogue - a store that lowered a
 * price this morning would otherwise be judged on last night's number.
 */
export function passesMarginGate({ buyingPrice: cost, sellingPrice, vatType, merchantFields }) {
  const paid = Number(cost);
  const allowed = maximumBuyingPrice({ sellingPrice, vatType, merchantFields });

  if (!Number.isFinite(paid) || allowed === null) return false;

  return paid <= allowed;
}

/* ------------------------------------------------------------------ *
 * Sizes
 * ------------------------------------------------------------------ */

/*
 * A European size as a number, so a ladder can be put in order.
 *
 * Halves and thirds both occur and they do not sort as text: "41 1/3" comes
 * before "40 2/3" alphabetically, which is how a product page ends up with
 * its sizes shuffled. adidas quotes thirds, most others quote halves.
 */
export function parseEuSize(value) {
  const cleaned = String(value ?? "")
    .replace(/eu/i, "")
    .replace(",", ".")
    .trim();

  if (!cleaned) return null;

  const fraction = cleaned.match(/^(\d+)\s+(\d)\s*\/\s*(\d)$/);

  if (fraction) {
    return Number(fraction[1]) + Number(fraction[2]) / Number(fraction[3]);
  }

  const plain = Number(cleaned);

  return Number.isFinite(plain) ? plain : null;
}

/*
 * A clothing size has no number, but it does have an order.
 *
 * FIXED - these fell through parseEuSize as unreadable and were left in the
 * order they arrived, which is the order Supabase happened to return the
 * stock in. The first twelve Fear of God pages went into UNION reading
 * "XXS / XS / S / XL / M / XXL / L". Nobody buys from a size list they have
 * to read twice.
 *
 * Only the two scales we actually sell. A size that is neither a number nor
 * one of these still goes to the end rather than being guessed at.
 */
const CLOTHING_LADDER = [
  "XXXS", "XXS", "XS", "S", "S/M", "M", "M/L", "L", "L/XL", "XL", "XXL", "XXXL"
];

export function clothingRank(value) {
  const clean = String(value ?? "").toUpperCase().replace(/s+/g, "");
  const at = CLOTHING_LADDER.indexOf(clean);

  return at === -1 ? null : at;
}

// Ascending, with anything unreadable left at the end rather than dropped.
export function sortEuSizes(sizes) {
  return [...(sizes || [])].sort((a, b) => {
    const left = parseEuSize(a);
    const right = parseEuSize(b);

    if (left !== null && right !== null) return left - right;

    // Numbers first, then clothing: a page never carries both, so this only
    // has to be consistent rather than clever.
    if (left !== null) return -1;
    if (right !== null) return 1;

    const leftRank = clothingRank(a);
    const rightRank = clothingRank(b);

    if (leftRank !== null && rightRank !== null) return leftRank - rightRank;
    if (leftRank !== null) return -1;
    if (rightRank !== null) return 1;

    return 0;
  });
}
