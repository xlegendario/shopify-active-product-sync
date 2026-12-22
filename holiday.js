/*
 * Consignors who are away.
 *
 * Two dates on a seller's Sellers Database record, Holiday From and Holiday
 * Until, inclusive. While he is away his pairs come off the stores' shelves
 * and nobody asks him for one; the day after the last date he is back without
 * anybody having to switch anything off. Eminent asked for 23-12 to 2-1 on
 * 22-12-2026, and the marketplaces and the portal read the same two dates.
 *
 * Nothing is written. A supplier's pause empties the quantities, which is
 * safe for a catalogue read again every ten minutes; a consignor types his
 * own numbers in and would get them back as zeroes. So his rows stay as they
 * are and the push simply leaves them out, which takes the sizes off the
 * shelf through the ordinary plan - the same road a withdrawn pair takes.
 */

// Both dates are inclusive. One on its own still counts: a start with no end
// is away until somebody fills the end in, an end with no start until that
// day. Neither is not a holiday at all, which is nearly every seller.
export function onHolidayOn(fields, day) {
  const from = String(fields?.["Holiday From"] || "").slice(0, 10);
  const until = String(fields?.["Holiday Until"] || "").slice(0, 10);

  if (!from && !until) return false;
  if (from && day < from) return false;
  if (until && day > until) return false;

  return true;
}

// Today where the consignor lives, as "2026-12-23". Render runs in UTC and he
// does not: a holiday starting on the 23rd starts when it is the 23rd here.
export function holidayToday(now = new Date()) {
  return new Intl.DateTimeFormat("sv-SE", { timeZone: "Europe/Amsterdam" }).format(now);
}

export function awayFrom(records, day = holidayToday()) {
  const away = new Set();

  for (const record of records || []) {
    if (!onHolidayOn(record?.fields, day)) continue;

    const sellerId = String(record.fields?.["Seller ID"] || "").toUpperCase();

    if (sellerId) away.add(sellerId);
    if (record.id) away.add(String(record.id));
  }

  return away;
}

const CACHE_MS = 60000;

let cache = { at: 0, away: new Set() };

/*
 * The Seller IDs and record ids away today, cached for a minute.
 *
 * A read that fails is not a holiday: clearing every store's shelf because
 * Airtable was busy is a far worse half hour than one store selling a pair
 * from somebody who is away, and the next run asks again.
 */
export async function sellersOnHoliday({
  airtableToken = process.env.AIRTABLE_TOKEN || "",
  airtableBaseId = process.env.AIRTABLE_BASE_ID || "",
  log = console
} = {}) {
  if (Date.now() - cache.at < CACHE_MS) return cache.away;
  if (!airtableToken || !airtableBaseId) return cache.away;

  const url = new URL(
    `https://api.airtable.com/v0/${airtableBaseId}/${encodeURIComponent("Sellers Database")}`
  );

  /*
   * Only the sellers with a date on them.
   *
   * NOT({field} = BLANK()) rather than {field} != BLANK(): on a date field
   * the second one errors per record, Airtable then matches everybody, and
   * the read walks all 943 sellers every minute instead of the three who
   * filled something in. The answer stays right either way - the dates are
   * worked out below - which is exactly why it would never be noticed.
   */
  url.searchParams.set("filterByFormula", "OR(NOT({Holiday From} = BLANK()), NOT({Holiday Until} = BLANK()))");

  for (const field of ["Seller ID", "Holiday From", "Holiday Until"]) {
    url.searchParams.append("fields[]", field);
  }

  try {
    const res = await fetch(url, { headers: { Authorization: `Bearer ${airtableToken}` } });

    if (!res.ok) throw new Error(`${res.status} ${await res.text()}`);

    const away = awayFrom((await res.json()).records);

    cache = { at: Date.now(), away };

    return away;
  } catch (err) {
    log.log?.(`   could not read who is on holiday (${err.message}) - carrying on`);

    return cache.away;
  }
}

export function forgetHolidayCache() {
  cache = { at: 0, away: new Set() };
}
