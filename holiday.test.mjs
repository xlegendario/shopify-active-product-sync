import test from "node:test";
import assert from "node:assert/strict";
import { onHolidayOn, holidayToday, awayFrom, awayKey, awayDiff } from "./holiday.js";

const eminent = {
  id: "recEminent",
  fields: { "Seller ID": "SE-00633", "Holiday From": "2026-12-23", "Holiday Until": "2027-01-02" }
};

test("away from the first day up to and including the last", () => {
  assert.equal(onHolidayOn(eminent.fields, "2026-12-22"), false);
  assert.equal(onHolidayOn(eminent.fields, "2026-12-23"), true);
  assert.equal(onHolidayOn(eminent.fields, "2027-01-02"), true);
  assert.equal(onHolidayOn(eminent.fields, "2027-01-03"), false);
});

test("a seller with no dates is never away", () => {
  assert.equal(onHolidayOn({}, "2026-12-23"), false);
  assert.equal(onHolidayOn(undefined, "2026-12-23"), false);
});

test("one date on its own still counts", () => {
  assert.equal(onHolidayOn({ "Holiday From": "2026-12-23" }, "2027-06-01"), true);
  assert.equal(onHolidayOn({ "Holiday Until": "2027-01-02" }, "2026-01-01"), true);
});

test("today is the consignor's day, not the server's", () => {
  assert.equal(holidayToday(new Date("2026-12-22T23:30:00.000Z")), "2026-12-23");
  assert.equal(holidayToday(new Date("2026-12-22T09:00:00.000Z")), "2026-12-22");
});

test("a seller away is known by Seller ID and by record id", () => {
  const away = awayFrom([eminent], "2026-12-23");

  assert.equal(away.has("SE-00633"), true);
  assert.equal(away.has("recEminent"), true);
  assert.equal(away.has("SE-00781"), false);
});

test("nobody is away on a day outside everyone's dates", () => {
  assert.equal(awayFrom([eminent], "2026-12-22").size, 0);
});
test("the first look is never a change", () => {
  assert.equal(awayDiff(null, new Set(["SE-00814"])), null);
  assert.equal(awayDiff(undefined, new Set(["SE-00814"])), null);
});

test("the same set twice is no change, whatever its order", () => {
  const away = new Set(["SE-00814", "SE-00930"]);

  assert.equal(awayDiff(awayKey(away), away), null);
  assert.equal(awayDiff(awayKey(away), new Set(["SE-00930", "SE-00814"])), null);
});

test("going away and coming back are told apart", () => {
  const before = awayKey(new Set(["SE-00930"]));

  assert.deepEqual(awayDiff(before, new Set(["SE-00930", "SE-00814"])), {
    left: ["SE-00814"],
    back: []
  });

  assert.deepEqual(awayDiff(before, new Set()), { left: [], back: ["SE-00930"] });
});
