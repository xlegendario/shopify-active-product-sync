/*
 * The Dutch descriptions: format, checks, and what gets written when.
 *
 * Run with: node --test dutchDescriptions.test.mjs
 */
import test from "node:test";
import assert from "node:assert/strict";
import { dutchProblems, renderDutch, translateStore } from "./dutchDescriptions.js";

const ENGLISH =
  "<p>Tinker Hatfield designed the Air Max 90 in 1990.</p><p>This pair is black leather.</p>" +
  "<p><strong>Fit:</strong> True to size.</p><ul>\n<li>\n<strong>Style code:</strong> AB1234-001</li>\n" +
  "<li>\n<strong>Colorway:</strong> Black/Sail</li>\n<li>\n<strong>Release:</strong> March 2021</li>\n" +
  "<li>\n<strong>Upper:</strong> Leather</li>\n</ul>";

const good = {
  body: [
    "De Air Max 90 is een ontwerp van Tinker Hatfield uit 1990. Je herkent hem aan de grote Air-unit in de hiel en de dikke mudguard.",
    "Dit paar is van zwart leer, met kleine details in Sail. Draag hem met een wijde jeans of een cargobroek."
  ],
  fit: "Valt normaal. Kies je eigen maat.",
  material: "Leer"
};

// A store with these products; keeps what was registered.
function shop(products, scopes = ["read_translations", "write_translations"]) {
  const registered = [];
  const graphql = async (query, variables) => {
    if (query.includes("accessScopes")) {
      return { currentAppInstallation: { accessScopes: scopes.map((handle) => ({ handle })) } };
    }
    if (query.includes("dutchProducts")) {
      return { products: { pageInfo: { hasNextPage: false, endCursor: null }, nodes: products } };
    }
    if (query.includes("translatableResource")) {
      return { translatableResource: { translatableContent: [{ key: "body_html", value: ENGLISH, digest: "d1" }] } };
    }
    registered.push(variables);
    return { translationsRegister: { userErrors: [] } };
  };
  return { graphql, registered };
}

const writer = () => {
  const asked = [];
  return { asked, translate: async (title) => (asked.push(title), { text: good, problems: [] }), cost: () => ({ usd: 0 }) };
};

const page = (id, translations, description = "Tinker") => ({ id, title: id, handle: id, description, translations });

test("a good text passes, and the rows become Dutch", () => {
  assert.deepEqual(dutchProblems(good, ENGLISH), []);
  const html = renderDutch(good, ENGLISH);
  assert.ok(html.includes("<p><strong>Pasvorm:</strong> Valt normaal. Kies je eigen maat.</p>"));
  assert.ok(html.includes("<li><strong>Artikelnummer:</strong> AB1234-001</li>"));
  assert.ok(html.includes("<li><strong>Kleur:</strong> Black/Sail</li>"));
  assert.ok(html.includes("<li><strong>Release:</strong> maart 2021</li>"));
  assert.ok(html.includes("<li><strong>Materiaal:</strong> Leer</li>"));
});

test("invented years, banned words and a lost fit line are caught", () => {
  const bad = { ...good, fit: "", body: [good.body[0].replace("1990", "1987"), `${good.body[1]} Een tijdloos paar.`] };
  const problems = dutchProblems(bad, ENGLISH).join(" | ");
  assert.match(problems, /1987/);
  assert.match(problems, /tijdloos/i);
  assert.match(problems, /Fit line/);
});

test("only missing and outdated Dutch is written, with the digest of the English text", async () => {
  const { graphql, registered } = shop([
    page("new", []),
    page("done", [{ key: "body_html", outdated: false }]),
    page("changed", [{ key: "body_html", outdated: true }]),
    page("blank", [], "")
  ]);
  const report = await translateStore({ graphql, storeName: "UNION Amsterdam", apply: true, writer: writer() });

  assert.deepEqual(registered.map((r) => r.id), ["new", "changed"]);
  assert.equal(registered[0].translations[0].translatableContentDigest, "d1");
  assert.equal(registered[0].translations[0].locale, "nl");
  assert.equal(report.written.length, 2);
});

test("dry writes nothing to the store", async () => {
  const { graphql, registered } = shop([page("new", [])]);
  await translateStore({ graphql, storeName: "UNION Amsterdam", writer: writer() });
  assert.equal(registered.length, 0);
});

test("without the translation permission it stops before asking Claude", async () => {
  const { graphql, registered } = shop([page("new", [])], ["read_products", "write_products"]);
  const w = writer();
  const report = await translateStore({ graphql, storeName: "UNION Amsterdam", apply: true, writer: w });
  assert.match(report.status, /read_translations and write_translations/);
  assert.equal(w.asked.length + registered.length, 0);
});
