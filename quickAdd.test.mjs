import test from "node:test";
import assert from "node:assert/strict";
import { slowOnlyAdds } from "./consignmentRun.js";
import { readStoreStateForSkus } from "./storeState.js";

test("only pending adds without a fast pair and without a page go to the slow pass", () => {
  const choices = new Map([
    ["A", { choice: "add", status: "pending" }],   // slow only, no page -> slow pass
    ["B", { choice: "add", status: "pending" }],   // has a fast pair -> main pass
    ["C", { choice: "add", status: "pending" }],   // page exists -> main pass
    ["D", { choice: "add", status: "done" }],
    ["E", { choice: "unlinked", status: "pending" }]
  ]);
  const listings = [{ sku: "b", size: "42" }];
  const current = new Map([["C", {}]]);

  assert.deepEqual(slowOnlyAdds(choices, listings, current).map(([sku]) => sku), ["A"]);
});

test("the scoped read gives the store's page and our quantity, and nothing else", async () => {
  const asked = [];
  const graphql = async (_query, variables) => {
    asked.push(variables);
    return {
      products: {
        nodes: [{
          id: "P1",
          status: "ACTIVE",
          variants: { nodes: [
            { id: "V1", sku: "abc-1", price: "100", inventoryQuantity: 3, selectedOptions: [{ value: "42" }],
              inventoryItem: { id: "I1", ours: { quantities: [{ name: "available", quantity: 2 }] }, other: null } },
            { id: "V2", sku: "ABC-1", price: "100", inventoryQuantity: 0, selectedOptions: [{ value: "43" }],
              inventoryItem: { id: "I2", ours: null, other: null } },
            { id: "V3", sku: "OTHER", price: "90", inventoryQuantity: 5, selectedOptions: [{ value: "42" }],
              inventoryItem: { id: "I3", ours: null, other: null } }
          ] }
        }]
      }
    };
  };

  const state = await readStoreStateForSkus(graphql, { locationId: "123", skus: ["abc-1"] });

  assert.equal(asked[0].q, 'sku:"ABC-1"');
  assert.equal(asked[0].ours, "gid://shopify/Location/123");
  assert.equal(state.catalogueRows, 2);
  assert.equal(state.ourRows, 1);
  assert.deepEqual([...state.ourVariantIds], ["V1"]);
  // One pair at the store besides our two.
  assert.deepEqual([...state.theirStock], [["V1", 1]]);
  assert.equal(state.rows.find((r) => r.variantId === "V1" && r.quantity === 2).otherStock, 1);
});

test("an added product gets its page also with Price Sync off or only 3-5 day stock, slow pairs without stock", async () => {
  const { pagesForAddsLeftOver } = await import("./consignmentRun.js");
  const merchantFields = { "Margin Method": "Percentage", "Minimum Margin (%)": 0.1, "Target Margin (%)": 0.15, "Min Margin Amount": 0, "Base Costs": 0, "VAT Rate": 0.21, "Offer Method": "Firm Range", "Offer Margin": 20 };
  const choices = new Map([
    ["FAST", { choice: "add", status: "pending" }],
    ["SLOW", { choice: "add", status: "pending" }],
    ["NONE", { choice: "add", status: "pending" }],
    ["MADE", { choice: "add", status: "pending" }]
  ]);
  const row = (sku, size, ask) => ({ sku, size, selling_price_suggested: ask, vat_type: "Margin", quantity: 1, seller_record_id: "x" });
  const pages = pagesForAddsLeftOver({
    choices,
    current: new Map(),
    plan: { createProducts: [{ sku: "MADE" }] },
    stock: [row("FAST", "42", 100)],
    slowStock: [row("SLOW", "43", 100), row("FAST", "44", 90)],
    merchantFields
  });

  const bySku = new Map(pages.map((p) => [p.sku, p]));
  assert.deepEqual([...bySku.keys()].sort(), ["FAST", "SLOW"]);
  assert.equal(bySku.get("FAST").variants[0].quantity, 1);
  assert.equal(bySku.get("SLOW").variants[0].quantity, 0);
  assert.ok(bySku.get("SLOW").variants[0].price > 0);
});
