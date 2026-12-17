/*
 * Which Shopify location each order of a store was assigned to.
 *
 * An offer only says we could supply a pair; a store can hold the same size
 * itself. The location Shopify put the line on says whose stock was sold.
 * Reads only, and nothing about the customer.
 */
const ORDERS = `
  query OrderLocations($after: String, $query: String!) {
    orders(first: 25, after: $after, query: $query, sortKey: CREATED_AT) {
      pageInfo { hasNextPage endCursor }
      nodes {
        name
        createdAt
        cancelledAt
        lineItems(first: 10) { nodes { sku variantTitle quantity variant { id } } }
        fulfillmentOrders(first: 10) {
          nodes {
            status
            assignedLocation { name location { id } }
            lineItems(first: 10) { nodes { sku variantTitle totalQuantity } }
          }
        }
        fulfillments(first: 10) { createdAt location { id name } }
      }
    }
  }
`;

/*
 * What the shop says it holds of the sizes it sold, per location, and
 * whether it keeps selling them at zero. A level below zero is a pair sold
 * that was not there.
 */
const STOCK = `
  query SoldStock($ids: [ID!]!) {
    nodes(ids: $ids) {
      ... on ProductVariant {
        id
        inventoryPolicy
        inventoryQuantity
        inventoryItem {
          tracked
          inventoryLevels(first: 15) {
            nodes {
              updatedAt
              location { name }
              quantities(names: ["available", "on_hand"]) { name quantity }
            }
          }
        }
      }
    }
  }
`;

async function readSoldStock(graphql, ids) {
  const found = new Map();

  for (let i = 0; i < ids.length; i += 20) {
    const data = await graphql(STOCK, { ids: ids.slice(i, i + 20) });

    for (const node of data.nodes) {
      if (!node?.id) continue;

      found.set(node.id, {
        policy: node.inventoryPolicy,
        total: node.inventoryQuantity,
        tracked: node.inventoryItem?.tracked ?? null,
        levels: (node.inventoryItem?.inventoryLevels?.nodes || []).map((level) => ({
          location: level.location?.name || null,
          updatedAt: level.updatedAt,
          ...Object.fromEntries(level.quantities.map((q) => [q.name, q.quantity]))
        }))
      });
    }
  }

  return found;
}

export async function readOrderLocations({ graphql, since }) {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(since)) throw new Error("since must be YYYY-MM-DD");

  const orders = [];
  let after = null;

  do {
    const data = await graphql(ORDERS, { after, query: `created_at:>=${since}` });

    for (const order of data.orders.nodes) {
      orders.push({
        order: order.name,
        createdAt: order.createdAt,
        cancelledAt: order.cancelledAt || null,
        lines: order.lineItems.nodes,
        assigned: order.fulfillmentOrders.nodes.map((node) => ({
          status: node.status,
          location: node.assignedLocation?.name || null,
          locationId: node.assignedLocation?.location?.id || null,
          lines: node.lineItems.nodes
        })),
        shipped: order.fulfillments.map((node) => ({ at: node.createdAt, location: node.location?.name || null }))
      });
    }

    after = data.orders.pageInfo.hasNextPage ? data.orders.pageInfo.endCursor : null;
  } while (after);

  const ids = [...new Set(orders.flatMap((order) => order.lines.map((line) => line.variant?.id).filter(Boolean)))];
  const stock = ids.length ? await readSoldStock(graphql, ids) : new Map();

  for (const order of orders) {
    for (const line of order.lines) line.stock = stock.get(line.variant?.id) || null;
  }

  return orders;
}
