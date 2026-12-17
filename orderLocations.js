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
        lineItems(first: 10) { nodes { sku variantTitle quantity } }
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

  return orders;
}
