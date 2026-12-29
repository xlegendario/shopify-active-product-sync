-- How often a product is read on StockX and GOAT, in hours (autopricePlan.js).
-- Empty = needed every day. Run this BEFORE deploying the code that reads it.
alter table public.market_products add column if not exists read_every_hours integer;
