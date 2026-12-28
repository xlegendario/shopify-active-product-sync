-- The sizes of the supplier network (supplierNetwork.js): what we can buy the
-- moment it sells, per store. Read by the consignment run and, for what the
-- store pays on an order, by the order intake.
create table if not exists supplier_network_listings (
  merchant_record_id text not null,
  sku text not null,
  size text not null,
  status text not null check (status in ('open', 'closed')),
  reason text,
  cost numeric,
  store_price numeric,
  product_name text,
  brand text,
  priced_at timestamptz,
  updated_at timestamptz not null default now(),
  primary key (merchant_record_id, sku, size)
);

alter table supplier_network_listings enable row level security;
