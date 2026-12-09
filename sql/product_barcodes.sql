-- What StockX said about a size's barcode, cached by barcodes.js so the
-- shared StockX key is asked once per product. ean null = StockX has no
-- valid code for that size; asked again after BARCODE_STOCKX_RETRY_DAYS.
-- bol_barcodes (sneakerask-consignment) is read first and never written here.
create table if not exists public.product_barcodes (
  sku text not null,
  size text not null,
  ean text,
  source text not null default 'stockx',
  stockx_product_id text,
  checked_at timestamptz not null default now(),
  primary key (sku, size)
);

alter table public.product_barcodes enable row level security;
