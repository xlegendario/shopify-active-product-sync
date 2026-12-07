-- Store margins from the Pricing tab also price our Lojiq Stock (Dario, 06-12-2026).
-- lojiq_stock goes on when a store saves its margins in the portal; until then
-- the consignment push keeps pricing it on the Firm Range in Merchants.
alter table autoprice_settings
  add column if not exists lojiq_stock boolean not null default false;
