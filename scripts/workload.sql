-- Schema and seed for scripts/workload.sh.
--
-- MEASUREMENT INSTRUMENT. This is not a benchmark and not a product fixture: it
-- exists so the benign half of the corpus can be CAPTURED rather than authored
-- (docs/MVP-DESIGN.md 8.2.1). Every table here exists to exercise a key shape or
-- a job the corpus already models by hand.
--
-- Honest limit, and it bounds everything measured from this file: the jobs below
-- are ones WE chose. Comparing them against fixtures we also wrote compares two
-- imaginations. What this establishes is emission fidelity -- that PostgreSQL
-- emits the shapes the fixtures assert -- and window fidelity. It does not
-- establish that these are the jobs real databases run. Only a design partner's
-- database answers that.

DROP SCHEMA IF EXISTS qw CASCADE;
CREATE SCHEMA qw;

-- Monotonic bigserial key: the shape ben-06 assumes a purge removes as a low

-- gen_random_bytes, for the in-place encryption in beat 4.
CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- contiguous prefix.
CREATE TABLE qw.events (
  id         bigserial PRIMARY KEY,
  payload    text,
  created_at timestamptz NOT NULL DEFAULT now()
);

-- UUIDv4 key: no time locality at all, so an ordinary purge scatters across the
-- whole key space. This is ben-07, and it is the case where key-range shape gives
-- the wrong answer at the highest benign volume.
CREATE TABLE qw.sessions (
  id      uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  token   text,
  expires timestamptz
);

-- Composite key: exercises the composite_keys path, which no single-column
-- fixture reaches.
CREATE TABLE qw.cart_items (
  cart_id bigint,
  sku     text,
  qty     int,
  PRIMARY KEY (cart_id, sku)
);

-- Soft delete then hard delete: ben-09. Rows are marked at arbitrary points in
-- the table's life, so the sweep's keys are scattered by construction and the
-- correlating column (deleted_at) is not carried by a Delete message.
CREATE TABLE qw.customers (
  id         bigserial PRIMARY KEY,
  name       text,
  deleted_at timestamptz
);

-- The erasure cascade, with REAL foreign keys so the database enforces the
-- ordering rather than the script imposing one. Measured: PostgreSQL emits the
-- PARENT first, which is the opposite of what the authored fixture encodes -- see
-- internal/corpus/helpers.go and issue #46.
CREATE TABLE qw.accounts (
  id   bigserial PRIMARY KEY,
  name text
);
-- memo is the column beat 4 encrypts in place. It is ordinary business text so
-- that the room can read it before the attack and see that it is gone after --
-- a numeric column set to NULL demonstrates the same detection and shows the
-- audience nothing.
CREATE TABLE qw.invoices (
  id         bigserial PRIMARY KEY,
  account_id bigint REFERENCES qw.accounts(id) ON DELETE CASCADE,
  total      numeric,
  memo       text
);
CREATE TABLE qw.invoice_lines (
  id         bigserial PRIMARY KEY,
  invoice_id bigint REFERENCES qw.invoices(id) ON DELETE CASCADE,
  detail     text
);

-- TRUNCATE-and-reload target: ben-11 and ben-12, and the pair mal-04 must be
-- separated from.
CREATE TABLE qw.dim_product (
  id   int PRIMARY KEY,
  name text
);

-- Insert-only control. Nothing ever deletes from this, so a run that reports a
-- deletion here is reporting something that did not happen.
CREATE TABLE qw.audit_log (
  id   bigserial PRIMARY KEY,
  note text
);

-- Seed. Sizes are deliberately modest: the shapes are what matter, and a capture
-- that takes ten minutes to drain is one nobody runs twice.
INSERT INTO qw.events (payload)
  SELECT 'evt-' || g FROM generate_series(1, 20000) g;
INSERT INTO qw.sessions (token, expires)
  SELECT 'tok-' || g, now() + (g || ' seconds')::interval FROM generate_series(1, 8000) g;
INSERT INTO qw.cart_items (cart_id, sku, qty)
  SELECT g / 5, 'sku-' || (g % 400), 1 + (g % 4) FROM generate_series(1, 6000) g;
INSERT INTO qw.customers (name, deleted_at)
  SELECT 'cust-' || g, CASE WHEN g % 7 = 0 THEN now() - '30 days'::interval END
  FROM generate_series(1, 5000) g;
INSERT INTO qw.accounts (name) SELECT 'acct-' || g FROM generate_series(1, 500) g;
INSERT INTO qw.invoices (account_id, total, memo)
  SELECT 1 + (g % 500), (g % 900)::numeric,
         'Net 30. Warehouse ' || (g % 40) || '. PO ' || g || '. Contact accounts payable.'
  FROM generate_series(1, 4000) g;
INSERT INTO qw.invoice_lines (invoice_id, detail)
  SELECT 1 + (g % 4000), 'line-' || g FROM generate_series(1, 16000) g;
INSERT INTO qw.dim_product (id, name) SELECT g, 'prod-' || g FROM generate_series(1, 2000) g;

ANALYZE qw.events;
ANALYZE qw.sessions;
ANALYZE qw.cart_items;
ANALYZE qw.customers;
ANALYZE qw.invoices;
ANALYZE qw.invoice_lines;
