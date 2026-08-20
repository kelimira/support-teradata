-- Does a batched purge actually emit the transaction shape the corpus assumes?
--
-- The corpus asserts that a batched maintenance job commits transactions of
-- exactly the batch size with one partial remainder, and that batch
-- quantisation is therefore a usable discriminator. Every measurement built on
-- that assumption is measuring our imagination until it is checked against what
-- PostgreSQL actually emits.
--
-- It also checks the PL/pgSQL trap the corpus encodes as ben-08: transaction
-- control is legal only from a top-level DO or CALL, so the same loop wrapped
-- in a function is ONE transaction of every row.
--
-- Run against a disposable database with wal_level = logical:
--   docker exec -i <container> psql -U <user> -d <db> -v ON_ERROR_STOP=1 \
--     < scripts/probe-batching-shape.sql

DROP TABLE IF EXISTS quell_batch_probe CASCADE;
SELECT pg_drop_replication_slot('quell_batch_probe')
  FROM pg_replication_slots WHERE slot_name = 'quell_batch_probe';

CREATE TABLE quell_batch_probe (id bigserial PRIMARY KEY, payload text);
INSERT INTO quell_batch_probe (payload)
  SELECT 'row ' || n FROM generate_series(1, 1000) n;

SELECT slot_name FROM pg_create_logical_replication_slot('quell_batch_probe', 'test_decoding');

-- ---------------------------------------------------------------- batched --
-- A top-level DO block may commit, so this is the batched shape.
DO $$
DECLARE
  removed int;
BEGIN
  LOOP
    DELETE FROM quell_batch_probe
     WHERE id IN (SELECT id FROM quell_batch_probe ORDER BY id LIMIT 100);
    GET DIAGNOSTICS removed = ROW_COUNT;
    EXIT WHEN removed = 0;
    COMMIT;
  END LOOP;
END $$;

CREATE TEMP TABLE batched AS
SELECT xid, count(*) FILTER (WHERE data LIKE 'table %DELETE%') AS deletes
  FROM pg_logical_slot_get_changes('quell_batch_probe', NULL, NULL)
 GROUP BY xid HAVING count(*) FILTER (WHERE data LIKE 'table %DELETE%') > 0;

SELECT 'BATCHED' AS shape,
       count(*)        AS transactions,
       mode() WITHIN GROUP (ORDER BY deletes) AS modal_size,
       count(*) FILTER (WHERE deletes = (SELECT mode() WITHIN GROUP (ORDER BY deletes) FROM batched)) AS at_modal,
       count(DISTINCT deletes) AS distinct_sizes,
       min(deletes) AS smallest
  FROM batched;

-- -------------------------------------------------------------- unbatched --
-- The same loop inside a function, where COMMIT is not permitted.
INSERT INTO quell_batch_probe (payload)
  SELECT 'row ' || n FROM generate_series(1, 1000) n;
SELECT count(*) FROM pg_logical_slot_get_changes('quell_batch_probe', NULL, NULL);

CREATE FUNCTION quell_purge_in_function() RETURNS void AS $$
DECLARE
  removed int;
BEGIN
  LOOP
    DELETE FROM quell_batch_probe
     WHERE id IN (SELECT id FROM quell_batch_probe ORDER BY id LIMIT 100);
    GET DIAGNOSTICS removed = ROW_COUNT;
    EXIT WHEN removed = 0;
  END LOOP;
END $$ LANGUAGE plpgsql;

SELECT quell_purge_in_function();

CREATE TEMP TABLE unbatched AS
SELECT xid, count(*) FILTER (WHERE data LIKE 'table %DELETE%') AS deletes
  FROM pg_logical_slot_get_changes('quell_batch_probe', NULL, NULL)
 GROUP BY xid HAVING count(*) FILTER (WHERE data LIKE 'table %DELETE%') > 0;

SELECT 'UNBATCHED' AS shape,
       count(*)     AS transactions,
       max(deletes) AS largest_transaction
  FROM unbatched;

DROP FUNCTION quell_purge_in_function();
SELECT pg_drop_replication_slot('quell_batch_probe');
DROP TABLE IF EXISTS quell_batch_probe CASCADE;
