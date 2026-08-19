-- Does a partition drop appear in the logical replication stream?
--
-- It does not. This probe is the measurement behind docs/MVP-DESIGN.md 6.3
-- ("Unexplained size collapse is a state, not an absence"), kept runnable so
-- that the claim can be re-checked rather than believed.
--
-- The POSITIVE CONTROL is the point of the script. A probe that reports "zero
-- events" without first proving the slot is live has measured nothing.
--
-- Run against a disposable database with wal_level = logical:
--
--   docker exec -i <container> psql -U <user> -d <db> -v ON_ERROR_STOP=1 \
--     < scripts/probe-partition-visibility.sql
--
-- Expected output:
--   control_delete_events        10      <- the slot is live
--   rows_before                 190
--   rows_after                    0
--   events_from_drop_and_detach   0      <- 190 rows left in silence

DROP TABLE IF EXISTS quell_part CASCADE;
DROP TABLE IF EXISTS quell_part_feb CASCADE;
SELECT pg_drop_replication_slot('quell_part_probe')
  FROM pg_replication_slots WHERE slot_name = 'quell_part_probe';

CREATE TABLE quell_part (id int, ts date) PARTITION BY RANGE (ts);
CREATE TABLE quell_part_jan PARTITION OF quell_part
  FOR VALUES FROM ('2026-01-01') TO ('2026-02-01');
CREATE TABLE quell_part_feb PARTITION OF quell_part
  FOR VALUES FROM ('2026-02-01') TO ('2026-03-01');

SELECT slot_name FROM pg_create_logical_replication_slot('quell_part_probe', 'test_decoding');

INSERT INTO quell_part SELECT g, DATE '2026-01-15' FROM generate_series(1, 100) g;
INSERT INTO quell_part SELECT g, DATE '2026-02-15' FROM generate_series(101, 200) g;

-- Drain, so the next read shows only what follows.
SELECT count(*) AS drained_inserts
  FROM pg_logical_slot_get_changes('quell_part_probe', NULL, NULL);

-- POSITIVE CONTROL. Without this, a zero below proves nothing.
DELETE FROM quell_part WHERE ts = DATE '2026-02-15' AND id <= 110;
SELECT count(*) AS control_delete_events
  FROM pg_logical_slot_get_changes('quell_part_probe', NULL, NULL)
 WHERE data LIKE '%DELETE%';

-- THE MEASUREMENT.
SELECT count(*) AS rows_before FROM quell_part;
DROP TABLE quell_part_jan;
ALTER TABLE quell_part DETACH PARTITION quell_part_feb;
SELECT count(*) AS rows_after FROM quell_part;

SELECT count(*) AS events_from_drop_and_detach
  FROM pg_logical_slot_get_changes('quell_part_probe', NULL, NULL)
 WHERE data NOT LIKE 'BEGIN%' AND data NOT LIKE 'COMMIT%';

SELECT pg_drop_replication_slot('quell_part_probe');
DROP TABLE IF EXISTS quell_part CASCADE;
DROP TABLE IF EXISTS quell_part_feb CASCADE;
