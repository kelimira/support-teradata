# Enrichment: the denominator, and data that left without evidence

The two things the change stream cannot supply: a table size, and knowledge
of rows that vanished without producing an event.

Sections keep their original numbers. See [`../MVP-DESIGN.md`](../MVP-DESIGN.md) for the spine.

---

### 6.3 Enrichment — the denominator

**A row count without a table size is not a signal.** 400,000 rows deleted is 92% of
one table and 0.4% of another, and those are entirely different findings.

Table size comes from `pg_class.reltuples` or `pg_stat_user_tables.n_live_tup`,
sampled over the read-only monitoring connection. Estimates are sufficient —
proportion needs to be right to within a few percent, not exact — and it requires
nothing installed on the host.

Attribution shares that connection: sample `pg_stat_activity` for `backend_xid` and
join it to the `xid` carried in the stream's Begin message. Best-effort by
construction, and it fails in the right direction — long destructive transactions
are the ones sampling catches. Never guessed, never defaulted.

**Built** as `internal/enrich`, with the size-collapse comparison below. The live
sampling half belongs to M3, because it needs a connection; the comparison is pure
and testable without one, which is why it exists first.

#### Unexplained size collapse is a state, not an absence

Sampling table size does something the change stream cannot: it notices data that
left without leaving evidence.

Measured against a live database with a logical slot (`scripts/probe-partition-visibility.sql`):

```text
positive control: DELETE 10 rows      ->  10 delete events   (the slot is live)
DROP one partition, DETACH the other  ->   0 events
rows before 190, rows after 0
```

A table lost every row in silence. PostgreSQL does not replicate DDL, and the
logical replication protocol has no DDL message type at all.

That single fact has two faces. `pg_partman` retention defaults to `DETACH`, so
routine quarterly maintenance removes a large fraction of a table with **no delete
events**. And `DROP TABLE` is the attacker's free path for exactly the same reason.

So enrichment records a third outcome alongside "changes observed" and "no
change": **size collapsed with no stream evidence.** Absence of evidence and
evidence of absence are otherwise indistinguishable, and one of them is an attack.
What Quell reports in that state is an observation with an explicit gap — never a
detection, because the stream saw nothing to detect.

Two further silent holes share the root cause and are recorded here so nobody
rediscovers them: with `publish_via_partition_root = true`, truncates performed
directly on a partition are not replicated; and attaching a table into a published
partition tree does not replicate its existing contents. A detach and re-attach
round trip is silent in both directions.
