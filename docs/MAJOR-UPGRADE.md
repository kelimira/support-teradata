# Upgrading or restoring a monitored database

This applies to a PostgreSQL major-version upgrade (for example 16 to 17, on
RDS, Aurora or self-managed `pg_upgrade`), and to a restore from a snapshot or
a clone that takes the place of a monitored database.

Each of these starts a new PostgreSQL cluster, and a new cluster gets a new
`system_identifier`. The server records each monitored database under its
system identifier, so before agent 0.1.14 an upgraded database was refused
with `409 another server is registered under this database name`. The only
way out was to delete the database in Elastio and add it again, which lost its
history and its key (elastio/blue-stack#18080).

From agent 0.1.14 the record moves to the new server, and its history and key
stay with it. This needs a server that supports rebinding (shared-services
with elastio/blue-stack#18080).

## Before you start

- The agent must use the key from this database's setup under Database
  monitoring. Another database's key, or an all-scopes key, cannot move a
  record.
- A logical replication slot blocks a major-version upgrade, so it has to be
  dropped. Changes committed between dropping the slot and the agent
  re-creating it are **not observed**. Keep that window short, and if you can,
  hold application writes during the upgrade.

## Major-version upgrade (same endpoint)

1. **Stop the agent.** On ECS (the Terraform module), scale its service to
   zero and wait until the task has stopped:
   ```sh
   aws ecs update-service --cluster <cluster> --service <service> --desired-count 0
   aws ecs wait services-stable --cluster <cluster> --services <service>
   ```
   With Docker Compose or systemd, stop the container or unit.
2. **Drop the slot** on the primary, as a user with the REPLICATION privilege:
   ```sql
   SELECT pg_drop_replication_slot('elastio_monitor');  -- your ELASTIO_DBMON_SLOT
   ```
   Leave the publication in place. Publications survive the upgrade.
3. **Upgrade** the database.
4. **Start the agent** (`--desired-count 1`, or start the container or
   unit). The agent then:
   - registers and is told `SYSTEM_IDENTIFIER_CHANGED`;
   - asks the server to rebind, and the server moves the record. You will see
     `REBOUND -- the server moved this database's record from system
     identifier A to B` in the log;
   - re-creates its slot (`re-created replication slot "elastio_monitor"
     (pgoutput)`) and starts streaming.
5. **Check** under Database monitoring that the database is streaming, and
   that its earlier detections and metrics are still listed.

The agent only creates a slot after a rebind, under the name it was deployed
with, and only when no slot of that name exists. If it cannot create one (the
log says why), create it yourself:

```sql
SELECT pg_create_logical_replication_slot('elastio_monitor', 'pgoutput');
```

Until a slot exists, the database shows a coverage gap: "replication slot
does not exist".

## Restore or clone to a new endpoint

Follow the same steps, with two changes:

- Point `ELASTIO_DBMON_DATABASE_URL` (the module's `database_url`) at the new
  endpoint.
- Set `ELASTIO_DBMON_REBIND_ALLOW_HOST_CHANGE=true` for the restart that
  rebinds. Without it the server refuses a rebind whose host or port differs
  from the one on record, so a clone that is pointed at the record by mistake
  cannot take it over. Remove the variable once the database is streaming.
  The Terraform module (`aws-elastio-database-monitoring-agent` 0.1.x) does
  not expose this variable yet; until it does, add it to the task
  definition's environment by hand for that one restart.

If the restored database has no publication, create it before starting the
agent (the agent never creates one):

```sql
CREATE PUBLICATION elastio_monitor FOR ALL TABLES;
```

## When the server refuses

The agent stops and logs the server's reason. Each reason has a fix:

| Reason | What to do |
|---|---|
| the server this database is registered to is still reporting | Another agent is still heartbeating for this database. Stop it, wait 90 seconds (three heartbeats), and start this one again. |
| registered at host:port and this server answers at host:port | The endpoint changed. If this is the restore you meant, set `ELASTIO_DBMON_REBIND_ALLOW_HOST_CHANGE=true`. |
| a rebind needs the gateway to identify this database's own key | Deploy the agent with the key from this database's setup. |
| another server is registered under database "…" (no rebind offered) | The key is not this database's, or the server does not support rebinding yet. Check `ELASTIO_DBMON_DATABASE_URL` and the key. |

## What the server checks, and why it is safe

The server moves a record to a new system identifier only when **all** of
these are true:

1. The gateway identified the calling key, and it is the key this database's
   record was issued. This does not depend on the key-binding rollout flag.
2. The registration names the same database, in the same tenant.
3. The host and port match the record, or the operator set the host-change
   variable.
4. The old server's agent has not heartbeated for three heartbeat intervals.
   If two servers run at once under one key, for example a clone started
   beside its original, the live one keeps the record.

Every move is written to `quell.agent_rebinds` with both identities, hosts,
versions and the key. Windows, detections, incidents and metrics are stored
by the record's id, so they stay with the database.
