<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Kafka-free CDC with Apache SeaTunnel (spike)

This is an experiment, not a finished feature. It checks whether the real-time (CDC) path of this
project can run **without Kafka and Kafka Connect**, while everything after them stays the same:
the Debezium envelope parser, ownership routing, fencing, `meta.apply_staged_batch()`, the feature
flag, the cutover gate and Airflow.

Discussion: dev@fineract.apache.org, "[DISCUSS][GSOC2027] Kafka-free CDC for
fineract-business-intelligence with Apache SeaTunnel" (December 2026).

## How it works

```
  Fineract PostgreSQL (wal_level=logical, publication fbi_cdc)
        |  replication slot fbi_seatunnel_<source>
        v
  SeaTunnel Postgres-CDC source (one streaming job per source database)
        |  format = compatible_debezium_json -> rows of (topic, key, value)
        v
  SeaTunnel JDBC sink  --INSERT only-->  warehouse: landing.cdc_event
                                                |
                                                v
  drain-landing (new command in the existing sink jar)
     lock a batch (FOR UPDATE SKIP LOCKED)
     -> DebeziumEnvelopeParser -> OwnershipCache route -> WarehouseWriter
     -> meta.apply_staged_batch(table, 'KAFKA')
     -> delete the drained landing rows + save a cursor, in the SAME transaction
```

What replaces what:

| Kafka path | This path |
|---|---|
| Debezium on Kafka Connect | SeaTunnel Postgres-CDC source (embeds Debezium 1.9.8) |
| Kafka topic per table | One landing table in the warehouse |
| Kafka offsets in `meta.consumer_offsets` | Landing rows are deleted in the apply transaction; a per-source cursor is also kept in `meta.consumer_offsets` (`fbi-landing-drainer`, `landing:<source>`) |
| Dead-letter topic | `landing.cdc_dead_letter` |
| `sink run` | `sink drain-landing` |

The drainer writes as engine `KAFKA`, so it is a drop-in for the Kafka transport: no change to
`platform.sql`, the ownership rules or the control plane. (Renaming the engine to something like
`CDC` would be a follow-up if this path is kept.)

Why a landing table and not SeaTunnel's JDBC sink straight into `raw.*`: the JDBC sink would upsert
and delete rows directly, which skips fencing, the `(capture_generation, LSN)` ordering guard, soft
deletes and `meta.entity_change_log`. The landing table keeps one write path for every engine.

## Files

| Path | What it is |
|---|---|
| `sql/landing.sql` | Landing and dead-letter tables; `fbi_landing_writer` may only insert |
| `jobs/postgres-cdc-to-landing.conf.template` | The SeaTunnel job (one per source) |
| `scripts/render_job.py` | Fills the template from the table contract (same tables and columns as `controlplane/connectors.py`, PII left out) |
| `ingestion/ingestion-sink/.../LandingDrainer.java` | The `drain-landing` command |
| `ingestion/ingestion-sink/.../LandingDrainerPlanTest.java` | Unit tests for the drainer (10) |
| `tests/unit/test_seatunnel_cdc_job.py` | Unit tests for the job renderer (12) |

## Run it

Tested with SeaTunnel 3.1.0 (`connector-cdc-postgres` and `connector-jdbc` 3.1.0 from Maven
Central, sha1 checked, plus `postgresql-42.7.x.jar` in `lib/`), Java 17, the compose `warehouse`
and `fineract-db` (PostgreSQL 18.3).

1. Source database, as a DBA (the same role and publication the Debezium connector uses):

   ```bash
   psql -d fineract_default -c "CREATE ROLE fbi_cdc LOGIN REPLICATION PASSWORD '...'"
   psql -d fineract_default -c "GRANT CONNECT ON DATABASE fineract_default TO fbi_cdc; GRANT USAGE ON SCHEMA public TO fbi_cdc; GRANT SELECT ON ALL TABLES IN SCHEMA public TO fbi_cdc"
   psql -d fineract_default -c "CREATE PUBLICATION fbi_cdc FOR TABLE public.m_office, public.m_currency, ..."   # the 13 contract tables
   ```

2. Warehouse, as the admin role:

   ```bash
   psql -v engine_role=analytics_engine -f seatunnel-cdc/sql/landing.sql
   ```

3. Register the source with the CDC engine (`--engine KAFKA`), or start a shadow on an existing
   Python source (`ownership-apply --action start_shadow --engine KAFKA`), as in `docs/cdc-ingestion.md`.

4. Render and submit the SeaTunnel job (SeaTunnel's engine running in cluster mode):

   ```bash
   export SOURCE_ID=default SOURCE_DB=fineract_default \
          SOURCE_JDBC_URL=jdbc:postgresql://localhost:5433/fineract_default SOURCE_USER=fbi_cdc SOURCE_PASSWORD=... \
          WAREHOUSE_JDBC_URL=jdbc:postgresql://localhost:5434/analytics LANDING_USER=fbi_landing_writer LANDING_PASSWORD=...
   python seatunnel-cdc/scripts/render_job.py --out /secure/path/job-default.conf   # mode 600, holds passwords
   $SEATUNNEL_HOME/bin/seatunnel.sh --config /secure/path/job-default.conf --async
   ```

5. Run the drainer (same environment variables as the sink: `SINK_DB_URL`, `SINK_DB_USER`,
   `SINK_DB_PASSWORD`, `FBI_CONTRACT_PATH`; optional `LANDING_BATCH_ROWS`, `LANDING_POLL_MS`,
   `LANDING_DRAIN_ONCE=true`):

   ```bash
   java -jar ingestion/ingestion-sink/target/fineract-bi-sink.jar drain-landing
   ```

6. Check with the usual tools: `python -m controlplane.cli reconcile-source --source-id default`.

**Restarting SeaTunnel.** After a crash use `seatunnel.sh --restore-with-checkpoint <job id>`. For a
planned stop use `seatunnel.sh -s <job id>` (savepoint) and later `seatunnel.sh -r <job id>`. Do
**not** use `-r` after a crash: with no savepoint it silently starts a new snapshot (see finding 5).
A job restored from a checkpoint gets a new job id.

## Test results (2026-12-13)

Demo data from `warehouse/seed/`, traffic from the project's own load generator
(`fineract-bi-loadgen.jar source-workload`: new loans, repayments, reversals, deletes). Every check
is `controlplane.cli reconcile-source` (bucketed checksums of every contract column, source vs
warehouse), so "PASSED" means the warehouse matches the source row for row.

| # | Test | Result |
|---|---|---|
| 1 | Initial snapshot, 13 tables | All PASSED (4,630 events, drained in 3 s) |
| 2 | Live insert, update, delete, two-row transaction | Each lands once with its real LSN and txId; the delete becomes a soft-delete marker with its LSN |
| 3 | 100 tps for 60 s (6,001 source transactions) | All PASSED; latency p50 1.4 s, p95 2.3 s, max 5.5 s; no dead letters |
| 4 | `kill -9` of the SeaTunnel engine during 100 tps, restart, `--restore-with-checkpoint` | Streaming resumed (no new snapshot); 1,000 events landed twice (at-least-once replay) and were absorbed by the LSN guard; all PASSED |
| 5 | Same crash, but restored with `-r` | **Silent re-snapshot**: the gap's changes never arrive as events, deleted rows stay live. `reconcile-source` caught it: m_loan 988 mismatched, m_loan_transaction 109 mismatched + 47 deleted at source still live |
| 6 | `kill -9` of the drainer 3 times during 150 tps | All PASSED (70,292 rows): the apply-and-delete transaction is all or nothing |
| 7 | Savepoint stop during 100 tps, resume 40 s later with `-r` | All PASSED |
| 8 | WAL kept by the slot while only unpublished tables, or another database, are written (about 180 MB of WAL over 2.5 minutes) | Slot lag stayed at 0–56 bytes; no WAL build-up without heartbeats |
| 9 | Feature flag: second source on PYTHON, `start_shadow --engine KAFKA`, SeaTunnel fills `raw_shadow` during traffic, `cutover-gate`, self-approval, cutover by a second person, then traffic | Gate passed on 13/13 tables with 0 discrepancies; self-approval refused; after cutover all PASSED with every row `_ingest_engine = KAFKA` |
| 10 | Engine restarted with a 512 MB heap (both jobs via savepoint), 2 sources at 100 tps each for 90 s | Both sources PASSED; latency p50 1.65 s, p95 3.1–3.4 s, p99 4.5 s |
| 11 | Initial snapshot taken **while** 200 tps of traffic runs on a larger source (67k schedule rows) | All PASSED |
| 12 | PII: an update to `date_of_birth`, `firstname` and `mobile_no` of one client, read from the landing table before draining | The landed record has only the 14 contract columns of `m_client`; none of the personal fields appear anywhere in it |

Memory in test 10: SeaTunnel engine about 610 MB RSS (`-Xmx512m`, two jobs), drainer about 270 MB
RSS (`-Xmx256m`). For comparison the Kafka path's compose defaults are memory limits of 1 GB for
Kafka, 1 GB for Kafka Connect and 768 MB for the sink. Those are limits, not measured use, and the
Kafka stack was not run side by side here, so this is only a rough guide.

Latency follows SeaTunnel's checkpoint interval (5 s here), because the JDBC sink commits on
checkpoints and every 500 rows.

## Findings

1. **`require-replica-identity-full`.** SeaTunnel refuses to start unless every table has
   `REPLICA IDENTITY FULL`. Setting `require-replica-identity-full = false` gives the same source
   requirements as the Debezium connector (the default identity is enough: a delete only needs the key).
2. **Tombstones crash the job.** With `compatible_debezium_json`, the tombstone Debezium sends after
   a delete has a null value and SeaTunnel's `DebeziumJsonConverter.serializeValue` throws a
   `NullPointerException`. The job restarts from its last checkpoint, writes the same events again,
   hits the tombstone again, and loops forever. `tombstones.on.delete = false` fixes it (the Kafka
   path sets it too). Worth an upstream SeaTunnel issue.
3. **`topic.prefix` is ignored.** Every envelope says `source.name = postgres_cdc_source` and topics
   are `postgres_cdc_source.<schema>.<table>`. The job therefore writes its own `source_id` into each
   landing row and the drainer uses that.
4. **Snapshot rows have `lsn = 0`.** Debezium's own snapshot writes the slot's LSN. With 0, a snapshot
   row never overwrites a row that already has a real LSN. A fresh source is fine (tests 1, 9, 11),
   but a **re-snapshot of a source that already has data must bump its capture generation**, like
   re-creating a Debezium connector, or the snapshot is ignored.
5. **`-r` after a crash re-snapshots without warning** (test 5). Together with finding 4 this loses
   updates and deletes from the gap. Operators (or an Airflow task) must use
   `--restore-with-checkpoint` after a crash. The daily `reconcile-source` caught it here.
6. **Old embedded Debezium.** SeaTunnel 3.1.0 ships Debezium 1.9.8; the Kafka path uses Debezium
   Connect 3.4. It worked with PostgreSQL 18.3 in these tests, but fixes in newer Debezium versions
   only reach this path through SeaTunnel.
7. **At-least-once delivery.** Without the JDBC sink's XA mode, a restart writes the events since the
   last checkpoint again. The ordering guard makes that harmless (test 4); XA exactly-once was not tried.
8. **Landing order.** The drainer does not depend on landing order for correctness: the
   `(capture_generation, LSN)` guard decides, so several drainers should be able to run side by side (`SKIP LOCKED`); only one was tested.

## Not tested yet

- The other option from the mail, Debezium embedded in the sink, is now tested in
  [`../embedded-cdc/README.md`](../embedded-cdc/README.md), which also compares the two.
- Large tables (millions of rows), long runs, multiple SeaTunnel workers, managed PostgreSQL (RDS,
  Cloud SQL), TLS to the source, SeaTunnel's XA exactly-once mode, schema changes (new columns).
- Airflow tasks for the SeaTunnel job (submit, health, restore) and the connector reconciler's role
  (today it creates Kafka Connect connectors; here it would submit SeaTunnel jobs and drop stale slots).
- A side-by-side resource and latency run against the Kafka path on the same machine.
