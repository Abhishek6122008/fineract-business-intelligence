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

# Spike: Debezium embedded in the sink (no Kafka, no SeaTunnel)

This is the second Kafka-free option from the dev@ thread "[DISCUSS][GSOC2027] Kafka-free CDC for
fineract-business-intelligence with Apache SeaTunnel". The first option, SeaTunnel plus a landing
table, is in [`../seatunnel-cdc/README.md`](../seatunnel-cdc/README.md). The comparison of the two
is at the end of this page.

It is a spike: enough to measure, not production code.

## How it works

```
Fineract PostgreSQL --(slot + publication)--> Debezium Engine 3.4 inside the JVM
                                                 |  one engine per source, one JVM for many sources
                                                 v
                                   EmbeddedCdcWorker (handleBatch)
                                     parse  -> DebeziumEnvelopeParser   (unchanged)
                                     route  -> OwnershipCache           (unchanged)
                                     write  -> WarehouseWriter / meta.apply_staged_batch (unchanged)
                                     offset -> embedded.source_offset   (same transaction as the data)
```

- The Debezium PostgreSQL connector runs as a library (`debezium-embedded`, the same 3.4 line as
  the `quay.io/debezium/connect:3.4` image the Kafka path uses). Its settings come from the table
  contract the same way `controlplane/connectors.py` builds the Kafka connector: same tables, same
  columns (PII left out unless `FBI_EXCLUDE_PII=false`), same value formats, `tombstones.on.delete=false`.
- Each record is turned into exactly the JSON the Kafka path puts on its topics (Kafka Connect's
  `JsonConverter`, schemas off), so the existing parser reads it unchanged.
- Every batch is written in **one transaction**: dead letters, the Debezium offset of the last
  record, and the data (`WarehouseWriter`, which calls `meta.apply_staged_batch` and commits).
  Only after that commit are the records marked processed, so Debezium never confirms an LSN to
  the slot that the warehouse does not already hold.
- `WarehouseOffsetStore` is the Debezium offset store. It reads offsets from
  `embedded.source_offset`; its write method stores nothing (the worker already did) and only
  checks that what Debezium would have stored matches what the worker stored (0 mismatches in
  every run).
- It writes as engine `KAFKA`, so fencing, the feature flag, shadow, the cutover gate and dual
  control all work with no change to `platform.sql` or the control plane.
- Sources, hosts and passwords come from `meta.source_registry`, with the same `env:` / `file:`
  secret rules as `controlplane/secrets.py`. Slots are named `fbi_emb_<source>_g<generation>`.

## Files

| File | What it is |
|---|---|
| `ingestion/ingestion-embedded/` | New Maven module, shaded jar `fineract-bi-embedded.jar` (40 MB) |
| `.../EmbeddedCdcApplication.java` | Main: one engine per source in `EMBEDDED_SOURCES`, exits non-zero if an engine fails |
| `.../EmbeddedCdcWorker.java` | Change consumer: parse, route, write data + offset in one transaction |
| `.../WarehouseOffsetStore.java` | Debezium offset store backed by the warehouse |
| `.../EmbeddedConfig.java` | Debezium settings from the contract (mirrors `connectors.py`) |
| `.../SourceSettings.java` | Source registry row + secret resolution |
| `.../EmbeddedCdcWorkerTest.java` | 14 unit tests (routing, holds, poison events, heartbeats, offset format, config, secrets) |
| `sql/embedded.sql` | `embedded.source_offset`, `embedded.dead_letter` and grants |

## Run it

1. Source database: the same `fbi_cdc` role and `fbi_cdc` publication the Kafka connector uses.
   For sources where the captured tables can go quiet while other tables or databases stay busy,
   also add a heartbeat table to the publication and label the source (see finding 1):

   ```sql
   CREATE TABLE public.fbi_heartbeat (id int PRIMARY KEY, ts timestamptz);
   GRANT SELECT, INSERT, UPDATE ON public.fbi_heartbeat TO fbi_cdc;
   ALTER PUBLICATION fbi_cdc ADD TABLE public.fbi_heartbeat;
   ```
   ```sql
   -- warehouse
   UPDATE meta.source_registry SET labels = labels || '{"heartbeat_table":"public.fbi_heartbeat"}' WHERE source_id = 'bank-a';
   ```

2. Warehouse, as the admin role: `psql -v engine_role=analytics_engine -f embedded-cdc/sql/embedded.sql`

3. Register the source with `--engine KAFKA` (or `start_shadow --engine KAFKA` on a Python source).

4. Run (sink environment variables plus the source passwords):

   ```bash
   EMBEDDED_SOURCES=bank-a,bank-b FBI_SRC_BANK_A_PASSWORD=... FBI_SRC_BANK_B_PASSWORD=... \
   SINK_DB_URL=... SINK_DB_USER=analytics_engine SINK_DB_PASSWORD=... FBI_CONTRACT_PATH=contracts/fineract_tables.json \
   java -Xmx256m -jar ingestion/ingestion-embedded/target/fineract-bi-embedded.jar
   ```

   Restarting after a crash or a stop is just starting it again: it resumes from the warehouse.

## Test results (2026-12-13)

Same setup as the SeaTunnel spike: compose `fineract-db` and `warehouse` (PostgreSQL 18.3), demo data
from `warehouse/seed/`, traffic from the project's load generator (new loans, repayments, reversals,
deletes), and every check is `controlplane.cli reconcile-source` (bucketed checksums of every
contract column), so "PASSED" means the warehouse matches the source row for row. Each test used a
fresh source database.

| # | Test | Result |
|---|---|---|
| 1 | Initial snapshot, 13 tables (`emb1`) | All PASSED (4,627 rows) in about 3 s; snapshot rows carry the slot's real LSN, not 0 |
| 2 | Live update, delete, two-statement transaction | Each lands once with its LSN; the delete becomes a soft-delete marker with its LSN |
| 2b | PII: a live `m_client` change captured with the same config | Only the 14 contract columns; no `date_of_birth`, names or phone anywhere in the record |
| 3 | 100 tps for 60 s | All PASSED; latency p50 0.23 s, p95 0.45 s; 0 dead letters |
| 4 | `kill -9` during 100 tps, restart | All PASSED; the first record after restart was the one right after the stored offset: **0 events replayed** |
| 5 | `kill -9` three times during 150 tps | All PASSED (93,074 rows); 0 events replayed each time |
| 6 | Clean stop (SIGTERM) during traffic, start again 40 s later | Stopped in 2 s; all PASSED |
| 7 | WAL kept by the slot while only unpublished tables, or another database, are written | **Builds up** (300 MB held after 300 MB of writes) unless a heartbeat table is published and captured; then 0–45 MB, and the 399 MB already held was freed within seconds (finding 1) |
| 8 | Feature flag: `emb2` on PYTHON, `start_shadow --engine KAFKA`, traffic, Python incremental, `cutover-gate`, self-approval, cutover by a second person | Gate 13/13, 0 discrepancies; self-approval refused; after cutover all PASSED, latency p50 0.22 s |
| 8b | **Switch back**: `start_shadow --engine PYTHON`, gate, cutover to PYTHON, traffic | Gate 13/13, 0 discrepancies; Python owns it again, all PASSED. Exposed a fencing bug that also affects the Kafka sink (finding 2) |
| 9 | Pause one table during traffic, resume 30 s later | Whole source waits (finding 3); after resume all PASSED |
| 10 | Initial snapshot of a larger source (3,000+ loans, 50k schedule rows) **while** 200 tps of traffic runs | All PASSED. First run: one `apply_staged_batch` call took about 6 minutes at 100% CPU before it caught up (finding 4); second run on a new source converged in 105 s with no slow call |
| 11 | Two sources at 100 tps each for 90 s, one JVM, `-Xmx256m` | Both PASSED; **237 MB RSS** for the whole process; latency p50 0.22 s, p95 0.37 s, p99 0.42 s |

Unit tests: 14 in `EmbeddedCdcWorkerTest`; all 327 Java tests that need no containers pass.

## Findings

1. **WAL builds up without a heartbeat table.** Debezium only moves the slot's confirmed LSN when it
   receives a change of a captured table. If only other tables or other databases on the same server
   change, the slot keeps all their WAL. Heartbeat records alone do not help (they repeat the last
   offset). A `heartbeat.action.query` on a table that is **not** in the publication does not help
   either (tested). It works when the heartbeat table is in the publication **and** in
   `table.include.list`; the worker then treats its events as heartbeats. The Kafka path's
   `heartbeat_table` label (`controlplane/connectors.py`) only sets the action query and does not add
   the table to `table.include.list`, so it looks affected too; worth checking on the Kafka stack.
   SeaTunnel did not show this in its test 8 (why was not investigated).

2. **Skips for Python-owned tables are fenced forever (bug in the shared code, Kafka sink too).**
   `OwnershipCache` loads only ownership rows where KAFKA is the engine or the shadow engine. For any
   other row the route is SKIP with epoch 0, but `WarehouseWriter.verifySkips` compares it with the
   real epoch in `meta.ingestion_ownership` (6 here), so every batch with such an event is rejected
   as stale, the worker reloads ownership, gets epoch 0 again, and loops. Here it stopped `emb2` at
   the moment it was switched back to Python. In the Kafka sink the same happens to any event for a
   Python-owned table (backlog after a switch back, or a cutover of only some tables), and because
   topics are shared by all sources it blocks that partition for every source. Fix tested here:
   load all ownership rows (`route()` already returns SKIP with the real epoch for non-KAFKA rows);
   0 fences afterwards, and all 327 tests still pass. To be sent as its own PR with a test.

3. **A paused table stops the whole source.** One source is one ordered stream, so the worker waits
   at the first event of a paused table, and every later event of that source waits too (the Kafka
   path only holds that table's partitions; the SeaTunnel drainer also holds the whole source, but
   the backlog sits in the warehouse's landing table instead of in the source's WAL).

4. **One very slow `apply_staged_batch` call (not reproduced).** Right after a 100k-row snapshot,
   one batch of streamed changes took about 6 minutes at 100% CPU in the warehouse, then the rest
   caught up in seconds and everything reconciled. A second run with `auto_explain` did not
   reproduce it. Likely cause (unconfirmed): planner statistics of the raw tables were still from
   before the snapshot loaded them. The Kafka sink uses the same function and has no statement
   timeout either, so this is worth a closer look (e.g. `ANALYZE` after a snapshot, or a timeout
   with retry).

5. **Snapshot rows have real LSNs.** Debezium's own snapshot gives every row the slot's LSN, so a
   re-snapshot overwrites older rows correctly (no capture-generation bump needed, unlike SeaTunnel
   finding 4).

6. **No wrong-flag trap on restart.** Starting the process again always resumes from the stored
   offset; there is no separate "restore" command to get wrong (unlike SeaTunnel finding 5).

7. **Retries inside the engine.** Debezium's async engine re-runs a failed batch handler on its own
   (with `errors.max.retries=-1`). That is safe here because nothing is marked processed before the
   commit, but an exception that escapes the handler is retried without our log line; a production
   version should catch and log everything inside `handleBatch`.

## Not tested yet

- A side-by-side run against the Kafka stack on the same machine (root disk too full for the images).
- Large tables (millions of rows), long runs, managed PostgreSQL (RDS, Cloud SQL), TLS to the source,
  schema changes (new columns), incremental snapshots (signals), Debezium's `snapshot.mode` options
  other than `initial`.
- Running the same source in two processes by mistake (Postgres refuses a second reader of an active
  slot, so the second engine should fail; not tested).
- Airflow tasks and the connector reconciler's role (here: start/stop engines and drop stale slots).

## Comparison: SeaTunnel + landing table (A1) vs Debezium embedded in the sink (A2)

Same machine, same data, same checks. "Kafka path" figures are the compose memory limits, not
measured use.

| | SeaTunnel + landing table (A1) | Debezium embedded (A2) |
|---|---|---|
| Processes to run | SeaTunnel engine + drainer | One (the embedded sink) |
| Memory, 2 sources | about 610 MB engine (`-Xmx512m`) + 270 MB drainer | **237 MB** total (`-Xmx256m`) |
| Kafka path, for reference | Kafka 1 GB + Connect 1 GB + sink 768 MB (limits) | same |
| Download / jar | SeaTunnel 3.1.0 distribution, 565 MB unpacked | 40 MB jar |
| Debezium version | 1.9.8 (inside SeaTunnel) | 3.4.3 (same line as the Kafka path) |
| Latency p50 / p95 | 1.4–1.65 s / 2.3–3.4 s (follows the 5 s checkpoint) | **0.22–0.24 s / 0.37–0.45 s** |
| LSN in each change | Yes; snapshot rows 0 | Yes; snapshot rows real |
| Deletes | Yes; tombstones must be off or the job crashes in a loop | Yes |
| Crash recovery | At-least-once: 1,000 events replayed in one test; must use `--restore-with-checkpoint`; `-r` silently re-snapshots and lost deletes | **0 events replayed** in 4 crashes; restart = start |
| PII left out | Yes (checked on a landed record) | Yes (checked on a live record) |
| Snapshot under load | PASSED | PASSED (one 6-minute slow batch on the first try, finding 4) |
| WAL when only other tables change | No build-up | Builds up unless a published heartbeat table is used |
| Paused table | Whole source waits; backlog in the warehouse | Whole source waits; backlog in the source's WAL |
| Engine switch (shadow, gate, dual control) | PASSED | PASSED, including the switch back to Python |
| New code | about 540 lines (job template, renderer, drainer, landing SQL) | about 880 lines (module) |
| Upstream issues found | Tombstone NPE loop; `topic.prefix` ignored; old Debezium | None in Debezium; one bug in BI's shared routing code (finding 2) |
| Who owns the hard parts | SeaTunnel: checkpoints, restore, job lifecycle (REST API) | Us: offset store (small), engine lifecycle, one engine per source |

**Reading of the results.** Both keep everything from `apply_staged_batch()` onward unchanged and
both reconcile in every test. The embedded engine is simpler to run (one small process, no landing
table, no checkpoints to restore), faster, uses a quarter of the memory and the same Debezium as the
Kafka path, and its offsets commit with the data, so crashes replay nothing. SeaTunnel brings its
own job management and does not hold WAL when captured tables are quiet, but needs care with
tombstones, restores and snapshot LSNs, and runs an old Debezium. For BI, the embedded engine looks
like the better default; SeaTunnel stays interesting where a site already runs it (for example for
the migration tooling in PR #152).
