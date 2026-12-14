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

![Kafka path vs SeaTunnel vs embedded Debezium: memory, p95 latency, events re-sent after a crash, programs to run](img/comparison.svg)

| Lower is better | Kafka path (today) | **SeaTunnel + landing (proposed)** | Embedded Debezium |
|---|---|---|---|
| Memory, 2 sources | 1,330 MB (2,209 at compose defaults) | **about 880 MB** | 237 MB |
| Latency p95 | 1.2 s | **about 3 s** | 0.4 s |
| Events re-sent after a crash | 1,066 | **1,000** | 0 |
| Programs to run | 3 | **2** | 1 |

Every run reconciled row for row. The full results and the detailed comparison are below.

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

## Side-by-side with BI's Kafka path (2026-12-14)

BI's own Kafka path, run on the same machine against the same database containers, data, load
generator and reconcile checks: Kafka 4.1.1 (KRaft, one broker), Kafka Connect 4.1.1 with the
Debezium 3.4.3 PostgreSQL plugin, and BI's `fineract-bi-sink.jar`. They ran as plain processes
because the container images did not fit on the disk, with the settings from `compose.yaml`
(512 MB heaps, no topic auto-create, topics from `provision-topics`, the connector config from
`controlplane.cli connector-config`). Sources `k1` and `k2` are fresh databases, like the ones above.

| # | Test | Kafka path | Embedded (tests above) |
|---|---|---|---|
| K1 | Initial snapshot, 13 tables | PASSED in 4.8 s, after removing the heartbeat table from the publication (finding 8) | About 3 s |
| K2 | 100 tps for 60 s | PASSED; p50 0.78 s, p95 1.11 s | p50 0.23 s, p95 0.45 s |
| K3 | `kill -9` of Connect during 100 tps, restart | PASSED; **1,066 events published twice** (Connect flushes offsets every 5 s; the sink's LSN guard drops the repeats); p95 11.4 s for that run | 0 events replayed |
| K4 | `kill -9` of the sink during 100 tps, restart | PASSED; the new sink gets its partitions only after the dead consumer's session times out (45 s), so p50 18.8 s, p95 43.7 s for that run | Restart is just a start |
| K5 | Two sources at 100 tps each for 90 s, compose heaps (512 MB each) | Both PASSED; p50 0.84 s, p95 1.22 s; peak RSS Kafka 892 + Connect 992 + sink 337 = **2,209 MB** | 237 MB (`-Xmx256m`); p50 0.22 s, p95 0.37 s |
| K5b | Same, every heap at 256 MB | Both PASSED; p50 0.83 s, p95 1.21 s; peak RSS 484 + 640 + 211 = **1,330 MB** | 237 MB |
| K6 | WAL kept by an idle source's slot (`heartbeat_table` label set) while another database gets 100 tps | **Builds up**: 22 MB after 150 s and still growing; the heartbeat query ran but the slot did not move (finding 1) | 0–45 MB with a published, captured heartbeat table |
| K7 | Pause `k1`'s `m_loan` while `k1` and `k2` both get traffic | All six `m_loan` partitions held, so **`k2`'s `m_loan` stalled too** (5 rows in 40 s, while 1,445 of its transactions landed); after resume both PASSED (finding 3) | Only the paused source waits |
| K8 | Disk used by Kafka | 40 MB of topic data after about 200,000 events (3-day retention) | None |
| K9 | **30-minute soak, both paths at once on the same machine** (all Kafka-path heaps 256 MB): one busy source each at 100 tps (180,001 transactions each) and one idle source each | Busy `k1` PASSED (542,605 rows); p50 0.79 s, p95 1.13 s, p99 1.22 s, max 1.46 s; peak RSS 1,357 MB, flat after warm-up. **Idle `k2`'s slot held 657 MB after 30 min, growing about 22 MB a minute** | Busy `e5` PASSED (438,717 rows); p50 0.24 s, p95 0.40 s, p99 0.45 s, max 2.81 s; peak RSS 365 MB (`-Xmx256m`, two sources), flat after the first minutes; 0 dead letters, 0 offset warnings. Idle `e6` (heartbeat table) never above 20 MB |

The sink jar was built from this branch, so it includes the `OwnershipCache` fix (finding 2). That
fix does not affect these runs, because every source here is owned by KAFKA.

## Findings

1. **WAL builds up without a heartbeat table.** Debezium only moves the slot's confirmed LSN when it
   receives a change of a captured table. If only other tables or other databases on the same server
   change, the slot keeps all their WAL. Heartbeat records alone do not help (they repeat the last
   offset). A `heartbeat.action.query` on a table that is **not** in the publication does not help
   either (tested). It works when the heartbeat table is in the publication **and** in
   `table.include.list`; the worker then treats its events as heartbeats. The Kafka path's
   `heartbeat_table` label (`controlplane/connectors.py`) only sets the action query and does not add
   the table to `table.include.list`, and the Kafka stack shows the same build-up (test K6).
   Publishing the table does not help there either, because the connector then fails (finding 8).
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
   at the first event of a paused table, and every later event of that source waits too. The Kafka
   path holds that table's partitions instead. Its message key is only the row id, so every source
   uses every partition, and the paused table then waits for **all** sources (test K7). The
   SeaTunnel drainer also holds the whole source, but the backlog sits in the warehouse's landing
   table instead of in the source's WAL.

4. **Very slow `apply_staged_batch` calls, seen once on each path.** Embedded: right after a
   100k-row snapshot, one batch of streamed changes took about 6 minutes at 100% CPU in the
   warehouse, then the rest caught up in seconds and everything reconciled. **Kafka path (K2, first
   try):** right after `k1`'s first snapshot, both sink workers spent over 100 s per call on
   `m_loan` batches of about 300 rows, also at 100% CPU with no lock wait. After a sink restart the
   backlog applied in seconds. With `auto_explain` (5 s threshold) on for every later run, nothing
   was slow again. So the problem is in the shared write path, not in the embedded engine. Both
   times it hit a sink session that had just loaded a new source. The cause is still unknown (JIT is
   off, and staging tables are `ON COMMIT DELETE ROWS`). No writer sets a statement timeout, so one
   such call stalls its worker for as long as it runs.

5. **Snapshot rows have real LSNs.** Debezium's own snapshot gives every row the slot's LSN, so a
   re-snapshot overwrites older rows correctly (no capture-generation bump needed, unlike SeaTunnel
   finding 4).

6. **No wrong-flag trap on restart.** Starting the process again always resumes from the stored
   offset; there is no separate "restore" command to get wrong (unlike SeaTunnel finding 5).

7. **Retries inside the engine.** Debezium's async engine re-runs a failed batch handler on its own
   (with `errors.max.retries=-1`). That is safe here because nothing is marked processed before the
   commit, but an exception that escapes the handler is retried without our log line; a production
   version should catch and log everything inside `handleBatch`.

8. **BI's `heartbeat_table` label breaks the Kafka connector once the table is published.** With
   `publication.autocreate.mode=filtered`, Debezium 3.4 checks that the publication matches
   `table.include.list` and rewrites it if not. When the heartbeat table is in the publication
   (finding 1 shows it must be) but not in `table.include.list` (the control plane does not add it),
   the task fails with `Unable to update filtered publication fbi_cdc ... must be owner of
   publication fbi_cdc`. If `fbi_cdc` owned the publication, Debezium would quietly remove the
   heartbeat table from it instead. Either way the label cannot stop WAL build-up as it is wired
   today. The fix is the one the embedded worker uses: add the heartbeat table to
   `table.include.list` and its `id` to `column.include.list`, and have the sink treat its events as
   heartbeats. That's a small change in `connectors.py` and the sink, and a candidate for its own PR.

## Not tested yet

- Runs longer than 30 minutes, large tables (millions of rows), managed PostgreSQL (RDS, Cloud SQL), TLS to the source,
  schema changes (new columns), incremental snapshots (signals), Debezium's `snapshot.mode` options
  other than `initial`.
- Running the same source in two processes by mistake (Postgres refuses a second reader of an active
  slot, so the second engine should fail; not tested).
- Airflow tasks and the connector reconciler's role (here: start/stop engines and drop stale slots).

## Comparison: Kafka path vs SeaTunnel + landing table (A1) vs Debezium embedded in the sink (A2)

Same machine, same data, same checks; every figure is measured.

| | Kafka path (today, PR #102) | SeaTunnel + landing table (A1) | Debezium embedded (A2) |
|---|---|---|---|
| Processes to run | Kafka + Kafka Connect + sink | SeaTunnel engine + drainer | One (the embedded sink) |
| Memory, 2 sources (peak RSS) | 2,209 MB at compose heaps; 1,330–1,357 MB with 256 MB heaps | about 610 MB engine (`-Xmx512m`) + 270 MB drainer | **237 MB** (90 s), 365 MB over a 30-minute soak (`-Xmx256m`) |
| Download / jar | Kafka 133 MB + Debezium plugin 5 MB + 27 MB sink jar | SeaTunnel 3.1.0 distribution, 565 MB unpacked | 40 MB jar |
| Debezium version | 3.4.3 | 1.9.8 (inside SeaTunnel) | 3.4.3 |
| Latency p50 / p95 | 0.78–0.84 s / 1.1–1.2 s (same over 30 minutes) | 1.4–1.65 s / 2.3–3.4 s (follows the 5 s checkpoint) | **0.22–0.24 s / 0.37–0.45 s** (same over 30 minutes) |
| LSN in each change | Yes; snapshot rows real | Yes; snapshot rows 0 | Yes; snapshot rows real |
| Deletes | Yes | Yes; tombstones must be off or the job crashes in a loop | Yes |
| Crash recovery | Connect crash: 1,066 events sent twice (the guard absorbs them); sink crash: 45 s pause until the consumer group frees the partitions | At-least-once: 1,000 events replayed in one test; must use `--restore-with-checkpoint`; `-r` silently re-snapshots and lost deletes | **0 events replayed** in 4 crashes; restart = start |
| PII left out | Same connector config | Yes (checked on a landed record) | Yes (checked on a live record) |
| Snapshot under load | Not run on this path | PASSED | PASSED (one 6-minute slow batch on the first try, finding 4) |
| WAL when only other tables change | **Builds up** (657 MB in 30 minutes at 100 tps elsewhere); the `heartbeat_table` label cannot fix it as wired (finding 8) | No build-up | Builds up unless a published heartbeat table is used (supported; never above 20 MB in the soak) |
| Paused table | That table waits **for every source** | Whole source waits; backlog in the warehouse | Whole source waits; backlog in the source's WAL |
| Engine switch (shadow, gate, dual control) | Covered by PR #102's tests | PASSED | PASSED, including the switch back to Python |
| New code | None | about 540 lines (job template, renderer, drainer, landing SQL) | about 880 lines (module) |
| Upstream issues found | Heartbeat label and publication conflict (finding 8); shared fencing bug (finding 2) | Tombstone NPE loop; `topic.prefix` ignored; old Debezium | None in Debezium; one bug in BI's shared routing code (finding 2) |
| Who owns the hard parts | Kafka and Connect: offsets, retries, rebalancing; plus topic operations | SeaTunnel: checkpoints, restore, job lifecycle (REST API) | Us: offset store (small), engine lifecycle, one engine per source |

**Reading of the results.** The Kafka path is solid (every reconcile passed, latency under 1.5 s
for 30 minutes), but it is the heaviest to run: three processes and 1.3–2.2 GB for two sources.
Both Kafka-free options keep everything from `apply_staged_batch()` onward unchanged and
both reconcile in every test. The embedded engine is simpler to run (one small process, no landing
table, no checkpoints to restore), faster, uses a quarter of the memory and the same Debezium as the
Kafka path, and its offsets commit with the data, so crashes replay nothing. SeaTunnel brings its
own job management and does not hold WAL when captured tables are quiet, but needs care with
tombstones, restores and snapshot LSNs, and runs an old Debezium. On these numbers alone the
embedded engine is lighter. SeaTunnel is an Apache project, though, so the design note
(`docs/kafka-free-cdc-design-note.md`) proposes SeaTunnel, with the embedded engine as the
alternative.
