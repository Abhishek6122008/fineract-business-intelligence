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

# Design note: real-time CDC for BI without Kafka

Status: draft for discussion on dev@ ("[DISCUSS][GSOC2027] Kafka-free CDC for
fineract-business-intelligence with Apache SeaTunnel"). Evidence: two spikes on branch
`spike/embedded-debezium`, results in `seatunnel-cdc/README.md` and `embedded-cdc/README.md`.

## Problem

PR #102 gave BI real-time, delete-aware ingestion: Debezium on Kafka Connect writes each change to
Kafka, and the Java sink applies it with `meta.apply_staged_batch()`, behind fencing, the ownership
feature flag, the shadow and cutover gate, and Airflow. For a small or mid-sized Fineract
deployment, the Kafka part (a broker, Kafka Connect, topic management, 2 GB of container memory
limits for Kafka and Connect alone; 1.3-2.2 GB measured for two sources) is often more to run than the rest of BI together. The goal is the
same guarantees with fewer moving parts, as an option next to the Kafka path, not a replacement.

## Constraints

- Everything from `apply_staged_batch()` onward stays unchanged: parser, routing, fencing, epochs,
  the `(capture_generation, LSN)` guard, soft deletes, `entity_change_log`, shadow, cutover gate,
  dual control, reconcile, Airflow.
- No changes to apache/fineract. The source setup (role, publication, slot) stays the one the
  Debezium connector uses.
- Same contract and PII rules: one source of truth, `contracts/fineract_tables.json`.
- A crash must never lose a change or apply one twice in a way the guard cannot absorb.

## Options tested

**A. SeaTunnel + landing table.** SeaTunnel's Postgres-CDC writes Debezium-style records into
`landing.cdc_event` in the warehouse; a `drain-landing` command in the sink applies them and deletes
them in one transaction.

**B. Debezium embedded in the sink.** The Debezium PostgreSQL connector runs as a library inside the
sink process, one engine per source; each batch's data and Debezium offset are committed in one
warehouse transaction.

Both write as engine `KAFKA`, so the control plane needed no change. Both passed every reconcile
check: snapshot, live changes and deletes, traffic up to 200 tps, `kill -9` during traffic,
planned stops, snapshot under load, and the Python-to-CDC switch with shadow, gate and second-person
approval (B also the switch back).

BI's Kafka path was also measured on the same machine with the same checks (results in
`embedded-cdc/README.md`, tests K1-K9, including a 30-minute soak of both paths at once), so the
table compares all three.

![Kafka path vs SeaTunnel vs embedded Debezium](../embedded-cdc/img/comparison.svg)

| | Kafka path (today) | A. SeaTunnel + landing | B. Embedded Debezium |
|---|---|---|---|
| Processes | 3 (Kafka, Connect, sink) | 2 (engine, drainer) | 1 |
| Memory, 2 sources (peak RSS) | 2.2 GB at compose heaps; 1.3 GB at 256 MB heaps | about 880 MB | 237 MB; 365 MB over 30 minutes |
| Latency p50 / p95 | 0.8 s / 1.2 s | 1.5 s / 3 s | 0.22 s / 0.4 s |
| Crash replay | Connect crash: 1,066 events sent twice (guard absorbs); sink crash: 45 s pause | at-least-once (1,000 events in one test); wrong restore flag silently re-snapshots | none (offset commits with the data) |
| Debezium | 3.4.3 | 1.9.8 inside SeaTunnel | 3.4.3 |
| Snapshot LSNs | real | 0 (re-snapshot needs a generation bump) | real |
| Quiet captured tables, busy others | WAL builds up (657 MB in 30 minutes); the heartbeat label can't fix it as wired | no WAL build-up | needs a published heartbeat table (supported; under 20 MB in 30 minutes) |
| Paused table | that table waits for every source | source waits, backlog in the warehouse | source waits, backlog in the source WAL |
| Rough edges found | heartbeat label vs filtered publication | tombstone NPE loop, `topic.prefix` ignored | none in Debezium |

## Recommendation (for discussion)

Build option A, SeaTunnel, as the Kafka-free path. Option B stays as a documented alternative if
the community prefers it.

- **An Apache project.** SeaTunnel is an ASF project, so BI builds on the Apache ecosystem rather
  than on a third-party library. The SeaTunnel setup from PR #152 is reused, not new.
- **Lighter than today.** It needs two programs and about 880 MB for two sources, against three
  programs and 1.3-2.2 GB for the Kafka path.
- **Fast enough for BI.** Latency is about 1.5 s typical and 3 s slow-case (p95), which is fine
  for reporting.
- **No WAL build-up.** It was the only option where quiet captured tables did not hold WAL.
- **SeaTunnel manages the hard parts.** It owns jobs, checkpoints and restores (REST API).

Its rough edges are known and each has a workaround: turn tombstones off, restore with
`--restore-with-checkpoint`, and bump the capture generation for a re-snapshot. The project would
report them upstream and help fix them in SeaTunnel: the tombstone crash loop, `topic.prefix`
being ignored, and the Debezium version (1.9.8).

Option B came out even lighter (one process, 237 MB, 0.4 s p95, no replay after a crash). If the
community prefers it, the same plan applies with B's runner in place of A's.

## What the project would build (either option)

1. Engine runner and configuration from the contract (B: the `ingestion-embedded` module; A: job
   generator and a `seatunnel` compose profile).
2. Warehouse tables, permissions and retention in `platform.sql` (offsets and dead letters; for A
   also the landing table).
3. Production hardening of the worker: error handling inside the batch handler, statement timeout
   with retry, metrics, one engine per source enforced.
4. Testcontainers exactness suite mirroring `SinkKafkaPostgresTest`: exactly-once application,
   restart, poison event, paused table, stale epoch, switch back to Python.
5. Control plane: the reconciler starts and stops engines and cleans up slots (keep the old slot
   until the new engine runs, as issue #154 asks), plus slot-lag and WAL alerts.
6. Load test of the Kafka path and the Kafka-free path with `loadtest/`.
7. Docs in `docs/cdc-ingestion.md`, upstream issues, final report.

## Open questions and risks

- **Shared bug found:** `OwnershipCache` loads only KAFKA-owned rows, so skips of Python-owned
  tables are fenced forever; this also blocks a shared partition in the Kafka sink. A fix is tested
  and will be sent as its own PR.
- **Heartbeat table (confirmed on the Kafka path too):** an idle source's slot keeps the WAL of
  every other database on the server. On the Kafka path the `heartbeat_table` label only sets the
  action query, and publishing the table makes the connector fail ("must be owner of publication").
  Option B handles it (the table is published and captured, and its events count as heartbeats); the
  same small fix applies to the Kafka path and can go upstream on its own.
- **Slow applies (seen once on each path):** `apply_staged_batch` calls ran for minutes at 100% CPU
  right after a new source's first load: once in B, once in BI's Kafka sink. They were not seen
  again with `auto_explain` on. The cause is unknown, and no writer sets a statement timeout. It is
  in the shared write path, so it matters for every engine.
- **Pause semantics:** with one ordered stream per source, pausing one table in B holds the whole
  source. The Kafka path instead holds that table for every source, because the partition key is
  only the row id. Short pauses are fine on both. Long pauses in B hold WAL on the source, so the
  WAL alert matters.
- **Not yet measured:** runs longer than 30 minutes, large tables (millions of rows), managed PostgreSQL, TLS, schema changes.
