/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.fineract.bi.ingestion.app;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.fineract.bi.ingestion.cdc.ChangeEvent;
import org.apache.fineract.bi.ingestion.cdc.DebeziumEnvelopeParser;
import org.apache.fineract.bi.ingestion.cdc.PoisonEventException;
import org.apache.fineract.bi.ingestion.config.Env;
import org.apache.fineract.bi.ingestion.contract.Contract;
import org.apache.fineract.bi.ingestion.contract.ContractVerifier;
import org.apache.fineract.bi.ingestion.routing.OwnershipCache;
import org.apache.fineract.bi.ingestion.routing.OwnershipSnapshot;
import org.apache.fineract.bi.ingestion.routing.Route;
import org.apache.fineract.bi.ingestion.sink.FencedWriteException;
import org.apache.fineract.bi.ingestion.sink.PartitionOffset;
import org.apache.fineract.bi.ingestion.sink.RoutedEvent;
import org.apache.fineract.bi.ingestion.sink.SkipCheck;
import org.apache.fineract.bi.ingestion.sink.WarehouseWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Kafka-free CDC (spike): applies Debezium envelopes that Apache SeaTunnel's Postgres-CDC source
 * appended to {@code landing.cdc_event}, through the same parser, ownership routing and
 * {@link WarehouseWriter} (so {@code meta.apply_staged_batch}) as the Kafka sink.
 *
 * <p>Each round locks a batch of landing rows ({@code FOR UPDATE SKIP LOCKED}, so several drainers
 * can run), applies them, records poison events in {@code landing.cdc_dead_letter} and deletes the
 * drained rows, all in one transaction. A crash before the commit leaves the rows in place; after it
 * they are gone, so a batch is applied exactly once. Duplicates that SeaTunnel itself writes after a
 * restart carry the same log position and are ignored by the write function's ordering guard.
 *
 * <p>It writes as engine {@code KAFKA}: the landing path replaces Kafka and Kafka Connect, not the
 * CDC engine, so ownership, fencing and the feature flag work unchanged.
 */
public final class LandingDrainer {

    private static final Logger LOG = LoggerFactory.getLogger(LandingDrainer.class);

    static final String CONSUMER_GROUP = "fbi-landing-drainer";

    private static final String SELECT_BATCH =
            "SELECT landing_seq, source_id, topic, value FROM landing.cdc_event "
                    + "ORDER BY landing_seq LIMIT ? FOR UPDATE SKIP LOCKED";
    private static final String DELETE_BATCH = "DELETE FROM landing.cdc_event WHERE landing_seq = ANY (?)";
    private static final String INSERT_DEAD_LETTER =
            "INSERT INTO landing.cdc_dead_letter (landing_seq, source_id, topic, value, reason, detail) "
                    + "VALUES (?, ?, ?, ?, ?, ?)";

    record LandingRow(long seq, String sourceId, String topic, String value) {
    }

    record DeadLetter(LandingRow row, String reason, String detail) {
    }

    /** What one batch turned into, before it is written. */
    record Plan(List<RoutedEvent> writes, List<SkipCheck> skips, List<DeadLetter> deadLetters,
            List<Long> drained, Map<String, Long> nextSeqBySource, boolean held) {
    }

    private final Contract contract;
    private final DebeziumEnvelopeParser parser;
    private final WarehouseWriter writer;

    LandingDrainer(Contract contract) {
        this.contract = contract;
        this.parser = new DebeziumEnvelopeParser(contract);
        this.writer = new WarehouseWriter(contract, OwnershipSnapshot.ENGINE);
    }

    /**
     * SeaTunnel names every topic {@code postgres_cdc_source.<schema>.<table>} and ignores
     * {@code topic.prefix}; map it to the contract topic the parser expects.
     */
    String contractTopic(String landingTopic) {
        String table = landingTopic.substring(landingTopic.lastIndexOf('.') + 1);
        return contract.topicFor(table);
    }

    /**
     * Turns landing rows (in landing order) into writes, skips and dead letters. Rows from a held
     * (paused) route stop the batch there, like the Kafka sink's per-partition hold: that row and
     * every later row of the same source stay in the landing table.
     */
    Plan plan(List<LandingRow> rows, OwnershipSnapshot snap, String unknownSourcePolicy) {
        List<RoutedEvent> writes = new ArrayList<>();
        List<SkipCheck> skips = new ArrayList<>();
        List<DeadLetter> letters = new ArrayList<>();
        List<Long> drained = new ArrayList<>();
        Map<String, Long> next = new HashMap<>();
        Map<String, Boolean> heldSources = new HashMap<>();
        boolean held = false;
        for (LandingRow r : rows) {
            if (heldSources.containsKey(r.sourceId())) {
                continue;
            }
            Optional<ChangeEvent> parsed;
            try {
                byte[] value = r.value() == null ? null : r.value().getBytes(StandardCharsets.UTF_8);
                parsed = parser.parse(contractTopic(r.topic()), value);
            } catch (PoisonEventException e) {
                letters.add(new DeadLetter(r, e.reason(), e.getMessage()));
                drained.add(r.seq());
                next.merge(r.sourceId(), r.seq() + 1, Math::max);
                continue;
            } catch (RuntimeException e) {
                letters.add(new DeadLetter(r, "UNKNOWN_TOPIC", String.valueOf(e.getMessage())));
                drained.add(r.seq());
                next.merge(r.sourceId(), r.seq() + 1, Math::max);
                continue;
            }
            if (parsed.isEmpty()) {
                drained.add(r.seq());
                next.merge(r.sourceId(), r.seq() + 1, Math::max);
                continue;
            }
            ChangeEvent p = parsed.get();
            // The landing row's source id is authoritative (SeaTunnel's source.name is a constant).
            ChangeEvent event = new ChangeEvent(r.sourceId(), p.table(), p.op(), p.values(), p.unavailable(),
                    p.lsn(), p.sourceTsMicros(), p.absent());
            Route route = snap.route(event.sourceId(), event.table());
            if (route.target() == Route.Target.HOLD) {
                heldSources.put(r.sourceId(), Boolean.TRUE);
                held = true;
                continue;
            }
            drained.add(r.seq());
            next.merge(r.sourceId(), r.seq() + 1, Math::max);
            switch (route.target()) {
                case PROD, SHADOW -> writes.add(new RoutedEvent(event, route));
                case SKIP -> skips.add(new SkipCheck(event.sourceId(), event.table(), route.epoch()));
                case UNKNOWN_SOURCE -> {
                    if ("skip".equalsIgnoreCase(unknownSourcePolicy)) {
                        skips.add(new SkipCheck(event.sourceId(), event.table(), SkipCheck.MUST_BE_UNREGISTERED));
                    } else {
                        letters.add(new DeadLetter(r, "UNKNOWN_SOURCE",
                                "Source " + event.sourceId() + " is not registered"));
                    }
                }
                default -> throw new IllegalStateException("Unhandled route " + route.target());
            }
        }
        return new Plan(writes, skips, letters, drained, next, held);
    }

    /** One round: lock, plan, write, delete, commit. Returns the number of landing rows drained. */
    int drainOnce(Connection c, OwnershipSnapshot snap, int batchSize, String unknownSourcePolicy)
            throws SQLException {
        c.setAutoCommit(false);
        List<LandingRow> rows = new ArrayList<>();
        try {
            try (PreparedStatement ps = c.prepareStatement(SELECT_BATCH)) {
                ps.setInt(1, batchSize);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        rows.add(new LandingRow(rs.getLong(1), rs.getString(2), rs.getString(3), rs.getString(4)));
                    }
                }
            }
            if (rows.isEmpty()) {
                c.rollback();
                return 0;
            }
            Plan plan = plan(rows, snap, unknownSourcePolicy);
            if (plan.drained().isEmpty()) {
                c.rollback();
                return 0;
            }
            if (!plan.deadLetters().isEmpty()) {
                try (PreparedStatement ps = c.prepareStatement(INSERT_DEAD_LETTER)) {
                    for (DeadLetter d : plan.deadLetters()) {
                        ps.setLong(1, d.row().seq());
                        ps.setString(2, d.row().sourceId());
                        ps.setString(3, d.row().topic());
                        ps.setString(4, d.row().value());
                        ps.setString(5, d.reason());
                        ps.setString(6, d.detail());
                        ps.addBatch();
                    }
                    ps.executeBatch();
                }
            }
            try (PreparedStatement ps = c.prepareStatement(DELETE_BATCH)) {
                ps.setArray(1, c.createArrayOf("bigint", plan.drained().toArray()));
                ps.executeUpdate();
            }
            List<PartitionOffset> offsets = new ArrayList<>();
            plan.nextSeqBySource().forEach((source, seq) ->
                    offsets.add(new PartitionOffset("landing:" + source, 0, seq)));
            // Commits the data, the dead letters, the delete and the cursors together.
            writer.write(c, plan.writes(), offsets, CONSUMER_GROUP, plan.skips());
            for (DeadLetter d : plan.deadLetters()) {
                LOG.warn("Dead-lettered landing row {} ({}): {}", d.row().seq(), d.reason(), d.detail());
            }
            return plan.drained().size();
        } catch (SQLException | RuntimeException e) {
            try {
                c.rollback();
            } catch (SQLException ignored) {
                // the writer may already have rolled back
            }
            throw e;
        }
    }

    static void run(Contract contract, Env env) throws Exception {
        HikariConfig hc = new HikariConfig();
        hc.setJdbcUrl(env.string("SINK_DB_URL", "jdbc:postgresql://warehouse:5432/analytics"));
        hc.setUsername(env.string("SINK_DB_USER", "analytics_engine"));
        hc.setPassword(env.string("SINK_DB_PASSWORD", ""));
        hc.setMaximumPoolSize(3);
        hc.setPoolName("fbi-landing-drainer");
        hc.addDataSourceProperty("ApplicationName", "fbi-landing-drainer");
        hc.setAutoCommit(false);
        int batchSize = env.integer("LANDING_BATCH_ROWS", 5000);
        long pollMs = env.longValue("LANDING_POLL_MS", 200);
        long maxBackoffMs = env.longValue("SINK_MAX_BACKOFF_MS", 30_000);
        String unknownSourcePolicy = env.string("SINK_UNKNOWN_SOURCE_POLICY", "dlt");
        boolean once = env.bool("LANDING_DRAIN_ONCE", false);

        LandingDrainer drainer = new LandingDrainer(contract);
        AtomicBoolean stop = new AtomicBoolean(false);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> stop.set(true), "drainer-shutdown"));
        try (HikariDataSource ds = new HikariDataSource(hc)) {
            try (Connection c = ds.getConnection()) {
                ContractVerifier.verify(c, contract);
                c.rollback();
            }
            OwnershipCache ownership = new OwnershipCache(ds, 1_000);
            ownership.refresh(true);
            LOG.info("Landing drainer started: {} routes, batch={} rows", ownership.snapshot().size(), batchSize);
            long backoff = 0;
            long total = 0;
            while (!stop.get()) {
                ownership.refreshQuietly();
                int n;
                try (Connection c = ds.getConnection()) {
                    n = drainer.drainOnce(c, ownership.snapshot(), batchSize, unknownSourcePolicy);
                    backoff = 0;
                } catch (FencedWriteException e) {
                    LOG.warn("Batch fenced, reloading ownership: {}", e.getMessage());
                    ownership.refresh(true);
                    continue;
                } catch (SQLException e) {
                    backoff = Math.min(maxBackoffMs, backoff == 0 ? 500 : backoff * 2);
                    LOG.error("Drain failed (retry in {} ms): {}", backoff, e.getMessage());
                    Thread.sleep(backoff);
                    continue;
                }
                total += n;
                if (n > 0) {
                    LOG.info("Drained {} landing rows ({} total)", n, total);
                } else if (once) {
                    break;
                } else {
                    Thread.sleep(pollMs);
                }
            }
            LOG.info("Landing drainer stopped after {} rows", total);
        }
    }
}
