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
package org.apache.fineract.bi.ingestion.embedded;

import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.RecordChangeEvent;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import javax.sql.DataSource;
import org.apache.fineract.bi.ingestion.cdc.ChangeEvent;
import org.apache.fineract.bi.ingestion.cdc.DebeziumEnvelopeParser;
import org.apache.fineract.bi.ingestion.cdc.PoisonEventException;
import org.apache.fineract.bi.ingestion.contract.Contract;
import org.apache.fineract.bi.ingestion.routing.OwnershipCache;
import org.apache.fineract.bi.ingestion.routing.OwnershipSnapshot;
import org.apache.fineract.bi.ingestion.routing.Route;
import org.apache.fineract.bi.ingestion.sink.FencedWriteException;
import org.apache.fineract.bi.ingestion.sink.RoutedEvent;
import org.apache.fineract.bi.ingestion.sink.SkipCheck;
import org.apache.fineract.bi.ingestion.sink.WarehouseWriter;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.json.JsonConverterConfig;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Applies the batches of one embedded Debezium engine (one source) to the warehouse.
 *
 * <p>For each batch: parse every record with {@link DebeziumEnvelopeParser}, route it with the
 * ownership snapshot, then in one transaction write the dead letters, the offset of the last applied
 * record ({@code embedded.source_offset}) and the data ({@link WarehouseWriter}, which commits). Only
 * after that commit are the records marked processed, so the engine never confirms an LSN to the
 * slot that the warehouse does not hold. A held (paused) route stops the batch at that record and
 * waits: the stream is one ordered log per source, so nothing after it can be applied either.
 */
final class EmbeddedCdcWorker implements DebeziumEngine.ChangeConsumer<RecordChangeEvent<SourceRecord>> {

    private static final Logger LOG = LoggerFactory.getLogger(EmbeddedCdcWorker.class);
    static final String CONSUMER_GROUP = "fbi-embedded-debezium";
    static final String HEARTBEAT_PREFIX = "__debezium-heartbeat";

    private static final String INSERT_DEAD_LETTER = "INSERT INTO embedded.dead_letter "
            + "(source_id, topic, value, reason, detail) VALUES (?, ?, ?, ?, ?)";

    /** A converted record: Debezium topic and JSON value (as the Kafka path's JsonConverter writes it). */
    record Input(String topic, byte[] value) {
    }

    record DeadLetter(Input input, String reason, String detail) {
    }

    /** What a prefix of a batch turned into. {@code consumed} records are covered; {@code held} means the next one waits. */
    record Plan(List<RoutedEvent> writes, List<SkipCheck> skips, List<DeadLetter> deadLetters, int consumed,
            boolean held) {
    }

    private final Contract contract;
    private final SourceSettings source;
    private final DataSource dataSource;
    private final OwnershipCache ownership;
    private final DebeziumEnvelopeParser parser;
    private final WarehouseWriter writer;
    private final JsonConverter valueConverter = new JsonConverter();
    private final JsonConverter offsetKeyConverter = new JsonConverter();
    private final JsonConverter offsetValueConverter = new JsonConverter();
    private final String unknownSourcePolicy;
    private final long pollMs;
    private final long maxBackoffMs;
    private final AtomicBoolean stop;
    final AtomicLong applied = new AtomicLong();
    private boolean firstBatch = true;

    EmbeddedCdcWorker(Contract contract, SourceSettings source, DataSource dataSource, OwnershipCache ownership,
            String unknownSourcePolicy, long pollMs, long maxBackoffMs, AtomicBoolean stop) {
        this.contract = contract;
        this.source = source;
        this.dataSource = dataSource;
        this.ownership = ownership;
        this.parser = new DebeziumEnvelopeParser(contract);
        this.writer = new WarehouseWriter(contract, OwnershipSnapshot.ENGINE);
        this.unknownSourcePolicy = unknownSourcePolicy;
        this.pollMs = pollMs;
        this.maxBackoffMs = maxBackoffMs;
        this.stop = stop;
        Map<String, String> noSchemas = Map.of(JsonConverterConfig.SCHEMAS_ENABLE_CONFIG, "false");
        valueConverter.configure(noSchemas, false);
        offsetKeyConverter.configure(noSchemas, true);
        offsetValueConverter.configure(noSchemas, false);
    }

    /** Planner for tests: no engine, no database. */
    static Plan plan(Contract contract, DebeziumEnvelopeParser parser, List<Input> inputs, OwnershipSnapshot snap,
            String unknownSourcePolicy) {
        List<RoutedEvent> writes = new ArrayList<>();
        List<SkipCheck> skips = new ArrayList<>();
        List<DeadLetter> letters = new ArrayList<>();
        int consumed = 0;
        for (Input in : inputs) {
            String topic = contractTopic(contract, in.topic());
            if (topic == null) {
                consumed++; // heartbeat: carries only an offset
                continue;
            }
            Optional<ChangeEvent> parsed;
            try {
                parsed = parser.parse(topic, in.value());
            } catch (PoisonEventException e) {
                letters.add(new DeadLetter(in, e.reason(), e.getMessage()));
                consumed++;
                continue;
            } catch (RuntimeException e) {
                letters.add(new DeadLetter(in, "UNPARSEABLE", String.valueOf(e.getMessage())));
                consumed++;
                continue;
            }
            if (parsed.isEmpty()) {
                consumed++;
                continue;
            }
            ChangeEvent event = parsed.get();
            Route route = snap.route(event.sourceId(), event.table());
            if (route.target() == Route.Target.HOLD) {
                return new Plan(writes, skips, letters, consumed, true);
            }
            consumed++;
            switch (route.target()) {
                case PROD, SHADOW -> writes.add(new RoutedEvent(event, route));
                case SKIP -> skips.add(new SkipCheck(event.sourceId(), event.table(), route.epoch()));
                case UNKNOWN_SOURCE -> {
                    if ("skip".equalsIgnoreCase(unknownSourcePolicy)) {
                        skips.add(new SkipCheck(event.sourceId(), event.table(), SkipCheck.MUST_BE_UNREGISTERED));
                    } else {
                        letters.add(new DeadLetter(in, "UNKNOWN_SOURCE",
                                "Source " + event.sourceId() + " is not registered"));
                    }
                }
                default -> throw new IllegalStateException("Unhandled route " + route.target());
            }
        }
        return new Plan(writes, skips, letters, consumed, false);
    }

    /**
     * Debezium topics are {@code <source_id>.<schema>.<table>}; the parser expects the contract topic
     * ({@code <topic_prefix>.<table>}), which the Kafka path gets from its RegexRouter SMT. Returns
     * null for heartbeats.
     */
    static String contractTopic(Contract contract, String debeziumTopic) {
        if (debeziumTopic.startsWith(HEARTBEAT_PREFIX)) {
            return null;
        }
        String table = debeziumTopic.substring(debeziumTopic.lastIndexOf('.') + 1);
        return contract.table(table).isPresent() ? contract.topicFor(table) : debeziumTopic;
    }

    Input convert(SourceRecord r) {
        if (r.topic().equals(source.heartbeatTopic())) {
            return new Input(HEARTBEAT_PREFIX + ".table." + source.sourceId(), null);
        }
        byte[] value = r.value() == null ? null : valueConverter.fromConnectData(r.topic(), r.valueSchema(), r.value());
        return new Input(r.topic(), value);
    }

    String offsetKey(SourceRecord r) {
        String ns = source.engineName();
        return new String(offsetKeyConverter.fromConnectData(ns, null, Arrays.asList(ns, r.sourcePartition())),
                StandardCharsets.UTF_8);
    }

    String offsetValue(SourceRecord r) {
        return new String(offsetValueConverter.fromConnectData(source.engineName(), null, r.sourceOffset()),
                StandardCharsets.UTF_8);
    }

    @Override
    public void handleBatch(List<RecordChangeEvent<SourceRecord>> records,
            DebeziumEngine.RecordCommitter<RecordChangeEvent<SourceRecord>> committer) throws InterruptedException {
        List<Input> inputs = new ArrayList<>(records.size());
        for (RecordChangeEvent<SourceRecord> r : records) {
            inputs.add(convert(r.record()));
        }
        if (firstBatch) {
            firstBatch = false;
            LOG.info("{}: first batch after start: {} records, first offset {}", source.sourceId(), records.size(),
                    records.isEmpty() ? "-" : offsetValue(records.get(0).record()));
        }
        int i = 0;
        long backoff = 0;
        while (i < records.size()) {
            if (stop.get()) {
                throw new InterruptedException("Stopping; batch not finished");
            }
            Plan p = plan(contract, parser, inputs.subList(i, inputs.size()), ownership.snapshot(), unknownSourcePolicy);
            if (p.consumed() > 0) {
                SourceRecord last = records.get(i + p.consumed() - 1).record();
                try {
                    commit(p, last);
                    backoff = 0;
                } catch (FencedWriteException e) {
                    LOG.warn("{}: batch fenced, reloading ownership: {}", source.sourceId(), e.getMessage());
                    refresh();
                    continue;
                } catch (SQLException e) {
                    backoff = Math.min(maxBackoffMs, backoff == 0 ? 500 : backoff * 2);
                    LOG.error("{}: write failed (retry in {} ms): {}", source.sourceId(), backoff, e.getMessage());
                    Thread.sleep(backoff);
                    continue;
                }
                for (int k = i; k < i + p.consumed(); k++) {
                    committer.markProcessed(records.get(k));
                }
                i += p.consumed();
                applied.addAndGet(p.writes().size());
            }
            if (p.held()) {
                Thread.sleep(pollMs);
                ownership.refreshQuietly();
            }
        }
        committer.markBatchFinished();
    }

    private void refresh() {
        try {
            ownership.refresh(true);
        } catch (SQLException e) {
            LOG.warn("Ownership refresh failed: {}", e.getMessage());
        }
    }

    private void commit(Plan p, SourceRecord last) throws SQLException {
        String key = offsetKey(last);
        String value = offsetValue(last);
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try {
                if (!p.deadLetters().isEmpty()) {
                    try (PreparedStatement ps = c.prepareStatement(INSERT_DEAD_LETTER)) {
                        for (DeadLetter d : p.deadLetters()) {
                            ps.setString(1, source.sourceId());
                            ps.setString(2, d.input().topic());
                            ps.setString(3, d.input().value() == null ? null
                                    : new String(d.input().value(), StandardCharsets.UTF_8));
                            ps.setString(4, d.reason());
                            ps.setString(5, d.detail());
                            ps.addBatch();
                        }
                        ps.executeBatch();
                    }
                }
                WarehouseOffsetStore.upsert(c, source.engineName(), key, value);
                // Commits the dead letters, the offset and the data together.
                writer.write(c, p.writes(), List.of(), CONSUMER_GROUP, p.skips());
            } catch (SQLException | RuntimeException e) {
                try {
                    c.rollback();
                } catch (SQLException ignored) {
                    // the writer may already have rolled back
                }
                throw e;
            }
        }
        WarehouseOffsetStore.committed(source.engineName(), key, value);
        for (DeadLetter d : p.deadLetters()) {
            LOG.warn("{}: dead-lettered {} event ({}): {}", source.sourceId(), d.input().topic(), d.reason(), d.detail());
        }
    }
}
