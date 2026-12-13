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

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;
import javax.sql.DataSource;
import org.apache.kafka.connect.runtime.WorkerConfig;
import org.apache.kafka.connect.storage.OffsetBackingStore;
import org.apache.kafka.connect.util.Callback;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Debezium offset store backed by {@code embedded.source_offset} in the warehouse.
 *
 * <p>The change consumer writes the offset of the last applied record in the same transaction as
 * the data ({@link #upsert}), so {@link #get} always returns an offset that matches what the
 * warehouse holds. {@link #set} therefore stores nothing: the engine calls it on flush only so that
 * the connector then confirms the LSN to the replication slot. It does compare what the engine
 * would have stored with what the consumer stored, and counts mismatches, as a check that both
 * serialise offsets the same way.
 */
public final class WarehouseOffsetStore implements OffsetBackingStore {

    private static final Logger LOG = LoggerFactory.getLogger(WarehouseOffsetStore.class);

    /** DataSources by engine name, registered before the engine starts (the engine builds this class itself). */
    static final Map<String, DataSource> DATA_SOURCES = new ConcurrentHashMap<>();
    /** Offset value last committed by the consumer, by engine name and key. */
    static final Map<String, Map<String, String>> COMMITTED = new ConcurrentHashMap<>();
    static final AtomicLong MISMATCHES = new AtomicLong();

    static final String UPSERT = "INSERT INTO embedded.source_offset (engine_name, offset_key, offset_value) "
            + "VALUES (?, ?, ?) ON CONFLICT (engine_name, offset_key) DO UPDATE "
            + "SET offset_value = EXCLUDED.offset_value, updated_at = now()";

    private String engineName;
    private DataSource dataSource;
    private volatile boolean loaded;

    @Override
    public void configure(WorkerConfig config) {
        engineName = config.originalsStrings().get(EmbeddedConfig.OFFSET_STORE_KEY);
        dataSource = engineName == null ? null : DATA_SOURCES.get(engineName);
        if (dataSource == null) {
            throw new IllegalStateException("No warehouse DataSource registered for engine " + engineName);
        }
    }

    @Override
    public void start() {
    }

    @Override
    public void stop() {
    }

    @Override
    public Future<Map<ByteBuffer, ByteBuffer>> get(Collection<ByteBuffer> keys) {
        Map<ByteBuffer, ByteBuffer> result = new HashMap<>();
        Map<String, ByteBuffer> wanted = new HashMap<>();
        for (ByteBuffer k : keys) {
            wanted.put(StandardCharsets.UTF_8.decode(k.duplicate()).toString(), k);
        }
        // The engine asks again on every batch. This process is the only writer of its engine's rows
        // (one engine per source), so after the first read the committed values are served from memory.
        Map<String, String> cached = COMMITTED.get(engineName);
        if (loaded && cached != null) {
            wanted.forEach((k, buf) -> {
                String v = cached.get(k);
                if (v != null) {
                    result.put(buf, ByteBuffer.wrap(v.getBytes(StandardCharsets.UTF_8)));
                }
            });
            return CompletableFuture.completedFuture(result);
        }
        try (Connection c = dataSource.getConnection();
                PreparedStatement ps = c.prepareStatement("SELECT offset_key, offset_value FROM embedded.source_offset "
                        + "WHERE engine_name = ? AND offset_key = ANY(?)")) {
            ps.setString(1, engineName);
            ps.setArray(2, c.createArrayOf("text", wanted.keySet().toArray()));
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    result.put(wanted.get(rs.getString(1)),
                            ByteBuffer.wrap(rs.getString(2).getBytes(StandardCharsets.UTF_8)));
                    COMMITTED.computeIfAbsent(engineName, e -> new ConcurrentHashMap<>())
                            .put(rs.getString(1), rs.getString(2));
                }
            }
            if (!c.getAutoCommit()) {
                c.commit();
            }
        } catch (SQLException e) {
            return CompletableFuture.failedFuture(e);
        }
        loaded = true;
        COMMITTED.computeIfAbsent(engineName, e -> new ConcurrentHashMap<>());
        LOG.info("Engine {} starts from {} stored offset(s): {}", engineName, result.size(),
                COMMITTED.get(engineName).values());
        return CompletableFuture.completedFuture(result);
    }

    @Override
    public Future<Void> set(Map<ByteBuffer, ByteBuffer> values, Callback<Void> callback) {
        Map<String, String> committed = COMMITTED.getOrDefault(engineName, Map.of());
        for (Map.Entry<ByteBuffer, ByteBuffer> e : values.entrySet()) {
            String key = StandardCharsets.UTF_8.decode(e.getKey().duplicate()).toString();
            String value = e.getValue() == null ? null : StandardCharsets.UTF_8.decode(e.getValue().duplicate()).toString();
            String ours = committed.get(key);
            if (value != null && !value.equals(ours) && MISMATCHES.getAndIncrement() < 5) {
                LOG.warn("Engine {} flushes offset {} for {} but the warehouse holds {}", engineName, value, key, ours);
            }
        }
        if (callback != null) {
            callback.onCompletion(null, null);
        }
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public Set<Map<String, Object>> connectorPartitions(String connectorName) {
        return Set.of();
    }

    /** Writes an offset on the caller's connection, inside the caller's transaction. */
    static void upsert(Connection c, String engineName, String key, String value) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(UPSERT)) {
            ps.setString(1, engineName);
            ps.setString(2, key);
            ps.setString(3, value);
            ps.executeUpdate();
        }
    }

    /** Called after the transaction that wrote the offset has committed. */
    static void committed(String engineName, String key, String value) {
        COMMITTED.computeIfAbsent(engineName, e -> new ConcurrentHashMap<>()).put(key, value);
    }
}
