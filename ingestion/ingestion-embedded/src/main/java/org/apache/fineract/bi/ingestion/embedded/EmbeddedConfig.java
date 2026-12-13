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

import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeSet;
import org.apache.fineract.bi.ingestion.contract.ColumnSpec;
import org.apache.fineract.bi.ingestion.contract.Contract;
import org.apache.fineract.bi.ingestion.contract.TableContract;

/**
 * Debezium engine properties for one source. Mirrors {@code controlplane/connectors.py}
 * ({@code build_connector_config}) so both paths capture the same tables, columns and value formats;
 * only the Kafka-specific parts (topic routing SMTs, Kafka signal channel, converters) are left out.
 */
final class EmbeddedConfig {

    /** Settings that are not per source. */
    record Settings(boolean excludePii, String publicationName, String publicationMode, String snapshotMode,
            int heartbeatMs, int maxBatchSize, int maxQueueSize, int pollIntervalMs, Map<String, String> overrides) {
    }

    static final String OFFSET_STORE_KEY = "fbi.offset.store.key";

    private EmbeddedConfig() {
    }

    static List<String> tables(Contract contract, String schema) {
        return contract.tables().stream().map(t -> schema + "." + t.tableName()).toList();
    }

    /** Same column list as the Kafka connector: contract columns minus synthetic ones, minus PII unless asked. */
    static String columnIncludeList(Contract contract, String schema, boolean excludePii) {
        TreeSet<String> columns = new TreeSet<>();
        for (TableContract t : contract.tables()) {
            for (ColumnSpec c : t.columns()) {
                if (c.synthetic() || (excludePii && c.pii())) {
                    continue;
                }
                for (String candidate : c.candidates()) {
                    columns.add(schema + "." + t.tableName() + "." + candidate);
                }
            }
        }
        return String.join(",", columns).replace(".", "\\.");
    }

    static Properties build(SourceSettings source, Contract contract, Settings settings) {
        Properties p = new Properties();
        p.setProperty("name", source.engineName());
        p.setProperty("connector.class", "io.debezium.connector.postgresql.PostgresConnector");
        p.setProperty("offset.storage", WarehouseOffsetStore.class.getName());
        p.setProperty(OFFSET_STORE_KEY, source.engineName());
        // Offsets are written by the change consumer in the data transaction; the engine's own flush
        // only has to tell the connector to confirm the LSN to the slot, so flush after every batch.
        p.setProperty("offset.flush.interval.ms", "0");
        p.setProperty("database.hostname", source.host());
        p.setProperty("database.port", String.valueOf(source.port()));
        p.setProperty("database.user", source.user());
        p.setProperty("database.password", source.password());
        p.setProperty("database.dbname", source.database());
        p.setProperty("database.sslmode", source.sslMode());
        p.setProperty("topic.prefix", source.sourceId());
        p.setProperty("plugin.name", "pgoutput");
        p.setProperty("slot.name", source.slotName());
        p.setProperty("slot.drop.on.stop", "false");
        p.setProperty("publication.name", settings.publicationName());
        p.setProperty("publication.autocreate.mode", settings.publicationMode());
        List<String> tables = new java.util.ArrayList<>(tables(contract, source.schema()));
        if (source.heartbeatTable() != null) {
            // The heartbeat table must be captured (and in the publication): a write to a table the
            // slot does not stream never moves the slot's confirmed LSN, so WAL piles up while only
            // other tables or databases change. Its events only carry an offset (see the worker).
            tables.add(source.heartbeatTable());
            p.setProperty("heartbeat.action.query", "INSERT INTO " + source.heartbeatTable()
                    + " (id, ts) VALUES (1, NOW()) ON CONFLICT (id) DO UPDATE SET ts = EXCLUDED.ts");
        }
        p.setProperty("table.include.list", String.join(",", tables));
        String columns = columnIncludeList(contract, source.schema(), settings.excludePii());
        if (source.heartbeatTable() != null) {
            columns += "," + source.heartbeatTable().replace(".", "\\.") + "\\.id";
        }
        p.setProperty("column.include.list", columns);
        p.setProperty("snapshot.mode", settings.snapshotMode());
        p.setProperty("decimal.handling.mode", "string");
        p.setProperty("time.precision.mode", "adaptive_time_microseconds");
        p.setProperty("interval.handling.mode", "string");
        p.setProperty("tombstones.on.delete", "false");
        p.setProperty("heartbeat.interval.ms", String.valueOf(settings.heartbeatMs()));
        p.setProperty("max.batch.size", String.valueOf(settings.maxBatchSize()));
        p.setProperty("max.queue.size", String.valueOf(settings.maxQueueSize()));
        p.setProperty("poll.interval.ms", String.valueOf(settings.pollIntervalMs()));
        p.setProperty("errors.max.retries", "-1");
        settings.overrides().forEach(p::setProperty);
        return p;
    }
}
