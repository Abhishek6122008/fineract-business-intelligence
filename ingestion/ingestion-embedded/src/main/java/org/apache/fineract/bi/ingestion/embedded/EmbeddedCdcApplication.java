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

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.debezium.embedded.Connect;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.RecordChangeEvent;
import io.debezium.engine.format.ChangeEventFormat;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.fineract.bi.ingestion.config.Env;
import org.apache.fineract.bi.ingestion.contract.Contract;
import org.apache.fineract.bi.ingestion.contract.ContractLoader;
import org.apache.fineract.bi.ingestion.contract.ContractVerifier;
import org.apache.fineract.bi.ingestion.routing.OwnershipCache;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Spike: one JVM runs an embedded Debezium engine per source listed in {@code EMBEDDED_SOURCES} and
 * applies the changes straight to the warehouse. If any engine stops with an error the process
 * exits non-zero so a supervisor restarts it; it resumes from the offsets in the warehouse.
 */
public final class EmbeddedCdcApplication {

    private static final Logger LOG = LoggerFactory.getLogger(EmbeddedCdcApplication.class);

    private EmbeddedCdcApplication() {
    }

    public static void main(String[] args) throws Exception {
        Env env = Env.system();
        Contract contract = ContractLoader.fromEnvironment();
        List<String> sourceIds = List.of(env.required("EMBEDDED_SOURCES").split("\\s*,\\s*"));
        EmbeddedConfig.Settings settings = new EmbeddedConfig.Settings(
                env.bool("FBI_EXCLUDE_PII", true),
                env.string("FBI_DEBEZIUM_PUBLICATION_NAME", "fbi_cdc"),
                env.string("FBI_DEBEZIUM_PUBLICATION_MODE", "filtered"),
                env.string("FBI_DEBEZIUM_SNAPSHOT_MODE", "initial"),
                env.integer("FBI_DEBEZIUM_HEARTBEAT_MS", 10_000),
                env.integer("FBI_DEBEZIUM_MAX_BATCH_SIZE", 4096),
                env.integer("FBI_DEBEZIUM_MAX_QUEUE_SIZE", 16384),
                env.integer("FBI_DEBEZIUM_POLL_INTERVAL_MS", 200),
                new ObjectMapper().readValue(env.string("FBI_CONNECTOR_OVERRIDES", "{}"),
                        new TypeReference<Map<String, String>>() { }));

        HikariConfig hc = new HikariConfig();
        hc.setJdbcUrl(env.string("SINK_DB_URL", "jdbc:postgresql://warehouse:5432/analytics"));
        hc.setUsername(env.string("SINK_DB_USER", "analytics_engine"));
        hc.setPassword(env.string("SINK_DB_PASSWORD", ""));
        hc.setMaximumPoolSize(2 + 2 * sourceIds.size());
        hc.setPoolName("fbi-embedded-cdc");
        hc.addDataSourceProperty("ApplicationName", "fbi-embedded-cdc");
        hc.setAutoCommit(false);

        AtomicBoolean stop = new AtomicBoolean(false);
        AtomicInteger failures = new AtomicInteger();
        List<DebeziumEngine<RecordChangeEvent<SourceRecord>>> engines = new ArrayList<>();
        try (HikariDataSource ds = new HikariDataSource(hc)) {
            try (Connection c = ds.getConnection()) {
                ContractVerifier.verify(c, contract);
                c.rollback();
            }
            OwnershipCache ownership = new OwnershipCache(ds, 1_000);
            ownership.refresh(true);
            CountDownLatch done = new CountDownLatch(sourceIds.size());
            ExecutorService pool = Executors.newFixedThreadPool(sourceIds.size());
            for (String id : sourceIds) {
                SourceSettings source;
                try (Connection c = ds.getConnection()) {
                    source = SourceSettings.load(c, id, System::getenv, env.string("FBI_DEFAULT_SSLMODE", "require"));
                    c.rollback();
                }
                WarehouseOffsetStore.DATA_SOURCES.put(source.engineName(), ds);
                EmbeddedCdcWorker worker = new EmbeddedCdcWorker(contract, source, ds, ownership,
                        env.string("SINK_UNKNOWN_SOURCE_POLICY", "dlt"), env.longValue("EMBEDDED_HOLD_POLL_MS", 500),
                        env.longValue("SINK_MAX_BACKOFF_MS", 30_000), stop);
                DebeziumEngine<RecordChangeEvent<SourceRecord>> engine = DebeziumEngine
                        .create(ChangeEventFormat.of(Connect.class))
                        .using(EmbeddedConfig.build(source, contract, settings))
                        .notifying(worker)
                        .using((success, message, error) -> {
                            if (!success && !stop.get()) {
                                failures.incrementAndGet();
                                LOG.error("{}: engine stopped: {}", id, message, error);
                            } else {
                                LOG.info("{}: engine stopped: {}", id, message);
                            }
                            done.countDown();
                        })
                        .build();
                engines.add(engine);
                LOG.info("Starting embedded Debezium for {} (slot {})", source, source.slotName());
                pool.submit(engine);
            }
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                stop.set(true);
                for (DebeziumEngine<?> e : engines) {
                    try {
                        e.close();
                    } catch (Exception ex) {
                        LOG.warn("Close failed: {}", ex.getMessage());
                    }
                }
            }, "embedded-shutdown"));
            while (!done.await(1, java.util.concurrent.TimeUnit.SECONDS)) {
                if (failures.get() > 0) {
                    break;
                }
                ownership.refreshQuietly();
            }
            if (failures.get() > 0) {
                LOG.error("An engine failed; exiting so the supervisor restarts the process");
                Runtime.getRuntime().halt(2);
            }
            pool.shutdown();
        }
    }
}
