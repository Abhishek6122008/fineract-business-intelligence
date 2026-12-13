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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.fineract.bi.ingestion.cdc.ChangeEvent;
import org.apache.fineract.bi.ingestion.cdc.DebeziumEnvelopeParser;
import org.apache.fineract.bi.ingestion.contract.Contract;
import org.apache.fineract.bi.ingestion.contract.ContractLoader;
import org.apache.fineract.bi.ingestion.routing.OwnershipSnapshot;
import org.apache.fineract.bi.ingestion.routing.Route;
import org.apache.fineract.bi.ingestion.sink.SkipCheck;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.json.JsonConverterConfig;
import org.apache.kafka.connect.runtime.WorkerConfig;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.storage.OffsetBackingStore;
import org.apache.kafka.connect.storage.OffsetStorageWriter;
import org.apache.kafka.connect.util.Callback;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

public class EmbeddedCdcWorkerTest {

    private Contract contract;
    private DebeziumEnvelopeParser parser;
    private OwnershipSnapshot snap;

    @BeforeClass
    public void load() {
        contract = ContractLoader.load(Path.of("../../contracts/fineract_tables.json"));
        parser = new DebeziumEnvelopeParser(contract);
        snap = new OwnershipSnapshot(
                Map.of(
                        OwnershipSnapshot.key("bank-a", "m_loan"), new OwnershipSnapshot.Entry("KAFKA", null, "STEADY", 7),
                        OwnershipSnapshot.key("bank-a", "m_client"), new OwnershipSnapshot.Entry("PYTHON", null, "STEADY", 3),
                        OwnershipSnapshot.key("bank-a", "m_office"), new OwnershipSnapshot.Entry("KAFKA", null, "PAUSED", 4),
                        OwnershipSnapshot.key("bank-c", "m_loan"),
                        new OwnershipSnapshot.Entry("PYTHON", "KAFKA", "SHADOWING", 2)),
                Map.of(
                        "bank-a", new OwnershipSnapshot.SourceMeta("t-a", 0),
                        "bank-c", new OwnershipSnapshot.SourceMeta("t-c", 1)),
                System.currentTimeMillis());
    }

    /** An envelope as Debezium's JsonConverter (schemas disabled) writes it; source.name is topic.prefix. */
    private static EmbeddedCdcWorker.Input input(String source, String table, String op, long id, long lsn) {
        String row = "{\"id\":" + id + "}";
        String before = "d".equals(op) ? row : "null";
        String after = "d".equals(op) ? "null" : row;
        String json = "{\"before\":" + before + ",\"after\":" + after + ",\"op\":\"" + op + "\","
                + "\"source\":{\"version\":\"3.4.3.Final\",\"connector\":\"postgresql\",\"name\":\"" + source + "\","
                + "\"db\":\"fineract_default\",\"schema\":\"public\",\"table\":\"" + table + "\",\"lsn\":" + lsn
                + ",\"ts_us\":1797115144934000},\"transaction\":null}";
        return new EmbeddedCdcWorker.Input(source + ".public." + table, json.getBytes(StandardCharsets.UTF_8));
    }

    private EmbeddedCdcWorker.Plan plan(List<EmbeddedCdcWorker.Input> inputs, String policy) {
        return EmbeddedCdcWorker.plan(contract, parser, inputs, snap, policy);
    }

    @Test
    public void mapsDebeziumTopicsToContractTopics() {
        assertThat(EmbeddedCdcWorker.contractTopic(contract, "bank-a.public.m_loan_transaction"))
                .isEqualTo("fineract.cdc.m_loan_transaction");
        assertThat(EmbeddedCdcWorker.contractTopic(contract, "__debezium-heartbeat.bank-a")).isNull();
        assertThat(EmbeddedCdcWorker.contractTopic(contract, "bank-a.public.not_in_contract"))
                .isEqualTo("bank-a.public.not_in_contract");
    }

    @Test
    public void ownedEventsAreWrittenWithTheirLsnAndSourceName() {
        EmbeddedCdcWorker.Plan p = plan(List.of(input("bank-a", "m_loan", "u", 5, 1234)), "dlt");
        assertThat(p.consumed()).isEqualTo(1);
        assertThat(p.held()).isFalse();
        assertThat(p.writes()).hasSize(1);
        ChangeEvent e = p.writes().get(0).event();
        assertThat(e.sourceId()).isEqualTo("bank-a");
        assertThat(e.lsn()).isEqualTo(1234L);
        assertThat(p.writes().get(0).route().target()).isEqualTo(Route.Target.PROD);
        assertThat(p.writes().get(0).route().epoch()).isEqualTo(7);
    }

    @Test
    public void deletesBecomeDeleteEvents() {
        EmbeddedCdcWorker.Plan p = plan(List.of(input("bank-a", "m_loan", "d", 5, 99)), "dlt");
        assertThat(p.writes().get(0).event().op()).isEqualTo(ChangeEvent.Op.DELETE);
    }

    @Test
    public void heartbeatsAreConsumedWithoutWrites() {
        EmbeddedCdcWorker.Input hb = new EmbeddedCdcWorker.Input("__debezium-heartbeat.bank-a",
                "{\"ts_ms\":1}".getBytes(StandardCharsets.UTF_8));
        EmbeddedCdcWorker.Plan p = plan(List.of(hb), "dlt");
        assertThat(p.consumed()).isEqualTo(1);
        assertThat(p.writes()).isEmpty();
        assertThat(p.deadLetters()).isEmpty();
    }

    @Test
    public void aPausedRouteStopsTheBatchAtThatRecord() {
        EmbeddedCdcWorker.Plan p = plan(List.of(
                input("bank-a", "m_loan", "u", 1, 10),
                input("bank-a", "m_office", "u", 2, 11),
                input("bank-a", "m_loan", "u", 3, 12)), "dlt");
        assertThat(p.held()).isTrue();
        assertThat(p.consumed()).isEqualTo(1);
        assertThat(p.writes()).hasSize(1);
    }

    @Test
    public void tablesOwnedByPythonAreSkippedWithTheirEpoch() {
        EmbeddedCdcWorker.Plan p = plan(List.of(input("bank-a", "m_client", "u", 1, 10)), "dlt");
        assertThat(p.writes()).isEmpty();
        assertThat(p.skips()).containsExactly(new SkipCheck("bank-a", "m_client", 3));
    }

    @Test
    public void shadowRoutesAreWritten() {
        EmbeddedCdcWorker.Plan p = plan(List.of(input("bank-c", "m_loan", "c", 1, 10)), "dlt");
        assertThat(p.writes().get(0).route().target()).isEqualTo(Route.Target.SHADOW);
    }

    @Test
    public void unknownSourcesFollowThePolicy() {
        EmbeddedCdcWorker.Plan dlt = plan(List.of(input("nobody", "m_loan", "u", 1, 10)), "dlt");
        assertThat(dlt.deadLetters()).extracting(EmbeddedCdcWorker.DeadLetter::reason).containsExactly("UNKNOWN_SOURCE");
        EmbeddedCdcWorker.Plan skip = plan(List.of(input("nobody", "m_loan", "u", 1, 10)), "skip");
        assertThat(skip.skips()).containsExactly(new SkipCheck("nobody", "m_loan", SkipCheck.MUST_BE_UNREGISTERED));
    }

    @Test
    public void poisonEventsAreDeadLetteredAndConsumed() {
        EmbeddedCdcWorker.Plan p = plan(List.of(
                new EmbeddedCdcWorker.Input("bank-a.public.m_loan", "{not json".getBytes(StandardCharsets.UTF_8)),
                new EmbeddedCdcWorker.Input("bank-a.public.no_such_table", "{}".getBytes(StandardCharsets.UTF_8)),
                input("bank-a", "m_loan", "u", 1, 10)), "dlt");
        assertThat(p.consumed()).isEqualTo(3);
        assertThat(p.deadLetters()).extracting(EmbeddedCdcWorker.DeadLetter::reason)
                .containsExactly("MALFORMED_JSON", "UNKNOWN_TOPIC");
        assertThat(p.writes()).hasSize(1);
    }

    @Test
    public void nullValuesAreConsumed() {
        EmbeddedCdcWorker.Plan p = plan(List.of(new EmbeddedCdcWorker.Input("bank-a.public.m_loan", null)), "dlt");
        assertThat(p.consumed()).isEqualTo(1);
        assertThat(p.writes()).isEmpty();
    }

    /** The offset the consumer stores must be byte-for-byte what Kafka Connect's own writer would store. */
    @Test
    public void storedOffsetsMatchKafkaConnectsFormat() throws Exception {
        SourceSettings source = new SourceSettings("bank-a", "h", 5432, "db", "u", "public", "pw", 3, "disable", null);
        EmbeddedCdcWorker worker = new EmbeddedCdcWorker(contract, source, null, null, "dlt", 10, 10,
                new AtomicBoolean());
        Map<String, Object> partition = Map.of("server", "bank-a");
        Map<String, Object> offset = new HashMap<>();
        offset.put("lsn", 376681408L);
        offset.put("lsn_proc", 376681408L);
        offset.put("txId", 1234L);
        offset.put("ts_usec", 1797115144934000L);
        SourceRecord record = new SourceRecord(partition, offset, "bank-a.public.m_loan", null, null);

        Map<ByteBuffer, ByteBuffer> captured = new HashMap<>();
        OffsetBackingStore capture = new CapturingStore(captured);
        JsonConverter key = new JsonConverter();
        key.configure(Map.of(JsonConverterConfig.SCHEMAS_ENABLE_CONFIG, "false"), true);
        JsonConverter value = new JsonConverter();
        value.configure(Map.of(JsonConverterConfig.SCHEMAS_ENABLE_CONFIG, "false"), false);
        OffsetStorageWriter writer = new OffsetStorageWriter(capture, source.engineName(), key, value);
        writer.offset(partition, offset);
        assertThat(writer.beginFlush(1, TimeUnit.SECONDS)).isTrue();
        writer.doFlush((e, r) -> { }).get(1, TimeUnit.SECONDS);

        assertThat(captured).hasSize(1);
        Map.Entry<ByteBuffer, ByteBuffer> e = captured.entrySet().iterator().next();
        assertThat(StandardCharsets.UTF_8.decode(e.getKey()).toString()).isEqualTo(worker.offsetKey(record));
        assertThat(StandardCharsets.UTF_8.decode(e.getValue()).toString()).isEqualTo(worker.offsetValue(record));
        assertThat(worker.offsetKey(record)).isEqualTo("[\"fbi-emb-bank-a-g3\",{\"server\":\"bank-a\"}]");
    }

    @Test
    public void configMirrorsTheKafkaConnector() {
        SourceSettings source = new SourceSettings("bank-a", "h", 5432, "db", "u", "public", "pw", 3, "disable", null);
        EmbeddedConfig.Settings settings = new EmbeddedConfig.Settings(true, "fbi_cdc", "filtered", "initial", 10_000,
                4096, 16384, 200, Map.of());
        Properties p = EmbeddedConfig.build(source, contract, settings);
        assertThat(p.getProperty("slot.name")).isEqualTo("fbi_emb_bank_a_g3");
        assertThat(p.getProperty("topic.prefix")).isEqualTo("bank-a");
        assertThat(p.getProperty("tombstones.on.delete")).isEqualTo("false");
        assertThat(p.getProperty("offset.storage")).isEqualTo(WarehouseOffsetStore.class.getName());
        assertThat(p.getProperty("table.include.list").split(",")).hasSize(contract.tables().size());
        assertThat(p.getProperty("column.include.list")).contains("public\\.m_client\\.id")
                .doesNotContain("date_of_birth");
        EmbeddedConfig.Settings withPii = new EmbeddedConfig.Settings(false, "fbi_cdc", "filtered", "initial", 10_000,
                4096, 16384, 200, Map.of());
        assertThat(EmbeddedConfig.build(source, contract, withPii).getProperty("column.include.list"))
                .contains("public\\.m_client\\.date_of_birth");
    }

    @Test
    public void heartbeatTableIsCapturedAndItsEventsOnlyMoveTheOffset() {
        SourceSettings source = new SourceSettings("bank-a", "h", 5432, "db", "u", "public", "pw", 0, "disable",
                "public.fbi_heartbeat");
        Properties p = EmbeddedConfig.build(source, contract, new EmbeddedConfig.Settings(true, "fbi_cdc", "filtered",
                "initial", 10_000, 4096, 16384, 200, Map.of()));
        assertThat(p.getProperty("table.include.list")).endsWith(",public.fbi_heartbeat");
        assertThat(p.getProperty("column.include.list")).endsWith(",public\\.fbi_heartbeat\\.id");
        assertThat(p.getProperty("heartbeat.action.query")).startsWith("INSERT INTO public.fbi_heartbeat ");

        EmbeddedCdcWorker worker = new EmbeddedCdcWorker(contract, source, null, null, "dlt", 10, 10,
                new AtomicBoolean());
        SourceRecord beat = new SourceRecord(Map.of("server", "bank-a"), Map.of("lsn", 5L),
                "bank-a.public.fbi_heartbeat", null, null);
        EmbeddedCdcWorker.Input in = worker.convert(beat);
        EmbeddedCdcWorker.Plan plan = plan(List.of(in), "dlt");
        assertThat(plan.consumed()).isEqualTo(1);
        assertThat(plan.deadLetters()).isEmpty();
        assertThat(plan.writes()).isEmpty();
    }

    @Test
    public void secretsFollowTheControlPlaneRules() throws Exception {
        Map<String, String> env = new HashMap<>(Map.of("FBI_SRC_BANK_A_PASSWORD", "s3cret", "OTHER", "x"));
        assertThat(SourceSettings.resolveSecret("env:FBI_SRC_BANK_A_PASSWORD", "bank-a", env::get)).isEqualTo("s3cret");
        assertThatThrownBy(() -> SourceSettings.resolveSecret("env:OTHER", "bank-a", env::get))
                .hasMessageContaining("may only use env:FBI_SRC_BANK_A_PASSWORD");
        assertThatThrownBy(() -> SourceSettings.resolveSecret("vault:x", "bank-a", env::get))
                .hasMessageContaining("Unsupported");

        Path dir = Files.createTempDirectory("fbi-secrets");
        Files.createDirectories(dir.resolve("bank-a"));
        Path own = Files.writeString(dir.resolve("bank-a/db.env"), "# comment\npassword = from-file\n");
        Path other = Files.createDirectories(dir.resolve("bank-b")).resolve("db.env");
        Files.writeString(other, "password=not-yours\n");
        env.put("FBI_SECRET_DIR", dir.toString());
        assertThat(SourceSettings.resolveSecret("file:" + own + ":password", "bank-a", env::get)).isEqualTo("from-file");
        assertThatThrownBy(() -> SourceSettings.resolveSecret("file:" + other + ":password", "bank-a", env::get))
                .hasMessageContaining("may only read secret files below");
    }

    /** OffsetBackingStore that keeps what it is given. */
    private record CapturingStore(Map<ByteBuffer, ByteBuffer> captured) implements OffsetBackingStore {
        @Override
        public void start() {
        }

        @Override
        public void stop() {
        }

        @Override
        public Future<Map<ByteBuffer, ByteBuffer>> get(java.util.Collection<ByteBuffer> keys) {
            return CompletableFuture.completedFuture(Map.of());
        }

        @Override
        public Future<Void> set(Map<ByteBuffer, ByteBuffer> values, Callback<Void> callback) {
            captured.putAll(values);
            callback.onCompletion(null, null);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public java.util.Set<Map<String, Object>> connectorPartitions(String connectorName) {
            return java.util.Set.of();
        }

        @Override
        public void configure(WorkerConfig config) {
        }
    }
}
