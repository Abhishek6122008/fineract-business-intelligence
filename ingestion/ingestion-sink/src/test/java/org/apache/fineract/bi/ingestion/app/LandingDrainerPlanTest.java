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

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.apache.fineract.bi.ingestion.cdc.ChangeEvent;
import org.apache.fineract.bi.ingestion.contract.Contract;
import org.apache.fineract.bi.ingestion.contract.ContractLoader;
import org.apache.fineract.bi.ingestion.routing.OwnershipSnapshot;
import org.apache.fineract.bi.ingestion.routing.Route;
import org.apache.fineract.bi.ingestion.sink.SkipCheck;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

public class LandingDrainerPlanTest {

    private LandingDrainer drainer;
    private OwnershipSnapshot snap;

    @BeforeClass
    public void load() {
        Contract contract = ContractLoader.load(Path.of("../../contracts/fineract_tables.json"));
        drainer = new LandingDrainer(contract);
        snap = new OwnershipSnapshot(
                Map.of(
                        OwnershipSnapshot.key("bank-a", "m_loan"), new OwnershipSnapshot.Entry("KAFKA", null, "STEADY", 7),
                        OwnershipSnapshot.key("bank-a", "m_client"), new OwnershipSnapshot.Entry("PYTHON", null, "STEADY", 3),
                        OwnershipSnapshot.key("bank-b", "m_loan"), new OwnershipSnapshot.Entry("KAFKA", null, "PAUSED", 9),
                        OwnershipSnapshot.key("bank-c", "m_loan"),
                        new OwnershipSnapshot.Entry("PYTHON", "KAFKA", "SHADOWING", 2)),
                Map.of(
                        "bank-a", new OwnershipSnapshot.SourceMeta("t-a", 0),
                        "bank-b", new OwnershipSnapshot.SourceMeta("t-b", 0),
                        "bank-c", new OwnershipSnapshot.SourceMeta("t-c", 1)),
                System.currentTimeMillis());
    }

    /** An envelope as SeaTunnel's compatible_debezium_json format writes it. */
    private static String envelope(String table, String op, long id, long lsn) {
        String row = "{\"id\":" + id + "}";
        String before = "d".equals(op) ? row : "null";
        String after = "d".equals(op) ? "null" : row;
        return "{\"before\":" + before + ",\"after\":" + after + ",\"op\":\"" + op + "\","
                + "\"source\":{\"name\":\"postgres_cdc_source\",\"db\":\"fineract_default\",\"schema\":\"public\","
                + "\"table\":\"" + table + "\",\"lsn\":" + lsn + ",\"ts_ms\":1797115144934},\"transaction\":null}";
    }

    private static LandingDrainer.LandingRow row(long seq, String source, String table, String op, long id, long lsn) {
        return new LandingDrainer.LandingRow(seq, source, "postgres_cdc_source.public." + table,
                envelope(table, op, id, lsn));
    }

    @Test
    public void mapsSeaTunnelTopicsToContractTopics() {
        assertThat(drainer.contractTopic("postgres_cdc_source.public.m_loan_transaction"))
                .isEqualTo("fineract.cdc.m_loan_transaction");
    }

    @Test
    public void theLandingRowSourceIdReplacesSeaTunnelsConstantSourceName() {
        LandingDrainer.Plan plan = drainer.plan(List.of(row(1, "bank-a", "m_loan", "u", 101, 37583144)), snap, "dlt");
        assertThat(plan.writes()).hasSize(1);
        ChangeEvent e = plan.writes().get(0).event();
        assertThat(e.sourceId()).isEqualTo("bank-a");
        assertThat(e.lsn()).isEqualTo(37583144L);
        assertThat(e.op()).isEqualTo(ChangeEvent.Op.UPSERT);
        assertThat(plan.writes().get(0).route().target()).isEqualTo(Route.Target.PROD);
        assertThat(plan.writes().get(0).route().epoch()).isEqualTo(7L);
        assertThat(plan.drained()).containsExactly(1L);
        assertThat(plan.nextSeqBySource()).containsEntry("bank-a", 2L);
    }

    @Test
    public void deletesUseTheBeforeImage() {
        LandingDrainer.Plan plan = drainer.plan(List.of(row(5, "bank-a", "m_loan", "d", 101, 40)), snap, "dlt");
        assertThat(plan.writes().get(0).event().op()).isEqualTo(ChangeEvent.Op.DELETE);
    }

    @Test
    public void snapshotRowsCarryLsnZero() {
        // SeaTunnel's snapshot phase writes lsn 0 (Debezium's own snapshot writes the slot's LSN).
        LandingDrainer.Plan plan = drainer.plan(List.of(row(1, "bank-a", "m_loan", "r", 101, 0)), snap, "dlt");
        assertThat(plan.writes().get(0).event().lsn()).isEqualTo(0L);
    }

    @Test
    public void tablesOwnedByAnotherEngineAreSkippedWithAnEpochCheck() {
        LandingDrainer.Plan plan = drainer.plan(List.of(row(3, "bank-a", "m_client", "u", 1, 50)), snap, "dlt");
        assertThat(plan.writes()).isEmpty();
        assertThat(plan.skips()).containsExactly(new SkipCheck("bank-a", "m_client", 3));
        assertThat(plan.drained()).containsExactly(3L);
    }

    @Test
    public void shadowRoutesWriteToTheShadowTarget() {
        LandingDrainer.Plan plan = drainer.plan(List.of(row(4, "bank-c", "m_loan", "u", 1, 50)), snap, "dlt");
        assertThat(plan.writes().get(0).route().target()).isEqualTo(Route.Target.SHADOW);
        assertThat(plan.writes().get(0).route().generation()).isEqualTo(1);
    }

    @Test
    public void aPausedRouteHoldsThatSourceFromThatRowOnButNotOtherSources() {
        LandingDrainer.Plan plan = drainer.plan(List.of(
                row(10, "bank-b", "m_loan", "u", 1, 60),
                row(11, "bank-a", "m_loan", "u", 2, 61),
                row(12, "bank-b", "m_loan", "u", 3, 62)), snap, "dlt");
        assertThat(plan.held()).isTrue();
        assertThat(plan.drained()).containsExactly(11L);
        assertThat(plan.nextSeqBySource()).doesNotContainKey("bank-b");
    }

    @Test
    public void unknownSourcesAreDeadLetteredOrSkippedByPolicy() {
        LandingDrainer.LandingRow r = row(20, "bank-x", "m_loan", "u", 1, 70);
        LandingDrainer.Plan dlt = drainer.plan(List.of(r), snap, "dlt");
        assertThat(dlt.deadLetters()).extracting(LandingDrainer.DeadLetter::reason).containsExactly("UNKNOWN_SOURCE");
        assertThat(dlt.drained()).containsExactly(20L);
        LandingDrainer.Plan skip = drainer.plan(List.of(r), snap, "skip");
        assertThat(skip.deadLetters()).isEmpty();
        assertThat(skip.skips()).containsExactly(new SkipCheck("bank-x", "m_loan", SkipCheck.MUST_BE_UNREGISTERED));
    }

    @Test
    public void poisonEventsAreDeadLetteredAndDoNotBlockTheBatch() {
        LandingDrainer.Plan plan = drainer.plan(List.of(
                new LandingDrainer.LandingRow(30, "bank-a", "postgres_cdc_source.public.m_loan", "{not json"),
                new LandingDrainer.LandingRow(31, "bank-a", "postgres_cdc_source.public.m_loan",
                        envelope("m_loan", "t", 1, 80)),
                new LandingDrainer.LandingRow(32, "bank-a", "postgres_cdc_source.public.not_in_contract",
                        envelope("not_in_contract", "u", 1, 81)),
                row(33, "bank-a", "m_loan", "u", 1, 82)), snap, "dlt");
        assertThat(plan.deadLetters()).extracting(LandingDrainer.DeadLetter::reason)
                .containsExactly("MALFORMED_JSON", "TRUNCATE_UNSUPPORTED", "UNKNOWN_TOPIC");
        assertThat(plan.writes()).hasSize(1);
        assertThat(plan.drained()).containsExactly(30L, 31L, 32L, 33L);
    }

    @Test
    public void aNullValueIsDrainedWithoutAWrite() {
        LandingDrainer.Plan plan = drainer.plan(List.of(
                new LandingDrainer.LandingRow(40, "bank-a", "postgres_cdc_source.public.m_loan", null)), snap, "dlt");
        assertThat(plan.writes()).isEmpty();
        assertThat(plan.deadLetters()).isEmpty();
        assertThat(plan.drained()).containsExactly(40L);
    }
}
