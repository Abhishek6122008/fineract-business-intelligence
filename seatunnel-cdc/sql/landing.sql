-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License.  You may obtain a copy of the License at
--
--   http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied.  See the License for the
-- specific language governing permissions and limitations
-- under the License.

-- Landing table for the Kafka-free CDC path (spike).
-- SeaTunnel's Postgres-CDC source (format = compatible_debezium_json) appends one row
-- per change: the Debezium topic, key and value JSON, exactly what Kafka would carry.
-- The landing drainer reads rows in landing_seq order and applies them through
-- meta.apply_staged_batch(), keeping its cursor in meta.consumer_offsets in the same
-- transaction. SeaTunnel's role may only INSERT here.

CREATE SCHEMA IF NOT EXISTS landing;

CREATE TABLE IF NOT EXISTS landing.cdc_event (
    landing_seq BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_id TEXT NOT NULL,
    topic TEXT NOT NULL,
    key TEXT,
    value TEXT,
    landed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- Events the drainer could not apply (bad JSON, unknown table or source, TRUNCATE).
-- The Kafka path's dead-letter topic, as a table.
CREATE TABLE IF NOT EXISTS landing.cdc_dead_letter (
    landing_seq BIGINT PRIMARY KEY,
    source_id TEXT NOT NULL,
    topic TEXT NOT NULL,
    value TEXT,
    reason TEXT NOT NULL,
    detail TEXT,
    dead_lettered_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'fbi_landing_writer') THEN
        CREATE ROLE fbi_landing_writer LOGIN PASSWORD 'spike-landing-dev';
    END IF;
END
$$;

REVOKE ALL ON SCHEMA landing FROM PUBLIC;
GRANT USAGE ON SCHEMA landing TO fbi_landing_writer;
GRANT INSERT ON landing.cdc_event TO fbi_landing_writer;
-- SeaTunnel's JDBC sink reads table metadata before writing.
GRANT SELECT ON landing.cdc_event TO fbi_landing_writer;

-- The drainer runs as the engine role (WAREHOUSE_ENGINE_USER, same as the Kafka sink).
-- Run with: psql -v engine_role=analytics_engine -f landing.sql
GRANT USAGE ON SCHEMA landing TO :"engine_role";
-- UPDATE is needed by SELECT ... FOR UPDATE SKIP LOCKED; the drainer never updates rows.
GRANT SELECT, UPDATE, DELETE ON landing.cdc_event TO :"engine_role";
GRANT SELECT, INSERT ON landing.cdc_dead_letter TO :"engine_role";
