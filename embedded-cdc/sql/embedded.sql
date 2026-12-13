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

-- Spike: tables for Debezium embedded in the sink (ingestion-embedded).
-- Run as the warehouse owner:  psql -v engine_role=analytics_engine -f embedded.sql

CREATE SCHEMA IF NOT EXISTS embedded;

-- Debezium offsets, one row per engine and source partition. Written by the change consumer in the
-- same transaction as the data it describes. Key and value are the JSON Kafka Connect would store.
CREATE TABLE IF NOT EXISTS embedded.source_offset (
    engine_name  TEXT NOT NULL,
    offset_key   TEXT NOT NULL,
    offset_value TEXT NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (engine_name, offset_key)
);

CREATE TABLE IF NOT EXISTS embedded.dead_letter (
    id               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_id        TEXT NOT NULL,
    topic            TEXT NOT NULL,
    value            TEXT,
    reason           TEXT NOT NULL,
    detail           TEXT,
    dead_lettered_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

GRANT USAGE ON SCHEMA embedded TO :"engine_role";
GRANT SELECT, INSERT, UPDATE ON embedded.source_offset TO :"engine_role";
GRANT SELECT, INSERT ON embedded.dead_letter TO :"engine_role";
