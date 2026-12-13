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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * One source from {@code meta.source_registry}, with its password resolved the same way the control
 * plane resolves it ({@code controlplane/secrets.py}): {@code env:FBI_SRC_<ID>_PASSWORD} or
 * {@code file:<path>:<key>} below {@code FBI_SECRET_DIR/<source_id>/}.
 */
record SourceSettings(String sourceId, String host, int port, String database, String user, String schema,
        String password, int captureGeneration, String sslMode, String heartbeatTable) {

    private static final Pattern ENV_REF = Pattern.compile("^env:([A-Za-z_][A-Za-z0-9_]*)$");
    private static final Pattern FILE_REF = Pattern.compile("^file:(/[^:]+):([A-Za-z0-9_.-]+)$");
    private static final Pattern SOURCE_ID = Pattern.compile("[a-z0-9][a-z0-9_-]{0,62}");
    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*(\\.[A-Za-z_][A-Za-z0-9_]*)?");

    /** Slot name for this capture generation; kept apart from the Kafka connector's {@code fbi_<id>_g<n>}. */
    String slotName() {
        return "fbi_emb_" + sourceId.replace('-', '_') + "_g" + captureGeneration;
    }

    /** Debezium topic of the heartbeat table's events, or null. */
    String heartbeatTopic() {
        return heartbeatTable == null ? null : sourceId + "." + heartbeatTable;
    }

    /** Debezium engine name; also the offset namespace. */
    String engineName() {
        return "fbi-emb-" + sourceId + "-g" + captureGeneration;
    }

    @Override
    public String toString() {
        return "SourceSettings[" + sourceId + " " + user + "@" + host + ":" + port + "/" + database + " g"
                + captureGeneration + "]";
    }

    static SourceSettings load(Connection c, String sourceId, Function<String, String> env, String defaultSslMode)
            throws SQLException {
        if (!SOURCE_ID.matcher(sourceId).matches()) {
            throw new IllegalArgumentException("Unsafe source id: " + sourceId);
        }
        try (PreparedStatement ps = c.prepareStatement(
                "SELECT db_host, db_port, db_name, db_user, db_schema, secret_ref, capture_generation, "
                        + "labels->>'sslmode', labels->>'heartbeat_table' FROM meta.source_registry WHERE source_id = ?")) {
            ps.setString(1, sourceId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    throw new IllegalArgumentException("Source " + sourceId + " is not registered");
                }
                String host = rs.getString(1);
                String db = rs.getString(3);
                String user = rs.getString(4);
                if (host == null || db == null || user == null) {
                    throw new IllegalArgumentException(sourceId + ": db_host, db_name and db_user are required for CDC");
                }
                String schema = rs.getString(5) == null ? "public" : rs.getString(5);
                String ssl = rs.getString(8) == null ? defaultSslMode : rs.getString(8);
                String heartbeat = rs.getString(9);
                if (heartbeat != null && !IDENTIFIER.matcher(heartbeat).matches()) {
                    throw new IllegalArgumentException(sourceId + ": heartbeat_table is not a plain identifier");
                }
                if (heartbeat != null && !heartbeat.contains(".")) {
                    heartbeat = schema + "." + heartbeat;
                }
                return new SourceSettings(sourceId, host, rs.getInt(2), db, user, schema,
                        resolveSecret(rs.getString(6), sourceId, env), rs.getInt(7), ssl, heartbeat);
            }
        }
    }

    static String boundEnvName(String sourceId) {
        return "FBI_SRC_" + sourceId.toUpperCase().replace("_", "__").replace("-", "_") + "_PASSWORD";
    }

    /** Same rules as controlplane/secrets.py, without the shared-secret escape hatch. */
    static String resolveSecret(String ref, String sourceId, Function<String, String> env) {
        if (ref == null || ref.isBlank()) {
            throw new IllegalArgumentException("No secret_ref configured for source " + sourceId);
        }
        Matcher m = ENV_REF.matcher(ref);
        if (m.matches()) {
            String name = m.group(1);
            if (!name.equals(boundEnvName(sourceId))) {
                throw new IllegalArgumentException("Source " + sourceId + " may only use env:" + boundEnvName(sourceId));
            }
            String value = env.apply(name);
            if (value == null) {
                throw new IllegalArgumentException("Environment variable " + name + " is not set");
            }
            return value;
        }
        m = FILE_REF.matcher(ref);
        if (m.matches()) {
            String base = env.apply("FBI_SECRET_DIR");
            if (base == null) {
                throw new IllegalArgumentException("FBI_SECRET_DIR is not set");
            }
            try {
                Path allowed = Path.of(base, sourceId).toRealPath();
                Path file = Path.of(m.group(1)).toRealPath();
                if (!file.startsWith(allowed)) {
                    throw new IllegalArgumentException(
                            "Source " + sourceId + " may only read secret files below FBI_SECRET_DIR/" + sourceId + "/");
                }
                for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
                    String s = line.strip();
                    int eq = s.indexOf('=');
                    if (s.isEmpty() || s.startsWith("#") || eq < 0) {
                        continue;
                    }
                    if (s.substring(0, eq).strip().equals(m.group(2))) {
                        return s.substring(eq + 1).strip();
                    }
                }
            } catch (IOException e) {
                throw new IllegalArgumentException("Cannot read secret file for source " + sourceId, e);
            }
            throw new IllegalArgumentException("Key " + m.group(2) + " not found in secret file");
        }
        throw new IllegalArgumentException("Unsupported secret_ref format (use env: or file:)");
    }
}
