# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""Unit tests for seatunnel-cdc/scripts/render_job.py. No database or SeaTunnel needed."""

from __future__ import annotations

import json
import re
import stat
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / "seatunnel-cdc" / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import render_job  # noqa: E402

TRICKY_PASSWORD = 'pa"ss\\word\'#%41&x=y'
ENV = {
    "SOURCE_ID": "bank-001",
    "SOURCE_JDBC_URL": "jdbc:postgresql://db1:5432/fineract_default",
    "SOURCE_USER": "fbi_cdc",
    "SOURCE_PASSWORD": TRICKY_PASSWORD,
    "SOURCE_DB": "fineract_default",
    "WAREHOUSE_JDBC_URL": "jdbc:postgresql://warehouse:5432/analytics",
    "LANDING_USER": "fbi_landing_writer",
    "LANDING_PASSWORD": "landing-pw",
}


def setting(text: str, key: str) -> str:
    """The value of `key = <json string>` in the rendered job, decoded."""
    match = re.search(rf"^\s*{re.escape(key)} = (\".*\")\s*$", text, re.MULTILINE)
    assert match, f"{key} not found"
    return json.loads(match.group(1))


def contract_tables() -> list[str]:
    raw = json.loads((ROOT / "contracts" / "fineract_tables.json").read_text())
    return [t["table_name"] for t in raw["tables"]]


def test_every_contract_table_is_captured():
    text = render_job.render(dict(ENV))
    tables = re.search(r"table-names = \[(.*)\]", text).group(1)
    assert json.loads(f"[{tables}]") == [f"fineract_default.public.{t}" for t in contract_tables()]


def test_no_placeholder_is_left():
    assert not re.search(r"@[A-Z_]+@", render_job.render(dict(ENV)))


def test_passwords_survive_hocon_quoting():
    text = render_job.render(dict(ENV))
    assert setting(text, "password") == TRICKY_PASSWORD


def test_settings_the_landing_path_depends_on():
    text = render_job.render(dict(ENV))
    # Debezium's envelope, not SeaTunnel rows: the sink's parser reads it unchanged.
    assert setting(text, "format") == "compatible_debezium_json"
    # Tombstones crash SeaTunnel's converter (NullPointerException, endless restarts).
    assert setting(text, "tombstones.on.delete") == "false"
    # Same source requirements as the Debezium connector (no REPLICA IDENTITY FULL).
    assert "require-replica-identity-full = false" in text
    assert setting(text, "publication.autocreate.mode") == "disabled"
    assert setting(text, "decimal.handling.mode") == "string"
    assert setting(text, "slot.name") == "fbi_seatunnel_bank_001"
    # The job stamps its own source id: SeaTunnel's source.name is always postgres_cdc_source.
    assert "VALUES ('bank-001', ?, ?, ?)" in setting(text, "query")


def test_pii_columns_are_left_out_unless_asked_for():
    excluded = setting(render_job.render(dict(ENV)), "column.include.list")
    assert r"public\.m_client\.id" in excluded
    assert "date_of_birth" not in excluded
    included = setting(render_job.render({**ENV, "FBI_EXCLUDE_PII": "false"}), "column.include.list")
    assert r"public\.m_client\.date_of_birth" in included


@pytest.mark.parametrize("source_id", ["Bank", "bank'; DROP TABLE x; --", "", "a" * 64, "bank.001"])
def test_unsafe_source_ids_are_refused(source_id):
    with pytest.raises(SystemExit):
        render_job.render({**ENV, "SOURCE_ID": source_id})


def test_seatunnel_variable_syntax_is_refused():
    # SeaTunnel substitutes ${...} even inside quoted strings, so such a password would be changed.
    with pytest.raises(SystemExit):
        render_job.render({**ENV, "LANDING_PASSWORD": "pw${table_name}"})


def test_the_job_file_is_private(tmp_path):
    out = tmp_path / "job.conf"
    subprocess.run([sys.executable, str(SCRIPTS / "render_job.py"), "--out", str(out)],
                   env={**ENV, "PATH": "/usr/bin:/bin"}, check=True, capture_output=True)
    assert stat.S_IMODE(out.stat().st_mode) == 0o600
    assert TRICKY_PASSWORD.replace("\\", "\\\\").replace('"', '\\"') in out.read_text()
