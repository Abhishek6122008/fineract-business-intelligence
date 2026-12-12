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
"""Render the SeaTunnel Postgres-CDC -> landing job for one source from the table contract.

The table and column lists come from contracts/fineract_tables.json, the same way
controlplane.connectors builds the Debezium connector, so both CDC paths read the same
columns (PII columns are left out unless FBI_EXCLUDE_PII=false).

Settings come from environment variables; passwords are never written to the repo.
The rendered file holds passwords, so it is written with mode 600.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from controlplane.contract import load_contract  # noqa: E402

TEMPLATE = Path(__file__).resolve().parents[1] / "jobs" / "postgres-cdc-to-landing.conf.template"


def hocon_str(value: str) -> str:
    """Quote a value for HOCON. json.dumps escapes quotes, backslashes and control characters."""
    if "${" in value:
        # SeaTunnel substitutes ${...} even inside quoted strings.
        raise SystemExit("values containing '${' are not supported by SeaTunnel's config parser")
    return json.dumps(value)


def render(env: dict[str, str]) -> str:
    contract = load_contract(ROOT / "contracts" / "fineract_tables.json")
    exclude_pii = env.get("FBI_EXCLUDE_PII", "true").lower() == "true"
    db = env["SOURCE_DB"]
    schema = "public"
    tables = [f"{db}.{schema}.{t.table_name}" for t in contract.tables]
    columns = sorted(
        {
            f"{schema}.{t.table_name}.{candidate}"
            for t in contract.tables
            for c in t.columns
            if not c.synthetic and not (exclude_pii and c.pii)
            for candidate in c.cdc_candidates
        }
    )
    source_id = env["SOURCE_ID"]
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,62}", source_id):
        raise SystemExit(f"invalid SOURCE_ID {source_id!r}: use lower-case letters, digits, - and _")
    values = {
        "SOURCE_ID": source_id,
        "SOURCE_ID_SQL": source_id,
        "SOURCE_JDBC_URL": env["SOURCE_JDBC_URL"],
        "SOURCE_USER": env["SOURCE_USER"],
        "SOURCE_PASSWORD": env["SOURCE_PASSWORD"],
        "SOURCE_DB": db,
        "SLOT_NAME": env.get("SLOT_NAME", "fbi_seatunnel_" + env["SOURCE_ID"].replace("-", "_")),
        "PUBLICATION": env.get("PUBLICATION", "fbi_cdc"),
        "WAREHOUSE_JDBC_URL": env["WAREHOUSE_JDBC_URL"],
        "LANDING_USER": env["LANDING_USER"],
        "LANDING_PASSWORD": env["LANDING_PASSWORD"],
    }
    text = TEMPLATE.read_text()
    for key, value in values.items():
        text = text.replace(f'"@{key}@"', hocon_str(value)).replace(f"@{key}@", value)
    text = text.replace("@TABLES@", ", ".join(hocon_str(t) for t in tables))
    # Escape the regex dots like the Kafka Connect config does.
    include = ",".join(columns).replace(".", r"\.")
    text = text.replace(
        '      decimal.handling.mode = "string"',
        f"      column.include.list = {hocon_str(include)}\n"
        '      decimal.handling.mode = "string"',
    )
    missing = sorted(set(re.findall(r"@([A-Z_]+)@", text)))
    if missing:
        raise SystemExit(f"unfilled placeholders: {missing}")
    return text


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", required=True, help="where to write the job file")
    args = parser.parse_args()
    out = Path(args.out)
    fd = os.open(out, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as fh:
        fh.write(render(dict(os.environ)))
    print(out)


if __name__ == "__main__":
    main()
