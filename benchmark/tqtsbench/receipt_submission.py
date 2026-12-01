# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied. See the License for the
# specific language governing permissions and limitations
# under the License.

"""Expand only explicitly selected, model-visible tables from the current trial."""
import hashlib
import json
import re

from final_table_submission import serialize_final_table


def cli_table(result):
    if result.get("is_error") is not False or result.get("truncated") is not False:
        raise ValueError("Unavailable or truncated SQL statement")
    text = result.get("stdout", "")
    totals = re.findall(r"^Total line number\s*=\s*(\d+)\s*$", text, re.M)
    if len(totals) != 1:
        raise ValueError("No verified CLI row count")
    columns = None
    rows = []
    lines = text.splitlines()
    footer = next(i for i, line in enumerate(lines) if re.fullmatch(r"Total line number\s*=\s*\d+\s*", line))
    for i, line in enumerate(lines[:footer]):
        if not (line.startswith("|") and line.endswith("|")):
            if columns is not None and not re.fullmatch(r"\+(?:-+\+)+", line):
                raise ValueError("Unrecognized content inside CLI table")
            continue
        cells = [s.strip() for s in line[1:-1].split("|")]
        between_rules = (0 < i < len(lines) - 1 and
                         all(re.fullmatch(r"\+(?:-+\+)+", lines[j]) for j in (i-1, i+1)))
        if columns is None:
            if not between_rules:
                raise ValueError("Unrecognized CLI header")
            columns = cells
        elif between_rules and cells == columns and i >= 2 and lines[i-2].startswith("+"):
            continue
        else:
            rows.append([None if s == "null" else s for s in cells])
    if columns is None or len(rows) != int(totals[0]):
        raise ValueError("Incomplete CLI table")
    return {"columns": columns, "rows": rows}


def resolve_final_table(final, receipt_root):
    selection = final.get("final_table") if isinstance(final, dict) else None
    if not isinstance(selection, dict) or "receipts" not in selection:
        return final
    refs = selection.get("receipts")
    if set(selection) != {"receipts"} or not isinstance(refs, list) or not refs:
        raise ValueError("Choose explicit receipts or inline rows")
    merged = None
    seen = set()
    continuation = None
    for ref in refs:
        if not isinstance(ref, dict) or not re.fullmatch(r"[0-9a-f]{20}", str(ref.get("id", ""))):
            raise ValueError("Invalid receipt ID")
        folder = receipt_root / ("call-" + ref["id"])
        try:
            req = json.loads((folder / "request.json").read_bytes())
            result = json.loads((folder / "result.json").read_bytes())
        except FileNotFoundError as exc:
            raise ValueError("Receipt absent in this trial") from exc
        identity = hashlib.sha256(req["callId"].encode()).hexdigest()[:20]
        if identity != ref["id"] or result.get("isError") is not False:
            raise ValueError("Unavailable receipt")
        payload = json.loads(result["content"])
        if req["kind"] == "sql":
            index = ref.get("statement")
            if continuation or set(ref) != {"id", "statement"} or type(index) is not int or index < 0:
                raise ValueError("Invalid SQL selection")
            items = [v for v in payload.get("results", []) if v.get("statement_index") == index]
            if len(items) != 1:
                raise ValueError("Missing SQL statement")
            table = cli_table(items[0])
        elif req["kind"] == "fs":
            index = None
            if set(ref) != {"id"} or payload.get("truncated") or payload.get("is_error"):
                raise ValueError("Unavailable FS table")
            args = req["arguments"]
            scope = {k: v for k, v in args.items() if k not in ("offset", "limit")}
            offset = args.get("offset", 0)
            if continuation is not None and continuation != (scope, offset):
                raise ValueError("Discontinuous FS pages")
            if continuation is None and offset != 0:
                raise ValueError("Missing initial FS page")
            records = payload.get("rows")
            if not isinstance(records, list) or not records or not isinstance(records[0], dict):
                raise ValueError("FS receipt lacks a structured table")
            columns = list(records[0])
            if any(not isinstance(r, dict) or r.keys() != records[0].keys() for r in records):
                raise ValueError("Inconsistent FS columns")
            table = {"columns": columns, "rows": [[r[c] for c in columns] for r in records]}
            nxt = payload.get("next_offset")
            if payload.get("has_more") and type(nxt) is not int:
                raise ValueError("Missing FS continuation")
            if nxt is not None and (type(nxt) is not int or nxt <= offset):
                raise ValueError("Invalid FS continuation")
            continuation = (scope, nxt) if nxt is not None else None
        else:
            raise ValueError("Receipt contains no query table")
        key = (identity, index)
        if key in seen:
            raise ValueError("Duplicate receipt selection")
        seen.add(key)
        if merged is None:
            merged = table
        elif merged["columns"] != table["columns"]:
            raise ValueError("Selected tables have different columns")
        else:
            merged["rows"].extend(table["rows"])
    if continuation:
        raise ValueError("Missing FS continuation page")
    resolved = dict(final, final_table=merged)
    serialize_final_table(resolved)
    return resolved
