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

"""Fail-closed process boundary for the DSH SQL and filesystem tools."""

from __future__ import annotations

import csv
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import io
import json
import math
import os
from pathlib import Path
import re
import sys
import time

from tool_adapter import (
    DEFAULT_PAGE_LIMIT,
    DEFAULT_SEGMENT_PAGE_LIMIT,
    segment_paging_help,
    DEFAULT_TAIL_LIMIT,
    MAX_PAGE_LIMIT,
    WINDOW_STATS_AGGREGATES,
    FsCommandError,
    UnsupportedParameter,
    build_typed_filesystem_command,
    filesystem_help,
    lower_stats_window,
    validate_bin_aggregates,
    validate_window_fields,
    normalize_fs_time_bounds,
    run_process,
    validate_command,
)


ARMS = {"sql", "filesystem"}
DATABASE_NAME = re.compile(r"[A-Za-z_][A-Za-z_0-9]*\Z")
MAX_REQUEST_BYTES = 32768
MAX_PAGE_RENDER_BYTES = 40000
MAX_PAGE_SOURCE_BYTES = 8 * 1024 * 1024
PAGE_COMMANDS = {
    "cat",
    "head",
    "tail",
    "runs",
    "rolling",
    "cadence",
    "expand",
    "segments",
    "boundary",
}
INTEGER_CELL = re.compile(r"[+-]?[0-9]+\Z")
NUMBER_CELL = re.compile(
    r"[+-]?(?:(?:[0-9]+(?:\.[0-9]*)?)|(?:\.[0-9]+))(?:[eE][+-]?[0-9]+)?\Z"
)


class ResultFormatError(FsCommandError):
    stage = "result_decode"
    kind = "result_format_error"


class ResultBudgetError(ResultFormatError):
    kind = "result_limit"


def native_failure(result, timeout):
    """Keep opaque CLI failures distinct from confirmed database diagnostics."""
    if result["timed_out"]:
        return "tool_timeout", "cli", f"FS command exceeded {timeout:g}s before a result was available"
    # Prefer an actual error message to a stack frame, CSV result, or log banner.
    lines = [line.strip() for line in result.get("diagnostic", "").splitlines() if line.strip()]
    message = next(iter(lines), "")
    if not message:
        return "cli_error", "cli", f"FS CLI exited with status {result['exit_code']}; no diagnostic was emitted"
    if re.search(r"connection refused|could not connect|cannot connect|SQLNonTransientConnectionException", message, re.I):
        kind, stage = "connection_error", "backend"
    elif re.search(r"StatementExecutionException:|SQL(?:SyntaxError)?Exception:|SQLState[=: ]|"
                   r"^(?:Msg: |Cannot execute filesystem command: )?\d{3,5}: |SemanticException:|SQLParserException:", message, re.I):
        kind, stage = "sql_error", "backend"
    elif re.match(r"(?:unknown (?:FIELD|TAG) column:|.*: no such file or directory$)", message, re.I):
        kind, stage = "resource_not_found", "native_fs"
    elif message.startswith("Invalid regular expression:"):
        kind, stage = "invalid_parameter", "native_fs"
        message = "TAG regexp filter: " + message
    elif re.match(r"[a-z]+: unsupported option:", message, re.I):
        kind, stage = "native_command_error", "native_fs"
    else:
        kind, stage = "cli_error", "cli"
    password = os.environ.get("IOTDB_PASSWORD")
    if password:
        message = message.replace(password, "[redacted]")
    message = re.sub(r"(?i)((?:password|passwd|token)\s*[:=]\s*)[^\s,;]+", r"\1[redacted]", message)
    return kind, stage, message[:600]


def _artifact_directory(root, call_id):
    root = Path(root).resolve()
    root.mkdir(parents=True, exist_ok=True)
    root.chmod(0o700)
    digest = hashlib.sha256(call_id.encode("utf-8")).hexdigest()[:16]
    directory = root / ("call-" + digest)
    directory.mkdir(exist_ok=False)
    directory.chmod(0o700)
    return directory


def _read_csv_rows(output_dir):
    raw = (output_dir / "stdout.txt").read_bytes()
    if len(raw) > MAX_PAGE_SOURCE_BYTES:
        raise ResultBudgetError("filesystem page source exceeded 8 MiB")
    parsed = list(csv.reader(io.StringIO(raw.decode("utf-8"), newline=""), strict=True))
    if not parsed or not parsed[0] or any(not column for column in parsed[0]):
        raise ResultFormatError("filesystem page did not contain a CSV header")
    columns, *rows = parsed
    if len(set(columns)) != len(columns):
        raise ResultFormatError("filesystem page contains duplicate CSV columns")
    if any(len(row) != len(columns) for row in rows):
        raise ResultFormatError("filesystem page contains an inconsistent CSV row")
    return columns, rows


def _page_bytes(page):
    return len(
        json.dumps({"type": "page", **page}, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    )


def _compact_cell(column, value, measurement):
    if value == "\\N":
        return None
    if column.lower() == "time" and INTEGER_CELL.fullmatch(value):
        return int(value)
    if column == measurement and NUMBER_CELL.fullmatch(value):
        number = float(value)
        if math.isfinite(number):
            return int(value) if INTEGER_CELL.fullmatch(value) else number
    return value


# The deployed runner and its native periodicity implementation are versioned together.
PERIOD_SCORE = "correlation * pair_count / sample_count"
FIELD_MEANINGS = {
    "period_samples": "cycle length in samples",
    "correlation": "Pearson correlation of sample pairs one period apart",
    "pair_count": "overlapping lagged sample pairs",
    "sample_count": "observations in the reported window or segment",
    "finite_count": "observations with finite values",
    "first_time": "first sample, UTC epoch ms",
    "last_time": "last sample, UTC epoch ms",
    "first_sample_utc": "first sample, UTC timestamp",
    "last_sample_utc": "last sample, UTC timestamp",
    "core_start": "input or detected core start, UTC epoch ms",
    "core_end": "input or detected core end, UTC epoch ms",
    "core_start_ms": "candidate core start, UTC epoch ms",
    "core_end_ms": "candidate core end, UTC epoch ms",
    "core_count": "samples in the original core",
    "duration_ms": "elapsed ms between endpoints",
    "duration_ties": "segments with this duration",
    "signed_change": "last_value minus first_value",
    "first_value": "value at the first endpoint",
    "last_value": "value at the last endpoint",
    "min_delta_ms": "minimum adjacent sample spacing, ms",
    "max_delta_ms": "maximum adjacent sample spacing, ms",
    "cadence_ms": "uniform spacing in ms if established",
}
FLANK_FIELDS = {
    "stop": "extension stop reason",
    "bridges": "bridges used in extension",
    "adverse_depth": "adverse excursion depth",
    "adverse_steps": "adverse steps",
    "background_median": "background median",
}


def _field_meaning(column, params):
    if params["command"] in {"head", "cat", "tail"}:
        if column.lower() == "time":
            return "sample time, UTC epoch ms"
        if column == params.get("measurement"):
            return "selected measurement"
        if column == params.get("tagName"):
            return "entity TAG"
        return "source column"
    if column.startswith("tag."):
        return "entity TAG"
    if column == "score":
        return PERIOD_SCORE if params.get("function") == "periodicity" else params["metric"]
    side, _, name = column.partition("_")
    if side in {"predecessor", "successor"}:
        meaning = {"time": "UTC epoch ms", "value": "sample value", "scope": "inside / outside / missing"}
        return side + " " + meaning.get(name, name)
    if side in {"left", "right"} and name in FLANK_FIELDS:
        return side + " " + FLANK_FIELDS[name]
    return FIELD_MEANINGS.get(column, "source column")


def _periodicity_header(params, path, columns):
    ranking = f"period in samples; per entity: score = {PERIOD_SCORE} descending; shorter period wins ties"
    if params.get("detail"):
        return {
            "query": f"{path} {json.dumps(params, ensure_ascii=False, separators=(',', ':'))}",
            "ranking": ranking,
            "field_meanings": [_field_meaning(column, params) for column in columns],
        }
    tag = "all TAGs"
    if "tagName" in params:
        tag = f"{params['tagName']} {params['tagOperator']}"
        if "tagValue" in params:
            tag += " " + json.dumps(params["tagValue"], ensure_ascii=False)
    return {
        "query": (
            f"{params['measurement']}, {tag}, inclusive UTC ms "
            f"[{params.get('startMs', '-inf')},{params.get('endMs', '+inf')}]"
        ),
        "ranking": ranking + "; detail=true for full parameters and fields",
    }


def _page_limit(parameters):
    if "limit" in parameters:
        return parameters["limit"]
    if parameters["command"] == "segments":
        return DEFAULT_SEGMENT_PAGE_LIMIT
    return DEFAULT_TAIL_LIMIT if parameters["command"] == "tail" else DEFAULT_PAGE_LIMIT


def _first_page_header(params, path, columns):
    command = params["command"]
    if command == "segments" and params.get("function") == "match":
        return {
            "query": (
                f"{path} {params['measurement']} ref=[{params['refStartMs']},{params['refEndMs']}] "
                f"search=[{params['startMs']},{params['endMs']}] UTC ms"
            ),
            "ranking": (
                "z-normalized sample RMSE ascending (0 = identical shape); flat windows use zero shape; "
                "scores rounded to 12 decimals; ties by earliest start then entity; endpoints are UTC samples"
            ),
        }
    if command == "segments" and params.get("function") == "periodicity":
        return _periodicity_header(params, path, columns)
    # Keep the public selector, not the internal one-row lookahead or paging cursor.
    selector = " ".join(
        f"{key}={json.dumps(value, ensure_ascii=False)}"
        for key, value in params.items() if key not in {"command", "offset", "limit"}
    )
    header = {
        "query": f"{command} {path} {selector}".rstrip(),
        "field_meanings": [_field_meaning(column, params) for column in columns],
    }
    if command == "runs":
        header["ranking"] = "first_time " + params.get("order", "time_asc")
    elif command == "segments":
        fn = params["function"]
        if fn in ("lag", "adjacent_change"):
            order = "ascending" if params.get("direction", "rise") == "fall" else "descending"
            header["ranking"] = f"signed_change {order}; ties by earliest start"
        elif fn in {"min_by", "max_by"}:
            order = "ascending" if fn == "min_by" else "descending"
            header["ranking"] = f"one extreme per entity, value {order}; tied observation chosen by database"
        else:
            order = "ascending" if params.get("order") == "asc" else "descending"
            header["ranking"] = f"duration {order}, then core duration descending, then earliest start"
    return header


def _ranked_rolling(parameters):
    return parameters["command"] == "rolling" and parameters.get("order") in {
        "asc",
        "desc",
    }


def _sample_utc(epoch_ms):
    # Gregorian dates repeat every 400 years. Keep the datetime arithmetic in range
    # even for INT64 timestamps outside Python's supported calendar years.
    cycles, remainder = divmod(int(epoch_ms), 146097 * 86400000)
    instant = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(
        milliseconds=remainder
    )
    year = instant.year + 400 * cycles
    year_text = f"{year:04d}" if 0 <= year <= 9999 else f"{year:+05d}"
    fraction = f".{instant.microsecond // 1000:03d}" if instant.microsecond else ""
    return f"{year_text}-{instant:%m-%dT%H:%M:%S}{fraction}Z"


def _ranking_summary(parameters, fixed_path):
    tag = "all"
    if "tagName" in parameters:
        tag = f"{parameters['tagName']} {parameters['tagOperator']}"
        if "tagValue" in parameters:
            tag += " " + json.dumps(parameters["tagValue"], ensure_ascii=False)
    return (
        f"{fixed_path} field={parameters['measurement']}, TAG={tag}, "
        f"inclusive UTC ms=[{parameters.get('startMs', '-inf')},"
        f"{parameters.get('endMs', '+inf')}], {parameters['metric']} {parameters['order']} "
        f"per entity (top={parameters.get('top', 1)}), width={parameters['widthMs']}ms, cadence={parameters['cadenceMs']}ms, "
        f"stride_samples={parameters.get('strideSamples', 1)}, ties=earliest first_time"
    )


def _add_ranked_endpoints(columns, rows, has_preceding_row):
    # Ranked CLI output is contiguous by entity. On continuation pages the
    # server also supplies the preceding row to distinguish rank 1 from a carryover.
    entity_columns = [
        i
        for i, name in enumerate(columns)
        if name == "object" or name.startswith("tag.")
    ]
    first, last = columns.index("first_time"), columns.index("last_time")
    previous = None
    for index, row in enumerate(rows):
        entity = tuple(row[i] for i in entity_columns)
        if entity != previous and not (index == 0 and has_preceding_row):
            row.extend((_sample_utc(row[first]), _sample_utc(row[last])))
        else:
            row.extend((r"\N", r"\N"))
        previous = entity
    columns.extend(("first_sample_utc", "last_sample_utc"))
    if has_preceding_row and rows:
        del rows[0]


def _stats_windows_page(parameters, output_dir, path, ranking=None, *, unified_receipt=False):
    columns, rows = _read_csv_rows(output_dir)
    index = columns.index("window_index")
    keys = [i for i, k in enumerate(columns) if k.startswith("tag.") or k == "field"]
    rows.sort(key=lambda r: (int(r[index]), tuple(r[i] for i in keys)))
    if unified_receipt:
        for field in ("min_at", "max_at"):
            if field in columns:
                pos = columns.index(field)
                columns.append(field + "_utc")
                for row in rows:
                    row.append(_sample_utc(row[pos]) if row[pos] != r"\N" else row[pos])
    if ranking:
        metric, direction, top = ranking
        column = columns.index(metric)
        numeric, missing = [], []
        for row in rows:
            if row[column] == r"\N":
                missing.append(row)
                continue
            try:
                value = Decimal(row[column])
            except InvalidOperation as exc:
                raise ResultFormatError("window ranking requires numeric aggregate values") from exc
            if not value.is_finite():
                raise ResultFormatError("window ranking requires finite aggregate values")
            numeric.append((value, row))
        # Python's stable sort preserves input-window and entity order on ties.
        numeric.sort(key=lambda pair: pair[0], reverse=direction == "desc")
        rows = ([row for _, row in numeric] + missing)[:top]
    keep = [i for i, k in enumerate(columns) if k not in {"object", "model", "stats_source"}]
    offset = parameters.get("offset", 0)
    limit = parameters.get("limit", DEFAULT_PAGE_LIMIT)
    selected = [
        [int(r[i]) if i == index else r[i] for i in keep]
        for r in rows[offset : offset + limit]
    ]
    page = {
        "columns": [columns[i] for i in keep],
        "rows": selected,
        "offset": offset,
        "limit": limit,
        "null_value": r"\N",
    }
    if offset == 0:
        page["query"] = (
            f"stats {path}, {len(parameters['windows'])} windows; window_index is zero-based "
            "in input order; window_start/end are inclusive UTC epoch ms; empty windows omit rows"
        )
        if unified_receipt:
            # Explicit lists may overlap or be disjoint. Do not label their envelope as searched.
            page["query"] += "; field=" + str(parameters.get("measurement", "all"))
            if "tagName" in parameters:
                page["query"] += " TAG=" + json.dumps(
                    [parameters["tagName"], parameters["tagOperator"], parameters.get("tagValue")],
                    ensure_ascii=False,
                )
        if ranking:
            page["ranking"] = f"global {metric} {direction}; NULL last; ties by window_index then entity"
    while True:
        count = len(selected)
        if unified_receipt and offset >= len(rows):
            page["empty_reason"] = "offset_past_end" if offset else "no_matching_window"
        more = offset + count < len(rows)
        page.update(returned_rows=count, has_more=more, next_offset=offset + count if more else None)
        if _page_bytes(page) <= MAX_PAGE_RENDER_BYTES and (count or not more):
            return page
        if count <= 1:
            raise ResultBudgetError("window stats row exceeds the page budget; request fewer fields")
        selected.pop()


def _structured_page(
    parameters, output_dir, compact=False, *, fixed_path, progressive_expansion=False, unified_receipt=False, segment_top=None
):
    columns, fetched_rows = _read_csv_rows(output_dir)
    if segment_top is not None:
        remaining = max(0, segment_top - parameters.get("offset", 0))
        fetched_rows = fetched_rows[:remaining]
    page_fields = {}
    if _ranked_rolling(parameters):
        _add_ranked_endpoints(columns, fetched_rows, parameters.get("offset", 0) > 0)
        if parameters.get("offset", 0) == 0:
            page_fields["ranking"] = _ranking_summary(parameters, fixed_path)
    if parameters["command"] in {"runs", "rolling", "cadence", "expand", "boundary"}:
        # The controlled path and field are already bound. Keep entity keys and exact integer cells.
        indices = [
            i
            for i, name in enumerate(columns)
            if name.startswith(
                ("tag.", "predecessor_", "successor_", "left_", "right_")
            )
            or name
            in {
                "core_start",
                "core_end",
                "core_count",
                "left_stop",
                "right_stop",
                "first_time",
                "last_time",
                "sample_count",
                "score",
                "first_sample_utc",
                "last_sample_utc",
                "finite_count",
                "min_delta_ms",
                "max_delta_ms",
                "cadence_ms",
            }
        ]
        columns = [columns[i] for i in indices]
        fetched_rows = [[row[i] for i in indices] for row in fetched_rows]
    if compact and parameters["command"] not in {
        "runs",
        "rolling",
        "cadence",
        "expand",
        "segments",
        "boundary",
    }:
        measurement = parameters.get("measurement")
        fetched_rows = [
            [
                _compact_cell(column, value, measurement)
                for column, value in zip(columns, row)
            ]
            for row in fetched_rows
        ]
    command = parameters["command"]
    requested_limit = _page_limit(parameters)
    offset = parameters.get("offset", 0)
    rows = fetched_rows[:requested_limit]
    if (
        progressive_expansion
        and command == "expand"
        and not parameters.get("detail", False)
    ):
        tags = [i for i, name in enumerate(columns) if name.startswith("tag.")]
        first, last = columns.index("first_time"), columns.index("last_time")
        columns = [columns[i] for i in tags] + ["first_sample_utc", "last_sample_utc"]
        rows = [
            [row[i] for i in tags] + [_sample_utc(row[first]), _sample_utc(row[last])]
            for row in rows
        ]
    elif command == "segments" and parameters.get("function") != "periodicity":
        anchors = parameters.get("function") in ("lag", "adjacent_change", "min_by", "max_by")
        keep = [
            i
            for i, k in enumerate(columns)
            if k.startswith("tag.")
            or (k == "distance" and parameters.get("function") == "match")
            or k
            in (
                "first_time",
                "last_time",
                "duration_ms",
                "duration_ties",
                "first_value",
                "last_value",
                "signed_change",
            )
            or (
                parameters.get("detail")
                and k in ("core_start", "core_end", "sample_count")
            )
        ]
        first, last = columns.index("first_time"), columns.index("last_time")
        if anchors:
            anchor_bounds = [[row[first], row[last]] for row in rows]
        columns = [
            {"first_time": "first_sample_utc", "last_time": "last_sample_utc"}.get(
                columns[i], columns[i]
            )
            for i in keep
        ]
        rows = [
            [_sample_utc(row[i]) if i in (first, last) else row[i] for i in keep]
            for row in rows
        ]
        if anchors:
            columns.extend(("core_start_ms", "core_end_ms"))
            for row, bounds in zip(rows, anchor_bounds):
                row.extend(bounds)
    elif command == "boundary":
        first, last = columns.index("first_time"), columns.index("last_time")
        columns.extend(("first_sample_utc", "last_sample_utc"))
        for row in rows:
            row.extend((_sample_utc(row[first]), _sample_utc(row[last])))
    elif command in {"runs", "expand"} and rows:
        first, last = columns.index("first_time"), columns.index("last_time")
        columns.extend(("first_sample_utc", "last_sample_utc"))
        rows[0].extend((_sample_utc(rows[0][first]), _sample_utc(rows[0][last])))
        for row in rows[1:]:
            row.extend((r"\N", r"\N"))

    if offset == 0 or (parameters.get("function") == "periodicity" and parameters.get("detail")):
        page_fields.update(_first_page_header(parameters, fixed_path, columns))
        if unified_receipt:
            if command == "expand":
                reversal = parameters.get("reversalPolicy", "stop")
                flat = parameters.get("flatEndpoint", "include")
                page_fields["boundary_rule"] = f"event sample endpoints; reversalPolicy={reversal}, flatEndpoint={flat}"
            elif command == "segments" and parameters.get("function") == "variation":
                form = parameters.get("form", "core")
                if form == "core":
                    page_fields["boundary_rule"] = "detected core sample endpoints"
                else:
                    background = {"plateau": "either flank direction", "low_plateau": "below both flank medians",
                                  "high_plateau": "above both flank medians"}[form]
                    page_fields["boundary_rule"] = f"{form} event endpoints; {background}; strict flanks, exterior ties excluded"
            elif command == "segments" and parameters.get("function") in ("lag", "adjacent_change", "min_by", "max_by"):
                page_fields["boundary_rule"] = "observed candidate core sample endpoints"
            elif command in ("cat", "head", "tail"):
                page_fields["ranking"] = "sample time ascending, then entity TAG order"
            elif command == "runs":
                page_fields["ranking"] += "; ties follow entity scan order (reversed for time_desc)"
            if segment_top is not None:
                page_fields["ranking"] += f"; global top={segment_top} before paging"
            lo, hi = parameters.get("startMs"), parameters.get("endMs")
            page_fields["time_bounds_utc"] = (
                f"inclusive [{_sample_utc(lo) if lo is not None else '-inf'},"
                f"{_sample_utc(hi) if hi is not None else '+inf'}]"
            )

    def make_page(selected):
        has_more = command in {
            "cat",
            "head",
            "runs",
            "rolling",
            "cadence",
            "expand",
            "segments",
            "boundary",
        } and len(fetched_rows) > len(selected)
        return {
            **page_fields,
            "columns": columns,
            "offset": offset,
            "limit": requested_limit,
            "returned_rows": len(selected),
            "has_more": has_more,
            "next_offset": offset + len(selected) if has_more else None,
            "null_value": None if compact and command in {"cat", "head", "tail"} else "\\N",
            "rows": selected,
        }

    if (
        progressive_expansion
        and command == "expand"
        and offset == 0
        and not fetched_rows
    ):
        page_fields["status"] = "no_matching_core"
    if unified_receipt and not fetched_rows:
        page_fields["empty_reason"] = "offset_past_end" if offset else "no_matching_rows"
    page = make_page(rows)
    if command == "tail" and _page_bytes(page) > MAX_PAGE_RENDER_BYTES:
        raise ResultBudgetError(
            "tail page exceeds the model output budget; use a smaller limit"
        )
    while rows and _page_bytes(page) > MAX_PAGE_RENDER_BYTES:
        rows.pop()
        page = make_page(rows)
    if fetched_rows and not rows:
        raise ResultBudgetError("one filesystem row exceeds the model page-output budget")
    if _page_bytes(page) > MAX_PAGE_RENDER_BYTES:
        raise ResultBudgetError("filesystem page metadata exceeds the model output budget")
    return page


def _empty_rolling_diagnostic(
    parameters, executable, path, database, output_dir, remaining
):
    """Profile only the first empty page, under the original command deadline."""
    if remaining < 0.1:
        return "Sampling profile unavailable within this call budget.", 0.0
    scope = {
        key: parameters[key]
        for key in (
            "measurement",
            "startMs",
            "endMs",
            "tagName",
            "tagOperator",
            "tagValue",
        )
        if key in parameters
    }
    command = build_typed_filesystem_command(
        dict(scope, command="cadence", limit=2), path, database, sampling_cadence=True
    )
    directory = output_dir / "cadence-diagnostic"
    result, timing = run_process(
        [executable, "-disableISO8601", "-e", command],
        directory,
        timeout=remaining,
        fs_diagnostics=True,
        extra_environment=("IOTDB_USERNAME", "IOTDB_PASSWORD"),
    )
    elapsed = timing["cli_process_ms"]
    if result["error_kind"]:
        kind, stage, reason = native_failure(result, remaining)
        return f"Sampling profile unavailable [{stage}/{kind}]: {reason}", elapsed
    try:
        columns, rows = _read_csv_rows(directory)
    except (OSError, ValueError, csv.Error):
        return "Sampling profile unavailable: unreadable result.", elapsed
    fields = {
        "sample_count",
        "finite_count",
        "min_delta_ms",
        "max_delta_ms",
        "cadence_ms",
    }
    if not fields.issubset(columns):
        return "Sampling profile unavailable: incomplete result.", elapsed
    if not rows:
        return "No observations in the requested time/TAG scope.", elapsed
    if len(rows) > 1:
        return (
            "Multiple entities matched. Read stats(timeline=cadence) with the same scope for per-entity intervals.",
            elapsed,
        )
    row = dict(zip(columns, rows[0]))
    requested = parameters["cadenceMs"]
    summary = (
        f"requested_ms={requested}, observations={row['sample_count']}, finite={row['finite_count']}, "
        f"min_delta_ms={row['min_delta_ms']}, max_delta_ms={row['max_delta_ms']}."
    )
    if row["cadence_ms"] == r"\N":
        reason = "No verified regular period."
    elif row["cadence_ms"] != str(requested):
        reason = f"Observed regular period is {row['cadence_ms']} ms."
    else:
        reason = "Observed period matches; no complete finite window."
    return reason + " " + summary, elapsed


def execute_request(request):
    common_keys = {
        "arm",
        "database",
        "executable",
        "outputRoot",
        "callId",
        "timeoutSeconds",
    }
    if not isinstance(request, dict):
        raise ValueError("runner request must be an object")
    arm = request.get("arm")
    expected_keys = common_keys | (
        {"command"}
        if arm == "sql"
        else {
            "filesystemPath",
            "parameters",
            "structuredPages",
            "compactPages",
            "filteredStats",
        }
    )
    if arm == "filesystem" and "samplingCadence" in request:
        expected_keys.add("samplingCadence")
    if arm == "filesystem" and "progressiveExpansion" in request:
        expected_keys.add("progressiveExpansion")
    if arm == "filesystem":
        expected_keys.update(key for key in ("segmentFunctions","segmentRouting","unifiedWindows","numericRowFilters") if key in request)
    if arm == "filesystem" and "shapeBoundary" in request:
        expected_keys.add("shapeBoundary")
    if arm == "filesystem" and "coreExpansion" in request:
        expected_keys.add("coreExpansion")
    if arm == "filesystem" and "rollingWindows" in request:
        expected_keys.add("rollingWindows")
    if arm == "filesystem" and "predicateRuns" in request:
        expected_keys.add("predicateRuns")
    if set(request) != expected_keys:
        missing = sorted(expected_keys - request.keys())
        extra = sorted(request.keys() - expected_keys)
        raise ValueError(f"invalid runner envelope: missing={missing}, unexpected={extra}")
    database = request["database"]
    executable = request["executable"]
    output_root = request["outputRoot"]
    call_id = request["callId"]
    timeout = request["timeoutSeconds"]
    if arm not in ARMS:
        raise ValueError("arm must be sql or filesystem")
    if not isinstance(database, str) or not DATABASE_NAME.fullmatch(database):
        raise ValueError("database must be an unquoted IoTDB identifier")
    if not isinstance(executable, str) or not Path(executable).is_absolute():
        raise ValueError("executable must be an absolute path")
    if not isinstance(output_root, str) or not Path(output_root).is_absolute():
        raise ValueError("outputRoot must be an absolute path")
    if not isinstance(call_id, str) or not call_id or len(call_id) > 512:
        raise ValueError("callId must be a nonempty bounded string")
    if type(timeout) not in {int, float} or not 0 < timeout <= 300:
        raise ValueError("timeoutSeconds must be in (0, 300]")
    if arm == "sql":
        command = request["command"]
        validation = validate_command(command, arm, database)
    else:
        parameters = normalize_fs_time_bounds(request["parameters"])
        unified = request.get("unifiedWindows", False)
        if type(unified) is not bool or (unified and not request["structuredPages"]):
            raise ValueError("unifiedWindows requires structured pages")
        if "window" in parameters and not unified:
            raise UnsupportedParameter("window is disabled in this FS configuration")
        public = parameters
        if "timeline" in public:
            if not request.get("samplingCadence") or public.get("command") != "stats" or public["timeline"] != "cadence":
                raise UnsupportedParameter("timeline=cadence requires stats with samplingCadence enabled")
            parameters = {key: value for key, value in public.items() if key != "timeline"}
            parameters["command"] = "cadence"
            conflicts = set(parameters) - {"command", "measurement", "startMs", "endMs", "tagName",
                                          "tagOperator", "tagValue", "limit", "offset"}
            if conflicts:
                raise UnsupportedParameter("stats timeline=cadence does not accept: " + ", ".join(sorted(conflicts)))
        if unified and parameters.get("command") == "stats" and "windows" in public and "window" not in public:
            validate_window_fields("explicit", public)
            validate_bin_aggregates("explicit", public, request.get("rollingWindows", False))
        parameters, window_ranking = lower_stats_window(
            parameters, explicit_available=request["filteredStats"], sliding_available=request.get("rollingWindows", False)
        )
        segment_top = public.get("top") if public.get("window") in ("condition", "variation", "session") else None
        if unified and public.get("command") == "segments" and "top" in public:
            raise UnsupportedParameter("segments.top is unsupported. Use limit for the visible page and next_offset to continue.")
        if (unified and request["filteredStats"] and public.get("command") == "stats"
                and "window" not in public and "windows" not in public
                and isinstance(public.get("aggregates"), list)):
            endpoints = [v for v in ("first", "last") if v in public["aggregates"]]
            if endpoints:
                advice = "Use window=explicit with one inclusive interval to compute first/last."
                if ("startMs" in public and "endMs" in public
                        and all(isinstance(v, str) and v in WINDOW_STATS_AGGREGATES for v in public["aggregates"])
                        and len(public["aggregates"]) == len(set(public["aggregates"]))):
                    retry = dict(public, window="explicit")
                    retry["windows"] = [[retry.pop("startMs"), retry.pop("endMs")]]
                    advice += " retry=" + json.dumps(retry, separators=(",", ":"))
                raise UnsupportedParameter(f"Unwindowed stats.aggregates does not support {', '.join(endpoints)}. {advice}")
        if unified and parameters.get("command") == "stats" and isinstance(parameters.get("aggregates"), list):
            selected = list(parameters["aggregates"])
            for value in ("min", "max"):
                if value + "_at" in selected and value not in selected:
                    selected.append(value)
            parameters = dict(parameters, aggregates=selected)
        fixed_path = request["filesystemPath"]
        structured_pages = request["structuredPages"]
        compact_pages = request["compactPages"]
        filtered_stats = request["filteredStats"]
        if "windows" in parameters and not structured_pages:
            raise ValueError("windowed stats requires structured pages")
        if type(structured_pages) is not bool:
            raise ValueError("structuredPages must be a boolean")
        if type(compact_pages) is not bool:
            raise ValueError("compactPages must be a boolean")
        core_expansion = request.get("coreExpansion", False)
        segments = request.get("segmentFunctions", False)
        route = request.get("segmentRouting", False)
        if (
            type(segments) is not bool
            or (segments and not structured_pages)
            or type(route) is not bool
            or (route and not segments)
        ):
            raise ValueError("segment routing requires structured segment functions")
        shape_boundary = request.get("shapeBoundary", False)
        if type(shape_boundary) is not bool or (shape_boundary and not core_expansion):
            raise ValueError("shapeBoundary requires coreExpansion")
        progressive_expansion = request.get("progressiveExpansion", False)
        if type(progressive_expansion) is not bool or (
            progressive_expansion and not core_expansion
        ):
            raise ValueError("progressiveExpansion requires coreExpansion")
        if type(core_expansion) is not bool or (
            core_expansion and not structured_pages
        ):
            raise ValueError("coreExpansion requires a boolean and structured pages")
        rolling_windows = request.get("rollingWindows", False)
        if type(rolling_windows) is not bool or (
            rolling_windows and not structured_pages
        ):
            raise ValueError("rollingWindows requires a boolean and structured pages")
        sampling_cadence = request.get("samplingCadence", False)
        if type(sampling_cadence) is not bool or (
            sampling_cadence and not structured_pages
        ):
            raise ValueError("samplingCadence requires structuredPages")
        predicate_runs = request.get("predicateRuns", False)
        if type(predicate_runs) is not bool or (
            predicate_runs and not structured_pages
        ):
            raise ValueError("predicateRuns requires a boolean and structured pages")
        numeric_row_filters = request.get("numericRowFilters", False)
        if type(numeric_row_filters) is not bool:
            raise ValueError("numericRowFilters must be a boolean")
        if type(filtered_stats) is not bool:
            raise ValueError("filteredStats must be a boolean")
        if compact_pages and not structured_pages:
            raise ValueError("compactPages requires structuredPages")
        command = build_typed_filesystem_command(
            parameters,
            fixed_path,
            database,
            filtered_stats=filtered_stats,
            numeric_row_filters=numeric_row_filters,
            predicate_runs=predicate_runs,
            rolling_windows=rolling_windows,
            sampling_cadence=sampling_cadence,
            shape_boundary=shape_boundary,
            segment_functions=segments,
            core_expansion=core_expansion,
            core_policies=unified,
            progressive_expansion=progressive_expansion,
        )
        if (
            command is not None
            and structured_pages
            and parameters["command"]
            in {
                "cat",
                "head",
                "runs",
                "rolling",
                "cadence",
                "expand",
                "segments",
                "boundary",
            }
        ):
            requested_limit = _page_limit(parameters)
            fetch_parameters = dict(parameters, limit=requested_limit + 1)
            if segment_top is not None:
                # Keep a lookahead only inside the selected prefix. Fetch one row for its
                # native schema if the offset is beyond top; the page discards that row.
                remaining = max(1, segment_top - parameters.get("offset", 0))
                fetch_parameters["limit"] = min(fetch_parameters["limit"], remaining)
            preceding = _ranked_rolling(parameters) and parameters.get("offset", 0) > 0
            if preceding:
                fetch_parameters["offset"] -= 1
                fetch_parameters["limit"] += 1
            command = build_typed_filesystem_command(
                fetch_parameters,
                fixed_path,
                database,
                max_limit=MAX_PAGE_LIMIT + 1 + int(preceding),
                filtered_stats=filtered_stats,
                numeric_row_filters=numeric_row_filters,
                predicate_runs=predicate_runs,
                rolling_windows=rolling_windows,
                sampling_cadence=sampling_cadence,
                shape_boundary=shape_boundary,
                segment_functions=segments,
                core_expansion=core_expansion,
                core_policies=unified,
                progressive_expansion=progressive_expansion,
            )
        validation = {
            "kind": parameters["command"],
            "tables": [fixed_path.rsplit("/", 1)[-1].removesuffix(".csv")],
            "fixedPath": fixed_path,
            "parameters": parameters,
            **({"publicParameters": request["parameters"]} if {"window", "timeline"} & request["parameters"].keys() else {}),
        }
    deadline = time.monotonic() + timeout
    output_dir = _artifact_directory(output_root, call_id)
    if command is None:
        if parameters["command"] == "segments":
            help_text = (
                "segments: match compares a regular reference interval (refStartMs/refEndMs, at least two finite samples) with equal-length windows in startMs/endMs at the same cadence. Gaps or missing values break a search window; inclusive time bounds, same entity, limit/offset page the ranked results. "
                "periodicity ranks positive local Pearson autocorrelation peaks per regular finite series for lags 2..min(512, floor(n/2)). Score = correlation times pair_count/sample_count; ties favor shorter lags. period_samples is in data points. Empty for no eligible peaks or irregular series. Use limit for more candidates. Other functions: lag and min_by/max_by return candidate cores in UTC and epoch ms. "
                "lag uses adjacent observations within the selected scope, excludes zero and nonfinite pairs; rise ranks largest positive change and fall ranks most negative change. Earlier start breaks score ties. "
                "min_by/max_by return one observed minimum/maximum per entity (database tie choice). Variation and session rank by elapsed duration (order=asc|desc, default desc); "
                "detail=true includes core bounds and sample count. Longer core then earlier start break ties; duration_ties counts equally long results. "
                "variation uses first sample of each window and optional nonnegative delta (default zero). "
                "form=core returns the native window; all plateau forms require at least three core samples "
                "and include strictly monotone flanks. plateau accepts either flank direction; low_plateau/high_plateau require a core median below/above both flanking medians (up to 5 samples each) and extend on outward rises/falls. "
                "session splits observations on gapMs. Supply measurement; inclusive time and TAG filters and limit/offset are supported."
            )
            if unified:
                help_text = help_text.partition(" Variation and session rank")[0]
                help_text = help_text.replace("Other functions: lag", "Other functions: adjacent_change").replace("lag uses adjacent", "adjacent_change uses adjacent")
                help_text += " Use stats.window=variation or session for interval segmentation. Supply measurement; time/TAG filters and limit/offset are supported."
            help_text += "\n" + segment_paging_help()
        elif parameters["command"] == "boundary":
            help_text = (
                "boundary: verify a candidate shape, per entity. Supply measurement, coreStartMs and coreEndMs "
                "(observed inclusive epoch ms); optional time/TAG filters and paging. Direction follows core "
                "end values, or each flank independently when equal. Up to 512 observations per side. "
                "An added endpoint tied to exterior background is excluded. An adverse move can be bridged "
                "if a new extreme is reached within 3 samples and depth is at most the median of the last "
                "5 absolute changes. Returns core and verified endpoints, counts, stop reasons, exterior "
                "median (up to 5 samples), bridges, and maximum adverse depth and steps examined (up to 3). "
                "Nonfinite or missing core yields no row. A context_limit stop is censored."
            )
        else:
            help_text = filesystem_help(
                fixed_path,
                structured_pages,
                compact_pages,
                filtered_stats,
                predicate_runs,
                rolling_windows,
                sampling_cadence,
                core_expansion,
                progressive_expansion,
                shape_boundary,
                segments,
                unified_windows=unified,
            )
            if route and not unified:
                help_text += "\nChoose by input: a known threshold uses runs; unknown levels or plateau extents use segments/variation (plateau, low_plateau or high_plateau). For inactivity-delimited intervals use segments/session. For candidate points use min_by/max_by (or stats min_at/max_at); for a directional change use lag, then use the observed core with boundary if full event endpoints are needed."
        stdout_path = output_dir / "stdout.txt"
        stderr_path = output_dir / "stderr.txt"
        stdout_path.write_text(help_text, encoding="utf-8")
        stderr_path.write_text("", encoding="utf-8")
        stdout_path.chmod(0o600)
        stderr_path.chmod(0o600)
        result = {
            "stdout": help_text,
            "stderr": "",
            "exit_code": 0,
            "error_kind": None,
            "timed_out": False,
            "truncated": False,
            "stdout_bytes": len(help_text.encode("utf-8")),
            "stderr_bytes": 0,
        }
        timing = {"cli_process_ms": 0.0}
    else:
        result, timing = run_process(
            [executable, "-disableISO8601", "-e", command],
            output_dir,
            timeout=timeout,
            fs_diagnostics=arm == "filesystem",
            extra_environment=("IOTDB_USERNAME", "IOTDB_PASSWORD"),
        )
    page = None
    failure = {}
    try:
        if arm == "filesystem" and "windows" in parameters and result["error_kind"] is None:
            page = _stats_windows_page(parameters, output_dir, fixed_path, window_ranking, unified_receipt=unified)
        elif (
            arm == "filesystem"
            and structured_pages
            and command is not None
            and parameters["command"] in PAGE_COMMANDS
            and result["error_kind"] is None
        ):
            page = _structured_page(
                parameters,
                output_dir,
                compact_pages,
                fixed_path=fixed_path,
                progressive_expansion=progressive_expansion,
                unified_receipt=unified,
                segment_top=segment_top,
            )
            if (
                sampling_cadence
                and not unified
                and parameters["command"] == "rolling"
                and not page["rows"]
                and page["offset"] == 0
            ):
                message, diagnostic_ms = _empty_rolling_diagnostic(
                    parameters,
                    executable,
                    fixed_path,
                    database,
                    output_dir,
                    deadline - time.monotonic(),
                )
                page = {"cadence_diagnostic": message, **page}
                timing["cli_process_ms"] += diagnostic_ms
    except ResultFormatError as exc:
        failure = {"errorKind": exc.kind, "stage": exc.stage, "message": str(exc)}
    except (ValueError, KeyError, IndexError, csv.Error) as exc:
        failure = {"errorKind": ResultFormatError.kind, "stage": ResultFormatError.stage,
                   "message": f"{parameters['command']} could not decode the CLI result: {exc}"}

    if arm == "filesystem" and result["error_kind"]:
        kind, stage, message = native_failure(result, timeout)
        failure = {"errorKind": kind, "stage": stage, "message": message}
    if failure:
        page = None
    result_kind = "page" if page is not None else "text"
    model_stdout = "" if page is not None or failure else result["stdout"]
    model_truncated = False if page is not None else result["truncated"]
    metadata = {
        "arm": arm,
        "database": database,
        "validation": validation,
        "structuredPages": structured_pages if arm == "filesystem" else None,
        "compactPages": compact_pages if arm == "filesystem" else None,
        "filteredStats": filtered_stats if arm == "filesystem" else None,
        "cliStarted": command is not None,
        "exitCode": result["exit_code"],
        "errorKind": result["error_kind"],
        "timedOut": result["timed_out"],
        "truncated": result["truncated"],
        "stdoutBytes": result["stdout_bytes"],
        "stderrBytes": result["stderr_bytes"],
        "cliProcessMs": timing["cli_process_ms"],
        "resultKind": result_kind,
        "page": (
            {
                key: value
                for key, value in page.items()
                if key not in {"columns", "rows", "null_value"}
            }
            if page is not None
            else None
        ),
        "modelOutputBytes": _page_bytes(page) if page is not None else None,
    }
    metadata.update(failure)
    metadata_path = output_dir / "metadata.json"
    metadata_path.write_text(
        json.dumps(metadata, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    metadata_path.chmod(0o600)
    return {
        "ok": not failure and result["error_kind"] is None,
        "resultKind": result_kind,
        "stdout": model_stdout,
        "stderr": result["stderr"],
        "page": page,
        "exitCode": result["exit_code"],
        "errorKind": result["error_kind"],
        "timedOut": result["timed_out"],
        "truncated": model_truncated,
        "stdoutBytes": result["stdout_bytes"],
        "stderrBytes": result["stderr_bytes"],
        "cliProcessMs": timing["cli_process_ms"],
        "artifactDirectory": str(output_dir),
        **failure,
    }


def dispatch_request(request):
    try:
        return execute_request(request)
    except FsCommandError as exc:
        params = request.get("parameters", {})
        context = ""
        if isinstance(params, dict):
            context = str(params.get("command", ""))[:80]
            if context == "stats":
                mode = params.get("window") or ("explicit" if "windows" in params else None)
                if mode:
                    context += f"(window={str(mode)[:80]})"
        return {"ok": False, "errorKind": exc.kind, "stage": exc.stage, "message": str(exc), "operation": context}
    except OSError as exc:
        return {"ok": False, "errorKind": "infrastructure_error", "stage": "runner", "message": str(exc)}
    except ValueError as exc:
        sql = isinstance(request, dict) and request.get("arm") == "sql"
        return {"ok": False, "errorKind": "validation_error" if sql else "invalid_request",
                "stage": "runner", "message": str(exc)}
    except Exception as exc:
        return {"ok": False, "errorKind": "infrastructure_error", "stage": "runner",
                "message": f"{type(exc).__name__}: {exc}"}


def main():
    raw = sys.stdin.buffer.read(MAX_REQUEST_BYTES + 1)
    if len(raw) > MAX_REQUEST_BYTES:
        response = {"ok": False, "errorKind": "invalid_request", "stage": "runner", "message": "request too large"}
    else:
        try:
            request = json.loads(raw.decode("utf-8"))
        except (UnicodeError, ValueError) as exc:
            response = {"ok": False, "errorKind": "invalid_request", "stage": "runner", "message": str(exc)}
        else:
            response = dispatch_request(request)
    sys.stdout.write(json.dumps(response, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    main()
