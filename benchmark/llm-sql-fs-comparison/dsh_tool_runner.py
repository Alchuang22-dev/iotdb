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
import hashlib
import io
import json
import math
from pathlib import Path
import re
import sys
import time

from tool_adapter import (
    DEFAULT_PAGE_LIMIT,
    DEFAULT_TAIL_LIMIT,
    MAX_PAGE_LIMIT,
    build_typed_filesystem_command,
    filesystem_help,
    run_process,
    validate_command,
)


ARMS = {"sql", "filesystem"}
DATABASE_NAME = re.compile(r"[A-Za-z_][A-Za-z_0-9]*\Z")
MAX_REQUEST_BYTES = 32768
MAX_PAGE_RENDER_BYTES = 40000
MAX_PAGE_SOURCE_BYTES = 8 * 1024 * 1024
PAGE_COMMANDS = {"cat", "head", "tail", "runs", "rolling", "cadence"}
INTEGER_CELL = re.compile(r"[+-]?[0-9]+\Z")
NUMBER_CELL = re.compile(
    r"[+-]?(?:(?:[0-9]+(?:\.[0-9]*)?)|(?:\.[0-9]+))(?:[eE][+-]?[0-9]+)?\Z"
)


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
        raise ValueError("filesystem page source exceeded 8 MiB")
    parsed = list(csv.reader(io.StringIO(raw.decode("utf-8"), newline="")))
    if not parsed or not parsed[0] or any(not column for column in parsed[0]):
        raise ValueError("filesystem page did not contain a CSV header")
    columns, *rows = parsed
    if len(set(columns)) != len(columns):
        raise ValueError("filesystem page contains duplicate CSV columns")
    if any(len(row) != len(columns) for row in rows):
        raise ValueError("filesystem page contains an inconsistent CSV row")
    return columns, rows


def _page_bytes(page):
    return len(
        json.dumps(page, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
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


def _structured_page(parameters, output_dir, compact=False, *, fixed_path):
    columns, fetched_rows = _read_csv_rows(output_dir)
    page_fields = {}
    if _ranked_rolling(parameters):
        _add_ranked_endpoints(columns, fetched_rows, parameters.get("offset", 0) > 0)
        page_fields["ranking"] = _ranking_summary(parameters, fixed_path)
    if parameters["command"] in {"runs", "rolling", "cadence"}:
        # The controlled path and field are already bound. Keep entity keys and exact integer cells.
        indices = [
            i
            for i, name in enumerate(columns)
            if name.startswith(("tag.", "predecessor_", "successor_"))
            or name
            in {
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
    if compact and parameters["command"] not in {"runs", "rolling", "cadence"}:
        measurement = parameters.get("measurement")
        fetched_rows = [
            [
                _compact_cell(column, value, measurement)
                for column, value in zip(columns, row)
            ]
            for row in fetched_rows
        ]
    command = parameters["command"]
    default_limit = DEFAULT_TAIL_LIMIT if command == "tail" else DEFAULT_PAGE_LIMIT
    requested_limit = parameters.get("limit", default_limit)
    offset = parameters.get("offset", 0)
    rows = fetched_rows[:requested_limit]
    if command == "runs" and rows:
        first, last = columns.index("first_time"), columns.index("last_time")
        columns.extend(("first_sample_utc", "last_sample_utc"))
        rows[0].extend((_sample_utc(rows[0][first]), _sample_utc(rows[0][last])))
        for row in rows[1:]:
            row.extend((r"\N", r"\N"))

    def make_page(selected):
        has_more = command in {"cat", "head", "runs", "rolling", "cadence"} and len(
            fetched_rows
        ) > len(selected)
        return {
            **page_fields,
            "columns": columns,
            "rows": selected,
            "offset": offset,
            "limit": requested_limit,
            "returned_rows": len(selected),
            "has_more": has_more,
            "next_offset": offset + len(selected) if has_more else None,
            "null_value": "\\N",
        }

    page = make_page(rows)
    if command == "tail" and _page_bytes(page) > MAX_PAGE_RENDER_BYTES:
        raise ValueError(
            "tail page exceeds the model output budget; use a smaller limit"
        )
    while rows and _page_bytes(page) > MAX_PAGE_RENDER_BYTES:
        rows.pop()
        page = make_page(rows)
    if fetched_rows and not rows:
        raise ValueError("one filesystem row exceeds the model page-output budget")
    if _page_bytes(page) > MAX_PAGE_RENDER_BYTES:
        raise ValueError("filesystem page metadata exceeds the model output budget")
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
        extra_environment=("IOTDB_USERNAME", "IOTDB_PASSWORD"),
    )
    elapsed = timing["cli_process_ms"]
    if result["error_kind"]:
        return "Sampling profile unavailable: " + result["error_kind"], elapsed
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
            "Multiple entities matched. Read cadence with the same scope for per-entity intervals.",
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
    if arm == "filesystem" and "rollingWindows" in request:
        expected_keys.add("rollingWindows")
    if arm == "filesystem" and "predicateRuns" in request:
        expected_keys.add("predicateRuns")
    if set(request) != expected_keys:
        raise ValueError("runner request has an invalid shape")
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
        parameters = request["parameters"]
        fixed_path = request["filesystemPath"]
        structured_pages = request["structuredPages"]
        compact_pages = request["compactPages"]
        filtered_stats = request["filteredStats"]
        if type(structured_pages) is not bool:
            raise ValueError("structuredPages must be a boolean")
        if type(compact_pages) is not bool:
            raise ValueError("compactPages must be a boolean")
        rolling_windows = request.get("rollingWindows", False)
        if type(rolling_windows) is not bool or (
            rolling_windows and not structured_pages
        ):
            raise ValueError("rollingWindows requires a boolean and structured pages")
        sampling_cadence = request.get("samplingCadence", False)
        if type(sampling_cadence) is not bool or (
            sampling_cadence and not rolling_windows
        ):
            raise ValueError("samplingCadence requires rollingWindows")
        predicate_runs = request.get("predicateRuns", False)
        if type(predicate_runs) is not bool or (
            predicate_runs and not structured_pages
        ):
            raise ValueError("predicateRuns requires a boolean and structured pages")
        if type(filtered_stats) is not bool:
            raise ValueError("filteredStats must be a boolean")
        if compact_pages and not structured_pages:
            raise ValueError("compactPages requires structuredPages")
        command = build_typed_filesystem_command(
            parameters,
            fixed_path,
            database,
            filtered_stats=filtered_stats,
            predicate_runs=predicate_runs,
            rolling_windows=rolling_windows,
            sampling_cadence=sampling_cadence,
        )
        if structured_pages and parameters["command"] in {
            "cat",
            "head",
            "runs",
            "rolling",
            "cadence",
        }:
            requested_limit = parameters.get("limit", DEFAULT_PAGE_LIMIT)
            fetch_parameters = dict(parameters, limit=requested_limit + 1)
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
                predicate_runs=predicate_runs,
                rolling_windows=rolling_windows,
                sampling_cadence=sampling_cadence,
            )
        validation = {
            "kind": parameters["command"],
            "tables": [fixed_path.rsplit("/", 1)[-1].removesuffix(".csv")],
            "fixedPath": fixed_path,
            "parameters": parameters,
        }
    deadline = time.monotonic() + timeout
    output_dir = _artifact_directory(output_root, call_id)
    if command is None:
        help_text = filesystem_help(
            fixed_path,
            structured_pages,
            compact_pages,
            filtered_stats,
            predicate_runs,
            rolling_windows,
            sampling_cadence,
        )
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
            extra_environment=("IOTDB_USERNAME", "IOTDB_PASSWORD"),
        )
    page = None
    if (
        arm == "filesystem"
        and structured_pages
        and parameters["command"] in PAGE_COMMANDS
        and result["error_kind"] is None
    ):
        page = _structured_page(
            parameters, output_dir, compact_pages, fixed_path=fixed_path
        )
        if (
            sampling_cadence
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
            page["cadence_diagnostic"] = message
            timing["cli_process_ms"] += diagnostic_ms
    result_kind = "page" if page is not None else "text"
    model_stdout = "" if page is not None else result["stdout"]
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
    metadata_path = output_dir / "metadata.json"
    metadata_path.write_text(
        json.dumps(metadata, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    metadata_path.chmod(0o600)
    return {
        "ok": result["error_kind"] is None,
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
    }


def main():
    raw = sys.stdin.buffer.read(MAX_REQUEST_BYTES + 1)
    if len(raw) > MAX_REQUEST_BYTES:
        response = {
            "ok": False,
            "errorKind": "invalid_request",
            "message": "request too large",
        }
    else:
        try:
            response = execute_request(json.loads(raw.decode("utf-8")))
        except (OSError, UnicodeError, ValueError, json.JSONDecodeError) as exc:
            response = {
                "ok": False,
                "errorKind": "validation_error",
                "message": str(exc),
            }
        # Preserve one structured trial record on infrastructure bugs.
        except Exception as exc:
            response = {
                "ok": False,
                "errorKind": "infrastructure_error",
                "message": f"{type(exc).__name__}: {exc}",
            }
    sys.stdout.write(json.dumps(response, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    main()
