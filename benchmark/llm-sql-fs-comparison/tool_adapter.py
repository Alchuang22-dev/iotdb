#!/usr/bin/env python3
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""Restricted command adapter and timed, isolated IoTDB CLI execution."""

from __future__ import annotations

from datetime import datetime
import json
import os
from pathlib import Path
import math
import re
import shlex
import signal
import subprocess
import time

ROLLING_FLAGS = {
    "widthMs": "--width-ms",
    "cadenceMs": "--cadence-ms",
    "strideSamples": "--stride",
    "metric": "--metric",
    "order": "--order",
    "top": "--top",
}

FS_COMMANDS = {
    "ls",
    "schema",
    "meta",
    "cat",
    "head",
    "tail",
    "count",
    "stats",
    "segments",
    "boundary",
    "expand",
    "cadence",
    "rolling",
    "runs",
    "find",
    "tree",
    "stat",
    "file",
    "help",
}
TYPED_FS_COMMANDS = {
    "help",
    "ls",
    "schema",
    "meta",
    "cat",
    "head",
    "tail",
    "count",
    "stats",
    "stat",
    "file",
}
TYPED_FS_FILTER_COMMANDS = {"cat", "head"}
TYPED_FS_LIMIT_COMMANDS = {"cat", "head", "tail"}
TYPED_FS_MEASUREMENT_COMMANDS = {
    "schema",
    "count",
    "stats",
    *TYPED_FS_FILTER_COMMANDS,
}
TYPED_FS_TAG_OPERATORS = {"eq", "neq", "regexp", "is-null", "not-null"}
TYPED_FS_AGGREGATES = {
    "count",
    "min",
    "max",
    "sum",
    "avg",
    "median",
    "min_at",
    "max_at",
}
FS_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z_0-9]*\Z")
DEFAULT_PAGE_LIMIT = 200
DEFAULT_TAIL_LIMIT = 10
MAX_PAGE_LIMIT = 500
FUNCTIONS = {
    "COUNT",
    "MIN",
    "MAX",
    "SUM",
    "AVG",
    "ROUND",
    "ABS",
    "COALESCE",
    "NULLIF",
    "CAST",
    "PERCENTILE",
    "LOWER",
    "UPPER",
}
SQL_TOKEN = re.compile(
    r"'(?:(?:'')|[^'])*'|\"(?:(?:\"\")|[^\"])*\"|[A-Za-z_][A-Za-z_0-9]*|(?:[0-9]+(?:\.[0-9]+)?)|<=|>=|<>|!=|[().,*+/<>=%-]",
    re.S,
)


def validate_filesystem_path(path, database):
    """Validate a trusted, trial-fixed virtual filesystem path."""
    if not isinstance(path, str) or not path:
        raise ValueError("filesystemPath must be a nonempty string")
    components = path.split("/")
    if (
        any(ord(char) < 32 or char == "\\" for char in path)
        or any(component in {".", ".."} for component in components[1:])
        or not (path == "/" + database or path.startswith("/" + database + "/"))
    ):
        raise ValueError("filesystemPath must stay inside the task database")
    return path


def filesystem_help(
    path,
    structured_pages=True,
    compact_pages=False,
    filtered_stats=False,
    predicate_runs=False,
    rolling_windows=False,
    sampling_cadence=False,
    core_expansion=False,
    progressive_expansion=False,
    shape_boundary=False,
    segment_functions=False,
):
    """Return the complete model-facing contract for the typed FS tool."""
    if compact_pages and not structured_pages:
        raise ValueError("compact pages require structured pages")
    output_contract = (
        """cat/head/tail return columns, rows, offset, limit, returned_rows, has_more and next_offset.
For cat/head, continue with offset=next_offset and the same filters until next_offset is null.
Each page is kept below the model-output budget; cat/head returned_rows may therefore be smaller than limit.
An oversized tail page is rejected with guidance to use a smaller limit because tail cannot resume by offset.
"""
        + (
            "In compact pages, time and the selected numeric measurement use JSON numbers, TAG values remain strings, and \\N uses JSON null."
            if compact_pages
            else "In standard pages, every CSV cell remains a JSON string."
        )
        if structured_pages
        else """cat/head/tail return raw CSV text. For cat/head pagination, supply a limit and increase offset by the number of returned data rows while keeping all filters unchanged.
This ablation mode does not bound model-facing CSV or provide next_offset; large results may be replaced by a DSH spill notice."""
    )
    if compact_pages:
        output_contract += (
            "\nRegular cat pages may encode rows as fixed columns and ordered values; "
            "sample i (zero-based) is at start_ms + i * step_ms. Paging is unchanged."
        )
    stats_filter_scope = "cat/head/stats" if filtered_stats else "cat/head"
    stats_parameters = (
        "- aggregates (optional array): one or more of count, min, max, sum, avg, median, min_at, max_at; min_at/max_at return the earliest sample time at that extreme (UTC epoch ms); stats only\n"
        if filtered_stats
        else ""
    )
    if filtered_stats and structured_pages:
        stats_parameters += (
            "- windows (stats only): 1..256 inclusive [start,end] pairs in UTC datetime or epoch ms, "
            "instead of startMs/endMs. Compute aggregates for all supplied windows in one call; "
            "first/last also supported. Rows retain zero-based window_index and bounds. "
            "Page with limit/offset; empty table windows yield no rows.\n"
        )
    stats_behavior = (
        "apply optional time/TAG filters before computing the requested aggregates; use one stats call instead of reading rows when the requested calculation is available. INT64 aggregate results use decimal strings to preserve values outside the JSON safe-integer range"
        if filtered_stats
        else "compute whole-object statistics or statistics for one measurement; time and tag filters are not supported"
    )
    runs_contract = (
        """
- runs: for one numeric measurement, compare consecutive observations per full TAG tuple.
  Supply measurement, op (gt, ge, lt, le, eq, ne) and threshold (finite decimal string).
  False, NULL and nonfinite samples break a run. Time gaps alone do not.
  Optional startMs/endMs (inclusive) and TAG filters select the input first.
  Return first_time, last_time and sample_count. order=time_asc (default) or time_desc sorts complete runs by first_time before pagination.
  Optional neighbors=predecessor|successor|both returns the immediately adjacent observation of the same entity before first_time or after last_time: epoch ms, value and scope (inside, outside or missing).
  limit and offset count runs. Use next_offset to continue structured pages.
"""
        if predicate_runs
        else ""
    )
    cadence_contract = (
        "- cadence: observed timestamps per entity after time/TAG filters; requires measurement. "
        "Returns counts, bounds, min/max adjacent delta_ms and cadence_ms (at least three timestamps, all deltas equal).\n"
        if sampling_cadence
        else ""
    )
    rolling_contract = (
        "- rolling: complete windows per entity on a regular sample grid. Supply measurement, "
        "widthMs, cadenceMs and metric (avg, range or var_samp). strideSamples defaults to 1. "
        "NULL, nonfinite values or gaps split the grid. Returns first_time, last_time, "
        "sample_count and score. order=time streams by completion; asc/desc ranks per entity, "
        "earliest start breaks ties, top defaults to 1 (1..500). Accepts time/TAG filters and paging."
        if rolling_windows
        else ""
    )
    segments_entry = ("\n- segments: measurement, function=variation (form=core|plateau|low_plateau, optional delta) or session (gapMs); lag (direction=rise|fall) ranks adjacent changes; min_by|max_by locates extreme samples. periodicity ranks cycle lengths in samples by autocorrelation. Default one result for these functions. match compares refStartMs/refEndMs to equal-length windows in startMs/endMs for the same measurement and TAG; returns five ranked UTC intervals and normalized shape distance by default. See segments alone for details.\n- command=segments, function=periodicity: requires measurement (one numeric FIELD); optional startMs/endMs (inclusive UTC datetime or epoch ms), tagName + tagOperator (tagValue for eq/neq/regexp), limit (1..500, default 1), offset (default 0; resume at next_offset)." if segment_functions else "")
    boundary_entry = (
        "\n- boundary: verify shape boundaries around an observed core; call boundary alone for its contract."
        if shape_boundary
        else ""
    )
    expand_contract = (
        "\n- expand: supply measurement and observed coreStartMs/coreEndMs (inclusive UTC epoch ms). "
        "Within optional time/TAG bounds extend along the net core direction while adjacent values are strictly monotone. "
        "Equal endpoints infer each flank independently. "
        + (
            "Default: expanded UTC endpoints per entity. Use detail=true for core bounds, counts and both stops (flat, reversal, nonfinite, scope_end)."
            if progressive_expansion
            else "Return original/expanded endpoints, core/total counts, and left_stop/right_stop (flat, reversal, nonfinite, scope_end)."
        )
        + " A missing endpoint or nonfinite core yields no row."
        if core_expansion
        else ""
    )
    return f"""IoTDB controlled filesystem interface

Fixed object path: {path}
Output format: csv

Parameters:
- command (required enum): help, ls, schema, meta, cat, head, tail, count, stats, stat, file{", runs" if predicate_runs else ""}{", cadence" if sampling_cadence else ""}{", rolling" if rolling_windows else ""}{", expand" if core_expansion else ""}
- startMs (optional integer or string): inclusive UTC lower bound; {stats_filter_scope} only; omitted means no lower bound
- endMs (optional integer or string): inclusive UTC upper bound; {stats_filter_scope} only; omitted means no upper bound
- measurement (optional string): one FIELD measurement identifier; schema/count/stats/cat/head only; omitted means all applicable columns
- limit (optional integer): requested page size, 1..500; cat/head/tail{", windowed stats" if filtered_stats and structured_pages else ""}; defaults to 200 for cat/head and 10 for tail
- offset (optional integer): rows to skip, >=0; cat/head{", windowed stats" if filtered_stats and structured_pages else ""}; omitted means zero
- tagName (optional string): TAG column identifier; {stats_filter_scope} only and requires tagOperator
- tagOperator (optional enum): eq, neq, regexp, is-null, not-null; {stats_filter_scope} only and requires tagName
- tagValue (optional string): required for eq/neq/regexp and forbidden for is-null/not-null
{stats_parameters}{runs_contract}{cadence_contract}{rolling_contract}{expand_contract}{boundary_entry}{segments_entry}

Command behavior:
- help: return this complete contract without starting the IoTDB CLI; no optional parameters
- ls: list the fixed path; no optional parameters
- schema: describe measurements at the fixed path; optional measurement
- meta: return metadata for the fixed path; no optional parameters
- cat: return one structured page of matched rows; supports filters and paging
- head: return one structured page from the start of matched rows; supports the same filters and paging parameters as cat
- tail: read the last 10 CSV lines by default; only limit is supported
- count: count the whole fixed object or one measurement; time and tag filters are not supported
- stats: {stats_behavior}
- stat: return filesystem metadata for the fixed path; no optional parameters
- file: identify the fixed path object type; no optional parameters

Time bounds accept epoch milliseconds or YYYY-MM-DD HH:MM[:SS[.sss]] in UTC (T separator and Z or +00:00 also accepted). If both are supplied, startMs must be <= endMs.
{output_contract}
All calls are read-only and the path cannot be supplied or changed by the caller.
"""


UTC_BOUND = re.compile(
    r"(?P<date>[0-9]{4}-[0-9]{2}-[0-9]{2})[T ]"
    r"(?P<time>[0-9]{2}:[0-9]{2}(?::[0-9]{2}(?:\.[0-9]{1,3}0*)?)?)"
    r"(?:Z|\+00:00| UTC)?"
)
EPOCH = datetime(1970, 1, 1)


def normalize_fs_time_bounds(parameters):
    """Convert public UTC datetime bounds to exact epoch ms without changing caller data."""
    if not isinstance(parameters, dict):
        raise ValueError("filesystem parameters must be an object")
    converted = {}
    for name in ("startMs", "endMs", "refStartMs", "refEndMs"):
        value = parameters.get(name)
        if not isinstance(value, str):
            continue
        match = UTC_BOUND.fullmatch(value)
        if match is None:
            raise ValueError(f"{name} requires epoch milliseconds or a UTC datetime with millisecond precision")
        try:
            delta = datetime.fromisoformat(match["date"] + "T" + match["time"]) - EPOCH
        except ValueError as exc:
            raise ValueError(f"{name} contains an invalid UTC date or time") from exc
        converted[name] = (delta.days * 86400 + delta.seconds) * 1000 + delta.microseconds // 1000
    return {**parameters, **converted} if converted else parameters


def _stats_windows_value(windows):
    """Render ordered, inclusive pairs for the native stats --windows flag."""
    if not isinstance(windows, list) or not 1 <= len(windows) <= 256:
        raise ValueError("windows must contain 1..256 pairs")
    ranges = []
    for pair in windows:
        if not isinstance(pair, list) or len(pair) != 2:
            raise ValueError("each window must be a [start, end] pair")
        bounds = normalize_fs_time_bounds(dict(zip(("startMs", "endMs"), pair)))
        lo, hi = bounds["startMs"], bounds["endMs"]
        if any(type(v) is not int or not -(2**63) <= v < 2**63 for v in (lo, hi)):
            raise ValueError("window bounds must be signed 64-bit epoch ms or UTC datetimes")
        if lo > hi:
            raise ValueError("window start exceeds end")
        ranges.append(f"{lo}:{hi}")
    return ",".join(ranges)


def build_typed_filesystem_command(
    parameters,
    path,
    database,
    max_limit=MAX_PAGE_LIMIT,
    filtered_stats=False,
    predicate_runs=False,
    rolling_windows=False,
    sampling_cadence=False,
    core_expansion=False,
    progressive_expansion=False,
    shape_boundary=False,
    segment_functions=False,
):
    """Validate typed FS arguments and render one deterministic CLI command."""
    parameters = normalize_fs_time_bounds(parameters)
    allowed_keys = {
        "command",
        "startMs",
        "endMs",
        "measurement",
        "limit",
        "offset",
        "tagName",
        "tagOperator",
        "tagValue",
    }
    if segment_functions:
        allowed_keys.update({"refStartMs", "refEndMs"})
        allowed_keys.update({"function", "direction", "form", "delta", "gapMs", "detail"})
    if core_expansion:
        allowed_keys.update({"coreStartMs", "coreEndMs"})
        if progressive_expansion:
            allowed_keys.add("detail")
    if filtered_stats:
        allowed_keys.update({"aggregates", "windows"})
    if rolling_windows:
        allowed_keys.update(ROLLING_FLAGS)
    if predicate_runs:
        allowed_keys.update({"op", "threshold", "order", "neighbors"})
    unknown = set(parameters) - allowed_keys
    if unknown:
        raise ValueError(
            "unknown filesystem parameter(s): " + ", ".join(sorted(unknown))
        )
    command = parameters.get("command")
    runs = predicate_runs and command == "runs"
    rolling = rolling_windows and command == "rolling"
    cadence = sampling_cadence and command == "cadence"
    segments = segment_functions and command == "segments"
    boundary = shape_boundary and command == "boundary"
    core_read = boundary or (core_expansion and command == "expand")
    if (
        not core_read
        and not segments
        and not cadence
        and not rolling
        and not runs
        and command not in TYPED_FS_COMMANDS
    ):
        raise ValueError("filesystem command is not in the allowed enum")
    path = validate_filesystem_path(path, database)
    optional = {key for key in parameters if key != "command"}
    if (boundary or segments) and not optional:
        return None
    if command == "help":
        if optional:
            raise ValueError("help does not accept optional parameters")
        return None

    integer_parameters = {
        "startMs": None,
        "endMs": None,
        "limit": (1, max_limit),
        "offset": (0, None),
    }
    if rolling:
        integer_parameters.update(
            widthMs=(1, 2**63 - 1),
            cadenceMs=(1, 2**63 - 1),
            strideSamples=(1, 2**31 - 1),
            top=(1, 500),
        )
    if core_read:
        integer_parameters.update(
            coreStartMs=(-(2**63), 2**63 - 1), coreEndMs=(-(2**63), 2**63 - 1)
        )
    for name, bounds in integer_parameters.items():
        if name not in parameters:
            continue
        value = parameters[name]
        if type(value) is not int:
            raise ValueError(f"{name} must be an integer")
        if bounds is not None:
            lower, upper = bounds
            if value < lower or (upper is not None and value > upper):
                requirement = (
                    f">={lower}" if upper is None else f"in [{lower}, {upper}]"
                )
                raise ValueError(f"{name} must be {requirement}")
    if (
        "startMs" in parameters
        and "endMs" in parameters
        and parameters["startMs"] > parameters["endMs"]
    ):
        raise ValueError("startMs must be less than or equal to endMs")

    for name in ("measurement", "tagName"):
        if name in parameters and (
            not isinstance(parameters[name], str)
            or not FS_IDENTIFIER.fullmatch(parameters[name])
        ):
            raise ValueError(f"{name} must be an unquoted identifier")
    if (
        "tagOperator" in parameters
        and parameters["tagOperator"] not in TYPED_FS_TAG_OPERATORS
    ):
        raise ValueError("tagOperator is not in the allowed enum")
    if "tagValue" in parameters and not isinstance(parameters["tagValue"], str):
        raise ValueError("tagValue must be a string")
    if "aggregates" in parameters:
        aggregates = parameters["aggregates"]
        allowed_aggregates = TYPED_FS_AGGREGATES | ({"first", "last"} if "windows" in parameters else set())
        if (
            not isinstance(aggregates, list)
            or not aggregates
            or any(not isinstance(item, str) or item not in allowed_aggregates for item in aggregates)
            or len(set(aggregates)) != len(aggregates)
        ):
            raise ValueError(
                "aggregates must be a nonempty unique array of allowed aggregate names"
            )

    filter_commands = TYPED_FS_FILTER_COMMANDS | (
        {"stats"} if filtered_stats else set()
    )
    applicability = {
        "startMs": filter_commands,
        "endMs": filter_commands,
        "measurement": TYPED_FS_MEASUREMENT_COMMANDS,
        "limit": TYPED_FS_LIMIT_COMMANDS,
        "offset": TYPED_FS_FILTER_COMMANDS,
        "tagName": filter_commands,
        "tagOperator": filter_commands,
        "tagValue": filter_commands,
        "aggregates": {"stats"},
    }
    if "windows" in parameters:
        if "startMs" in parameters or "endMs" in parameters:
            raise ValueError("windows excludes startMs and endMs")
        applicability["windows"] = {"stats"}
        applicability["limit"] = applicability["limit"] | {"stats"}
        applicability["offset"] = applicability["offset"] | {"stats"}
    if runs:
        for key in (
            "measurement",
            "limit",
            "offset",
            "startMs",
            "endMs",
            "tagName",
            "tagOperator",
            "tagValue",
        ):
            applicability[key] = applicability[key] | {"runs"}
        applicability.update(
            op={"runs"}, threshold={"runs"}, order={"runs"}, neighbors={"runs"}
        )
        if "neighbors" in parameters and parameters["neighbors"] not in (
            "predecessor",
            "successor",
            "both",
        ):
            raise ValueError("runs neighbors must be predecessor, successor, or both")
        if parameters.get("order", "time_asc") not in ("time_asc", "time_desc"):
            raise ValueError("runs order must be time_asc or time_desc")
        if (
            "measurement" not in parameters
            or parameters.get("op") not in ("gt", "ge", "lt", "le", "eq", "ne")
            or not isinstance(parameters.get("threshold"), str)
            or not re.fullmatch(
                r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?",
                parameters["threshold"],
            )
        ):
            raise ValueError(
                "runs requires measurement, a numeric comparison op and a finite decimal threshold string"
            )
    if rolling:
        for key in (
            "measurement",
            "limit",
            "offset",
            "startMs",
            "endMs",
            "tagName",
            "tagOperator",
            "tagValue",
            *ROLLING_FLAGS,
        ):
            applicability[key] = applicability.get(key, set()) | {"rolling"}
        if not {"measurement", "widthMs", "cadenceMs", "metric"}.issubset(parameters):
            raise ValueError(
                "rolling requires measurement, widthMs, cadenceMs and metric"
            )
        count, remainder = divmod(parameters["widthMs"], parameters["cadenceMs"])
        if (
            remainder
            or count > 2**31 - 1
            or (parameters["metric"] == "var_samp" and count < 2)
        ):
            raise ValueError("rolling width must span a whole supported sample count")
        if parameters["metric"] not in ("avg", "range", "var_samp") or parameters.get(
            "order", "time"
        ) not in ("time", "asc", "desc"):
            raise ValueError("unknown rolling metric or order")
        if "top" in parameters and parameters.get("order", "time") == "time":
            raise ValueError("top requires asc or desc order")
    if core_read:
        if not {"measurement", "coreStartMs", "coreEndMs"}.issubset(parameters):
            raise ValueError(
                f"{command} requires measurement, coreStartMs and coreEndMs"
            )
        lo, hi = parameters["coreStartMs"], parameters["coreEndMs"]
        if not parameters.get("startMs", lo) <= lo <= hi <= parameters.get("endMs", hi):
            raise ValueError(
                f"{command} core must be ordered and inside the selected bounds"
            )
        if "detail" in parameters and type(parameters["detail"]) is not bool:
            raise ValueError("expand detail must be a boolean")
        applicability.update(
            coreStartMs={command},
            coreEndMs={command},
            detail={"expand"} if progressive_expansion else set(),
        )
    if segments:
        fn = parameters.get("function")
        if fn == "match":
            for name in ("refStartMs", "refEndMs", "startMs", "endMs"):
                value = parameters.get(name)
                if type(value) is not int or not -(2**63) <= value < 2**63:
                    raise ValueError("match requires reference and search time bounds")
            if parameters["refStartMs"] > parameters["refEndMs"]:
                raise ValueError("refStartMs must be less than or equal to refEndMs")
            applicability.update(refStartMs={command}, refEndMs={command})
        if fn not in (
            "variation",
            "session",
            "lag",
            "min_by",
            "max_by",
            "periodicity",
            "match",
        ) or not parameters.get("measurement"):
            raise ValueError("segments requires measurement and a supported function")
        if "direction" in parameters and fn != "lag":
            raise ValueError("direction is only supported by lag")
        if fn == "variation":
            d = parameters.get("delta", 0)
            if (
                type(d) not in (int, float)
                or not 0 <= d <= 1.7976931348623157e308
                or not math.isfinite(d)
            ):
                raise ValueError("delta must be finite and nonnegative")
            if (
                parameters.get("form", "core") not in ("core", "plateau", "low_plateau")
                or "gapMs" in parameters
            ):
                raise ValueError("invalid variation form or gapMs")
        elif fn in ("lag", "min_by", "max_by", "periodicity", "match"):
            if any(k in parameters for k in ("form", "delta", "gapMs")):
                raise ValueError("this segment function does not use window parameters")
            if fn == "lag" and parameters.get("direction") not in ("rise", "fall"):
                raise ValueError("lag requires direction=rise or fall")
        elif (
            type(parameters.get("gapMs")) is not int
            or not 0 < parameters["gapMs"] <= 2**63 - 1
            or any(k in parameters for k in ("form", "delta"))
        ):
            raise ValueError(
                "session requires positive gapMs and accepts no form or delta"
            )
        if "detail" in parameters and type(parameters["detail"]) is not bool:
            raise ValueError("segments detail must be boolean")
        applicability.update(
            {
                k: {command}
                for k in ("function", "direction", "delta", "form", "gapMs", "detail")
            }
        )
    if cadence or core_read or segments:
        if "measurement" not in parameters:
            raise ValueError("cadence requires measurement")
        for name in (
            "measurement",
            "startMs",
            "endMs",
            "tagName",
            "tagOperator",
            "tagValue",
            "limit",
            "offset",
        ):
            applicability[name] = applicability[name] | {command}
    unsupported = {
        name for name in optional if command not in applicability.get(name, set())
    }
    if unsupported:
        raise ValueError(
            f"{command} does not accept: " + ", ".join(sorted(unsupported))
        )

    tag_keys = optional & {"tagName", "tagOperator", "tagValue"}
    if tag_keys:
        if not {"tagName", "tagOperator"}.issubset(optional):
            raise ValueError("tagName and tagOperator must be supplied together")
        needs_value = parameters["tagOperator"] in {"eq", "neq", "regexp"}
        if needs_value and "tagValue" not in optional:
            raise ValueError("tagValue is required for eq, neq and regexp")
        if not needs_value and "tagValue" in optional:
            raise ValueError("tagValue is forbidden for is-null and not-null")

    tokens = [command]
    if segments:
        for key, flag in (
            ("function", "--function"),
            ("refStartMs", "--ref-start"),
            ("refEndMs", "--ref-end"),
            ("direction", "--direction"),
            ("form", "--form"),
            ("delta", "--delta"),
            ("gapMs", "--gap-ms"),
        ):
            if key in parameters:
                tokens.extend([flag, str(parameters[key])])
    if core_read:
        tokens.extend(["--core-start", str(lo), "--core-end", str(hi)])
    if rolling:
        for key, flag in ROLLING_FLAGS.items():
            if key in parameters:
                tokens.extend([flag, str(parameters[key])])
    if command in {"ls", "schema", "meta", "cat", "head", "count", "stats"}:
        tokens.extend(["--format", "csv"])
    if command in {
        "tail",
        "runs",
        "rolling",
        "cadence",
        "expand",
        "boundary",
        "segments",
    }:
        tokens.extend(["--format", "csv"])
    if "measurement" in parameters:
        tokens.extend(
            [
                (
                    "--field"
                    if runs or rolling or cadence or core_read or segments
                    else "--measurements"
                ),
                parameters["measurement"],
            ]
        )
    if runs:
        tokens.extend(
            ["--op", parameters["op"], "--threshold", parameters["threshold"]]
        )
    if runs and "neighbors" in parameters:
        tokens.extend(["--neighbors", parameters["neighbors"]])
    if runs and "order" in parameters:
        tokens.extend(["--order", parameters["order"]])
    if "startMs" in parameters:
        tokens.extend(["--start", str(parameters["startMs"])])
    if "endMs" in parameters:
        tokens.extend(["--end", str(parameters["endMs"])])
    if "windows" in parameters:
        tokens.extend(["--windows", _stats_windows_value(parameters["windows"])])
    if "limit" in parameters and "windows" not in parameters:
        tokens.extend(
            ["-n" if command == "tail" else "--limit", str(parameters["limit"])]
        )
    if "offset" in parameters and "windows" not in parameters:
        tokens.extend(["--offset", str(parameters["offset"])])
    if "tagName" in parameters:
        tokens.extend(
            ["--tag-filter", parameters["tagName"], parameters["tagOperator"]]
        )
        if "tagValue" in parameters:
            tokens.append(parameters["tagValue"])
    if "aggregates" in parameters:
        tokens.extend(["--aggregates", ",".join(parameters["aggregates"])])
    tokens.append(path)
    rendered = shlex.join(tokens)
    validate_command(rendered, "filesystem", database)
    return rendered


def validate_command(command, arm, database):
    """Conservative SQL token grammar plus database read-only authorization.

    No SQL text is evaluated by an OS shell. SQL functions are restricted to
    builtins; FROM/JOIN references must be qualified, including subqueries.
    Comma-style table joins are intentionally unsupported in this pilot.
    """
    if not isinstance(command, str) or not command.strip() or len(command) > 16000:
        raise ValueError(
            "command must be a nonempty string of at most 16000 characters"
        )
    if arm == "filesystem":
        lexer = shlex.shlex(command, posix=True, punctuation_chars="|;&<>")
        lexer.whitespace_split = True
        lexer.commenters = ""
        tokens = list(lexer)
        if not tokens or tokens[0] not in FS_COMMANDS:
            raise ValueError("filesystem command not allowed")
        if any(t and all(c in "|;&<>" for c in t) for t in tokens):
            raise ValueError(
                "compound commands, pipelines and redirection are disabled"
            )
        if tokens[0] == "help":
            if len(tokens) != 2 or tokens[1] not in FS_COMMANDS:
                raise ValueError("use help <allowed command>")
            return {"kind": "help", "tables": []}
        name = tokens[0]
        value_options = {
            "ls": {"-f", "--format"},
            "schema": {"-f", "--format", "-m", "--measurements"},
            "meta": {"-f", "--format"},
            "count": {"-f", "--format", "-m", "--measurements"},
            "stats": {
                "-f",
                "--format",
                "-m",
                "--measurements",
                "--start",
                "--end",
                "--tag-match",
                "--tag-filter",
                "--aggregates",
                "--windows",
            },
            "cat": {
                "-f",
                "--format",
                "-m",
                "--measurements",
                "-n",
                "--limit",
                "--offset",
                "--start",
                "--end",
                "--tag-match",
                "--tag-filter",
            },
            "expand": {
                "-f",
                "--format",
                "--field",
                "--limit",
                "--offset",
                "--start",
                "--end",
                "--tag-filter",
                "--tag-match",
                "--core-start",
                "--core-end",
            },
            "cadence": {
                "-f",
                "--format",
                "--field",
                "--limit",
                "--offset",
                "--start",
                "--end",
                "--tag-filter",
                "--tag-match",
            },
            "segments": {
                "-f",
                "--format",
                "--field",
                "--limit",
                "--offset",
                "--start",
                "--end",
                "--tag-filter",
                "--tag-match",
                "--function",
                "--ref-start",
                "--ref-end",
                "--direction",
                "--form",
                "--gap-ms",
                "--delta",
            },
            "rolling": {
                "-f",
                "--format",
                "--field",
                "--limit",
                "--offset",
                "--start",
                "--end",
                "--tag-filter",
                "--tag-match",
                *ROLLING_FLAGS.values(),
            },
            "runs": {
                "-f",
                "--format",
                "--field",
                "--op",
                "--threshold",
                "--order",
                "--neighbors",
                "--limit",
                "--offset",
                "--start",
                "--end",
                "--tag-filter",
                "--tag-match",
            },
            "head": {
                "-f",
                "--format",
                "-m",
                "--measurements",
                "-n",
                "--limit",
                "--offset",
                "--start",
                "--end",
                "--tag-match",
                "--tag-filter",
            },
            "tail": {
                "--format",
                "-m",
                "--measurements",
                "-n",
                "--limit",
                "-c",
                "--offset",
                "--start",
                "--end",
                "--tag-match",
                "--tag-filter",
            },
            "find": {"-name", "-type", "-maxdepth"},
            "tree": {"-L"},
            "stat": set(),
            "file": set(),
        }["expand" if name == "boundary" else name]
        # Parse operands instead of counting strings starting with '/': CAT,
        # HEAD and TAIL accept several paths, and option values can be paths.
        # Restrict the table experiment to its documented field/tag options;
        # tree-model -d/-t object selectors are not supported here.
        paths = []
        index = 1
        options_ended = False
        while index < len(tokens):
            token = tokens[index]
            index += 1
            if token == "--" and not options_ended:
                options_ended = True
                continue
            if options_ended or not token.startswith("-") or token == "-":
                paths.append(token)
                continue
            if name == "tail" and (
                token.startswith("--follow")
                or re.fullmatch(r"-[A-Za-z]*f[A-Za-z]*", token)
            ):
                raise ValueError(
                    "tail follow is disabled; use --format for output format"
                )
            if name == "ls" and re.fullmatch(r"-[alR]+", token):
                continue
            if name in {"head", "tail"} and re.fullmatch(r"-[0-9]+", token):
                continue
            flag = token
            attached = None
            if token.startswith("--") and "=" in token:
                flag, attached = token.split("=", 1)
            elif (
                not token.startswith("--")
                and len(token) > 2
                and token[:2] in value_options
            ):
                flag, attached = token[:2], token[2:]
            if flag not in value_options:
                raise ValueError("filesystem option not allowed for this command")
            if attached is None:
                if index >= len(tokens) or tokens[index] == "--":
                    raise ValueError("filesystem option is missing its value")
                index += 1
            if flag == "--tag-filter":
                if index >= len(tokens):
                    raise ValueError("tag filter requires a separate operator")
                operator = tokens[index]
                index += 1
                if operator not in {"eq", "neq", "regexp", "is-null", "not-null"}:
                    raise ValueError("tag filter operator is invalid")
                if operator in {"eq", "neq", "regexp"}:
                    if index >= len(tokens) or tokens[index] == "--":
                        raise ValueError("tag filter operator requires a value")
                    index += 1
        if len(paths) != 1:
            raise ValueError("use exactly one absolute object path")
        path = paths[0]
        components = path.split("/")
        if (
            any(ord(char) < 32 or char == "\\" for char in path)
            or any(component in {".", ".."} for component in components[1:])
            or not (path == "/" + database or path.startswith("/" + database + "/"))
        ):
            raise ValueError("path must stay inside the task database")
        return {
            "kind": tokens[0],
            "tables": [
                path.rsplit("/", 1)[-1].removesuffix(".csv").removesuffix(".meta")
            ],
        }
    text = command.strip().removesuffix(";").strip()
    parts = []
    pos = 0
    for match in SQL_TOKEN.finditer(text):
        if text[pos : match.start()].strip():
            raise ValueError("SQL contains unsupported syntax or compound statements")
        parts.append(match.group())
        pos = match.end()
    if text[pos:].strip() or not parts:
        raise ValueError("SQL contains unsupported syntax")
    upper = [t.upper() if not t.startswith("'") else "<LITERAL>" for t in parts]
    names = [t[1:-1].replace('""', '"') if t.startswith('"') else t for t in parts]
    if upper[0] == "SHOW":
        if (
            upper[:3] == ["SHOW", "TABLES", "FROM"]
            and len(parts) == 4
            and names[3] == database
        ):
            return {"kind": "inventory", "tables": []}
        if (
            upper[:4] == ["SHOW", "TABLES", "DETAILS", "FROM"]
            and len(parts) == 5
            and names[4] == database
        ):
            return {"kind": "inventory", "tables": []}
        raise ValueError("only SHOW TABLES [DETAILS] FROM task_database is allowed")
    if upper[0] in {"DESC", "DESCRIBE"}:
        if (
            len(parts) not in (4, 5)
            or names[1] != database
            or parts[2] != "."
            or (len(parts) == 5 and upper[4] != "DETAILS")
        ):
            raise ValueError("use DESC task_database.table [DETAILS]")
        return {"kind": "schema", "tables": [names[3]]}
    if upper[0] != "SELECT":
        raise ValueError("only SELECT, SHOW TABLES and DESCRIBE are allowed")
    forbidden = {
        "INSERT",
        "UPDATE",
        "DELETE",
        "DROP",
        "CREATE",
        "ALTER",
        "GRANT",
        "REVOKE",
        "INTO",
        "LOAD",
        "EXPORT",
        "IMPORT",
        "CALL",
    }
    if forbidden.intersection(upper) or "--" in text or "/*" in text:
        raise ValueError(
            "write, external, comment or administrative syntax is disabled"
        )
    tables = []
    depth = 0
    from_depths = set()
    for i, token in enumerate(upper):
        if token == "(":
            depth += 1
        if token == ")":
            from_depths.discard(depth)
            depth -= 1
            if depth < 0:
                raise ValueError("unbalanced parentheses")
        function_name = names[i].upper()
        if (
            i + 1 < len(parts)
            and parts[i + 1] == "("
            and (parts[i].startswith('"') or re.fullmatch(r"[A-Z_][A-Z_0-9]*", token))
        ):
            if (i > 0 and parts[i - 1] == ".") or function_name not in FUNCTIONS | {
                "IN",
                "NOT",
                "EXISTS",
                "FROM",
                "JOIN",
                "AS",
                "WHERE",
                "AND",
                "OR",
                "SELECT",
                "WHEN",
                "THEN",
                "ELSE",
                "ON",
                "OVER",
                "BY",
            }:
                raise ValueError("only documented built-in SQL functions are allowed")
        if token in {
            "WHERE",
            "GROUP",
            "ORDER",
            "HAVING",
            "LIMIT",
            "OFFSET",
            "UNION",
            "ON",
        }:
            from_depths.discard(depth)
        if token in {"FROM", "JOIN"}:
            from_depths.add(depth)
            if i + 1 < len(parts) and parts[i + 1] == "(":
                continue
            if (
                i + 3 >= len(parts)
                or names[i + 1] != database
                or parts[i + 2] != "."
                or not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", names[i + 3])
            ):
                raise ValueError("every FROM/JOIN object must use task_database.table")
            tables.append(names[i + 3])
        if token == "," and depth in from_depths:
            raise ValueError(
                "comma-style table joins are not supported; use qualified JOIN"
            )
    if depth:
        raise ValueError("unbalanced parentheses")
    return {"kind": "select", "tables": tables}


def cli_args(config, arm, command):
    args = [
        config["cli_bin"],
        "-h",
        config["host"],
        "-p",
        str(config["port"]),
        "-u",
        config["username"],
        "-pw",
        config["password"],
        "-sql_dialect",
        "table",
        "-disableISO8601",
    ]
    if arm == "filesystem":
        args.extend(["--access_mode", "filesystem"])
    return args + ["-e", command]


def run_process(args, out_dir, timeout=30, extra_environment=()):
    """Run one CLI argv under an allowlisted environment and retain raw output."""
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    out_dir.chmod(0o700)
    started = time.monotonic_ns()
    allowed_environment = {
        "PATH",
        "JAVA_HOME",
        "HOME",
        "LANG",
        "LC_ALL",
        "TZ",
        "TMPDIR",
        *extra_environment,
    }
    env = {k: os.environ[k] for k in allowed_environment if k in os.environ}
    timed_out = False
    with (out_dir / "stdout.txt").open("wb") as stdout, (out_dir / "stderr.txt").open(
        "wb"
    ) as stderr:
        (out_dir / "stdout.txt").chmod(0o600)
        (out_dir / "stderr.txt").chmod(0o600)
        process = subprocess.Popen(
            args,
            stdin=subprocess.DEVNULL,
            stdout=stdout,
            stderr=stderr,
            env=env,
            start_new_session=True,
        )
        try:
            process.wait(timeout=max(0.01, timeout))
        except subprocess.TimeoutExpired:
            timed_out = True
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()
    ended = time.monotonic_ns()
    raw_stdout = (out_dir / "stdout.txt").read_bytes()
    raw_stderr = (out_dir / "stderr.txt").read_bytes()
    error_text = (raw_stdout + raw_stderr).decode("utf-8", "replace")
    diagnostic_text = "\n".join(
        line
        for line in error_text.splitlines()
        if line.strip() != "Msg: The statement is executed successfully."
    )
    has_error = bool(
        re.search(
            r"(?im)^(?:Error(?:\b|:)|Msg:|Exception|.*SQLException:|.*StatementExecutionException:)",
            diagnostic_text,
        )
    )
    result = {
        "stdout": raw_stdout[:65536].decode("utf-8", "ignore"),
        "stderr": raw_stderr[:8192].decode("utf-8", "ignore"),
        "exit_code": process.returncode,
        "error_kind": (
            "tool_timeout"
            if timed_out
            else "cli_error" if process.returncode != 0 or has_error else None
        ),
        "timed_out": timed_out,
        "truncated": len(raw_stdout) > 65536 or len(raw_stderr) > 8192,
        "stdout_bytes": len(raw_stdout),
        "stderr_bytes": len(raw_stderr),
    }
    return result, {
        "process_start_ns": started,
        "process_end_ns": ended,
        "cli_process_ms": (ended - started) / 1e6,
    }


def run_cli(config, arm, command, out_dir, timeout=30):
    return run_process(cli_args(config, arm, command), out_dir, timeout)


def table_rows(output):
    rows = [
        [v.strip() for v in line.strip().strip("|").split("|")]
        for line in output.splitlines()
        if line.startswith("|")
    ]
    if not rows:
        raise ValueError("CLI result has no table header")
    header, *data = rows
    data = [row for row in data if row != header]
    if any(len(row) != len(header) for row in data):
        raise ValueError("inconsistent result columns")
    totals = re.findall(r"Total line number = (\d+)", output)
    if not totals or int(totals[-1]) != len(data):
        raise ValueError("CLI result incomplete")
    return [dict(zip(header, row)) for row in data]
