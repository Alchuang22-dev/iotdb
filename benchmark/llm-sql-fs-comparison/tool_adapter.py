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
WINDOW_STATS_AGGREGATES = TYPED_FS_AGGREGATES | {"first", "last"}
# Window-shaping fields, separate from the common entity, ranking and paging fields.
WINDOW_INPUTS = {
    "fixed": {"startMs", "endMs", "widthMs"},
    "explicit": {"windows"},
    "sliding": {"startMs", "endMs", "widthMs", "cadenceMs", "strideSamples"},
    "condition": {"startMs", "endMs", "op", "threshold", "neighbors"},
    "variation": {"startMs", "endMs", "delta", "form", "detail"},
    "session": {"startMs", "endMs", "gapMs", "detail"},
}
WINDOW_INPUT_FIELDS = set.union(*WINDOW_INPUTS.values())
WINDOW_REQUIRED = {
    "fixed": {"startMs", "endMs", "widthMs"}, "explicit": {"windows"},
    "sliding": {"measurement", "widthMs", "cadenceMs", "aggregates"},
    "condition": {"measurement", "op", "threshold"},
    "variation": {"measurement"}, "session": {"measurement", "gapMs"},
}
SLIDING_AGGREGATES = ("avg", "range", "var_samp")


def window_mode_help(kind):
    """Public mode signature, also returned on a misplaced window field."""
    if kind in ("fixed", "explicit"):
        shape = ("startMs + endMs + widthMs; clip final bin" if kind == "fixed"
                 else "windows=[[inclusive start,end], ...]; also stats(windows) without window=explicit; replaces startMs/endMs")
        return (f"{kind}: {shape}; <=256 windows; aggregates from {', '.join(sorted(WINDOW_STATS_AGGREGATES))}; "
                "sortBy a selected statistic except first/last, with one measurement.")
    if kind == "sliding":
        return ("sliding: measurement + widthMs + cadenceMs; optional strideSamples (1); "
                f"exactly one aggregate: {', '.join(SLIDING_AGGREGATES)}; sortBy that aggregate. "
                "Gaps break windows; first/last sample, count and score.")
    if kind == "condition":
        return ("condition: measurement + op + threshold; optional neighbors=predecessor|successor|both; "
                "endpoints; aggregates omitted or [sample_count]; sortBy=first_time asc/desc. "
                "False/NULL/nonfinite breaks a run; gaps alone do not.")
    shape = "optional delta, form" if kind == "variation" else "gapMs"
    return (f"{kind}: measurement + {shape}; optional detail; endpoints; aggregates omitted or [sample_count]; "
            "sortBy=duration_ms asc/desc (default desc).")


FS_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z_0-9]*\Z")
DEFAULT_SEGMENT_PAGE_LIMIT = 1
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


def segment_paging_help():
    return (f"segments: limit sets rows per page (1..{MAX_PAGE_LIMIT}, default {DEFAULT_SEGMENT_PAGE_LIMIT}); "
            "resume at offset=next_offset for more ranked candidates.")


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
    unified_windows=False,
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
        "- stats timeline=cadence: observed timestamps per entity after time/TAG filters; requires measurement. "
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
    segments_entry = ("\n- segments: measurement, function=variation (form=core|plateau|low_plateau|high_plateau, optional delta) or session (gapMs); lag (direction=rise|fall) ranks adjacent changes; min_by|max_by locates extreme samples. periodicity ranks cycle lengths in samples by autocorrelation. match compares refStartMs/refEndMs to equal-length windows in startMs/endMs for the same measurement and TAG; returns ranked UTC intervals and normalized shape distances. See segments alone for details.\n- command=segments, function=periodicity: requires measurement (one numeric FIELD); optional startMs/endMs (inclusive UTC datetime or epoch ms), tagName + tagOperator (tagValue for eq/neq/regexp), limit (1..500, default 1), offset (default 0; resume at next_offset)." if segment_functions else "")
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
    window_help = ""
    if unified_windows:
        boundary_entry = ""
        if core_expansion:
            expand_contract = (
                "\n- expand: extend a known core (measurement, inclusive observed coreStartMs/coreEndMs) "
                "to first/last event samples per entity. Direction follows the net core change; "
                "equal core endpoints infer direction separately on each side. reversalPolicy=stop "
                "(default) requires strictly monotone flanks. "
                + ("bridge_short permits a reversal only after a new extreme within 3 steps and depth "
                   "at most the median of up to 5 preceding absolute steps; inspects up to 512 samples per side. "
                   if shape_boundary else "")
                + "At an exterior tie, flatEndpoint=include (default) keeps the reached sample; "
                  "exclude removes it. Both stop at the tie and retain the core. Missing anchors or "
                  "nonfinite core: no row."
                + (" detail=true adds counts and stop reasons." if progressive_expansion else "")
            )
        modes = []
        stats_filter_scope = "cat/head and supported stats window modes"
        if filtered_stats:
            stats_filter_scope += ", including ordinary stats"
            modes.extend(("fixed", "explicit"))
            stats_parameters = ("- plain stats aggregates: " + ", ".join(sorted(TYPED_FS_AGGREGATES))
                                + "; min_at/max_at return earliest UTC epoch ms at that extreme.\n")
        stats_filter_scope += "".join(", " + name for name, enabled in (
            ("expand", core_expansion), ("segments", segment_functions), ("stats timeline=cadence", sampling_cadence)
        ) if enabled)
        if rolling_windows:
            modes.append("sliding")
        if predicate_runs:
            modes.append("condition")
        if segment_functions:
            modes.extend(("variation", "session"))
        window_help = "\n- stats window modes (choose one row; its fields apply together):\n  " + "\n  ".join(
            window_mode_help(mode) for mode in modes
        )
        window_help += "\n  top (1..500) caps ranked results before limit/offset pagination."
        if filtered_stats:
            window_help += " Fixed/explicit rank globally, NULL last; ties by input index then entity."
        if rolling_windows:
            window_help += " Sliding ranks per entity; ties by earliest start; ranked top defaults to 1."
        if segment_functions:
            window_help += (" Duration ties use core duration then earliest start. variation form=core returns "
                            "the detected core. Plateau forms extend cores of at least 3 samples "
                            "on strict flanks, dropping endpoints tied to exterior background; "
                            "low_plateau/high_plateau require a core median below/above both neighboring medians (up to 5 samples per side) and extend on outward rises/falls. plateau has no background filter.")
        runs_contract = rolling_contract = ""
        if segment_functions:
            segments_entry = ("\n- iotdb_fs(command=segments, function=adjacent_change, direction=rise|fall) ranks adjacent sample pairs by signed change; min_by/max_by locate an extreme sample. These return candidate cores. "
                              "periodicity ranks autocorrelation peaks in samples; measurement, optional startMs/endMs, TAG filter, limit/offset. "
                              "match ranks equal-length windows by normalized shape distance to refStartMs/refEndMs within search bounds.")
    if segment_functions:
        segments_entry += "\n- " + segment_paging_help()
    return f"""IoTDB controlled filesystem interface

Fixed object path: {path}
Output format: csv

Parameters:
- command (required enum): help, ls, schema, meta, cat, head, tail, count, stats, stat, file{", segments" if segment_functions else ""}{", boundary" if shape_boundary and not unified_windows else ""}{", runs" if predicate_runs and not unified_windows else ""}{", rolling" if rolling_windows and not unified_windows else ""}{", expand" if core_expansion else ""}
- startMs (optional integer or string): inclusive UTC lower bound; {stats_filter_scope} only; omitted means no lower bound
- endMs (optional integer or string): inclusive UTC upper bound; {stats_filter_scope} only; omitted means no upper bound
- measurement (optional string): one FIELD measurement identifier; optional for schema/count/stats/cat/head, required for single-field time-series operations
- limit (optional integer): requested page size, 1..500; cat/head/tail{", windowed stats" if filtered_stats and structured_pages else ""}{", enabled time-series operations" if unified_windows else ", segments" if segment_functions else ""}; defaults to 200 for cat/head and 10 for tail
- offset (optional integer): rows to skip, >=0; cat/head{", windowed stats" if filtered_stats and structured_pages else ""}{", enabled time-series operations" if unified_windows else ", segments" if segment_functions else ""}; omitted means zero
- tagName (optional string): TAG column identifier; {stats_filter_scope} only and requires tagOperator
- tagOperator (optional enum): eq, neq, regexp, is-null, not-null; {stats_filter_scope} only and requires tagName
- tagValue (optional string): required for eq/neq/regexp and forbidden for is-null/not-null
{stats_parameters}{runs_contract}{cadence_contract}{rolling_contract}{expand_contract}{boundary_entry}{segments_entry}{window_help}

Command behavior:
- help: return this complete contract without starting the IoTDB CLI; no optional parameters
- ls: list the fixed path; no optional parameters
- schema: describe measurements at the fixed path; optional measurement
- meta: return database table metadata (SHOW TABLES DETAILS); no optional parameters
- cat: return one structured page of matched rows; supports filters and paging
- head: return one structured page from the start of matched rows; supports the same filters and paging parameters as cat
- tail: read the last 10 CSV lines by default; only limit is supported
- count: count the whole fixed object or one measurement; time and tag filters are not supported
- stats: {stats_behavior}
- stat: describe the virtual file (path, type, size for a file and node attributes); no optional parameters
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
        raise FsCommandError("filesystem parameters must be an object")
    converted = {}
    for name in ("startMs", "endMs", "refStartMs", "refEndMs", "coreStartMs", "coreEndMs"):
        value = parameters.get(name)
        if not isinstance(value, str):
            continue
        match = UTC_BOUND.fullmatch(value)
        if match is None:
            raise FsCommandError(f"{name} requires epoch milliseconds or a UTC datetime with millisecond precision")
        try:
            delta = datetime.fromisoformat(match["date"] + "T" + match["time"]) - EPOCH
        except ValueError as exc:
            raise FsCommandError(f"{name} contains an invalid UTC date or time") from exc
        converted[name] = (delta.days * 86400 + delta.seconds) * 1000 + delta.microseconds // 1000
    return {**parameters, **converted} if converted else parameters


def _stats_windows_value(windows):
    """Render ordered, inclusive pairs for the native stats --windows flag."""
    if not isinstance(windows, list) or not 1 <= len(windows) <= 256:
        raise FsCommandError("windows must contain 1..256 pairs")
    ranges = []
    for i, pair in enumerate(windows):
        if not isinstance(pair, list) or len(pair) != 2:
            raise FsCommandError(f"windows[{i}] must be a [start, end] pair")
        try:
            bounds = normalize_fs_time_bounds(dict(zip(("startMs", "endMs"), pair)))
        except FsCommandError as exc:
            raise FsCommandError(f"windows[{i}]: {exc}") from exc
        lo, hi = bounds["startMs"], bounds["endMs"]
        if any(type(v) is not int or not -(2**63) <= v < 2**63 for v in (lo, hi)):
            raise FsCommandError(f"windows[{i}] bounds must be signed 64-bit epoch ms or UTC datetimes")
        if lo > hi:
            raise ParameterConflict(f"windows[{i}] start exceeds end")
        ranges.append(f"{lo}:{hi}")
    return ",".join(ranges)


class FsCommandError(ValueError):
    """Stable machine-readable classification, independent of message wording."""
    stage = "fs_contract"
    kind = "invalid_parameter"


class UnsupportedParameter(FsCommandError):
    kind = "unsupported_parameter"


class MissingParameter(FsCommandError):
    kind = "missing_parameter"


class ParameterConflict(FsCommandError):
    kind = "parameter_conflict"


def validate_aggregate_names(kind, names, allowed, hint=""):
    field = f"{kind}.aggregates"
    available = ", ".join(sorted(allowed))
    if not isinstance(names, list):
        raise FsCommandError(f"{field} requires an array; received {type(names).__name__}. Available: {available}")
    if not names:
        raise FsCommandError(f"{field} is empty. Select at least one of: {available}")
    for i, name in enumerate(names):
        if not isinstance(name, str):
            raise FsCommandError(f"{field}[{i}] must be a name (string); received {type(name).__name__}. Available: {available}")
    unknown = dict.fromkeys(v for v in names if v not in allowed)
    if unknown:
        message = f"{field} unsupported: {', '.join(unknown)}. Available: {available}"
        raise UnsupportedParameter(message + (". " + hint if hint else ""))
    seen = set()
    for i, name in enumerate(names):
        if name in seen:
            raise FsCommandError(f"{field}[{i}] repeats {name!r}; include each name once.")
        seen.add(name)


def validate_window_fields(kind, parameters):
    bounds = sorted({"startMs", "endMs"} & parameters.keys())
    if kind == "explicit" and "windows" in parameters and bounds:
        raise ParameterConflict(f"explicit does not accept {', '.join(bounds)} alongside windows; windows supplies the interval bounds. Remove {', '.join(bounds)}.")
    misplaced = (WINDOW_INPUT_FIELDS & parameters.keys()) - WINDOW_INPUTS[kind]
    if misplaced:
        raise UnsupportedParameter(f"{kind} does not accept {', '.join(sorted(misplaced))}. {window_mode_help(kind)}")


def validate_bin_aggregates(kind, parameters, sliding_available):
    if "aggregates" not in parameters:
        return
    names = parameters["aggregates"]
    hint = ""
    if sliding_available and isinstance(names, list) and any(v in ("range", "var_samp") for v in names):
        hint = "For complete regular sample windows, sliding takes one aggregate and requires measurement, widthMs and cadenceMs."
    validate_aggregate_names(kind, names, WINDOW_STATS_AGGREGATES, hint)


def lower_stats_window(parameters, *, explicit_available=True, sliding_available=False):
    """Bind window formation, aggregation and ordering to the existing native operators.

    The second result is a ranking applied to the *complete* explicit-window
    result before pagination. No selection or sorting is applied to a page.
    """
    if "window" not in parameters:
        return parameters, None
    p = normalize_fs_time_bounds(parameters).copy()
    kind = p.pop("window")
    if p.get("command") != "stats" or kind not in (
        "explicit", "fixed", "sliding", "condition", "variation", "session"
    ):
        raise UnsupportedParameter(f"window={kind!r} on command={p.get('command')!r}; use stats with window: {', '.join(WINDOW_REQUIRED)}")
    validate_window_fields(kind, p)
    if any(k in p for k in ("from", "function", "metric")):
        conflicts = ", ".join(k for k in ("from", "function", "metric") if k in p)
        raise UnsupportedParameter(f"{kind} does not accept {conflicts}. {window_mode_help(kind)}")
    missing = WINDOW_REQUIRED[kind] - p.keys()
    if missing:
        raise MissingParameter(f"{kind} missing {', '.join(sorted(missing))}. {window_mode_help(kind)}")
    rank = p.pop("sortBy", None)
    order = p.pop("order", None)
    top = p.pop("top", None)
    if order is not None and order not in ("asc", "desc"):
        raise FsCommandError("window order must be asc or desc")
    if rank is None and (top is not None or order is not None):
        rank = {"condition": "first_time", "variation": "duration_ms", "session": "duration_ms"}.get(kind)
    if (order is not None or top is not None) and rank is None:
        raise MissingParameter(f"{kind}: order and top require sortBy. {window_mode_help(kind)}")
    if top is not None and (type(top) is not int or not 1 <= top <= MAX_PAGE_LIMIT):
        raise FsCommandError("top must be an integer from 1 to 500")
    if kind == "fixed":
        lo, hi, width = (p.pop(k, None) for k in ("startMs", "endMs", "widthMs"))
        for name, value in (("startMs", lo), ("endMs", hi), ("widthMs", width)):
            if type(value) is not int or not -(2**63) <= value < 2**63:
                raise FsCommandError(f"fixed.{name} must be a signed 64-bit integer after UTC conversion")
        if width < 1:
            raise FsCommandError("fixed.widthMs must be positive")
        if lo > hi:
            raise ParameterConflict("fixed.startMs exceeds endMs")
        if (hi - lo) // width >= 256:
            raise FsCommandError("fixed exceeds 256 windows; narrow the range or increase widthMs")
        p["windows"] = [[a, min(a + width - 1, hi)] for a in range(lo, hi + 1, width)]
    if kind in ("fixed", "explicit"):
        validate_bin_aggregates(kind, p, sliding_available)
        # The normal stats validator checks bounds, filters and aggregate names.
        if rank is not None:
            if not isinstance(rank, str) or rank not in TYPED_FS_AGGREGATES:
                raise UnsupportedParameter(f"{kind}.sortBy={rank!r} is unsupported. Available: {', '.join(sorted(TYPED_FS_AGGREGATES))}")
            missing = {"measurement", "aggregates"} - p.keys()
            if missing:
                raise MissingParameter(f"{kind}.sortBy={rank!r} requires " + ", ".join(sorted(missing)))
            if rank not in p["aggregates"]:
                raise ParameterConflict(f"{kind}.sortBy={rank!r} must occur in aggregates={p['aggregates']!r}")
            return p, (rank, order or "asc", top)
        return p, None
    aggregates = p.pop("aggregates", [])
    if kind == "sliding":
        if not isinstance(aggregates, list) or len(aggregates) != 1:
            raise FsCommandError(f"sliding.aggregates={aggregates!r} requires exactly one of: {', '.join(SLIDING_AGGREGATES)}")
        metric = aggregates[0]
        if not isinstance(metric, str):
            raise FsCommandError("sliding.aggregates[0] requires a statistic name (string)")
        if metric not in SLIDING_AGGREGATES:
            raise UnsupportedParameter(f"sliding.aggregates unsupported: {metric}. Available: {', '.join(SLIDING_AGGREGATES)}")
        p.update(command="rolling", metric=metric)
        if rank is not None:
            if rank != metric:
                raise ParameterConflict(f"sliding.sortBy={rank!r} must match aggregates: use sortBy={metric}")
            p["order"] = order or "asc"
            if top is not None:
                p["top"] = top
    else:
        if aggregates not in ([], ["sample_count"]):
            if not isinstance(aggregates, list) or not all(isinstance(v, str) for v in aggregates):
                raise FsCommandError(f"{kind}.aggregates requires an array of names")
            unsupported = [v for v in aggregates if v != "sample_count"]
            if not unsupported:
                raise FsCommandError(f"{kind}.aggregates: sample_count may appear only once")
            retry = dict(parameters)
            if "sample_count" in aggregates:
                retry["aggregates"] = ["sample_count"]
            else:
                del retry["aggregates"]
            followup = ""
            if explicit_available and all(v in TYPED_FS_AGGREGATES or v in ("first", "last") for v in unsupported):
                followup = (" For those statistics use stats window=explicit with the selected endpoint pairs, "
                            "same measurement and matching entity filter.")
            raise UnsupportedParameter(
                f"{kind}.aggregates unsupported: {', '.join(unsupported)}. "
                f"Endpoint discovery only; retry={json.dumps(retry, separators=(',', ':'))}." + followup
            )
        if kind == "condition":
            p["command"] = "runs"
            if rank not in (None, "first_time"):
                raise UnsupportedParameter(f"condition.sortBy={rank!r} is unsupported. Available: first_time asc/desc.")
            if rank is not None:
                p["order"] = "time_" + (order or "asc")
        else:
            if rank not in (None, "duration_ms"):
                raise UnsupportedParameter(f"{kind}.sortBy={rank!r} is unsupported. Available: duration_ms asc/desc.")
            if order == "asc":
                p["order"] = order
            p.update(command="segments", function=kind)
            if aggregates:
                if p.get("detail") is False:
                    raise ParameterConflict("aggregates=[sample_count] conflicts with detail=false; set detail=true")
                p["detail"] = True
    return p, None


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
    core_policies=False,
    numeric_row_filters=False,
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
    if numeric_row_filters:
        allowed_keys.add("where")
    if segment_functions:
        allowed_keys.update({"refStartMs", "refEndMs"})
        allowed_keys.update({"function", "direction", "form", "delta", "gapMs", "detail", "order"})
    if core_expansion and core_policies:
        allowed_keys.update(("reversalPolicy", "flatEndpoint"))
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
        raise UnsupportedParameter(
            "unknown filesystem parameter(s): " + ", ".join(sorted(unknown))
        )
    command = parameters.get("command")
    if "command" not in parameters:
        raise MissingParameter("command is required; use help to list enabled commands")
    if not isinstance(command, str):
        raise FsCommandError("command must be a string")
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
        raise UnsupportedParameter(f"command={command!r} is unavailable; help lists enabled commands.")
    path = validate_filesystem_path(path, database)
    optional = {key for key in parameters if key != "command"}
    if (boundary or segments) and not optional:
        return None
    if command == "help":
        if optional:
            raise UnsupportedParameter("help does not accept: " + ", ".join(sorted(optional)))
        return None

    integer_parameters = {
        "startMs": (-(2**63), 2**63 - 1),
        "endMs": (-(2**63), 2**63 - 1),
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
            raise FsCommandError(f"{name} must be an integer")
        if bounds is not None:
            lower, upper = bounds
            if value < lower or (upper is not None and value > upper):
                requirement = (
                    f">={lower}" if upper is None else f"in [{lower}, {upper}]"
                )
                raise FsCommandError(f"{name} must be {requirement}")
    if (
        "startMs" in parameters
        and "endMs" in parameters
        and parameters["startMs"] > parameters["endMs"]
    ):
        raise ParameterConflict("startMs must be less than or equal to endMs")

    for name in ("measurement", "tagName"):
        if name in parameters and (
            not isinstance(parameters[name], str)
            or not FS_IDENTIFIER.fullmatch(parameters[name])
        ):
            raise FsCommandError(f"{name} must be an unquoted identifier")
    if (
        "tagOperator" in parameters
        and (not isinstance(parameters["tagOperator"], str) or parameters["tagOperator"] not in TYPED_FS_TAG_OPERATORS)
    ):
        raise FsCommandError(f"tagOperator={parameters['tagOperator']!r}; expected one of {', '.join(sorted(TYPED_FS_TAG_OPERATORS))}")
    if "tagValue" in parameters and not isinstance(parameters["tagValue"], str):
        raise FsCommandError("tagValue must be a string")
    if "aggregates" in parameters:
        if command != "stats":
            raise UnsupportedParameter(f"{command} does not accept aggregates; statistics are selected on stats.")
        windowed = "windows" in parameters
        validate_aggregate_names("explicit" if windowed else "stats", parameters["aggregates"],
                                 WINDOW_STATS_AGGREGATES if windowed else TYPED_FS_AGGREGATES)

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
        "where": {"cat"},
        "aggregates": {"stats"},
    }
    if "windows" in parameters:
        if "startMs" in parameters or "endMs" in parameters:
            raise ParameterConflict("windows supplies the interval bounds; remove " + ", ".join(k for k in ("startMs", "endMs") if k in parameters))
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
            raise FsCommandError("runs neighbors must be predecessor, successor, or both")
        if parameters.get("order", "time_asc") not in ("time_asc", "time_desc"):
            raise FsCommandError("runs order must be time_asc or time_desc")
        required = {"measurement", "op", "threshold"} - parameters.keys()
        if required:
            raise MissingParameter(f"{command} requires " + ", ".join(sorted(required)))
        if parameters["op"] not in ("gt", "ge", "lt", "le", "eq", "ne"):
            raise FsCommandError(f"op={parameters['op']!r}; expected gt, ge, lt, le, eq or ne")
        if not isinstance(parameters["threshold"], str) or not re.fullmatch(
            r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?", parameters["threshold"]
        ):
            raise FsCommandError("threshold must be a finite decimal string")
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
        missing = {"measurement", "widthMs", "cadenceMs", "metric"} - parameters.keys()
        if missing:
            raise MissingParameter("rolling missing " + ", ".join(sorted(missing)))
        count, remainder = divmod(parameters["widthMs"], parameters["cadenceMs"])
        if remainder:
            raise ParameterConflict(f"widthMs={parameters['widthMs']} must be divisible by cadenceMs={parameters['cadenceMs']}")
        if count > 2**31 - 1 or (parameters["metric"] == "var_samp" and count < 2):
            raise FsCommandError(f"widthMs/cadenceMs gives {count} samples; maximum is {2**31-1}, var_samp requires at least 2")
        if parameters["metric"] not in SLIDING_AGGREGATES:
            raise UnsupportedParameter(f"rolling.metric={parameters['metric']!r}; available: {', '.join(SLIDING_AGGREGATES)}")
        if parameters.get("order", "time") not in ("time", "asc", "desc"):
            raise FsCommandError(f"rolling.order={parameters['order']!r}; expected time, asc or desc")
        if "top" in parameters and parameters.get("order", "time") == "time":
            raise FsCommandError("top requires asc or desc order")
    if core_read and command == "expand" and core_policies:
        policies = {"flatEndpoint": ("include", "exclude"),
                    "reversalPolicy": ("stop", "bridge_short") if shape_boundary else ("stop",)}
        for key, choices in policies.items():
            if key in parameters and parameters[key] not in choices:
                raise FsCommandError(f"expand.{key}={parameters[key]!r}; available: {', '.join(choices)}")
            applicability[key] = {command}
    if core_read:
        missing = {"measurement", "coreStartMs", "coreEndMs"} - parameters.keys()
        if missing:
            raise MissingParameter(f"{command} missing " + ", ".join(sorted(missing)))
        lo, hi = parameters["coreStartMs"], parameters["coreEndMs"]
        if not parameters.get("startMs", lo) <= lo <= hi <= parameters.get("endMs", hi):
            raise ParameterConflict(
                f"{command} core must be ordered and inside the selected bounds"
            )
        if "detail" in parameters and type(parameters["detail"]) is not bool:
            raise FsCommandError("expand detail must be a boolean")
        applicability.update(
            coreStartMs={command},
            coreEndMs={command},
            detail={"expand"} if progressive_expansion else set(),
        )
    if segments:
        fn = parameters.get("function")
        adjacent = fn == "lag" or (core_policies and fn == "adjacent_change")
        if fn == "match":
            for name in ("refStartMs", "refEndMs", "startMs", "endMs"):
                if name not in parameters:
                    raise MissingParameter(f"match requires {name}")
                value = parameters[name]
                if type(value) is not int or not -(2**63) <= value < 2**63:
                    raise FsCommandError(f"match.{name} must be a signed 64-bit epoch millisecond value or UTC datetime")
            if parameters["refStartMs"] > parameters["refEndMs"]:
                raise FsCommandError("refStartMs must be less than or equal to refEndMs")
            applicability.update(refStartMs={command}, refEndMs={command})
        if not parameters.get("measurement"):
            raise MissingParameter("segments requires measurement")
        if fn is None:
            raise MissingParameter("segments requires function")
        if not adjacent and fn not in (
            "variation",
            "session",
            "lag",
            "min_by",
            "max_by",
            "periodicity",
            "match",
        ):
            raise UnsupportedParameter(f"segments.function={fn!r} is unavailable; use the segments catalog for enabled functions")
        if "direction" in parameters and not adjacent:
            raise UnsupportedParameter("direction is only supported by " + ("adjacent_change" if core_policies else "lag"))
        if "order" in parameters:
            if not adjacent and fn not in ("variation", "session"):
                raise UnsupportedParameter(f"{fn} does not accept order; duration ordering applies to variation/session")
            if parameters["order"] not in ("asc", "desc"):
                raise FsCommandError(f"{fn}.order must be asc or desc for duration_ms")
            applicability["order"] = {command}
        if fn == "variation":
            d = parameters.get("delta", 0)
            if (
                type(d) not in (int, float)
                or not 0 <= d <= 1.7976931348623157e308
                or not math.isfinite(d)
            ):
                raise FsCommandError("delta must be finite and nonnegative")
            if "gapMs" in parameters:
                raise UnsupportedParameter("variation does not accept gapMs; gapMs belongs to session")
            if parameters.get("form", "core") not in ("core", "plateau", "low_plateau", "high_plateau"):
                raise FsCommandError(f"form={parameters['form']!r}; expected core, plateau, low_plateau or high_plateau")
        elif adjacent or fn in ("min_by", "max_by", "periodicity", "match"):
            wrong = {"form", "delta", "gapMs"} & parameters.keys()
            if wrong:
                raise UnsupportedParameter(f"{fn} does not accept {', '.join(sorted(wrong))}")
            if adjacent and "direction" not in parameters:
                raise MissingParameter(f"{fn} requires direction=rise or fall")
            if adjacent and parameters.get("direction") not in ("rise", "fall"):
                raise FsCommandError(f"{fn} requires direction=rise or fall")
        else:
            wrong = {"form", "delta"} & parameters.keys()
            if wrong:
                raise UnsupportedParameter(f"session does not accept {', '.join(sorted(wrong))}")
            if "gapMs" not in parameters:
                raise MissingParameter("session requires gapMs")
            if type(parameters["gapMs"]) is not int or not 0 < parameters["gapMs"] <= 2**63 - 1:
                raise FsCommandError("session.gapMs must be a positive signed 64-bit integer")
        if "detail" in parameters and type(parameters["detail"]) is not bool:
            raise FsCommandError("segments detail must be boolean")
        applicability.update(
            {
                k: {command}
                for k in ("function", "direction", "delta", "form", "gapMs", "detail")
            }
        )
    if cadence or core_read or segments:
        if "measurement" not in parameters:
            raise MissingParameter(f"{command} requires measurement")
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
        raise UnsupportedParameter(
            f"{command} does not accept: " + ", ".join(sorted(unsupported))
        )

    tag_keys = optional & {"tagName", "tagOperator", "tagValue"}
    if tag_keys:
        if not {"tagName", "tagOperator"}.issubset(optional):
            raise MissingParameter("TAG filter missing " + ", ".join(sorted({"tagName", "tagOperator"} - optional)))
        needs_value = parameters["tagOperator"] in {"eq", "neq", "regexp"}
        if needs_value and "tagValue" not in optional:
            raise MissingParameter("tagValue is required for eq, neq and regexp")
        if not needs_value and "tagValue" in optional:
            raise ParameterConflict("tagValue is forbidden for is-null and not-null")

    tokens = [command]
    if segments:
        for key, flag in (
            ("function", "--function"),
            ("order", "--order"),
            ("refStartMs", "--ref-start"),
            ("refEndMs", "--ref-end"),
            ("direction", "--direction"),
            ("form", "--form"),
            ("delta", "--delta"),
            ("gapMs", "--gap-ms"),
        ):
            if key in parameters:
                value = parameters[key]
                if key == "function" and value == "adjacent_change":
                    value = "lag"
                tokens.extend([flag, str(value)])
    if core_read:
        tokens.extend(["--core-start", str(lo), "--core-end", str(hi)])
        for key, flag in (("flatEndpoint", "--flat-endpoint"), ("reversalPolicy", "--reversal-policy")):
            if key in parameters:
                tokens.extend((flag, parameters[key]))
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
    if "where" in parameters:
        from cat_where import encode_where
        tokens.extend(["--numeric", encode_where(parameters["where"], FsCommandError)])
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
        error = FsCommandError if arm == "filesystem" else ValueError
        raise error(
            "command must be a nonempty string of at most 16000 characters"
        )
    if arm == "filesystem":
        lexer = shlex.shlex(command, posix=True, punctuation_chars="|;&<>")
        lexer.whitespace_split = True
        lexer.commenters = ""
        try:
            tokens = list(lexer)
        except ValueError as exc:
            raise FsCommandError(f"Malformed FS command text: {exc}") from exc
        if not tokens or tokens[0] not in FS_COMMANDS:
            raise UnsupportedParameter(f"Unsupported FS command {tokens[0] if tokens else None!r}")
        if any(t and all(c in "|;&<>" for c in t) for t in tokens):
            raise UnsupportedParameter(
                "compound commands, pipelines and redirection are disabled"
            )
        if tokens[0] == "help":
            if len(tokens) != 2 or tokens[1] not in FS_COMMANDS:
                raise FsCommandError("text help expects one enabled command name")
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
                "--numeric",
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
                "--flat-endpoint",
                "--reversal-policy",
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
                "--order",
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
                raise UnsupportedParameter(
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
                raise UnsupportedParameter(f"{name} does not accept {flag!r}; available options: {', '.join(sorted(value_options))}")
            if attached is None:
                if index >= len(tokens) or tokens[index] == "--":
                    raise MissingParameter(f"{name}: option {flag} requires a value")
                index += 1
            if flag == "--tag-filter":
                if index >= len(tokens):
                    raise MissingParameter(f"{name}: --tag-filter requires an operator after the TAG name")
                operator = tokens[index]
                index += 1
                if operator not in {"eq", "neq", "regexp", "is-null", "not-null"}:
                    raise FsCommandError(f"{name}: --tag-filter operator {operator!r}; expected eq, neq, regexp, is-null or not-null")
                if operator in {"eq", "neq", "regexp"}:
                    if index >= len(tokens) or tokens[index] == "--":
                        raise MissingParameter(f"{name}: --tag-filter {operator} requires a TAG value")
                    index += 1
        if len(paths) != 1:
            raise FsCommandError(f"{name} requires one absolute object path; received {len(paths)}")
        path = paths[0]
        components = path.split("/")
        if (
            any(ord(char) < 32 or char == "\\" for char in path)
            or any(component in {".", ".."} for component in components[1:])
            or not (path == "/" + database or path.startswith("/" + database + "/"))
        ):
            raise FsCommandError(f"{name}: path must stay inside /{database}")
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


def run_process(args, out_dir, timeout=30, extra_environment=(), *, fs_diagnostics=False):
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
    error_pattern = re.compile(r"^(?:Error(?:\b|:)|Msg:|Exception|.*SQLException:|.*StatementExecutionException:)", re.I)
    fs_error_line = re.compile(r"^(?:Error(?:\s*:\s*|$)|Msg:\s|[\w.$]*(?:SQLException|StatementExecutionException|Exception):\s)", re.I)
    # Inspect the streams separately; a missing final newline must not join a row to an error.
    error_lines = []
    for stream in (raw_stderr, raw_stdout):
        for line in stream.decode("utf-8", "replace").splitlines():
            detector = fs_error_line if fs_diagnostics else error_pattern
            if line.strip() != "Msg: The statement is executed successfully." and detector.match(line):
                error_lines.append(line)
                break
    has_error = bool(error_lines)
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
    if fs_diagnostics and result["error_kind"]:
        # A nonzero native FS exit can use a plain diagnostic on stderr.
        # Never promote arbitrary stdout rows to a diagnostic.
        native_lines = (line.strip() for line in raw_stderr.decode("utf-8", "replace").splitlines())
        native_message = next((line for line in native_lines if line and not line.startswith(
            ("at ", "SLF4J:", "WARNING:", "WARN ", "Picked up "))), "")
        result["diagnostic"] = next(iter(error_lines), native_message)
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
