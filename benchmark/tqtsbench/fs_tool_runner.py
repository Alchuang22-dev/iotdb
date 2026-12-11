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

"""Controlled Tree FS adapter; invokes native FS commands, never model SQL."""
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shlex
import signal
import subprocess
import sys
import tempfile
import time

from tool_runner import context_page

COMMANDS = ("help", "ls", "find", "tree", "schema", "meta", "stats", "count", "cat", "head", "tail", "stat", "file", "grep", "cut", "paste", "join", "wc")
AGGREGATES = ("count", "min", "max", "sum", "avg", "median", "first", "last", "min_time", "max_time", "null_count")
READ = {"cat", "head"}
TEMPORAL = {"gaps", "sessions", "extreme"}
ANALYTIC = {"windows", "reduce"}
METRICS = ("count", "sum", "avg", "min", "max", "first", "last", "delta", "elapsed_ms", "rate_per_ms")
GRID_ARGS = {"origin", "width", "step", "unit", "timezone"}
PAGED = READ | TEMPORAL | ANALYTIC

def enabled_commands(features):
    return set(COMMANDS) | ({"gaps", "sessions"} if "temporal" in features else set()) | ({"extreme"} if "extreme" in features else set()) | ({"windows"} if "grid" in features else set()) | ({"reduce"} if "reduce" in features else set())


def integer(value, name, low, high):
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f"{name} must be an integer in [{low},{high}]")
    return value


def find_depth(args):
    return integer(args.get("max_depth", 6), "max_depth", 1, 12)


def path_arg(value, package):
    scope = "/root/" + package
    if not isinstance(value, str) or not re.fullmatch(r"/[A-Za-z_0-9/-]+", value):
        raise ValueError("Use an absolute virtual Tree path with simple identifier segments")
    if value != scope and not value.startswith(scope + "/"):
        raise ValueError("Path is outside the assigned database")
    if any(x in {"", ".", ".."} for x in value.split("/")[1:]):
        raise ValueError("Path must be canonical")
    return value


def help_text(scope, features=()):
    result = {
        "scope": scope,
        "commands": {
            "help": "No other parameters. Returns this complete controlled contract.",
            "ls": "List direct children of path (default assigned root).",
            "find": "Recursively find objects: path, optional pattern (filename glob), type=f|d, max_depth=1..12 (default 6).",
            "tree": "Display hierarchy: path, max_depth=1..12 (default 3).",
            "schema": "Field types: path, optional measurements (array of names).",
            "meta": "Underlying metadata: path.",
            "stats": "Statistics: path, optional measurements, start_ms, end_ms, aggregates, windows. Bounds inclusive epoch milliseconds. aggregates subset of count,min,max,sum,avg,median,first,last,min_time,max_time,null_count; omit for complete native statistics including first,last,min_time,max_time. min_time/max_time denote earliest/latest non-null observation, NOT argmin/argmax timestamps. windows is an array of 1..256 objects {start_ms,end_ms}, inclusive, mutually exclusive with top-level time bounds. Overlap and duplicates are allowed; output includes zero-based window_index, window_start, window_end. Each device is scanned once for all windows. Scalar statistics stream; exact median may use private temporary disk, never exposed to the model.",
            "count": "Native count: path, optional measurements. No time filter on count; use stats for filtered count.",
            "cat/head": "Read page: path, measurements, start_ms, end_ms, limit=1..2000 (default 200), offset>=0 (default 0). Time bounds inclusive. Structured NDJSON rows and next_offset; follow identical scope/filter with next_offset. Device cat accepts where={field,op,values}: one numeric value for eq/ne/lt/le/gt/ge, or 1..64 alternatives for in. Filter before projection and pagination; null never matches.",
            "tail": "Last rows in chronological order: path, limit=1..2000 (default 10). No filters or offset.",
            "stat/file": "Describe object: path.",
            "grep": "Search native virtual contents: path, pattern (required regex). Returns matching lines. No numeric expression evaluation.",
            "cut": "Select native CSV text fields: path, fields (required positive index/range list, e.g. 1,3-5). Delimiter is comma.",
            "paste": "Paste native contents side-by-side: paths (2..8 paths).",
            "join": "Native text join: paths (exactly 2), left_field/right_field positive column indices (default 1); comma delimiter. Inputs must satisfy native join ordering/format requirements.",
            "wc": "Native byte count: path. This is not a row count."
        },
        "path_mapping": "root.db.device.measurement maps to /root/db/device/measurement. Tree paths are virtual, with no .csv/.tsfile suffix added. Devices/directories can expose several measurements. Paths remain inside assigned root.",
        "limits": "120 admitted tool calls per task shared with dataset_context; 180 seconds per FS process; 8 GiB Java heap; model output capped at 40000 characters. Raw output retained offline and never exposed as spill paths.",
        "scope_note": "Only native read-only FS commands are exposed. No sql escape, shell, arbitrary local files, writes or export. Native multi-window statistics are supported; cross-entity ranking is not added by this adapter. Only commands enumerated here are enabled for this arm. Aggregation remains in the CLI, with streaming range reads."
    }


    if "registered-stats" in features:
        result["commands"]["stats"] += " Explicit aggregate names also accept available database bindings, case-insensitively. Device stats accepts the same numeric where condition as cat, before aggregation."
    result["commands"]["stats"] += " Statistics remain separate per object/entity and window; cross-entity ranking is not pooled averaging. Preserve object and window keys when combining results."
    if "temporal" in features:
        result["commands"]["gaps"] = "Complete non-null successive gaps: required path and field; optional start_ms/end_ms OR windows, limit=1..2000 (default200), offset>=0. Inclusive windows are assigned by LATER observation time; the actual preceding non-null observation may be outside the window. Return distinct first/last/min/max gap samples (earliest tied min/max), observed_at, previous_at, exact decimal gap_ms, selected_as; deduplicate by entity/window/observed_at. Full scan, never sampled. Each device is independent. Empty/no-gap window has no row. Structured pages with next_offset."
        result["commands"]["sessions"] = "Complete sessionization: required path, numeric field and positive gap_ms. Consecutive non-null target observations split ONLY when their gap > gap_ms; equality stays in session. Optional inclusive start_ms/end_ms filters BEFORE segmentation (clipped sessions, indices restart at0); windows not allowed. Per-device session_index/start/end,count,avg,first,last. Never pool devices. limit/offset paginate output sessions with next_offset. Null target values skipped; non-finite numeric target values rejected. Full scan, not inferred from sampled windows."
    if "extreme" in features:
        result["commands"]["extreme"] = "Associated extreme row: required path, numeric field and mode=min|max; optional measurements of associated fields, inclusive start_ms/end_ms OR windows, limit/offset. Independently per device/window; ties choose earliest time. Skip null comparison values, retain null associated values, reject non-finite comparison values. Return object, group_scope=entity, field, window keys, observed_at, extreme_value and value.<field> (target always included). No pooling/global ranking. Empty windows have no row. Structured pages with next_offset."
    if "grid" in features:
        result["commands"]["windows"] = "Generate explicit window grid, no data read. Required inclusive start_ms/end_ms, origin (epoch-ms string or ISO local/offset datetime), positive width; step defaults to width; unit=ms|day|month default ms; timezone=IANA name default UTC. ms is fixed duration; day/month is calendar arithmetic anchored at origin. Select starts inside range, clip ends to end_ms; no left partial window from outside. Return nominal half-open bounds, effective inclusive window_start/window_end, local labels and grid descriptors. Use returned inclusive bounds with stats/gaps/extreme/reduce. Max256 windows. Ambiguous/nonexistent local DST boundaries, sub-ms origin and overflow rejected. limit/offset paginate grid. No path parameter."
    if "reduce" in features:
        result["commands"]["reduce"] = "Native raw-observation reduction: explicit path and numeric field; metrics subset of count,sum,avg,min,max,first,last,delta,elapsed_ms,rate_per_ms (default count,first,last,delta). Optional inclusive start_ms/end_ms OR explicit windows. group_by=entity (default) keeps device/window rows; pooled merges raw observations per window, sample-weighted mean, never mean of entity means. NULL targets skipped, non-finite rejected, empty groups omitted. delta=last-first at non-null physical-time endpoints; elapsed_ms=last_at-first_at; rate_per_ms=delta/elapsed_ms (NULL if zero). No implicit unit/cycle conversion. Return endpoint identities/times and group/window/timezone descriptors. Optional rank_by selected metric, order=asc|desc(default desc), top>=1; top/order require rank_by. Global row-number ranking AFTER reduction, NULL last; ties window_index then entity identity. Endpoint timestamp ties choose lexicographically first entity (NULL tags first). Top before limit/offset paging. Exact decimal result strings; division DECIMAL128. Max65536 nonempty groups. timezone labels explicit epoch bounds; does not shift them."
        result["scope_note"] = "Only native read-only FS commands enumerated here are enabled. reduce explicitly selects entity vs pooled grain and can rank result rows; stats remains entity-local. No SQL/shell/local files/writes."
        if "grid" in features:
            result["commands"]["reduce"] += " Optional origin,width,step,unit,timezone generate the same grid as windows directly, requiring start_ms/end_ms and excluding explicit windows; no manual window array needed."
    return result


class RequestError(ValueError):
    def __init__(self, message, **fields):
        super().__init__(message)
        self.fields = fields


def allowed_parameters(cmd, features):
    allowed = {"command"}
    if cmd not in {"help", "windows"}:
        allowed.add("paths" if cmd in {"paste", "join"} else "path")
    if cmd == "cat" or (cmd == "stats" and "registered-stats" in features):
        allowed.add("where")
    if cmd in READ | {"stats", "schema", "count", "extreme"}:
        allowed.add("measurements")
    if cmd in PAGED | {"stats"}:
        allowed |= {"start_ms", "end_ms"}
    if cmd in PAGED | {"tail"}:
        allowed.add("limit")
    if cmd in PAGED:
        allowed.add("offset")
    if cmd == "stats":
        allowed |= {"aggregates", "windows"}
    if cmd in TEMPORAL | {"reduce"}:
        allowed.add("field")
    if cmd in {"gaps", "extreme", "reduce"}:
        allowed.add("windows")
    if cmd == "sessions":
        allowed.add("gap_ms")
    if cmd == "extreme":
        allowed.add("mode")
    if cmd == "windows" or (cmd == "reduce" and "grid" in features):
        allowed |= GRID_ARGS
    if cmd == "reduce":
        allowed |= {"metrics", "group_by", "rank_by", "order", "top", "timezone"}
    if cmd in {"find", "grep"}:
        allowed.add("pattern")
    if cmd in {"tree", "find"}:
        allowed.add("max_depth")
    if cmd == "find":
        allowed.add("type")
    if cmd == "cut":
        allowed.add("fields")
    if cmd == "join":
        allowed |= {"left_field", "right_field"}
    return allowed


def retry_receipt(args, package, features, allowed, message):
    scope = "/root/" + package
    candidate = dict(args)
    info = {}
    issues = []
    extra = sorted(set(args) - allowed)
    if extra:
        issues.append(f"{args['command']} does not accept {', '.join(extra)}.")
        info["accepted_parameters"] = sorted(allowed - {"command"})
        # Never turn an unsupported filter or projection into an unrestricted read.
        if extra == ["limit"] and args["command"] in {"ls", "grep"}:
            candidate.pop("limit")
            issues.append("Retrying without limit returns the unpaged listing or matches.")
    if "paths" in allowed:
        paths = args.get("paths")
    else:
        paths = [args["path"]] if "path" in args and "path" in allowed else []
    if isinstance(paths, list):
        repaired = []
        for path in paths:
            try:
                repaired.append(path_arg(path, package))
                continue
            except ValueError:
                info["scope"] = scope
            # Only rewrite simple identifiers already rooted in the assigned database.
            if isinstance(path, str) and re.fullmatch(
                r"/?root(?:[./][A-Za-z0-9_-]+)+/?", path
            ):
                corrected = "/" + path.strip("/").replace(".", "/")
                try:
                    repaired.append(path_arg(corrected, package))
                    issues.append(f"Use the FS path {corrected}.")
                    continue
                except ValueError:
                    pass
            issues.append(f"Use an absolute slash-separated path under {scope}.")
            info["discover"] = {"command": "ls", "path": scope}
            break
        else:
            if repaired and repaired != paths:
                if "paths" in allowed:
                    candidate["paths"] = repaired
                else:
                    candidate["path"] = repaired[0]
    if not issues:
        return RequestError(message)
    if candidate != args and not (set(candidate) - allowed) and "discover" not in info:
        try:
            # Compile through the ordinary validator, without running the request.
            build_command(candidate, package, features)
        except ValueError as exc:
            issues.append(str(exc))
        else:
            info["retry"] = candidate
    return RequestError(" ".join(dict.fromkeys(issues)), **info)


def build_command(args, package, features=()):
    if not isinstance(args, dict):
        raise ValueError("Tool arguments must be an object")
    cmd = args.get("command")
    if cmd not in enabled_commands(features):
        raise ValueError("Unknown command; use help")
    allowed = allowed_parameters(cmd, features)
    if set(args) - allowed:
        raise retry_receipt(args, package, features, allowed, "Unsupported parameters")
    if cmd == "help":
        return None
    try:
        if cmd in {"paste", "join"}:
            paths = args.get("paths")
            if not isinstance(paths, list) or not 2 <= len(paths) <= (2 if cmd == "join" else 8):
                raise ValueError("paths requires 2 entries for join or 2..8 for paste")
            paths = [path_arg(p, package) for p in paths]
        else:
            paths = [path_arg(args.get("path", "/root/"+package), package)]
    except ValueError as exc:
        raise retry_receipt(args, package, features, allowed, str(exc)) from exc
    parts = [cmd]
    if "where" in args:
        condition = args["where"]
        if "path" not in args or not isinstance(condition, dict) or set(condition) != {"field", "op", "values"}:
            raise ValueError("cat where requires a device path and field, op, values")
        field, op, values = condition["field"], condition["op"], condition["values"]
        if not isinstance(field, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", field):
            raise ValueError("where.field must be a measurement identifier")
        if op not in ("eq", "ne", "lt", "le", "gt", "ge", "in"):
            raise ValueError("Unsupported numeric comparison")
        if not isinstance(values, list) or not 1 <= len(values) <= (64 if op == "in" else 1):
            raise ValueError("Supply one number per comparison, or 1..64 for in")
        if any(type(v) not in (int, float) or len(str(v)) > 64 or not math.isfinite(v) for v in values):
            raise ValueError("where.values must contain finite numbers")
        parts += ["--numeric", field + ":" + op + ":" + ",".join(map(str, values))]
    if cmd in TEMPORAL | {"reduce"}:
        if "path" not in args:
            raise ValueError("Analysis commands require an explicit path")
        field = args.get("field")
        if not isinstance(field, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", field):
            raise ValueError("field must be a measurement identifier")
        parts += ["--field", field]
    if cmd in ANALYTIC:
        has_grid = "origin" in args
        if cmd == "windows" and not has_grid:
            raise ValueError("windows requires origin, width and start_ms/end_ms")
        if has_grid:
            if not {"start_ms", "end_ms", "width"} <= set(args) or "windows" in args:
                raise ValueError("Grid requires origin,width,start_ms,end_ms and excludes windows")
            origin = args["origin"]
            if not isinstance(origin,str) or len(origin)>100 or not re.fullmatch(r"[0-9TtZz:+.\-]+",origin):
                raise ValueError("origin must be an epoch-ms string or ISO local/offset datetime")
            parts += ["--origin",origin,"--width",str(integer(args["width"],"width",1,2**63-1))]
            if "step" in args: parts += ["--step",str(integer(args["step"],"step",1,2**63-1))]
            unit=args.get("unit","ms")
            if unit not in {"ms","day","month"}: raise ValueError("unit must be ms, day or month")
            parts += ["--unit",unit]
        elif any(k in args for k in ["width","step","unit"]):
            raise ValueError("width/step/unit require origin")
        if "timezone" in args:
            zone=args["timezone"]
            if not isinstance(zone,str) or len(zone)>100 or not re.fullmatch(r"[A-Za-z0-9_/+\-:]+",zone): raise ValueError("timezone must be an IANA zone or offset")
            parts += ["--timezone",zone]
    if cmd == "reduce":
        metrics=args.get("metrics",["count","first","last","delta"])
        if not isinstance(metrics,list) or not metrics or any(v not in METRICS for v in metrics) or len(set(metrics))!=len(metrics): raise ValueError("metrics must be distinct supported reduction metrics")
        group=args.get("group_by","entity")
        if group not in {"entity","pooled"}: raise ValueError("group_by must be entity or pooled")
        parts += ["--metrics",",".join(metrics),"--group-by",group]
        if "rank_by" in args:
            rank=args["rank_by"]; order=args.get("order","desc")
            if rank not in metrics or order not in {"asc","desc"}: raise ValueError("rank_by must be selected metric; order asc or desc")
            parts += ["--rank-by",rank,"--order",order]
            if "top" in args:parts += ["--top",str(integer(args["top"],"top",1,65536))]
        elif "top" in args or "order" in args:raise ValueError("top/order require rank_by")
    if cmd == "sessions":
        parts += ["--gap-ms", str(integer(args.get("gap_ms"), "gap_ms", 1, 2**63-1))]
    if cmd == "extreme":
        if args.get("mode") not in {"min", "max"}:
            raise ValueError("mode must be min or max")
        parts += ["--mode", args["mode"]]
    if cmd in {"schema", "meta", "stats", "count", "cat", "head"} | TEMPORAL | ANALYTIC:
        parts += ["-f", "ndjson"]
    elif cmd == "tail":
        parts += ["--format", "ndjson"]
    if "measurements" in args:
        names = args["measurements"]
        if not isinstance(names, list) or not 1 <= len(names) <= 64 or any(not isinstance(n,str) or not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9.]*", n) for n in names):
            raise ValueError("measurements must be 1..64 identifier names")
        for name in names:
            parts += ["-m", name]
    for key, flag in [("start_ms","--start"),("end_ms","--end")]:
        if key in args:
            parts += [flag, str(integer(args[key], key, -(2**63), 2**63-1))]
    if "start_ms" in args and "end_ms" in args and args["start_ms"] > args["end_ms"]:
        raise ValueError("end_ms must be >= start_ms")
    if "windows" in args:
        windows = args["windows"]
        if "start_ms" in args or "end_ms" in args:
            raise ValueError("windows excludes top-level start_ms/end_ms")
        if not isinstance(windows, list) or not 1 <= len(windows) <= 256:
            raise ValueError("windows requires 1..256 ranges")
        ranges = []
        for window in windows:
            if not isinstance(window, dict) or set(window) != {"start_ms", "end_ms"}:
                raise ValueError("Each window requires exactly start_ms and end_ms")
            start = integer(window["start_ms"], "window.start_ms", -(2**63), 2**63-1)
            end = integer(window["end_ms"], "window.end_ms", -(2**63), 2**63-1)
            if start > end:
                raise ValueError("Window end_ms must be >= start_ms")
            ranges.append(f"{start}:{end}")
        parts += ["--windows", ",".join(ranges)]
    if cmd in PAGED | {"tail"}:
        limit = integer(args.get("limit",10 if cmd=="tail" else 200), "limit",1,2000)
        parts += ["-n", str(limit + (1 if cmd in PAGED else 0))]
    if cmd in PAGED:
        parts += ["--offset", str(integer(args.get("offset",0),"offset",0,100000000))]
    if "aggregates" in args:
        values = args["aggregates"]
        available = AGGREGATES
        if "registered-stats" in features:
            available = (*AGGREGATES, "integralavg")
            if isinstance(values, list):
                values = [v.lower() if isinstance(v, str) else v for v in values]
        if not isinstance(values,list) or not values or any(v not in available for v in values):
            raise ValueError("aggregates must be a nonempty subset of " + ",".join(AGGREGATES))
        parts += ["--aggregates", ",".join(values)]
    if cmd == "tree":
        parts += ["-L",str(integer(args.get("max_depth",3),"max_depth",1,12))]
    if cmd == "find":
        parts += paths
        parts += ["-maxdepth",str(find_depth(args))]
        if "type" in args:
            if args["type"] not in ("f","d"):
                raise ValueError("type must be f or d")
            parts += ["-type",args["type"]]
    if cmd in {"grep","find"}:
        pattern = args.get("pattern")
        if cmd == "grep" and pattern is None:
            raise ValueError("grep requires pattern")
        if pattern is not None:
            if not isinstance(pattern,str) or len(pattern)>256 or any(c in pattern for c in "\n\r;|<>\"'"):
                raise ValueError("pattern must be bounded and cannot contain command separators or quotes")
            parts += (["-E",pattern] if cmd == "grep" else ["-name",pattern])
    if cmd == "cut":
        fields = args.get("fields", "")
        if not isinstance(fields,str) or not re.fullmatch(r"[1-9][0-9]*(?:-[1-9][0-9]*)?(?:,[1-9][0-9]*(?:-[1-9][0-9]*)?)*",fields):
            raise ValueError("fields must be positive CSV column indices/ranges")
        parts += ["-d",",","-f",fields]
    if cmd == "join":
        parts += ["-t",",","-1",str(integer(args.get("left_field",1),"left_field",1,10000)),"-2",str(integer(args.get("right_field",1),"right_field",1,10000))]
    if cmd == "wc":
        parts += ["-c"]
    if cmd not in {"find", "windows"}:
        parts += paths
    return " ".join(shlex.quote(p) for p in parts)


def command_failed(command, exit_code, timed_out, stderr):
    # grep uses 1 for a valid no-match result, but the JVM also uses 1 for fatal errors.
    fatal = "OutOfMemoryError" in stderr or "Exception in thread" in stderr
    return timed_out or fatal or exit_code not in ([0, 1] if command == "grep" else [0])


def resource_metrics(text):
    values = {}
    for line in text.splitlines():
        if ":" not in line:
            continue
        key, value = line.strip().rsplit(":",1)
        for source, target in [("Maximum resident set size (kbytes)","peak_rss_kib"),("User time (seconds)","cpu_user_seconds"),("System time (seconds)","cpu_system_seconds")]:
            if key == source:
                values[target] = float(value.strip())
    return values


PAGE_CONTRACTS = {
    "cat": "time is UTC epoch ms; other columns are source observations; null means missing.",
    "head": "time is UTC epoch ms; other columns are source observations; null means missing.",
    "tail": "Last samples in chronological order; time is UTC epoch ms, null means missing.",
    "gaps": "Per entity/window: previous_at and observed_at are consecutive non-null sample times (UTC ms); gap_ms is their difference. selected_as identifies first/last/min/max; earliest tied extreme.",
    "sessions": "Per entity: session_index starts at 0; session_start/end are inclusive UTC ms. count/avg/first/last summarize non-null observations. Split when spacing exceeds gap_ms.",
    "extreme": "Per entity/window: observed_at is the earliest UTC ms attaining the requested min/max; extreme_value and value.* are values on that sample. Window bounds inclusive.",
    "windows": "Zero-based window_index; nominal bounds are half-open, window_start/end are effective inclusive UTC ms. Local labels use the requested timezone.",
    "reduce": "One row per selected group/window. Endpoint times are UTC ms; delta=last-first, elapsed_ms=last_at-first_at, rate_per_ms=delta/elapsed_ms. Decimal results are strings; null for undefined rates.",
}


def filesystem_page(args, rows, package):
    command = args["command"]
    offset = args.get("offset", 0)
    limit = args.get("limit", 10 if command == "tail" else 200)
    header = {}
    if offset == 0:
        scope = {k: v for k, v in args.items() if k not in {"limit", "offset"}}
        if command != "windows":
            scope.setdefault("path", "/root/" + package)
        header = {"query": scope, "field_contract": PAGE_CONTRACTS[command]}
        if command == "reduce" and "rank_by" in args:
            header["ranking"] = (
                f"{args['rank_by']} {args.get('order', 'desc')} across groups, null last; "
                "ties by window index then entity; top applied before pagination"
            )


    def page(count):
        selected = rows[:count]
        meta = dict(header)
        if offset == 0:
            meta["columns"] = list(dict.fromkeys(k for row in selected for k in row))
        more = command in PAGED and count < len(rows)
        return {**meta, "offset": offset, "limit": limit, "returned_rows": count,
                "has_more": more, "next_offset": offset + count if more else None,
                "is_error": False, "rows": selected}

    high = min(limit, len(rows))
    result = page(high)
    if len(json.dumps(result, ensure_ascii=False)) <= 40000:
        return result
    if command == "tail":
        raise ValueError("Tail page exceeds output budget; use a smaller limit")
    # Include schema and cursors in the budget, even for sparse or wide rows.
    low = 0
    while low < high:
        mid = (low + high + 1) // 2
        if len(json.dumps(page(mid), ensure_ascii=False)) <= 40000:
            low = mid
        else:
            high = mid - 1
    if low == 0:
        raise ValueError("Page header or first row exceeds output budget; narrow the request")
    return page(low)


def function_directory(args):
    """Public, installation-scoped bindings. Only functions enabled for this backend appear."""
    command = args["command"]
    entries = {
        "INTEGRALAVG": ("Time-weighted mean of numeric observations by trapezoidal integration over elapsed time.", {"weighted", "integral", "integration", "trapezoidal", "duration", "elapsed", "时间加权", "积分"}),
        "AVG": ("Arithmetic mean of non-null observations, with equal weight per sample.", {"arithmetic", "ordinary", "sample", "samples", "unweighted", "算术", "算术平均"}),
    }
    path = args["path"]
    if path == "/@functions" and command in ("find", "ls"):
        allowed = {"command", "path", "pattern"}
        if command == "find":
            # Every function entry is a direct child, within every valid depth.
            find_depth(args)
            allowed.add("max_depth")
        if set(args) - allowed:
            raise ValueError("Directory lookup accepts path and an optional find pattern")
        query = args.get("pattern", "")
        if not isinstance(query, str) or len(query) > 256:
            raise ValueError("Expected a short search string")
        tokens = set(re.findall(r"[^\W_]+", query.casefold()))
        generic = {"mean", "average", "averages", "avg", "平均"}
        all_rows = command == "ls" or not tokens
        names = [n for n, (_, tags) in entries.items()
                 if all_rows or n.lower() in tokens or tokens & tags]
        if not names and tokens & generic:
            names = list(entries)
    elif command == "cat" and path.startswith("/@functions/") and set(args) == {"command", "path"}:
        name = path.removeprefix("/@functions/").upper()
        if name not in entries:
            raise ValueError("Unknown function in this directory")
        names = [name]
    else:
        raise ValueError("Use ls or find on /@functions, or cat a function entry")
    return {"rows": [{"name": n, "meaning": entries[n][0],
                      "template": {"command": "stats", "path": "<device path>",
                                   "measurements": ["<numeric field>"], "aggregates": [n]}}
                     for n in names], "has_more": False, "is_error": False}


def stats_scope_receipt(args, payload):
    """Describe a successful, complete native aggregate without changing its values."""
    if payload.get("is_error") or payload.get("truncated"):
        return payload
    try:
        rows = [json.loads(line) for line in payload["stdout"].splitlines() if line.strip()]
    except (KeyError, ValueError):
        return payload
    metadata = {"model", "object", "field", "data_type", "stats_source",
                "window_index", "window_start", "window_end"}
    if any(not isinstance(row, dict) or not {"object", "field"}.issubset(row) for row in rows):
        return payload
    summary = {
        "measurements": sorted({row["field"] for row in rows}),
        "where_before_aggregation": args.get("where"),
        "time": args.get("windows") or {
            "start_ms_inclusive": args.get("start_ms"),
            "end_ms_inclusive": args.get("end_ms"),
        },
        "time_null": "unbounded",
        "statistics": sorted({key for row in rows for key in row if key not in metadata}),
        "grain": ("one aggregate row per object, measurement and supplied window"
                  if args.get("windows") else
                  "one aggregate row per object and measurement over the full filtered range"),
        "result_rows": len(rows),
    }
    return {"aggregation": summary, **payload}


def execute(config, request):
    args, kind = request["arguments"], request["kind"]
    folder = Path(config["output"]) / ("call-"+hashlib.sha256(request["callId"].encode()).hexdigest()[:20])
    folder.mkdir(parents=True, exist_ok=False)
    (folder/"request.json").write_text(json.dumps(request,ensure_ascii=False,indent=2))
    start = time.monotonic()
    spill_dir = None
    try:
        if kind == "context":
            payload = context_page(json.loads(Path(config["context"]).read_text()), args)
        elif (kind == "fs" and "registered-stats" in config.get("features", [])
              and isinstance(args.get("path"), str)
              and args["path"].split("/")[:2] == ["", "@functions"]):
            payload = function_directory(args)
        elif kind == "fs":
            command = build_command(args,config["package"],config.get("features",[]))
            if command is None:
                payload = help_text("/root/"+config["package"],config.get("features",[]))
                if config.get("function_directory_hint") and "registered-stats" in config.get("features", []):
                    payload["function_directory"] = "Find database functions by meaning: find path=/@functions pattern=<operation>; hits include a call template."
            else:
                (folder/"native-command.txt").write_text(command)
                if config.get("native_fs_launcher"):
                    argv = ["/usr/bin/time", "-v", "-o", str(folder/"resources.txt"), config["native_fs_launcher"], command]
                else:
                    creds=json.loads(Path(config["credentials"]).read_text())
                    argv=["/usr/bin/time","-v","-o",str(folder/"resources.txt"),config["cli"],"-h","127.0.0.1","-p","32867","-u",creds["username"],"-pw",creds["password"],"-sql_dialect","tree","--access_mode","filesystem","-disableISO8601","-e",command]
                with tempfile.TemporaryDirectory(prefix="iotdb-fs-", dir=folder) as spill_dir:
                    env={**os.environ,"_JAVA_OPTIONS":"-Xms128m -Xmx8g -XX:MaxDirectMemorySize=512m -Djava.io.tmpdir=" + shlex.quote(spill_dir)}
                    timed_out=False
                    with (folder/"stdout.txt").open("w") as out, (folder/"stderr.txt").open("w") as err:
                        proc=subprocess.Popen(argv,stdout=out,stderr=err,env=env,start_new_session=True)
                        def terminate(_signal, _frame):
                            try:
                                os.killpg(proc.pid, signal.SIGKILL)
                            except ProcessLookupError:
                                pass
                            proc.wait()
                            raise SystemExit(143)
                        previous = signal.signal(signal.SIGTERM, terminate)
                        try:
                            proc.wait(timeout=180)
                        except subprocess.TimeoutExpired:
                            timed_out=True
                            os.killpg(proc.pid,signal.SIGKILL)
                            proc.wait()
                        finally:
                            signal.signal(signal.SIGTERM, previous)
                page_command = args["command"] in PAGED | {"tail"}
                if page_command and (folder/"stdout.txt").stat().st_size > 8*1024*1024:
                    raise ValueError("Page output exceeds 8 MiB; select fewer measurements")
                with (folder/"stdout.txt").open(errors="replace") as stream:
                    raw=stream.read() if page_command else stream.read(40001)
                stderr=(folder/"stderr.txt").read_text(errors="replace")
                metrics=resource_metrics((folder/"resources.txt").read_text()) if (folder/"resources.txt").exists() else {}
                (folder/"resources.json").write_text(json.dumps(metrics))
                error=command_failed(args["command"],proc.returncode,timed_out,stderr)
                payload={"stdout":raw[:40000],"stderr":"\n".join(line for line in stderr.splitlines() if not line.startswith("Picked up _JAVA_OPTIONS:"))[:2000],"truncated":len(raw)>40000,"is_error":error,"exit_code":proc.returncode,"timed_out":timed_out}
                if not error and args["command"] in PAGED | {"tail"}:
                    rows=[json.loads(line) for line in raw.splitlines() if line.strip()]
                    payload=filesystem_page(args, rows, config["package"])
                if payload.get("truncated"):
                    payload["continuation"]="Narrow the path or parameters. Raw output is retained offline and cannot be opened by the agent."
                if args["command"] == "stats" and config.get("stats_scope_receipt"):
                    payload = stats_scope_receipt(args, payload)
        else:
            raise ValueError("Only context and fs requests are permitted")
    except RequestError as exc:
        payload = {"is_error": True, "error": str(exc), **exc.fields}
    except Exception as exc:
        payload={"is_error":True,"error":str(exc)}
    content = json.dumps(payload, ensure_ascii=False)
    if spill_dir is not None:
        content = content.replace(spill_dir, "<private temporary storage>")
    result={"content":content,"elapsedMs":(time.monotonic()-start)*1000,"isError":payload.get("is_error",False)}
    (folder/"result.json").write_text(json.dumps(result,ensure_ascii=False,indent=2))
    return result


if __name__ == "__main__":
    os.umask(0o077)
    print(json.dumps(execute(json.loads(Path(sys.argv[1]).read_text()),json.load(sys.stdin)),ensure_ascii=False))
