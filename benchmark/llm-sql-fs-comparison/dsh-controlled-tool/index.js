/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import { createHmac, randomBytes } from "node:crypto";
import { spawn } from "node:child_process";

export const name = "iotdb-controlled-tool";
export const inject = ["tools"];

const ARMS = new Set(["sql", "filesystem"]);
const DATABASE_NAME = /^[A-Za-z_][A-Za-z_0-9]*$/;
const FS_COMMANDS = [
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
];
const FS_TAG_OPERATORS = ["eq", "neq", "regexp", "is-null", "not-null"];
const FS_AGGREGATES = ["count", "min", "max", "sum", "avg", "median", "min_at", "max_at"];
const MAX_MODEL_OUTPUT_BYTES = 40000;

function fsError(kind, stage, message, operation) {
  const error = new Error(`IoTDB ${kind} [${stage}${operation ? " / " + operation : ""}]: ${message}`);
  error.code = kind;
  error.stage = stage;
  return error;
}

// A directory covers the current source response. The native query may itself have a
// next_offset. Reading a cached slice must never change a query's rank or execute IoTDB.
const INDEX_THRESHOLD = 8192;
const SLICE_BYTES = 4096;
const MAX_RESULT_REFS = 64;

function textRecords(text) {
  const records = [];
  let part = "", size = 0;
  for (const ch of text) {
    const bytes = Buffer.byteLength(JSON.stringify(ch)) - 2;
    if (size + bytes > SLICE_BYTES - 8) {
      records.push(part);
      part = "";
      size = 0;
    }
    part += ch;
    size += bytes;
    if (ch === "\n") {
      records.push(part);
      part = "";
      size = 0;
    }
  }
  if (part) records.push(part);
  return records;
}

class ResultPages {
  entries = new Map();
  salt = randomBytes(16);

  index(text, page, sourceTruncated) {
    const ref = "r_" + createHmac("sha256", this.salt).update(page ? "page:" : "text:").update(sourceTruncated ? "partial:" : "complete:")
      .update(text).digest("hex").slice(0, 24);
    if (!this.entries.has(ref)) {
      let unit = "text_fragment", records, source;
      if (page) {
        const {rows, ...header} = page;
        if (Buffer.byteLength(JSON.stringify(header)) <= 2048 &&
            rows.every(row => Buffer.byteLength(JSON.stringify(row)) + 2 <= SLICE_BYTES)) {
          unit = "row";
          records = rows;
          source = header;
        }
      }
      // Handles text, a single wide row, and unusually wide metadata losslessly.
      records ??= textRecords(text);
      const starts = [0];
      let bytes = 2;
      for (let i = 0; i < records.length; i++) {
        const n = Buffer.byteLength(JSON.stringify(records[i])) + 1;
        if (bytes + n > SLICE_BYTES && i > starts.at(-1)) {
          starts.push(i);
          bytes = 2;
        }
        bytes += n;
      }
      if (this.entries.size >= MAX_RESULT_REFS) this.entries.delete(this.entries.keys().next().value);
      this.entries.set(ref, {unit, records, starts, source, sourceTruncated});
    }
    return this.slice(ref, 0);
  }

  slice(ref, offset, limit) {
    const item = this.entries.get(ref);
    if (!item) throw fsError("resource_not_found", "result_ref", "Unknown or expired result_ref in this session; repeat the source request.");
    if (!Number.isSafeInteger(offset) || offset < 0 || offset > item.records.length)
      throw fsError("invalid_parameter", "result_ref", `offset must be in 0..${item.records.length} for this result_ref.`);
    if (limit !== undefined && (!Number.isSafeInteger(limit) || limit < 1 || limit > 500))
      throw fsError("invalid_parameter", "result_ref", "limit must be an integer in 1..500.");
    const boundary = item.starts.find(start => start > offset) ?? item.records.length;
    const end = limit === undefined ? boundary : Math.min(boundary, offset + limit);
    const next = end < item.records.length ? end : null;
    const result = {
      type: "result_page", result_ref: ref, unit: item.unit,
      ...(item.source ? {source_page: item.source} : {}),
      ...(item.sourceTruncated ? {source_truncated: true} : {}),
      ...(offset === 0 ? {page_offsets: item.starts, count_in_ref: item.records.length} : {}),
      offset, returned_count: end - offset, next_offset: next,
      ...(next === null ? {} : {read_next: {command: "cat", from: ref, offset: next}}),
    };
    if (item.unit === "row" && offset === 0) {
      // These are the actual first and last keys on each slice, even for ranked output.
      const key = ["window_index", "time", "first_time", "observed_at", "period_samples"]
        .find(name => item.source.columns.includes(name));
      if (key) {
        const column = item.source.columns.indexOf(key);
        const bounds = item.starts.map((start, n) => [
          item.records[start]?.[column], item.records[(item.starts[n + 1] ?? item.records.length) - 1]?.[column],
        ]);
        if (Buffer.byteLength(JSON.stringify(bounds)) <= 768)
          result.index_keys = {column:key, first_last_by_page:bounds};
      }
    }
    if (item.unit === "row") result.rows = item.records.slice(offset, end);
    else result.text = item.records.slice(offset, end).join("");
    return JSON.stringify(result);
  }

  read(args) {
    if (args.command !== "cat" || Object.keys(args).some(k => !["command","from","offset","limit"].includes(k)))
      throw fsError("unsupported_parameter", "result_ref", "Use cat(from=result_ref, offset?, limit?) to read stored output.");
    const stdout = this.slice(args.from, args.offset ?? 0, args.limit);
    return {ok:true, resultKind:"text", stdout, stderr:"", page:null, exitCode:0, errorKind:null,
      timedOut:false, truncated:false, stdoutBytes:0, stderrBytes:0, cliProcessMs:0};
  }
}

// Page positions bind the displayed row to its original field, entity and inclusive interval.
class CandidatePages {
  pages = new Map();

  attach(args, page) {
    const rolling = args.command === "rolling" || args.window === "sliding";
    if (!page?.rows.length || !(rolling || (args.command === "stats" && (args.windows || args.window === "fixed")))) return;
    const tags = page.columns.filter((key) => key.startsWith("tag."));
    // A typed read currently binds at most one TAG predicate.
    if (tags.length > 1) return;
    const windows = [];
    for (const row of page.rows) {
      const get = (key) => row[page.columns.indexOf(key)];
      const lo = Number(get(rolling ? "first_time" : "window_start"));
      const hi = Number(get(rolling ? "last_time" : "window_end"));
      const field = rolling ? args.measurement : get("field");
      if (!field || !Number.isSafeInteger(lo) || !Number.isSafeInteger(hi) ||
          lo > hi || !Number.isSafeInteger(hi - lo + 1)) return;
      let entity = {};
      if (tags.length) {
        const value = get(tags[0]);
        entity = { tagName: tags[0].slice(4), ...(value == null || value === "\\N"
          ? { tagOperator: "is-null" } : { tagOperator: "eq", tagValue: String(value) }) };
      }
      windows.push({lo, hi, measurement: field, entity});
    }
    const ref = "p_" + randomBytes(6).toString("hex");
    const numbered = {
      ...page,
      candidate_ref: ref,
      columns: ["position", ...page.columns],
      rows: page.rows.map((row, index) => [index + 1, ...row]),
    };
    if (page.field_meanings) {
      numbered.field_meanings = ["one-based row for positions on this page", ...page.field_meanings];
    }
    while (Buffer.byteLength(JSON.stringify({type:"page", ...numbered})) > MAX_MODEL_OUTPUT_BYTES) {
      if (numbered.rows.length <= 1) return;
      numbered.rows.pop();
      windows.pop();
      numbered.returned_rows = numbered.rows.length;
      numbered.has_more = true;
      numbered.next_offset = page.offset + numbered.rows.length;
    }
    Object.assign(page, numbered);
    this.pages.set(ref, windows);
  }

  async read(args, runChild) {
    const stats = args.command === "stats";
    const keys = ["command", "from", "positions", "offset", "limit", ...(stats ? ["aggregates", "parts"] : [])];
    if (!(stats || args.command === "cat"))
      throw fsError("unsupported_parameter", "candidate_ref", `from is supported by cat and stats; received ${args.command}`);
    const extra = Object.keys(args).filter(k => !keys.includes(k));
    if (extra.length)
      throw fsError("unsupported_parameter", "candidate_ref", `${args.command}(from) does not accept ${extra.join(", ")}. The reference binds the field, time and TAG. Available: ${keys.join(", ")}`);
    const source = this.pages.get(args.from);
    if (!source) throw fsError("resource_not_found", "candidate_ref", `Unknown candidate_ref ${JSON.stringify(args.from)} in this session; use candidate_ref from a returned page.`);
    const positions = args.positions === undefined ? source.map((_, i) => i + 1) : args.positions;
    if (!Array.isArray(positions) || !positions.length)
      throw fsError("invalid_parameter", "candidate_ref", "positions requires a nonempty array of one-based row numbers.");
    const seen = new Set();
    for (const [i, pos] of positions.entries()) {
      if (!Number.isInteger(pos) || pos < 1 || pos > source.length)
        throw fsError("invalid_parameter", "candidate_ref", `positions[${i}]=${JSON.stringify(pos)}; expected an integer in 1..${source.length}.`);
      if (seen.has(pos))
        throw fsError("invalid_parameter", "candidate_ref", `positions[${i}] repeats row ${pos}; include each row once.`);
      seen.add(pos);
    }
    const {offset = 0, limit = 200, parts = 1} = args;
    for (const [name, value, min, max] of [["offset", offset, 0, Number.MAX_SAFE_INTEGER], ["limit", limit, 1, 500], ["parts", parts, 1, 256]]) {
      if (!Number.isSafeInteger(value) || value < min || value > max)
        throw fsError("invalid_parameter", "candidate_ref", `${name}=${JSON.stringify(value)}; expected an integer in ${min}..${max}.`);
    }
    const entries = positions.map(pos => ({...source[pos - 1], pos}));
    const short = entries.find(e => e.hi - e.lo + 1 < parts);
    if (short) throw fsError("parameter_conflict", "candidate_ref", `parts=${parts} exceeds the ${short.hi - short.lo + 1} milliseconds in row ${short.pos}.`);
    const page = {columns: [], rows: [], offset, limit, null_value: null, returned_rows: 0,
      has_more: false, next_offset: null};
    let skip = offset;
    let bytes = 0;
    let duration = 0, stdoutBytes = 0, stderrBytes = 0, calls = 0;
    async function fetch(params) {
      const value = await runChild(params, ++calls);
      duration += value.cliProcessMs; stdoutBytes += value.stdoutBytes; stderrBytes += value.stderrBytes;
      if (value.resultKind !== "page" || value.timedOut) throw fsError(value.timedOut ? "tool_timeout" : "result_format_error", "candidate_read", `Expected a complete ${params.command} page; received ${value.resultKind}, timedOut=${value.timedOut}.`);
      page.null_value = value.page.null_value;
      return value.page;
    }
    function append(row) {
      if (skip) { skip--; return true; }
      const n = Buffer.byteLength(JSON.stringify(row)) + 1;
      if (page.rows.length === limit || bytes + n + Buffer.byteLength(JSON.stringify(page.columns)) + 512 > MAX_MODEL_OUTPUT_BYTES) {
        if (!page.rows.length) throw fsError("result_limit", "candidate_read", "One candidate row exceeds the 40000-byte page budget.");
        page.has_more = true;
        return false;
      }
      bytes += n;
      page.rows.push(row);
      return true;
    }
    if (stats) {
      // Batch like-scoped windows. window_index identifies sparse results and duplicate intervals.
      let index = 0, part = 0;
      while (index < entries.length && !page.has_more) {
        const first = entries[index];
        const batch = [], windows = [];
        while (index < entries.length && batch.length < 256) {
          const e = entries[index];
          if (first.measurement !== e.measurement || JSON.stringify(first.entity) !== JSON.stringify(e.entity)) break;
          const span = BigInt(e.hi - e.lo + 1);
          const bound = n => Number(BigInt(e.lo) + span * BigInt(n) / BigInt(parts));
          windows.push([bound(part), bound(part + 1) - 1]);
          batch.push([e.pos, ++part]);
          if (part === parts) { part = 0; index++; }
        }
        let cursor = 0;
        do {
          const p = await fetch({command:"stats", measurement:first.measurement, ...first.entity,
            windows, ...(args.aggregates ? {aggregates:args.aggregates} : {}), limit:256, offset:cursor});
          const ix = p.columns.indexOf("window_index");
          page.columns = ["candidate_position", "part", ...p.columns.filter((_, i) => i !== ix)];
          for (const row of p.rows) {
            if (!batch[row[ix]]) throw fsError("result_format_error", "result_decode", `Unexpected window_index=${row[ix]} for a batch of ${batch.length} windows.`);
            if (!append([...batch[row[ix]], ...row.filter((_, i) => i !== ix)])) break;
          }
          cursor = p.next_offset;
        } while (cursor !== null && !page.has_more);
      }
    } else {
      for (const e of entries) {
        let cursor = 0;
        do {
          const p = await fetch({command:"cat", measurement:e.measurement, ...e.entity, startMs:e.lo,
            endMs:e.hi, offset:cursor, limit:Math.min(500, skip + limit - page.rows.length + 1)});
          // Normalise the shape so selections of different fields can share a page.
          const t = p.columns.indexOf("time"), v = p.columns.indexOf(e.measurement);
          if (t < 0 || v < 0) throw fsError("result_format_error", "result_decode", `Expected time and ${e.measurement} in cat columns; received ${p.columns.join(", ")}.`);
          page.columns = ["candidate_position","time","field","value"];
          for (const row of p.rows) if (!append([e.pos,row[t],e.measurement,row[v]])) break;
          cursor = p.next_offset;
        } while (cursor !== null && !page.has_more);
        if (page.has_more) break;
      }
    }
    page.returned_rows = page.rows.length;
    page.next_offset = page.has_more ? offset + page.rows.length : null;
    return {ok:true, resultKind:"page", stdout:"", stderr:"", page, exitCode:0,
      errorKind:null, timedOut:false, truncated:false, stdoutBytes, stderrBytes, cliProcessMs:duration};
  }
}

// Transpose only the rendered page. The runner, candidate references, and paging
// cursors continue to operate on the original rows.
function regularCatPage(args, page) {
  const { rows, columns, ...header } = page;
  const clock = columns.indexOf("time");
  if (clock < 0 || rows.length < 3) return null;
  const start = rows[0][clock];
  const end = rows[rows.length - 1][clock];
  const step = rows[1][clock] - start;
  if (!Number.isSafeInteger(step) || step <= 0 || !Number.isSafeInteger(end - start) ||
      !rows.every((row, i) => Number.isSafeInteger(row[clock]) && row[clock] === start + i * step)) {
    return null;
  }
  const firstUTC = new Date(start);
  const lastUTC = new Date(end);
  if (!Number.isFinite(firstUTC.getTime()) || !Number.isFinite(lastUTC.getTime())) return null;

  // Column roles are not always known (cat without measurement). Preserve names
  // and cell types instead of inferring a TAG or coercing numeric-looking strings.
  const fixed = Object.create(null);
  let series = -1;
  for (let i = 0; i < columns.length; i++) {
    if (i === clock) continue;
    if (rows.every(row => row[i] === rows[0][i])) {
      fixed[columns[i]] = rows[0][i];
    } else {
      if (series !== -1 || columns[i] === args.tagName ||
          (args.measurement !== undefined && columns[i] !== args.measurement)) return null;
      series = i;
    }
  }
  return {
    type: "page", ...header, columns, layout: "regular_samples",
    start_ms: start, step_ms: step, first_utc: firstUTC.toISOString(), last_utc: lastUTC.toISOString(),
    fixed,
    ...(series === -1 ? {} : { value_column: columns[series], values: rows.map(row => row[series]) }),
  };
}

function boundedText(value) {
  if (Buffer.byteLength(value, "utf8") <= MAX_MODEL_OUTPUT_BYTES) return value;
  const suffix = "\n[output omitted; narrow the request or use structured pagination]";
  const budget = MAX_MODEL_OUTPUT_BYTES - Buffer.byteLength(suffix, "utf8");
  let prefix = "";
  let bytes = 0;
  for (const character of value) {
    const size = Buffer.byteLength(character, "utf8");
    if (bytes + size > budget) break;
    prefix += character;
    bytes += size;
  }
  return prefix + suffix;
}

function requiredString(config, key) {
  const value = config[key];
  if (typeof value !== "string" || value.length === 0) {
    throw new Error(`iotdb-controlled-tool: ${key} must be a nonempty string`);
  }
  return value;
}

function booleanConfig(config, key, fallback) {
  const value = config[key];
  if (value === undefined) return fallback;
  if (typeof value === "boolean") return value;
  if (value === "true") return true;
  if (value === "false") return false;
  throw new Error(`iotdb-controlled-tool: ${key} must be true or false`);
}

function run(request, config, signal) {
  return new Promise((resolve, reject) => {
    const child = spawn(config.python, [config.runner], {
      detached: process.platform !== "win32",
      env: {
        PATH: process.env.PATH ?? "",
        HOME: process.env.HOME ?? "",
        LANG: process.env.LANG ?? "C.UTF-8",
        ...(process.env.LC_ALL === undefined ? {} : { LC_ALL: process.env.LC_ALL }),
        ...(process.env.TZ === undefined ? {} : { TZ: process.env.TZ }),
        ...(process.env.TMPDIR === undefined ? {} : { TMPDIR: process.env.TMPDIR }),
        ...(process.env.JAVA_HOME === undefined
          ? {}
          : { JAVA_HOME: process.env.JAVA_HOME }),
        ...(process.env.IOTDB_USERNAME === undefined
          ? {}
          : { IOTDB_USERNAME: process.env.IOTDB_USERNAME }),
        ...(process.env.IOTDB_PASSWORD === undefined
          ? {}
          : { IOTDB_PASSWORD: process.env.IOTDB_PASSWORD }),
      },
      stdio: ["pipe", "pipe", "pipe"],
    });
    const stdout = [];
    const stderr = [];
    let stdoutBytes = 0;
    let stderrBytes = 0;
    const cap = 1024 * 1024;
    const collect = (chunks, field) => (chunk) => {
      if (field === "stdout") stdoutBytes += chunk.length;
      else stderrBytes += chunk.length;
      const size = field === "stdout" ? stdoutBytes : stderrBytes;
      if (size <= cap) chunks.push(chunk);
    };
    child.stdout.on("data", collect(stdout, "stdout"));
    child.stderr.on("data", collect(stderr, "stderr"));
    const abort = () => {
      try {
        if (process.platform === "win32") child.kill("SIGKILL");
        else process.kill(-child.pid, "SIGKILL");
      } catch (error) {
        if (error?.code !== "ESRCH") reject(error);
      }
    };
    signal.addEventListener("abort", abort, { once: true });
    const runnerError = (message) => request.arm === "filesystem"
      ? fsError("infrastructure_error", "runner_transport", message) : new Error(message);
    child.once("error", error => reject(runnerError(error.message)));
    child.stdin.on("error", error => reject(runnerError(error.message)));
    child.once("close", (code, childSignal) => {
      signal.removeEventListener("abort", abort);
      const err = Buffer.concat(stderr).toString("utf8");
      if (stdoutBytes > cap || stderrBytes > cap) {
        reject(runnerError("controlled runner output exceeded 1 MiB"));
        return;
      }
      if (code !== 0) {
        reject(
          runnerError(
            `controlled runner exited with ${code ?? childSignal ?? "unknown"}: ${err.slice(0, 600)}`,
          ),
        );
        return;
      }
      let response;
      try {
        response = JSON.parse(Buffer.concat(stdout).toString("utf8"));
      } catch {
        reject(runnerError(`controlled runner returned invalid JSON: ${err.slice(0, 600)}`));
        return;
      }
      if (response?.ok !== true) {
        if (request.arm === "filesystem") {
          reject(fsError(response?.errorKind ?? "runner_error", response?.stage ?? "runner",
            response?.message ?? "Runner returned a failure without a diagnostic.", response?.operation ?? request.parameters?.command));
          return;
        }
        reject(
          new Error(
            `IoTDB ${response?.errorKind ?? "tool_error"}: ${response?.message ?? "command rejected"}`,
          ),
        );
        return;
      }
      resolve(response);
    });
    child.stdin.end(JSON.stringify(request));
  });
}

export async function apply(ctx, rawConfig = {}) {
  const config = {
    arm: requiredString(rawConfig, "arm"),
    database: requiredString(rawConfig, "database"),
    filesystemPath: rawConfig.filesystemPath,
    structuredPages: booleanConfig(rawConfig, "structuredPages", true),
    compactPages: booleanConfig(rawConfig, "compactPages", false),
    samplingCadence: booleanConfig(rawConfig, "samplingCadence", false),
    progressiveExpansion: booleanConfig(rawConfig, "progressiveExpansion", false),
    segmentFunctions: booleanConfig(rawConfig, "segmentFunctions", false),
    segmentRouting: booleanConfig(rawConfig, "segmentRouting", false),
    shapeBoundary: booleanConfig(rawConfig, "shapeBoundary", false),
    coreExpansion: booleanConfig(rawConfig, "coreExpansion", false),
    rollingWindows: booleanConfig(rawConfig, "rollingWindows", false),
    predicateRuns: booleanConfig(rawConfig, "predicateRuns", false),
    numericRowFilters: booleanConfig(rawConfig, "numericRowFilters", false),
    filteredStats: booleanConfig(rawConfig, "filteredStats", false),
    runner: requiredString(rawConfig, "runner"),
    executable: requiredString(rawConfig, "executable"),
    outputRoot: requiredString(rawConfig, "outputRoot"),
    python: requiredString(rawConfig, "python"),
    toolsModule: requiredString(rawConfig, "toolsModule"),
    timeoutSeconds: rawConfig.timeoutSeconds ?? 30,
  };
  if (!ARMS.has(config.arm)) {
    throw new Error("iotdb-controlled-tool: arm must be sql or filesystem");
  }
  if (!DATABASE_NAME.test(config.database)) {
    throw new Error("iotdb-controlled-tool: invalid database identifier");
  }
  if (
    config.arm === "filesystem" &&
    (typeof config.filesystemPath !== "string" || config.filesystemPath.length === 0)
  ) {
    throw new Error("iotdb-controlled-tool: filesystemPath must be a nonempty string");
  }
  if (config.compactPages && !config.structuredPages) {
    throw new Error(
      "iotdb-controlled-tool: compactPages requires structuredPages",
    );
  }
  if (
    typeof config.timeoutSeconds !== "number" ||
    !Number.isFinite(config.timeoutSeconds) ||
    config.timeoutSeconds <= 0 ||
    config.timeoutSeconds > 300
  ) {
    throw new Error("iotdb-controlled-tool: timeoutSeconds must be in (0, 300]");
  }
  const sql = config.arm === "sql";
  const toolName = sql ? "iotdb_sql" : "iotdb_fs";
  const numericLeaf = {
    type: "object", additionalProperties: false,
    properties: {
      field: {type: "string", required: true},
      op: {type: "string", required: true, enum: ["eq","ne","gt","ge","lt","le","in"]},
      values: {type: "array", required: true, items: {type: "number"}},
    },
  };
  const parameters = sql
    ? {
        sql: {
          type: "string",
          required: true,
          description:
            "A single SELECT, SHOW TABLES, DESC, or DESCRIBE statement. Qualify all tables with the task database.",
        },
      }
    : {
        command: {
          type: "string",
          enum: [...FS_COMMANDS, ...(config.segmentFunctions ? ["segments"] : []), ...(config.shapeBoundary ? ["boundary"] : []), ...(config.coreExpansion ? ["expand"] : []), ...(config.predicateRuns ? ["runs"] : []), ...(config.rollingWindows ? ["rolling"] : [])],
          required: true,
          description:
            "Read-only operation. Use help with no other parameters to receive the complete contract.",
        },
        ...(config.numericRowFilters ? {where: {
          description: "Numeric filter on raw cat. Use one leaf or all leaves on the same row.",
          oneOf: [numericLeaf, {type: "object", additionalProperties: false, properties: {
            all: {type: "array", required: true, items: numericLeaf},
          }}],
        }} : {}),
        startMs: {
          oneOf: [{ type: "integer" }, { type: "string" }],
          description: "Inclusive lower bound: UTC datetime string (YYYY-MM-DD HH:MM:SS or ISO with Z), or epoch milliseconds. Omit for no lower bound.",
        },
        endMs: {
          oneOf: [{ type: "integer" }, { type: "string" }],
          description: "Inclusive upper bound in the same formats as startMs. Omit for no upper bound.",
        },
        measurement: {
          type: "string",
          description:
            "One FIELD measurement identifier; schema, count, stats, cat, and head only. Omit for all applicable columns.",
        },
        limit: {
          type: "integer",
          description:
            `Requested page size from 1 through 500; cat, head, and tail${config.segmentFunctions ? " and segments" : " only"}. Defaults to 200 for cat/head and 10 for tail.`,
        },
        offset: {
          type: "integer",
          description:
            `Number of rows to skip, starting at 0; cat and head${config.segmentFunctions ? " and segments" : " only"}. Omit for zero.`,
        },
        tagName: {
          type: "string",
          description:
            `TAG column identifier; cat and head${config.filteredStats ? ", plus stats," : ""} only. Supply tagOperator too.`,
        },
        tagOperator: {
          type: "string",
          enum: FS_TAG_OPERATORS,
          description:
            "TAG predicate operator. eq, neq, and regexp require tagValue; is-null and not-null forbid it.",
        },
        tagValue: {
          type: "string",
          description: "TAG predicate value for eq, neq, or regexp.",
        },
      };
  if (!sql && config.segmentFunctions) {
    parameters.detail = {type: "boolean", description: "Include core endpoints and observation count in segment results."};
    for (const key of ["refStartMs", "refEndMs"]) {
      parameters[key] = { ...parameters.startMs, description: "match: inclusive reference interval endpoint (UTC datetime or epoch milliseconds)." };
    }
    parameters.function = {type: "string", enum: ["variation","session","lag","min_by","max_by","periodicity","match"], description: "Window, adjacent-change, extremum, cycle-period or reference-window matching function."};
    parameters.direction = {type: "string", enum: ["rise","fall"], description: "Required by lag. Ranks positive rises or negative falls, strongest first."};
    parameters.form = {type: "string", enum: ["core","plateau","low_plateau","high_plateau"], description: "Variation: core (default), plateau (either direction), low_plateau/high_plateau (core below/above both flanking medians)."};
    parameters.delta = {type: "number", description: "Variation tolerance relative to each segment's first value."};
    parameters.gapMs = {type: "integer", description: "Session inactivity gap in milliseconds."};
  }
  if (!sql && config.coreExpansion) {
    if (config.progressiveExpansion) parameters.detail = { type: "boolean", description: config.segmentFunctions ? "Include diagnostic details for expand or segments." : "Expand only. Return core bounds, counts and stop reasons with the endpoints (default false)." };
    parameters.coreStartMs = { type: "integer", description: config.shapeBoundary ? "First observed core sample for expand or boundary, inclusive UTC epoch ms." : "Expand: first observed core sample, UTC epoch milliseconds (inclusive)." };
    parameters.coreEndMs = { type: "integer", description: config.shapeBoundary ? "Last observed core sample for expand or boundary, inclusive UTC epoch ms." : "Expand: last observed core sample, UTC epoch milliseconds (inclusive)." };
    for (const key of ["measurement", "startMs", "endMs", "tagName", "offset", "limit"]) {
      parameters[key].description += " Also supported by expand.";
    }
  }
  if (!sql && config.rollingWindows) {
    Object.assign(parameters, {
      widthMs: { type: "integer", description: "Duration of a complete rolling window in milliseconds; requires measurement, cadenceMs and metric." },
      cadenceMs: { type: "integer", description: `Sampling period in milliseconds.${config.samplingCadence ? " stats(timeline=cadence) measures observed spacing; cadenceMs sets the sliding grid." : ""} Windows contain widthMs/cadenceMs consecutive finite observations. Gaps break windows.` },
      strideSamples: { type: "integer", description: "Advance by this many samples within each continuous series; default 1." },
      metric: { type: "string", enum: ["avg", "range", "var_samp"], description: "Rolling statistic, returned with first_time, last_time and sample_count." },
      order: { type: "string", enum: ["time", "asc", "desc"], description: "Rolling result order: chronological (default), or rank per TAG tuple by score. Ties use earliest start." },
      top: { type: "integer", description: "For ranked rolling output only, keep 1..500 windows per entity (default 1)." },
    });
    for (const key of ["measurement", "startMs", "endMs", "tagName", "offset", "limit"]) {
      parameters[key].description += config.samplingCadence ? " Also supported by rolling and stats(timeline=cadence)." : " Also supported by rolling.";
    }
  }
  if (!sql && config.predicateRuns) {
    const runOrders = ["time_asc", "time_desc"];
    const runOrderHelp = "Runs: sort complete runs by first_time, time_asc (default) or time_desc, before offset and limit.";
    if (parameters.order) {
      parameters.order.enum.push(...runOrders);
      parameters.order.description += " " + runOrderHelp;
    } else {
      parameters.order = { type: "string", enum: runOrders, description: runOrderHelp };
    }
    parameters.neighbors = {
      type: "string", enum: ["predecessor", "successor", "both"],
      description: "Optional runs context: immediately adjacent same-entity observation before the run start or after its end. Returns time, value and scope (inside, outside, missing).",
    };
    parameters.op = {
      type: "string", enum: ["gt", "ge", "lt", "le", "eq", "ne"],
      description: "Numeric comparison for runs. Requires measurement and threshold.",
    };
    parameters.threshold = {
      type: "string", description: "Finite decimal threshold for runs. Returns each matching run in time order with first_time, last_time and sample_count. Accepts time bounds, TAG filters, limit and offset.",
    };
    for (const key of ["measurement", "startMs", "endMs", "tagName", "limit", "offset"]) {
      parameters[key].description += " Also supported by runs.";
    }
  }
  if (!sql && config.filteredStats) {
    if (config.structuredPages) {
      parameters.windows = {
        type: "array",
        items: { type: "array", items: { oneOf: [{ type: "integer" }, { type: "string" }] } },
        description: "stats only: 1..256 ordered inclusive [start,end] pairs (UTC datetime or epoch ms); replaces startMs/endMs. Use limit/offset to page window rows.",
      };
    }
    parameters.aggregates = {
      type: "array",
      items: { type: "string", enum: config.structuredPages ? [...FS_AGGREGATES, "first", "last"] : FS_AGGREGATES },
      description:
        "One or more controlled statistics to compute after applying filters; stats only. With windows, first and last are also available. Use min and max together for a range. min_at/max_at return the earliest sample time at that extreme (UTC epoch ms).",
    };
  }
  const candidatePages = !sql && config.filteredStats && config.structuredPages ? new CandidatePages() : null;
  const referenceHelp = "Nonempty rolling and stats.windows pages with a representable entity expose candidate_ref. Pass it as from to cat (samples) or stats (aggregates). positions are one-based rows on that page in requested order; omit to select all. stats.parts optionally divides each interval into equal-duration bins.";
  if (candidatePages) {
    parameters.from = { type: "string", description: "cat/stats: candidate_ref from a rolling or stats.windows page in this session. Reuses each row's field, TAG and time bounds." };
    parameters.positions = { type: "array", items: {type:"integer"}, description:"With from: distinct one-based row numbers in desired order; default all rows on the referenced page." };
    parameters.parts = {type:"integer", description:"stats with from: equal-duration subdivisions per selected interval, 1..256 (default 1); empty bins omit rows."};
  }
  const resultPages = !sql && config.structuredPages && booleanConfig(rawConfig, "indexedResults", false)
    ? new ResultPages() : null;
  if (resultPages) {
    const readResult = "cat(from=result_ref, offset?, limit?) reads a cached result slice. page_offsets index this response; source_page.next_offset continues the original query.";
    if (parameters.from) parameters.from.description += " " + readResult;
    else parameters.from = {type:"string", description:readResult};
  }
  const aggregateChoices = {
    stats: FS_AGGREGATES, explicit: parameters.aggregates?.items.enum, fixed: parameters.aggregates?.items.enum,
    sliding: parameters.metric?.enum, condition: ["sample_count"], variation: ["sample_count"], session: ["sample_count"],
  };
  const timelineStats = !sql && config.samplingCadence;
  if (timelineStats) {
    parameters.timeline = {type: "string", enum: ["cadence"],
      description: "stats only: measure observed timestamp spacing per entity for one measurement, optionally scoped by time and TAG."};
  }
  const windowKinds = [];
  if (!sql && config.structuredPages) {
    if (config.filteredStats) windowKinds.push("explicit", "fixed");
    if (config.rollingWindows) windowKinds.push("sliding");
    if (config.predicateRuns) windowKinds.push("condition");
    if (config.segmentFunctions) windowKinds.push("variation", "session");
  }
  const unified = windowKinds.length > 0 && booleanConfig(rawConfig, "unifiedWindows", true);
  if (!unified && !sql && config.segmentFunctions) {
    const spec = parameters.order ?? {type:"string", enum:[], description:""};
    parameters.order = {...spec, enum:[...new Set([...spec.enum, "asc", "desc"])],
      description:(spec.description + " Variation/session: duration_ms asc/desc (default desc).").trim()};
  }
  if (unified) {
    // The legacy profile still exposes the original enums for historical replay.
    parameters.command.enum = parameters.command.enum.filter(k => !["rolling", "runs", "boundary"].includes(k));
    if (config.coreExpansion) {
      parameters.reversalPolicy = {type: "string", enum: config.shapeBoundary ? ["stop", "bridge_short"] : ["stop"],
        description: "expand around a known core: stop at the first reversal (default)." +
          (config.shapeBoundary ? " bridge_short requires a new extreme within 3 steps and depth within the median of up to 5 recent absolute steps; scans up to 512 samples per side." : "")};
      parameters.flatEndpoint = {type: "string", enum: ["include", "exclude"],
        description: "expand: at an exterior tie keep the reached endpoint (include, default) or drop it (exclude). Both stop there and retain the core."};
    }
    if (parameters.form) parameters.form.description = "stats variation: core returns the detected samples; plateau adds strict flanks; low_plateau/high_plateau select cores below/above both flanking medians. See help for eligibility.";
    if (parameters.function) {
      parameters.function.enum = parameters.function.enum.filter(k => !["variation", "session"].includes(k))
        .map(k => k === "lag" ? "adjacent_change" : k);
      parameters.direction.description = "adjacent_change: rise ranks positive differences, fall ranks negative differences, strongest first.";
    }
    parameters.window = {type: "string", enum: windowKinds, description: "stats: choose one mode. Its help row lists compatible fields, aggregates and sortBy."};
    const binMetrics = parameters.aggregates?.items.enum ?? [];
    const metrics = new Set(binMetrics);
    const metricHelp = [];
    if (config.filteredStats) metricHelp.push(`fixed/explicit: one or more of ${binMetrics.join(", ")}; ordinary stats excludes first/last`);
    if (config.rollingWindows) {
      metricHelp.push(`sliding: exactly one of ${parameters.metric.enum.join(", ")}`);
      for (const metric of parameters.metric.enum) metrics.add(metric);
      delete parameters.metric;
    }
    if (config.predicateRuns || config.segmentFunctions) {
      metrics.add("sample_count");
      metricHelp.push(`${windowKinds.filter(k => ["condition", "variation", "session"].includes(k)).join("/")}: omit or [sample_count]`);
    }
    parameters.aggregates = {type: "array", items: {type: "string", enum: [...metrics]},
      description: metricHelp.join(". ")};
    parameters.sortBy = {type: "string", description: "fixed/explicit: selected statistic except first/last; sliding: selected aggregate; condition: first_time; variation/session: duration_ms asc/desc (default desc)."};
    parameters.order = {type: "string", enum: ["asc", "desc"], description: "Result order on sortBy; applies before pagination."};
    if (config.filteredStats || config.rollingWindows) {
      parameters.widthMs = {type: "integer", description: "Window width in milliseconds for fixed or sliding windows."};
    }
    parameters.top = {type: "integer", description: "stats window only: select 1..500 ranked results before paging. Per entity for sliding; global for fixed/explicit and ordered segments."};
    for (const key of ["coreStartMs", "coreEndMs"]) {
      if (parameters[key]) parameters[key] = {...parameters.startMs, description: "Inclusive observed core endpoint, UTC datetime or epoch ms."};
    }
    parameters.measurement.description = "FIELD identifier; window calculations bind one series per entity and field.";
    parameters.tagName.description = "TAG column filter for row reads and supported analyses. Requires tagOperator.";
    if (parameters.function) parameters.function.description = "iotdb_fs(command=segments): adjacent_change ranks adjacent sample pairs by signed change (candidate cores); min_by/max_by locate an extreme sample; periodicity ranks periods in samples; match ranks reference-window shape distances.";
    parameters.limit.description = "Maximum rows returned on this page; does not select the ranked candidate set.";
    parameters.offset.description = "Rows already consumed in this result order; use next_offset to resume.";
    if (parameters.op) parameters.op.description = "Condition window: comparison on the original sequence; false and NULL break the run.";
    if (parameters.threshold) parameters.threshold.description = "Condition window: finite decimal threshold.";
  }
  if (!sql && config.segmentFunctions) {
    parameters.limit.description += " For segments, 1..500 rows per page (default 1); resume at next_offset.";
  }
  let callCount = 0;
  const { defineTool } = await import(config.toolsModule);
  const makeTool = (inputParameters) =>
    defineTool({
      name: toolName,
      description: sql
        ? `Execute one read-only IoTDB table-dialect SQL statement restricted to database ${config.database}.`
        : `Read the fixed IoTDB filesystem object ${config.filesystemPath} through typed, read-only operations. The path and CSV output format are fixed. ${config.structuredPages ? `Data reads return bounded structured pages with next_offset.${config.compactPages ? " Time and numeric measurements use JSON numbers while TAG values remain strings." : ""}` : "Data reads return raw CSV text for the typed-interface ablation."}${config.filteredStats ? " Stats can apply typed time and TAG filters before controlled aggregation." : ""} Call help for complete command-specific parameter rules.`,
      parameters: inputParameters,
      output: {
        schema: {
          type: "object",
          additionalProperties: false,
          properties: {
            ok: { type: "boolean", required: true },
            resultKind: {
              type: "string",
              enum: ["text", "page"],
              required: true,
            },
            stdout: { type: "string", required: true },
            stderr: { type: "string", required: true },
            page: {
              oneOf: [
                {
                  type: "object",
                  additionalProperties: false,
                  properties: {
                    query: { type: "string" },
                    boundary_rule: { type: "string" },
                    field_meanings: { type: "array", items: { type: "string" } },
                    columns: {
                      type: "array",
                      items: { type: "string" },
                      required: true,
                    },
                    rows: {
                      type: "array",
                      items: {
                        type: "array",
                        items: {
                          oneOf: [
                            { type: "string" },
                            { type: "number" },
                            { type: "null" },
                          ],
                        },
                      },
                      required: true,
                    },
                    offset: { type: "integer", required: true },
                    limit: { type: "integer", required: true },
                    returned_rows: { type: "integer", required: true },
                    has_more: { type: "boolean", required: true },
                    next_offset: {
                      oneOf: [{ type: "integer" }, { type: "null" }],
                      required: true,
                    },
                    ...(config.samplingCadence ? { cadence_diagnostic: { type: "string" } } : {}),
                    ...(candidatePages ? {candidate_ref:{type:"string"}} : {}),
                    empty_reason: { type: "string" },
                    time_bounds_utc: { type: "string" },
                    ranking: { type: "string" },
                    ...(config.progressiveExpansion ? { status: { type: "string", enum: ["no_matching_core"] } } : {}),
                    null_value: { oneOf: [{ type: "string" }, { type: "null" }], required: true },
                  },
                },
                { type: "null" },
              ],
              required: true,
            },
            exitCode: { type: "integer", required: true },
            errorKind: {
              oneOf: [{ type: "string" }, { type: "null" }],
              required: true,
            },
            timedOut: { type: "boolean", required: true },
            truncated: { type: "boolean", required: true },
            stdoutBytes: { type: "integer", required: true },
            stderrBytes: { type: "integer", required: true },
            cliProcessMs: { type: "number", required: true },
          },
        },
        render: (args, value) => {
          if (value.resultKind === "page") {
            const { rows, ...header } = value.page;
            let text = JSON.stringify({ type: "page", ...header, rows });
            if (config.compactPages && args.command === "cat" && args.from === undefined) {
              const regular = regularCatPage(args, value.page);
              if (regular) {
                const compact = JSON.stringify(regular);
                if (Buffer.byteLength(compact) < Buffer.byteLength(text)) text = compact;
              }
            }
            if (args.where) text = JSON.stringify({...JSON.parse(text), where: args.where});
            if (resultPages && Buffer.byteLength(text) > INDEX_THRESHOLD)
              text = resultPages.index(text, value.page, false);
            return [{ type: "text", text }];
          }
          let text = value.stdout;
          if (value.stderr.length > 0) {
            text += `${text.endsWith("\n") || text.length === 0 ? "" : "\n"}[stderr]\n${value.stderr}`;
          }
          if (value.truncated) {
            text += `${text.endsWith("\n") ? "" : "\n"}[output truncated; full output retained by benchmark]`;
          }
          text = text || "(no output)";
          return [
            {
              type: "text",
              text: resultPages && Buffer.byteLength(text) > INDEX_THRESHOLD
                ? resultPages.index(text, null, value.truncated)
                : config.structuredPages ? boundedText(text) : text,
            },
          ];
        },
        presentationMeta: (_args, value) => ({
          interface: config.arm,
          cliProcessMs: value.cliProcessMs,
          stdoutBytes: value.stdoutBytes,
          stderrBytes: value.stderrBytes,
          truncated: value.truncated,
          resultKind: value.resultKind,
          returnedRows: value.page?.returned_rows ?? null,
          nextOffset: value.page?.next_offset ?? null,
        }),
      },
      timeoutMs: (config.timeoutSeconds + 5) * 1000,
      async execute(args, exec) {
        callCount += 1;
        if (sql && callCount > 1) {
          throw new Error("the SQL baseline permits exactly one tool call");
        }
        const request = {
          arm: config.arm,
          database: config.database,
          executable: config.executable,
          outputRoot: config.outputRoot,
          callId: String(exec.callId),
          timeoutSeconds: config.timeoutSeconds,
          ...(sql
            ? { command: args.sql }
            : {
                filesystemPath: config.filesystemPath,
                structuredPages: config.structuredPages,
                compactPages: config.compactPages,
                filteredStats: config.filteredStats,
                ...(config.numericRowFilters ? {numericRowFilters:true} : {}),
                ...(config.samplingCadence ? { samplingCadence: true } : {}),
                ...(config.rollingWindows ? { rollingWindows: true } : {}),
                ...(config.progressiveExpansion ? { progressiveExpansion: true } : {}),
                ...(config.segmentFunctions ? { segmentFunctions: true, segmentRouting: config.segmentRouting } : {}),
                ...(config.shapeBoundary ? { shapeBoundary: true } : {}),
                ...(config.coreExpansion ? { coreExpansion: true } : {}),
                ...(config.predicateRuns ? { predicateRuns: true } : {}),
                ...(unified ? {unifiedWindows: true} : {}),
                parameters: args,
              }),
        };
        if (args.where !== undefined && (!config.numericRowFilters || args.command !== "cat" || args.from !== undefined))
          throw fsError("unsupported_parameter", "validate", "where requires a raw cat request with numeric row filtering enabled.");
        if (resultPages && typeof args.from === "string" && args.from.startsWith("r_")) {
          return resultPages.read(args);
        }
        if (resultPages && !candidatePages && args.from !== undefined)
          throw fsError("resource_not_found", "result_ref", "Expected a result_ref from this session.");
        if (candidatePages && args.from !== undefined) {
          const deadline = Date.now() + config.timeoutSeconds * 1000;
          const value = await candidatePages.read(args, (parameters, n) => {
            const remaining = (deadline - Date.now()) / 1000;
            if (remaining <= 0 || exec.signal.aborted) throw fsError("tool_timeout", "candidate_read", "Candidate read reached the session deadline or was aborted.");
            return run({...request, parameters, callId:request.callId + "-" + n, timeoutSeconds:remaining}, config, exec.signal);
          });
          if (unified && !value.page.returned_rows) {
            value.page.empty_reason = args.offset ? "offset_past_end" : "no_matching_rows";
          }
          return value;
        }
        if (args.positions !== undefined || args.parts !== undefined) throw fsError("missing_parameter", "candidate_ref", `${["positions", "parts"].filter(k => args[k] !== undefined).join(", ")} requires from (the candidate_ref on a returned page).`);
        const response = await run(
          request,
          config,
          exec.signal,
        );
        if (candidatePages) {
          candidatePages.attach(args, response.page);
          if (args.command === "help") response.stdout += "\n" + referenceHelp + "\n";
        }
        if (config.numericRowFilters && args.command === "help")
          response.stdout += "\nRaw cat accepts where={field,op,values} or {all:[leaf,...]}. All comparisons apply to the same row before projection and paging. Use one finite number for eq/ne/gt/ge/lt/le, or 1..64 for in.\n";
        if (resultPages && args.command === "help")
          response.stdout += "\nLong results include page_offsets and a result_ref. Use cat(from=result_ref, offset=page_offset) to read cached rows or text; source_page.next_offset continues the original query.\n";
        const { artifactDirectory: _artifactDirectory, ...modelValue } = response;
        return modelValue;
      },
    });
  const tool = makeTool(parameters);
  const aliases = [...(unified && config.shapeBoundary ? ["boundary"] : []), ...(timelineStats ? ["cadence"] : [])];
  const lagTool = unified && config.segmentFunctions
    ? makeTool({...parameters, function: {...parameters.function, enum: ["lag"]}}) : null;
  const compatibilityTool = aliases.length
    ? makeTool({...parameters, command: {...parameters.command, enum: aliases}})
    : null;
  ctx.tools.register(sql ? tool : {
    ...tool,
    async execute(args, exec) {
      try {
        const target = lagTool && args?.command === "segments" && args.function === "lag"
          ? lagTool : aliases.includes(args?.command) ? compatibilityTool : tool;
        return await target.execute(args, exec);
      } catch (error) {
        if (error?.name !== "ToolArgsError") throw error;
        // dsh validates the flat public schema before the FS contract can run.
        const record = args && typeof args === "object" && !Array.isArray(args);
        const unknownKeys = record ? Object.keys(args).filter(k => !Object.hasOwn(parameters, k)) : [];
        const names = args?.aggregates;
        const unknownNames = Array.isArray(names) && parameters.aggregates?.items?.enum
          ? names.filter(v => typeof v === "string" && !parameters.aggregates.items.enum.includes(v)) : [];
        const unknownCommand = typeof args?.command === "string" && !parameters.command.enum.includes(args.command);
        const unknownMode = typeof args?.window === "string" && parameters.window && !parameters.window.enum.includes(args.window);
        const kind = unknownKeys.length || unknownNames.length || unknownCommand || unknownMode ? "unsupported_parameter"
          : record && !Object.hasOwn(args, "command") ? "missing_parameter" : "invalid_parameter";
        const mode = args?.window ?? (args?.windows !== undefined || args?.from !== undefined ? "explicit" : "stats");
        let reasons = error.violations ?? [error.message];
        if (unknownNames.length && args?.command === "stats" && Object.hasOwn(aggregateChoices, mode) && aggregateChoices[mode]) {
          // The flat enum in dsh's error spans modes. Give only choices valid for this operation.
          reasons = [`${mode}.aggregates unsupported: ${unknownNames.join(", ")}. Available: ${aggregateChoices[mode].join(", ")}.`,
            ...reasons.filter(v => !/^"aggregates\[\d+\]" must be one of /.test(v))];
        }
        throw fsError(kind, "schema", reasons.join("; "), args?.command);
      }
    },
  });
}
