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

import { randomBytes } from "node:crypto";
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

// Page positions bind the displayed row to its original field, entity and inclusive interval.
class CandidatePages {
  pages = new Map();

  attach(args, page) {
    const rolling = args.command === "rolling";
    if (!page?.rows.length || !(rolling || (args.command === "stats" && args.windows))) return;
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
    if (!(stats || args.command === "cat") || Object.keys(args).some(k => !keys.includes(k)))
      throw Error("from binds the field, time and TAG. Use cat or stats with positions, offset and limit; stats also accepts aggregates and parts.");
    const source = this.pages.get(args.from);
    if (!source) throw Error("Unknown candidate_ref in this session.");
    const positions = args.positions ?? source.map((_, i) => i + 1);
    if (!Array.isArray(positions) || !positions.length || positions.length !== new Set(positions).size ||
        positions.some(i => !Number.isInteger(i) || i < 1 || i > source.length))
      throw Error("positions must be distinct one-based row numbers on the referenced page.");
    const {offset = 0, limit = 200, parts = 1} = args;
    if (!Number.isSafeInteger(offset) || offset < 0 || !Number.isInteger(limit) || limit < 1 || limit > 500 ||
        !Number.isInteger(parts) || parts < 1 || parts > 256)
      throw Error("Require offset >= 0, limit 1..500 and parts 1..256.");
    const entries = positions.map(pos => ({...source[pos - 1], pos}));
    if (entries.some(e => e.hi - e.lo + 1 < parts)) throw Error("Selected interval is shorter than parts in milliseconds.");
    const page = {columns: [], rows: [], offset, limit, null_value: null, returned_rows: 0,
      has_more: false, next_offset: null};
    let skip = offset;
    let bytes = 0;
    let duration = 0, stdoutBytes = 0, stderrBytes = 0, calls = 0;
    async function fetch(params) {
      const value = await runChild(params, ++calls);
      duration += value.cliProcessMs; stdoutBytes += value.stdoutBytes; stderrBytes += value.stderrBytes;
      if (value.resultKind !== "page" || value.timedOut) throw Error("Incomplete candidate read.");
      page.null_value = value.page.null_value;
      return value.page;
    }
    function append(row) {
      if (skip) { skip--; return true; }
      const n = Buffer.byteLength(JSON.stringify(row)) + 1;
      if (page.rows.length === limit || bytes + n + Buffer.byteLength(JSON.stringify(page.columns)) + 512 > MAX_MODEL_OUTPUT_BYTES) {
        if (!page.rows.length) throw Error("Candidate row exceeds output budget.");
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
            if (!batch[row[ix]]) throw Error("Invalid backend window index.");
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
          if (t < 0 || v < 0) throw Error("Expected time and selected field in cat result.");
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
    child.once("error", reject);
    child.once("close", (code, childSignal) => {
      signal.removeEventListener("abort", abort);
      const err = Buffer.concat(stderr).toString("utf8");
      if (stdoutBytes > cap || stderrBytes > cap) {
        reject(new Error("controlled runner output exceeded 1 MiB"));
        return;
      }
      if (code !== 0) {
        reject(
          new Error(
            `controlled runner exited with ${code ?? childSignal ?? "unknown"}: ${err}`,
          ),
        );
        return;
      }
      let response;
      try {
        response = JSON.parse(Buffer.concat(stdout).toString("utf8"));
      } catch {
        reject(new Error(`controlled runner returned invalid JSON: ${err}`));
        return;
      }
      if (response?.ok !== true) {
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
          enum: [...FS_COMMANDS, ...(config.segmentFunctions ? ["segments"] : []), ...(config.shapeBoundary ? ["boundary"] : []), ...(config.coreExpansion ? ["expand"] : []), ...(config.predicateRuns ? ["runs"] : []), ...(config.rollingWindows ? ["rolling"] : []), ...(config.samplingCadence ? ["cadence"] : [])],
          required: true,
          description:
            "Read-only operation. Use help with no other parameters to receive the complete contract.",
        },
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
            "Requested page size from 1 through 500; cat, head, and tail only. Defaults to 200 for cat/head and 10 for tail.",
        },
        offset: {
          type: "integer",
          description:
            "Number of rows to skip, starting at 0; cat and head only. Omit for zero.",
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
    parameters.form = {type: "string", enum: ["core","plateau","low_plateau"], description: "Variation interval form; defaults to core."};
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
      cadenceMs: { type: "integer", description: `Sampling period in milliseconds.${config.samplingCadence ? " The cadence command measures it per entity within the requested scope." : ""} Windows contain widthMs/cadenceMs consecutive finite observations. Gaps break windows.` },
      strideSamples: { type: "integer", description: "Advance by this many samples within each continuous series; default 1." },
      metric: { type: "string", enum: ["avg", "range", "var_samp"], description: "Rolling statistic, returned with first_time, last_time and sample_count." },
      order: { type: "string", enum: ["time", "asc", "desc"], description: "Rolling result order: chronological (default), or rank per TAG tuple by score. Ties use earliest start." },
      top: { type: "integer", description: "For ranked rolling output only, keep 1..500 windows per entity (default 1)." },
    });
    for (const key of ["measurement", "startMs", "endMs", "tagName", "offset", "limit"]) {
      parameters[key].description += config.samplingCadence ? " Also supported by rolling and cadence." : " Also supported by rolling.";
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
  let callCount = 0;
  const { defineTool } = await import(config.toolsModule);
  ctx.tools.register(
    defineTool({
      name: toolName,
      description: sql
        ? `Execute one read-only IoTDB table-dialect SQL statement restricted to database ${config.database}.`
        : `Read the fixed IoTDB filesystem object ${config.filesystemPath} through typed, read-only operations. The path and CSV output format are fixed. ${config.structuredPages ? `Data reads return bounded structured pages with next_offset.${config.compactPages ? " Time and numeric measurements use JSON numbers while TAG values remain strings." : ""}` : "Data reads return raw CSV text for the typed-interface ablation."}${config.filteredStats ? " Stats can apply typed time and TAG filters before controlled aggregation." : ""} Call help for complete command-specific parameter rules.`,
      parameters,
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
              text: config.structuredPages ? boundedText(text) : text,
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
                ...(config.samplingCadence ? { samplingCadence: true } : {}),
                ...(config.rollingWindows ? { rollingWindows: true } : {}),
                ...(config.progressiveExpansion ? { progressiveExpansion: true } : {}),
                ...(config.segmentFunctions ? { segmentFunctions: true, segmentRouting: config.segmentRouting } : {}),
                ...(config.shapeBoundary ? { shapeBoundary: true } : {}),
                ...(config.coreExpansion ? { coreExpansion: true } : {}),
                ...(config.predicateRuns ? { predicateRuns: true } : {}),
                parameters: args,
              }),
        };
        if (candidatePages && args.from !== undefined) {
          const deadline = Date.now() + config.timeoutSeconds * 1000;
          return candidatePages.read(args, (parameters, n) => {
            const remaining = (deadline - Date.now()) / 1000;
            if (remaining <= 0 || exec.signal.aborted) throw Error("Candidate read timed out.");
            return run({...request, parameters, callId:request.callId + "-" + n, timeoutSeconds:remaining}, config, exec.signal);
          });
        }
        if (args.positions !== undefined || args.parts !== undefined) throw Error("positions and parts require from.");
        const response = await run(
          request,
          config,
          exec.signal,
        );
        if (candidatePages) {
          candidatePages.attach(args, response.page);
          if (args.command === "help") response.stdout += "\n" + referenceHelp + "\n";
        }
        const { artifactDirectory: _artifactDirectory, ...modelValue } = response;
        return modelValue;
      },
    }),
  );
}
