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

import assert from "node:assert/strict";
import test from "node:test";
import {mkdtemp, readdir, rm, writeFile} from "node:fs/promises";
import {tmpdir} from "node:os";
import {join} from "node:path";
import {fileURLToPath} from "node:url";
import { apply } from "./dsh-controlled-tool/index.js";

async function renderer(compactPages = true) {
  let tool;
  await apply({ tools: { register(value) { tool = value; } } }, {
    arm: "filesystem", database: "dev", filesystemPath: "/dev/raw.csv", compactPages,
    python: "python3", runner: "runner", executable: "iotdb", outputRoot: "/tmp",
    toolsModule: "data:text/javascript,export const defineTool = options => options",
  });
  return (page, args = { command: "cat" }) =>
    JSON.parse(tool.output.render(args, { resultKind: "page", page })[0].text);
}

function example() {
  const rows = Array.from({ length: 96 }, (_, i) => [
    1546300800000 + 900000 * i, "007", i === 7 ? null : String(i),
  ]);
  return { columns: ["time", "station", "reading"], rows, returned_rows: 96,
    offset: 100, limit: 96, has_more: true, next_offset: 196, null_value: null };
}

function restore(p) {
  return Array.from({ length: p.returned_rows }, (_, i) => p.columns.map(k => {
    if (k === "time") return p.start_ms + i * p.step_ms;
    return k === p.value_column ? p.values[i] : p.fixed[k];
  }));
}

test("ordinary compact cat factors a regular page without changing samples or its cursor", async () => {
  const render = await renderer();
  const p = example(), regular = render(p);
  assert.equal(regular.layout, "regular_samples");
  assert.equal(regular.fixed.station, "007");
  assert.equal(regular.first_utc, "2019-01-01T00:00:00.000Z");
  assert.equal(regular.last_utc, "2019-01-01T23:45:00.000Z");
  assert.equal(regular.next_offset, 196);
  assert.deepEqual(restore(regular), p.rows);
  for (const row of p.rows) row[2] = null;
  assert.deepEqual(restore(render(p)), p.rows);
});

test("gaps, repeated times, multiple varying columns and small pages keep their rows", async () => {
  const render = await renderer();
  for (const modify of [
    p => { p.rows[10][0]++; },
    p => { p.rows[2][0] = p.rows[1][0]; },
    p => { p.rows[3][1] = "008"; },
    p => { p.rows = p.rows.slice(0, 2); p.returned_rows = 2; },
    p => { for (const [i,row] of p.rows.entries()) row[0] = 2 ** 54 + i * 4; },
  ]) {
    const p = example(); modify(p);
    assert.deepEqual(render(p), { type: "page", ...p });
  }
});

test("reference reads, other commands and standard pages retain their rendered contract", async () => {
  const p = example(), render = await renderer(), standard = await renderer(false);
  for (const args of [{command:"cat",from:"p_sample"}, {command:"head"}, {command:"tail"}]) {
    assert.deepEqual(render(p,args), {type:"page", ...p});
  }
  assert.deepEqual(standard(p), {type:"page", ...p});
});

test("window profiles expose enabled stats modes and preserve the legacy command schema", async () => {
  async function parameters(flags) {
    let tool;
    await apply({tools: {register(value) { tool = value; }}}, {
      arm: "filesystem", database: "dev", filesystemPath: "/dev/raw.csv",
      python: "python3", runner: "runner", executable: "iotdb", outputRoot: "/tmp",
      toolsModule: "data:text/javascript,export const defineTool = options => options",
      ...flags,
    });
    return tool.parameters;
  }
  const features = {filteredStats: true, predicateRuns: true, rollingWindows: true, segmentFunctions: true};
  const all = await parameters(features);
  assert.equal(all.where, undefined);
  const withRows = await parameters({...features, numericRowFilters:true});
  assert.deepEqual(withRows.where.oneOf[0], withRows.where.oneOf[1].properties.all.items);
  assert.deepEqual(all.window.enum, ["explicit", "fixed", "sliding", "condition", "variation", "session"]);
  assert(!all.command.enum.includes("rolling") && !all.command.enum.includes("runs"));
  assert(!all.metric && !all.function.enum.includes("variation") && all.function.enum.includes("match"));
  assert.deepEqual(all.order.enum, ["asc", "desc"]);
  assert.match(all.aggregates.description, /fixed\/explicit: one or more of count.*first, last/);
  assert.match(all.aggregates.description, /sliding: exactly one of avg, range, var_samp/);
  const shape = await parameters({...features, coreExpansion: true, shapeBoundary: true});
  assert(shape.command.enum.includes("expand") && !shape.command.enum.includes("boundary"));
  assert.deepEqual(shape.reversalPolicy.enum, ["stop", "bridge_short"]);
  assert.deepEqual(shape.flatEndpoint.enum, ["include", "exclude"]);
  const strict = await parameters({...features, coreExpansion: true});
  assert.deepEqual(strict.reversalPolicy.enum, ["stop"]);
  const legacy = await parameters({...features, coreExpansion: true, shapeBoundary: true, unifiedWindows: false});
  assert(legacy.command.enum.includes("boundary") && !legacy.reversalPolicy);
  assert(!legacy.window && legacy.metric && legacy.command.enum.includes("runs"));
  const predicate = await parameters({predicateRuns: true});
  assert.deepEqual(predicate.window.enum, ["condition"]);
  assert.equal(predicate.aggregates.description, "condition: omit or [sample_count]");
});

async function pageTool(flags = {}) {
  let tool;
  await apply({tools:{register(value) { tool = value; }}}, {
    arm:"filesystem", database:"dev", filesystemPath:"/dev/raw.csv",
    indexedResults:true, runner:"not-an-executable", executable:"not-an-executable", python:"not-an-executable",
    outputRoot:"/tmp", toolsModule:"data:text/javascript,export const defineTool = options => options",
    ...flags,
  });
  return tool;
}

async function readSlice(tool, args) {
  const v = await tool.execute(args, {callId:"cached-read", signal:new AbortController().signal});
  assert.equal(v.cliProcessMs, 0);
  return JSON.parse(tool.output.render(args, v)[0].text);
}

test("long ranked pages keep native cursor, row order and references when read out of order", async () => {
  const tool = await pageTool({filteredStats:true});
  const rows = Array.from({length:180}, (_, i) => [i+1, 599-i, "x".repeat(98), i ? null : "0042"]);
  const page = {columns:["position","window_index","field","tag.id"],rows,offset:21,limit:200,
    returned_rows:rows.length,has_more:true,next_offset:201,candidate_ref:"p_existing",ranking:"test order",null_value:null};
  const args = {command:"stats",window:"fixed"};
  const render = () => tool.output.render(args,{resultKind:"page",page})[0].text;
  const first = JSON.parse(render());
  assert.equal(render(), JSON.stringify(first));
  assert(first.page_offsets.length > 1);
  assert.deepEqual(first.index_keys.first_last_by_page[0], [599,600-first.returned_count]);
  assert.equal(first.source_page.candidate_ref, "p_existing");
  assert.equal(first.source_page.next_offset,201);
  assert.equal(first.source_page.ranking,"test order");
  const parts = [];
  for (const offset of [...first.page_offsets].reverse()) {
    const part = await readSlice(tool, {command:"cat",from:first.result_ref,offset});
    assert(Buffer.byteLength(JSON.stringify(part)) <= 8192);
    parts.unshift(part.rows);
  }
  assert.deepEqual(parts.flat(),rows);
  assert.deepEqual((await readSlice(tool,{...first.read_next,offset:7,limit:1})).rows,[rows[7]]);
  assert.equal((await readSlice(tool,{...first.read_next,offset:rows.length})).next_offset,null);
  await assert.rejects(readSlice(tool,{...first.read_next,positions:[1]}),/Use cat/);
  await assert.rejects(readSlice(tool,{...first.read_next,offset:rows.length+1}),/offset/);
  await assert.rejects(readSlice(await pageTool(),first.read_next),/Unknown or expired/);
});

test("text fragments and wide structured rows can be reconstructed exactly", async () => {
  const tool = await pageTool();
  const text = '长🙂"\n'.repeat(1200) + "单".repeat(6600) + '\r\n\n';
  for (const [args,value] of [
    [{command:"schema"},{resultKind:"text",stdout:text,stderr:"",truncated:false}],
    [{command:"tail"},{resultKind:"page",page:{columns:["v"],rows:[[text]],offset:0,limit:1,
      returned_rows:1,has_more:false,next_offset:null,null_value:null}}],
  ]) {
    let part = JSON.parse(tool.output.render(args,value)[0].text);
    assert.equal(part.unit,"text_fragment");
    let restored = part.text;
    while (part.read_next) {
      part = await readSlice(tool,part.read_next);
      assert(Buffer.byteLength(JSON.stringify(part)) <= 8192);
      restored += part.text;
    }
    if (value.page) assert.deepEqual(JSON.parse(restored).rows,value.page.rows);
    else assert.equal(restored,text);
  }
  const partial = {resultKind:"text",stdout:text,stderr:"",truncated:true};
  assert(JSON.parse(tool.output.render({command:"schema"},partial)[0].text).source_truncated);
  const raw = await pageTool({structuredPages:false});
  assert.equal(raw.output.render({command:"schema"},{...partial,truncated:false})[0].text,text);
  const sql = await pageTool({arm:"sql"});
  assert.equal(sql.output.render({sql:"SHOW TABLES"},{...partial,truncated:false})[0].text,text);
});

test("registered FS entry executes the source once and serves every indexed slice from its session", async () => {
  const dir = await mkdtemp(join(tmpdir(),"fs-index-"));
  try {
    const cli = join(dir,"samples.py"), output = join(dir,"calls");
    await writeFile(cli, '#!/usr/bin/env python3\nprint("time,channel_id,value")\nfor i in range(201): print(f"{1000+i},sensor-{i:03d}-' + "a".repeat(80) + ',{i}")\n', {mode:0o700});
    const tool = await pageTool({executable:cli,python:"python3",outputRoot:output,
      runner:fileURLToPath(new URL("./dsh_tool_runner.py",import.meta.url))});
    const args = {command:"cat",limit:200};
    const value = await tool.execute(args,{callId:"source",signal:new AbortController().signal});
    const first = JSON.parse(tool.output.render(args,value)[0].text);
    assert.equal(first.source_page.next_offset,200);
    assert.equal(first.count_in_ref,200);
    const rows = [...first.rows];
    let next = first.read_next;
    while (next) {
      const page = await readSlice(tool,next);
      rows.push(...page.rows);
      next = page.read_next;
    }
    assert.deepEqual(rows,value.page.rows);
    assert.equal((await readdir(output)).length,1);
  } finally {
    await rm(dir,{recursive:true,force:true});
  }
});

test("default structured FS retains a full source page and omits result_ref instructions", async () => {
  const tool = await pageTool({indexedResults:undefined, filteredStats:true});
  const rows = Array.from({length:120}, (_, i) => [i,"a".repeat(80)]);
  const page = {columns:["window_index","field"],rows,offset:0,limit:120,returned_rows:120,
    has_more:true,next_offset:120,null_value:null};
  assert(Buffer.byteLength(JSON.stringify(page)) > 8192);
  assert.deepEqual(JSON.parse(tool.output.render({command:"stats",window:"fixed"},{resultKind:"page",page})[0].text),
    {type:"page",...page});
  assert(!tool.parameters.from.description.includes("result_ref"));
});
