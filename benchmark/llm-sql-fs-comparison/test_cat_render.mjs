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
