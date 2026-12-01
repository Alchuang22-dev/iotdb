/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
// Run against two prepared development trials. No student model or gold answer is used.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtemp, readFile, mkdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

const [sqlTrial, hybridTrial] = process.argv.slice(2);
const temp = await mkdtemp(join(tmpdir(), 'bounded-probe-'));
const digest = value => createHash('sha256').update(value).digest('hex');
const reports = [];
try {
  for (const [i, trial] of [sqlTrial, hybridTrial].entries()) {
    const yaml = await readFile(join(trial, 'tools.patch.yml'), 'utf8');
    const plugin = JSON.parse(yaml.match(/^    - id: fsview-bounded-tools\n      name: (.+)$/m)[1]);
    const config = JSON.parse(yaml.match(/^      config: (\{.+\})$/m)[1]);
    const { apply } = await import(pathToFileURL(plugin));
    const cfg = JSON.parse(await readFile(config.configPath));
    cfg.output = join(temp, String(i));
    await mkdir(cfg.output);
    const { writeFile } = await import('node:fs/promises');
    const configPath = join(cfg.output, 'cfg.json');
    await writeFile(configPath, JSON.stringify(cfg));
    const tools = new Map();
    await apply({ tools: { register(t) { tools.set(t.name, t); } } },
      { ...config, configPath, toolBudget: 3 });
    const names = [...tools.keys()];
    assert.deepEqual(names, i ? ['dataset_context', 'iotdb_sql', 'iotdb_fs'] : ['dataset_context', 'iotdb_sql']);
    const call = async (id, name, args) => tools.get(name).execute(args,
      { callId: String(id), signal: new AbortController().signal });
    const ctx = await call(1, 'dataset_context', { pointer: '/database', limit: 2 });
    if (i) await call(2, 'iotdb_fs', { command: 'help' });
    else await call(2, 'dataset_context', { query: 'xyz_unmatched' });
    const sql = await call(3, 'iotdb_sql', { statements: ['SHOW VERSION', 'SHOW VERSION'] });
    const replies = JSON.parse(sql.content).results;
    assert.equal(replies.length, 2);
    assert.ok(replies.every(r => !r.is_error && r.stdout?.includes('Version')));
    await assert.rejects(call(4, 'iotdb_sql', { statements: ['SHOW VERSION'] }), /Shared tool budget exhausted/);
    reports.push({
      menu: names, shared_budget_checked: true, batch_successes: replies.length,
      prompt: digest(await readFile(join(trial, 'prompt.txt'))),
      sql_schema: digest(JSON.stringify(tools.get('iotdb_sql').parameters)),
      context_schema: digest(JSON.stringify(tools.get('dataset_context').parameters)),
      context_content: digest(ctx.content),
      sql_rows: digest(JSON.stringify(replies.map(r => r.stdout.split('\n').filter(l => l.startsWith('|'))))),
    });
  }
  for (const k of ['prompt','sql_schema','context_schema','context_content','sql_rows']) {
    assert.equal(reports[0][k], reports[1][k], k);
  }
  console.log(JSON.stringify(reports, null, 2));
} finally {
  await rm(temp, {recursive:true, force:true});
}
