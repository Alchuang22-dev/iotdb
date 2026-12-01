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
// Both conditions use the same two tool definitions and the same SQL executor.
import { createHash } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { apply as registerSql } from './discovery-tools.mjs';

export const name = 'fsview-bounded-tools';
export const inject = ['tools'];

export async function apply(ctx, config) {
  let attempts = 0;
  const limit = config.toolBudget;
  if (!Number.isInteger(limit) || limit < 1) throw new Error('Positive tool budget required');

  function registry(allow) {
    return { tools: { register(tool) {
      if (!allow.includes(tool.name)) return;
      ctx.tools.register({ ...tool, async execute(args, exec) {
        if (++attempts > limit) throw new Error('Shared tool budget exhausted');
        const result = await tool.execute(args, exec);
        if (!config.receiptSubmission || result.isError || tool.name === 'dataset_context') return result;
        const payload = JSON.parse(result.content);
        if (!Array.isArray(payload.results) && !Array.isArray(payload.rows)) return result;
        const receipt_id = createHash('sha256').update(String(exec.callId)).digest('hex').slice(0, 20);
        return { ...result, content: JSON.stringify({ receipt_id, ...payload }) };
      } });
    } } };
  }

  await registerSql(registry(['dataset_context', 'iotdb_sql']), {
    ...config, multiStatement: true, runner: fileURLToPath(new URL('./tool_runner.py', import.meta.url)),
  });
  if (config.includeFs) {
    const fs = await import('./fs-discovery-tools.mjs');
    await fs.apply(registry(['iotdb_fs']), {
      ...config, hybrid: true, runner: fileURLToPath(new URL('./fs_tool_runner.py', import.meta.url)),
    });
  }
}
