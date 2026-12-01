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

import { randomUUID } from "node:crypto";

export const name = "iotdb-fs-session-entry";
export const inject = ["sessions"];

// Only the opening decision is deterministic. DSH executes and persists the
// tool itself so its real response, failures and cost follow the usual path.
async function* openFilesystem() {
  const id = "fs_entry_" + randomUUID();
  const name = "iotdb_fs";
  const args = JSON.stringify({ command: "help" });
  // DeepSeek thinking mode requires reasoning_content on tool-call history.
  // Its DSH serializer omits empty strings. A single space carries no guidance.
  yield { type: "block-start", index: 0, blockType: "reasoning" };
  yield { type: "reasoning-delta", index: 0, text: " " };
  yield { type: "block-end", index: 0, block: { type: "reasoning", text: " " } };
  yield { type: "block-start", index: 1, blockType: "tool-call" };
  yield { type: "tool-call-delta", index: 1, id, name, argumentsDelta: args };
  yield { type: "block-end", index: 1, block: { type: "tool-call", id, name, arguments: args } };
  yield { type: "finish", reason: { kind: "tool-calls" } };
}

export function apply(ctx) {
  ctx.on("llm/stream", (request, next) => {
    if (request.purpose || !request.sessionId || request.tools?.length !== 1 ||
        request.tools[0].name !== "iotdb_fs") return next();
    if (request.messages.some(message => message.role === "assistant" || message.role === "tool")) {
      return next();
    }
    const session = ctx.sessions.get(request.sessionId);
    if (!session || session.snapshotEvents().some(event => event.type === "assistant/message")) {
      return next();
    }
    return openFilesystem();
  }, { global: true, prepend: true });
}
