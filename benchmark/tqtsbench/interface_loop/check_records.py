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

"""Evaluator-owned contract for bounded automatic context records in the E2 hybrid interface."""

import json
from pathlib import Path
import subprocess
import sys
import tempfile

# Use the plugin's own register, execute functions. Only the registry is stubbed.
PROBE = """
import { pathToFileURL } from 'node:url';
const [source, python, config, cases] = process.argv.slice(1);
const plugin = await import(pathToFileURL(source + '/fs-discovery-tools.mjs'));
const tools = [];
await plugin.apply({tools: {register: t => tools.push(t)}}, {
  toolsModule: 'data:text/javascript,export const defineTool = t => t',
  features: ['temporal','extreme','grid','reduce'], hybrid: true,
  runner: source + '/fs_tool_runner.py', configPath: config, python
});
const schema = JSON.parse(JSON.stringify(tools));
const tool = tools.find(t => t.name === 'dataset_context');
const replies = {};
for (const [id, args] of Object.entries(JSON.parse(cases))) {
  try {
    const result = await tool.execute(args, {callId:id, signal:new AbortController().signal});
    replies[id] = {ok:true, body:JSON.parse(result.content)};
  } catch(e) {
    replies[id] = {ok:false, error:e.message};
  }
}
console.log(JSON.stringify({schema, replies}));
"""

CASES = {
    "eligible": {"query": "azurite"},
    "explicit_entries": {"query": "azurite", "view": "entries"},
    "explicit_records": {"query": "azurite", "view": "records"},
    "pointer_scope": {"query": "azurite", "view": "records", "pointer": "/channels/0"},
    "pagination": {"query": "azurite", "limit": 1},
    "continuation": {"query": "azurite", "limit": 1, "offset": 1},
    "empty_query": {}, "no_match": {"query": "absent_xyz"},
    "no_new_field": {"query": "lone_literal"},
    "wide": {"query": "broad_marker"}, "many_owners": {"query": "common_marker"},
    "invalid_view": {"view": "invalid"}, "invalid_limit": {"limit": 0},
}


def probe(source, root):
    root.mkdir()
    context = root / "context.json"
    context.write_text(json.dumps({
        "channels": [{"description": "azurite", "name": n, "unit": "m"} for n in ("x1", "x2")],
        "wide": {"description": "broad_marker", "name": "界" * 2000},
        "many": [{"description": "common_marker", "name": str(i)} for i in range(13)],
        "single": {"description": "lone_literal"},
    }))
    config = root / "config.json"
    config.write_text(json.dumps(dict(output=str(root), context=str(context), hybrid=True)))
    proc = subprocess.run(["node", "--input-type=module", "-e", PROBE, str(source),
                           sys.executable, str(config), json.dumps(CASES)],
                          capture_output=True, text=True, check=True, timeout=75)
    return json.loads(proc.stdout)


def normalized_schema(tools):
    for tool in tools:
        if tool["name"] == "dataset_context":
            del tool["description"]
            del tool["parameters"]["view"]["description"]
    return tools


def verdict(ok, witness):
    return {"passed": ok, "witness": witness}


def evaluate(parent, candidate):
    with tempfile.TemporaryDirectory() as temp:
        old = probe(parent, Path(temp) / "parent")
        new = probe(candidate, Path(temp) / "candidate")
    a, b = old["replies"], new["replies"]
    results = {}
    for name in CASES.keys() - {"eligible"}:
        expected_ok = name not in ("invalid_view", "invalid_limit")
        ok = a[name]["ok"] == expected_ok and a[name] == b[name]
        results[name] = verdict(ok, {"arguments": CASES[name], "same_as_parent": a[name] == b[name],
                                     "candidate_success": b[name]["ok"]})
    before = a["eligible"].get("body", {})
    after = b["eligible"].get("body", {})
    records = after.get("records")
    explicit = a["explicit_records"].get("body", {}).get("records")
    correct = (before.get("matched") == 2 and "records" not in before and explicit
               and records == explicit and len(records) == 2)
    results["bounded_records_added"] = verdict(bool(correct), CASES["eligible"])
    preserved = {k: v for k, v in after.items() if k != "records"} == before
    results["scalar_page_preserved"] = verdict(b["eligible"]["ok"] and preserved, CASES["eligible"])
    encode = lambda obj: len(json.dumps(obj, ensure_ascii=False).encode())
    total = encode(after)
    extra = total - encode(before)
    results["wire_bounds"] = verdict(0 < extra <= 4096 and total <= 8192,
                                     {"extra_bytes": extra, "total_bytes": total})
    results["registration"] = verdict(normalized_schema(old["schema"]) == normalized_schema(new["schema"]),
                                      "Tool declarations identical except two allowed documentation fields")
    return results


if __name__ == "__main__":
    print(json.dumps(evaluate(*map(Path, sys.argv[1:]))))
