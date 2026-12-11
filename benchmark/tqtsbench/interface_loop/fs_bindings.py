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

"""Check execution-side ownership that the flat dsh tool declaration cannot express."""

import argparse
import json
from pathlib import Path
import sys


def check(tree, profile, adapter_dir):
    bindings = {name: set(fields) for node in tree["productions"].values()
                for name, fields in node.get(profile, {}).items()}
    sys.path.insert(0, str(adapter_dir))
    if profile == "tree":
        import fs_tool_runner as adapter
        features = set(tree.get("features", {}).get("tree", ["temporal", "extreme", "grid", "reduce"]))
        actual = {cmd: adapter.allowed_parameters(cmd, features) - {"command"}
                  for cmd in adapter.enabled_commands(features)}
        for cmd in sorted(bindings.keys() | actual.keys()):
            if actual.get(cmd) != bindings.get(cmd):
                raise ValueError(f"{cmd} parameter bindings differ: {actual.get(cmd)} vs {bindings.get(cmd)}")
        if "registered-stats" in features:
            from function_catalog import function_entries
            shared = function_entries("fs")
            directory = adapter.function_directory({"command":"find", "path":"/@functions", "pattern":"", "max_depth":1})
            if directory["rows"] != shared:
                raise ValueError("Function directory differs from the shared catalog")
            for entry in shared:
                adapter.build_command(dict(entry["template"], path="/root/dev/d", measurements=["x"]), "dev", features)
            for depth in [0, 13, True]:
                try:
                    adapter.function_directory({"command":"find", "path":"/@functions", "max_depth":depth})
                except ValueError:
                    continue
                raise ValueError("Function directory accepts invalid find depth")
        return
    import tool_adapter as adapter
    if "segments" in tree.get("pageRules", {}).get(profile, {}):
        import dsh_tool_runner as runner
        rule = tree["pageRules"][profile]["segments"]
        if rule["maximum"] != adapter.MAX_PAGE_LIMIT:
            raise ValueError("segments page maximum differs from the grammar")
        for selector in bindings:
            if selector.startswith("segments/function/"):
                args = dict(command="segments", function=selector.split("/")[-1])
                if (runner._page_limit(args) != rule["default"]
                        or runner._page_limit(dict(args, limit=7)) != 7):
                    raise ValueError(f"{selector} page size differs from the grammar")
    if set(adapter.WINDOW_REQUIRED) != tree["windowRules"].keys():
        raise ValueError("stats.window execution modes differ from the grammar")
    for mode, rules in tree["windowRules"].items():
        selector = f"stats/window/{mode}"
        shape = set(rules["shape"])
        if not shape <= bindings[selector] or shape != adapter.WINDOW_INPUTS[mode]:
            raise ValueError(f"{selector} shape parameters differ from the grammar")
        if adapter.WINDOW_REQUIRED[mode] != set(rules["required"]):
            raise ValueError(f"{selector} required parameters differ from the grammar")
        # Exercise lowering with each candidate aggregate from the flat public enum.
        seed = dict(command="stats", window=mode, measurement="x", startMs=0, endMs=100,
                    widthMs=10, cadenceMs=1, windows=[[0,100]], op="gt", threshold="0", gapMs=1)
        seed = {k: v for k, v in seed.items() if k in bindings[selector] or k in {"command","window"}}
        ranking = tree.get("durationRanking", {})
        if selector in ranking.get("selectors", []):
            for order in [None, *ranking["orders"]]:
                args = dict(seed, sortBy=ranking["sortBy"])
                if order is not None:
                    args["order"] = order
                native, _ = adapter.lower_stats_window(args)
                if native.get("order", "desc") != (order or ranking["defaultOrder"]):
                    raise ValueError(f"{selector} duration order differs from the grammar")
        accepted = set()
        for metric in tree["types"]["table"]["aggregates"]["items"]["enum"]:
            try:
                adapter.lower_stats_window(dict(seed, aggregates=[metric]), sliding_available=True)
            except ValueError:
                continue
            accepted.add(metric)
        if accepted != set(rules["aggregates"]):
            raise ValueError(f"{selector} executable aggregates {sorted(accepted)} differ from grammar")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("grammar", type=Path)
    parser.add_argument("profile", choices=["tree","table"])
    parser.add_argument("adapter_dir", type=Path)
    args = parser.parse_args()
    check(json.loads(args.grammar.read_text()), args.profile, args.adapter_dir.resolve())
