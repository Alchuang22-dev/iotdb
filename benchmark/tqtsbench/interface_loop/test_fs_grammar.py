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

"""Exercise proposal admission, accepted snapshots and direct edits without a DB or model."""

import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

import gate

HERE = Path(__file__).resolve().parent


class GrammarTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.tmp = Path(temp.name)
        self.registry = HERE / "fs_grammar.json"
        self.tool = HERE / "fs_grammar.mjs"
        result = subprocess.check_output(["node", str(self.tool), "verify"], text=True)
        table = json.loads(result.splitlines()[0])
        self.table_choices = table["choices"]
        self.base = table["base"]
        self.proposal = dict(base=self.base, profile="table", production="interval.expand",
                             selector="expand", trace=["438#call-b72e00761f1b22d2"],
                             existing="expand with two independent policies", gap="same expressive power",
                             preserve="core anchors, endpoints, null handling", action="reuse")

    def put(self, name, obj):
        path = self.tmp / name
        path.write_text(json.dumps(obj))
        return path

    def merge(self, base, proposal):
        return subprocess.run(["node", str(self.tool), "merge", str(base),
                               str(self.put("proposal.json", proposal))], text=True, capture_output=True)

    def test_reviewed_cadence_fold_preserves_leaf_and_historical_spelling(self):
        directory = self.registry.resolve().parent
        parent = directory / "history/pre-cadence.json"
        proposal = json.loads((directory / "cadence-merge.json").read_text())
        result = self.merge(parent, proposal)
        self.assertEqual(result.returncode, 0, result.stderr)
        cadence_tree = self.put("cadence-tree.json", json.loads(result.stdout))
        paging = json.loads((directory / "match-page-merge.json").read_text())
        merged = self.merge(cadence_tree, paging)
        self.assertEqual(merged.returncode, 0, merged.stderr)
        for name in ["plateau-form-merge", "duration-order-merge", "adjacent-change-merge", "indexed-result-merge", "registered-functions-merge"]:
            parent_tree = self.put("parent.json", json.loads(merged.stdout))
            if name == "adjacent-change-merge":
                rename_parent = self.put("rename-parent.json", json.loads(merged.stdout))
            merged = self.merge(parent_tree, json.loads((directory / (name + ".json")).read_text()))
            self.assertEqual(merged.returncode, 0, merged.stderr)
        self.assertEqual(json.loads(merged.stdout), json.loads(self.registry.read_text()))
        for cmd, historical in [({"command":"cadence"}, True),
                                ({"command":"stats", "timeline":"cadence"}, False)]:
            owner = json.loads(subprocess.check_output(
                ["node", str(self.tool), "locate", "table", json.dumps(cmd)], text=True))
            self.assertEqual(owner["production"], "inspect.cadence")
            self.assertEqual(owner["historical"], historical)
        for spelling, historical in [("lag", True), ("adjacent_change", False)]:
            args = json.dumps({"command": "segments", "function": spelling})
            owner = json.loads(subprocess.check_output(["node", str(self.tool), "locate", "table", args]))
            self.assertEqual((owner["production"], owner["historical"]), ("locate.change", historical))
        rename = json.loads((directory / "adjacent-change-merge.json").read_text())
        for collision in ["lag", "match", "variation"]:
            self.assertNotEqual(self.merge(rename_parent, dict(rename, value=collision)).returncode, 0)
        rejected = self.merge(parent, dict(proposal, host="cat"))
        self.assertNotEqual(rejected.returncode, 0)

    def test_merge_ownership_conflicts_and_cumulative_budget(self):
        self.assertEqual(json.loads(self.merge(self.registry, self.proposal).stdout),
                         json.loads(self.registry.read_text()))
        for edits in [dict(base="stale"), dict(action="add_command"), dict(production="interval.special"),
                      dict(action="add_option", field="allowWiggle", axis="core.reversal", type={"type":"boolean"}),
                      dict(action="extend_choice", field="flatEndpoint", value="include")]:
            with self.subTest(edits=edits):
                self.assertNotEqual(self.merge(self.registry, dict(self.proposal, **edits)).returncode, 0)
        base = self.registry
        capacity = json.loads(base.read_text())["limits"]["table"]["choices"] - self.table_choices
        for i in range(capacity + 1):
            p = dict(self.proposal, action="extend_choice", field="flatEndpoint", value=f"fixture_{i}")
            if i:
                script = "import {digest} from " + json.dumps(self.tool.as_uri()) + ";"
                script += "import{readFileSync}from'node:fs';console.log(digest(JSON.parse(readFileSync(process.argv[1]))));"
                p["base"] = subprocess.check_output(["node","--input-type=module","-e",script,str(base)],text=True).strip()
            result = self.merge(base, p)
            if i < capacity:
                self.assertEqual(result.returncode, 0, result.stderr)
                base = self.put("candidate.json", json.loads(result.stdout))
            else:
                self.assertIn("budget exceeded", result.stderr)

    def test_reviewed_parameter_merge_matches_implementation(self):
        # Synthetic adapter variant, used only to test admission of a declared binding.
        p = dict(self.proposal, profile="tree", production="namespace.list", selector="ls",
                 action="add_option", field="max_depth", axis="traversal.depth", type={"type":"integer"})
        result = self.merge(self.registry,p)
        self.assertEqual(result.returncode,0,result.stderr)
        target = self.put("merged.json", json.loads(result.stdout))
        for name in ("fs-discovery-tools.mjs","fs_tool_runner.py","tool_runner.py","function_catalog.py","function-catalog.json"):
            shutil.copy(HERE.parent/name,self.tmp/name)
        cmd = ["node",str(self.tool),"verify",str(target),"tree",str(self.tmp/"fs-discovery-tools.mjs")]
        self.assertNotEqual(subprocess.run(cmd,capture_output=True).returncode,0)
        runner = self.tmp / "fs_tool_runner.py"
        runner.write_text(runner.read_text().replace('if cmd in {"tree", "find"}:',
                                                     'if cmd in {"tree", "find", "ls"}:'))
        self.assertEqual(subprocess.run(cmd,capture_output=True).returncode,0)
        self.assertEqual(json.loads(target.read_text())["limits"], json.loads(self.registry.read_text())["limits"])

    def test_round_rejects_unmerged_command_and_cross_command_field(self):
        snapshot = self.tmp / "src"
        snapshot.mkdir()
        files = ["fs-discovery-tools.mjs", "fs_tool_runner.py", "tool_runner.py", "function_catalog.py", "function-catalog.json", "run.py"]
        for name in files[:-1]:
            shutil.copy(HERE.parent / name, snapshot / name)
        (snapshot / "run.py").write_text("pass\n")
        check = self.tmp / "check.py"
        check.write_text('print(\'{"target":{"passed":true},"preserve":{"passed":true}}\')')
        spec = dict(files=files, allowed=files[:2], entry="run.py", target=["target"], preserve=["preserve"],
                    budget=3, argv=["{selection}", "{output}"],
                    fs_grammar={"profile":"tree","plugin":files[0]})
        work = self.tmp / "round"
        work.mkdir()
        args = (work,self.put("profile",spec),snapshot,check,self.put("selection",{"selected":[{"id":"q"}]}),
                self.put("sealed",{"heldout_ids_only":["hold"]}),self.put("review",{"strict_score_holds":[]}))
        incomplete = dict(spec, files=[f for f in files if f != "function-catalog.json"])
        with self.assertRaisesRegex(ValueError, "Snapshot must include"):
            gate.freeze(work, self.put("incomplete-profile", incomplete), *args[2:])
        with self.assertRaisesRegex(ValueError,"proposal"):
            gate.freeze(*args)
        p = dict(self.proposal,profile="tree",production="read.samples",selector="cat",trace=["q#call"])
        with self.assertRaisesRegex(ValueError,"selected development"):
            gate.freeze(*args, self.put("held",dict(p,trace=["hold#call"])))
        gate.freeze(*args,self.put("valid",p))
        state = gate.read(work/"state.json")
        plugin = snapshot / files[0]
        text = plugin.read_text()
        plugin.write_text(text.replace("['help','ls'", "['help','new_command','ls'"))
        self.assertEqual(gate.check(work,state,spec,snapshot),1)
        plugin.write_text(text)
        runner = snapshot / files[1]
        original = runner.read_text()
        needle = 'if cmd == "cat" or (cmd == "stats" and "registered-stats" in features):'
        self.assertIn(needle, original)
        mutated = original.replace(needle, 'if cmd in {"cat", "tail"} or (cmd == "stats" and "registered-stats" in features):')
        self.assertNotEqual(mutated, original)
        runner.write_text(mutated)
        self.assertEqual(gate.check(work,state,spec,snapshot),1)
        with self.assertRaises(ValueError):
            gate.dispatch(work,state,spec,2)
        runner.write_text(original)
        self.assertEqual(gate.check(work,state,spec,snapshot),0)
        self.assertEqual(gate.dispatch(work,state,spec,3),0)
        self.assertEqual(gate.grammar_parent(work),work/"protocol/merged-grammar.json")


if __name__ == "__main__":
    unittest.main()
