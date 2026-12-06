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

import json
import tempfile
import unittest

from fs_tool_runner import PAGED, build_command, command_failed, execute, filesystem_page, help_text, resource_metrics


class FsBoundaryTest(unittest.TestCase):
    def test_rejects_local_paths_other_databases_and_sql_escape(self):
        for request in [
            {"command": "cat", "path": "/etc/passwd"},
            {"command": "cat", "path": "/root/iotdb_ndbc/../iotdb_cmapss"},
            {"command": "cat", "path": "/root/iotdb_cmapss"},
            {"command": "sql", "sql": "SELECT * FROM root.iotdb_ndbc"},
            {"command": "grep", "pattern": "x | sql SELECT", "path": "/root/iotdb_ndbc"},
            {"command": "cat", "command_text": "cat /etc/passwd"},
            {"command": "join", "paths": ["/root/iotdb_ndbc", "/etc/passwd"]},
        ]:
            with self.subTest(request=request), self.assertRaises(ValueError):
                build_command(request, "iotdb_ndbc")

    def test_retry_repairs_both_errors_before_suggesting_a_command(self):
        with tempfile.TemporaryDirectory() as folder:
            args = {"command": "ls", "path": "/root.example/device", "limit": 3}
            result = execute({"output": folder, "package": "example"},
                             {"kind": "fs", "callId": "bad", "arguments": args})
        receipt = json.loads(result["content"])
        self.assertTrue(result["isError"])
        self.assertEqual(receipt["accepted_parameters"], ["path"])
        self.assertEqual(receipt["scope"], "/root/example")
        self.assertIn("unpaged", receipt["error"])
        self.assertEqual(receipt["retry"], {"command": "ls", "path": "/root/example/device"})
        self.assertEqual(build_command(receipt["retry"], "example"), "ls /root/example/device")

    def test_retry_preserves_filters_and_does_not_guess_or_remove_constraints(self):
        good = "/root/example/device"
        cases = [
            ({"command": "cat", "path": good + "/", "measurements": ["v"], "start_ms": 0},
             {"command": "cat", "path": good, "measurements": ["v"], "start_ms": 0}, False),
            ({"command": "paste", "paths": ["root.example.device", good + "/v"]},
             {"command": "paste", "paths": [good, good + "/v"]}, False),
            ({"command": "cat", "path": "device"}, None, True),
            ({"command": "cat", "path": "/root/other/device"}, None, True),
            ({"command": "cat", "path": "/root/example/../other"}, None, True),
            ({"command": "cat", "path": "root.example.device", "end_ms": "bad"}, None, False),
            ({"command": "cat", "path": "root.example.device",
              "where": {"field": "v", "op": "gt", "values": [1]}},
             {"command": "cat", "path": good,
              "where": {"field": "v", "op": "gt", "values": [1]}}, False),
            ({"command": "tail", "path": good, "measurements": ["v"]}, None, False),
        ]
        with tempfile.TemporaryDirectory() as folder:
            for i, (args, retry, discover) in enumerate(cases):
                with self.subTest(args=args):
                    result = execute({"output": folder, "package": "example"},
                                     {"kind": "fs", "callId": str(i), "arguments": args})
                    receipt = json.loads(result["content"])
                    self.assertTrue(result["isError"])
                    self.assertEqual(receipt.get("retry"), retry)
                    self.assertEqual("discover" in receipt, discover)
                    if discover:
                        self.assertEqual(receipt["discover"], {"command": "ls", "path": "/root/example"})
                    if retry:
                        self.assertTrue(build_command(retry, "example"))

    def test_every_fs_page_has_a_prefix_even_when_empty(self):
        for command in PAGED | {"tail"}:
            with self.subTest(command=command):
                first = filesystem_page({"command": command}, [], "example")
                self.assertTrue(first["field_contract"])
                self.assertEqual(list(first)[-1], "rows")
                self.assertEqual(first["columns"], [])
                self.assertIsNone(first["next_offset"])

    def test_ranked_pages_budget_header_and_resume_on_actual_row_count(self):
        query = dict(command="reduce", path="/root/example", rank_by="avg", limit=10)
        rows = [dict(avg=str(i), note="x" * 8000) for i in range(10)]
        first = filesystem_page(query, rows, "example")
        self.assertIn("avg desc", first["ranking"])
        self.assertEqual(first["columns"], ["avg", "note"])
        self.assertLessEqual(len(json.dumps(first, ensure_ascii=False)), 40000)
        offset = first["next_offset"]
        self.assertEqual(offset, len(first["rows"]))
        second = filesystem_page(dict(query, offset=offset), rows[offset:], "example")
        self.assertNotIn("field_contract", second)
        self.assertEqual(second["rows"][0], rows[offset])

    def test_pagination_fetches_extra_row_without_changing_bounds(self):
        command = build_command({"command": "cat", "path": "/root/iotdb_ndbc/station_42001", "measurements": ["wspd"], "start_ms": 0, "end_ms": 599999, "offset": 100, "limit": 500}, "iotdb_ndbc")
        self.assertIn("-n 501", command)
        self.assertIn("--offset 100", command)
        self.assertIn("--end 599999", command)
        self.assertIn("-m wspd", command)

    def test_unsupported_computation_is_not_silently_added(self):
        for request in [
            {"command": "stats", "aggregates": ["argmax"]},
            {"command": "stats", "window_ms": 10000},
            {"command": "count", "start_ms": 0},
            {"command": "tail", "offset": 10},
        ]:
            with self.assertRaises(ValueError):
                build_command(request, "iotdb_ndbc")
        self.assertIn("NOT argmin/argmax", help_text("/root/iotdb_ndbc")["commands"]["stats"])

    def test_windows_are_typed_and_cannot_escape_the_command(self):
        request = {"command": "stats", "windows": [{"start_ms": -10, "end_ms": 0}, {"start_ms": 0, "end_ms": 10}], "aggregates": ["first", "last"]}
        command = build_command(request, "iotdb_ndbc")
        self.assertIn("--windows -10:0,0:10", command)
        self.assertIn("--aggregates first,last", command)
        for bad in [[], [{"start_ms": 2, "end_ms": 1}], [{"start_ms": True, "end_ms": 1}], [{"start_ms": "0;sql", "end_ms": 1}], [{"start_ms": 0, "end_ms": 1, "sql": "SELECT"}]]:
            with self.assertRaises(ValueError):
                build_command({"command": "stats", "windows": bad}, "iotdb_ndbc")
        with self.assertRaises(ValueError):
            build_command({**request, "start_ms": 0}, "iotdb_ndbc")

    def test_feature_gates_and_temporal_contracts(self):
        scope = "/root/iotdb_ndbc/station_42001"
        requests = [
            {"command":"gaps","path":scope,"field":"wspd"},
            {"command":"sessions","path":scope,"field":"wspd","gap_ms":14400000},
            {"command":"extreme","path":scope,"field":"wspd","mode":"max","measurements":["wtmp"]},
        ]
        for request in requests:
            with self.assertRaises(ValueError):
                build_command(request,"iotdb_ndbc")
            command=build_command({**request,"limit":1,"offset":2},"iotdb_ndbc",["temporal","extreme"])
            self.assertIn("-n 2",command)
            self.assertIn("--offset 2",command)
        for request in [
            {**requests[0],"field":"wspd;sql"},
            {**requests[1],"gap_ms":True},
            {**requests[1],"gap_ms":0},
            {**requests[1],"gap_ms":2**63},
            {**requests[1],"windows":[{"start_ms":0,"end_ms":10}]},
            {**requests[2],"mode":"average"},
            {"command":"gaps","field":"wspd"},
        ]:
            with self.assertRaises(ValueError):
                build_command(request,"iotdb_ndbc",["temporal","extreme"])
        self.assertNotIn("extreme",help_text(scope,["temporal"])["commands"])
        self.assertNotIn("sessions",help_text(scope,["extreme"])["commands"])

    def test_grep_no_match_is_distinct_from_fatal_jvm_exit(self):
        self.assertFalse(command_failed("grep",1,False,""))
        self.assertTrue(command_failed("grep",1,False,"java.lang.OutOfMemoryError: Java heap space"))
        self.assertTrue(command_failed("grep",1,False,'Exception in thread "main" java.lang.RuntimeException'))
        self.assertTrue(command_failed("grep",1,True,""))
        self.assertTrue(command_failed("stats",1,False,""))

    def test_grid_and_reduce_gates_and_types(self):
        grid={"command":"windows","origin":"2024-03-10T00:00:00","width":1,"unit":"day","timezone":"America/New_York","start_ms":1710046800000,"end_ms":1710215999999}
        with self.assertRaises(ValueError):build_command(grid,"iotdb_ndbc",["reduce"])
        native=build_command(grid,"iotdb_ndbc",["grid"])
        self.assertIn("--origin 2024-03-10T00:00:00",native)
        self.assertNotIn("/root",native)
        self.assertIn("-n 201",native)
        reduce={**grid,"command":"reduce","path":"/root/iotdb_ndbc","field":"wspd","metrics":["avg","delta"],"rank_by":"delta","top":3}
        with self.assertRaises(ValueError):build_command(reduce,"iotdb_ndbc",["reduce"])
        native=build_command(reduce,"iotdb_ndbc",["grid","reduce"])
        self.assertIn("--rank-by delta",native)
        self.assertIn("--group-by entity",native)
        self.assertIn("--top 3",native)
        for changes in [{"width":True},{"timezone":"UTC;sql"},{"origin":"0|cat"},{"unit":"year"},{"windows":[{"start_ms":0,"end_ms":1}]},{"metrics":["delta","delta"]},{"rank_by":"sum"},{"group_by":"auto"}]:
            with self.subTest(changes=changes),self.assertRaises(ValueError):build_command({**reduce,**changes},"iotdb_ndbc",["grid","reduce"])
        contract=help_text("/root/iotdb_ndbc",["grid","reduce"])
        self.assertIn("sample-weighted",contract["commands"]["reduce"])
        self.assertIn("no left partial",contract["commands"]["windows"])

    def test_resource_metrics_preserve_units(self):
        self.assertEqual(resource_metrics("Maximum resident set size (kbytes): 1234\nUser time (seconds): 1.25\nSystem time (seconds): 0.10"), {"peak_rss_kib": 1234.0, "cpu_user_seconds": 1.25, "cpu_system_seconds": 0.1})


if __name__ == "__main__":
    unittest.main()
