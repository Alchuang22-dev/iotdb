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

from fs_tool_runner import PAGED, build_command, command_failed, execute, filesystem_page, function_directory, help_text, resource_metrics
from fs_tool_runner import stats_scope_receipt
from tool_runner import context_page


class FsBoundaryTest(unittest.TestCase):
    def test_shared_catalog_has_identical_semantics_and_interface_templates(self):
        for query in ("weighted", "arithmetic", "mean", "unknown calculation"):
            sql = context_page({}, {"pointer": "/functions", "query": query}, functions=True)
            fs = function_directory({"command": "find", "path": "/@functions",
                                     "pattern": query, "max_depth": 4})
            self.assertEqual(sql["matched"], fs["matched"])
            for left, right in zip(sql["rows"], fs["rows"]):
                self.assertEqual({k:v for k,v in left.items() if k != "template"},
                                 {k:v for k,v in right.items() if k != "template"})
                self.assertIn(left["name"] + "(<measurement>)", left["template"]["sql"])
                self.assertEqual(right["template"]["aggregates"], [left["name"]])
        first = context_page({}, {"pointer": "/functions", "limit": 1}, functions=True)
        second = context_page({}, {"pointer": "/functions", "limit": 1,
                                   "offset": first["next_offset"]}, functions=True)
        self.assertNotEqual(first["rows"][0]["name"], second["rows"][0]["name"])
        self.assertIsNone(second["next_offset"])
        self.assertEqual(context_page({}, {"pointer": "/functions"})["entries"], [])

    def test_stats_scope_preserves_results_and_distinguishes_window_grain(self):
        args = {"command": "stats", "where": {"field": "humidity", "op": "gt", "values": [80]}}
        row = {"object": "root.db.device", "field": "humidity", "avg": 89.5,
               "stats_source": "scan", "data_type": "DOUBLE"}
        payload = {"stdout": json.dumps(row), "is_error": False, "truncated": False}
        result = stats_scope_receipt(args, payload)
        self.assertEqual({k: result[k] for k in payload}, payload)
        self.assertEqual(result["aggregation"]["statistics"], ["avg"])
        self.assertEqual(result["aggregation"]["measurements"], ["humidity"])
        self.assertEqual(result["aggregation"]["where_before_aggregation"], args["where"])
        self.assertIn("full filtered range", result["aggregation"]["grain"])
        windows = [{"start_ms": 0, "end_ms": 10}, {"start_ms": 10, "end_ms": 20}]
        result = stats_scope_receipt(dict(args, windows=windows), payload)
        self.assertEqual(result["aggregation"]["time"], windows)
        self.assertIn("supplied window", result["aggregation"]["grain"])
        self.assertEqual(stats_scope_receipt(args, dict(payload, stdout=""))["aggregation"]["result_rows"], 0)
        for changed in (dict(payload, truncated=True), dict(payload, is_error=True),
                        dict(payload, stdout="broken")):
            self.assertEqual(stats_scope_receipt(args, changed), changed)

    def test_function_find_uses_the_ordinary_find_depth_contract(self):
        catalog = {"command": "find", "path": "/@functions", "pattern": "weighted"}
        ordinary = dict(catalog, path="/root/weather")
        expected = function_directory(catalog)
        for depth in (1, 4, 6, 12):
            self.assertEqual(function_directory(dict(catalog, max_depth=depth)), expected)
            self.assertIn(f"-maxdepth {depth}", build_command(dict(ordinary, max_depth=depth), "weather"))
        self.assertIn("-maxdepth 6", build_command(ordinary, "weather"))
        for depth in (0, 13, 4.0, True, "4", None):
            with self.assertRaises(ValueError) as native_error:
                build_command(dict(ordinary, max_depth=depth), "weather")
            with self.assertRaises(ValueError) as catalog_error:
                function_directory(dict(catalog, max_depth=depth))
            self.assertEqual(str(catalog_error.exception), str(native_error.exception))
        with self.assertRaises(ValueError):
            function_directory(dict(catalog, command="ls", max_depth=1))

    def test_registered_stats_and_semantic_lookup_share_the_same_call_form(self):
        query = {"command": "find", "path": "/@functions", "pattern": "time-weighted average"}
        rows = function_directory(query)["rows"]
        self.assertEqual([row["name"] for row in rows], ["INTEGRALAVG"])
        args = dict(rows[0]["template"], path="/root/weather/device", measurements=["wind"],
                    where={"field": "wind", "op": "gt", "values": [8]})
        cmd = build_command(args, "weather", ["registered-stats"])
        self.assertIn("--aggregates integralavg", cmd)
        self.assertIn("--numeric wind:gt:8", cmd)
        with self.assertRaises(ValueError):
            build_command(args, "weather", [])
        self.assertEqual(function_directory(dict(query, pattern="arithmetic mean"))["rows"][0]["name"], "AVG")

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


class FunctionInstallationTest(unittest.TestCase):
    def test_same_capability_filter_and_batch_template(self):
        from function_catalog import function_page
        from tool_runner import context_page
        from fs_tool_runner import function_directory
        sql = context_page({}, {"pointer":"/functions", "query":"average"},
                           functions=True, function_names=["AVG"], multi_statement=True)
        fs = function_directory({"command":"find", "path":"/@functions", "pattern":"average", "max_depth":1}, ["AVG"])
        self.assertEqual([x["name"] for x in sql["rows"]], ["AVG"])
        self.assertEqual([{k:v for k,v in x.items() if k != "template"} for x in sql["rows"]],
                         [{k:v for k,v in x.items() if k != "template"} for x in fs["rows"]])
        self.assertEqual(list(sql["rows"][0]["template"]), ["statements"])
        self.assertEqual(function_page("sql", names=[])["rows"], [])
        with self.assertRaises(ValueError):
            function_directory({"command":"cat", "path":"/@functions/INTEGRALAVG"}, ["AVG"])
        with self.assertRaises(ValueError):
            function_page("sql", names=["UNKNOWN"])


if __name__ == "__main__":
    unittest.main()
