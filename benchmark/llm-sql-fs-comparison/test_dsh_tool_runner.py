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

"""Security-boundary tests for the controlled DSH IoTDB tool runner."""

import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from dsh_client import controlled_baseline
from dsh_tool_runner import (
    MAX_PAGE_RENDER_BYTES,
    _page_bytes,
    _structured_page,
    _stats_windows_page,
    execute_request,
    dispatch_request,
)


class ControlledToolRunnerTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="iotdb_dsh_tool_test_")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.cli = self.root / "fake-cli"
        self.cli.write_text(
            f"#!{sys.executable}\n"
            "import json,os,sys\n"
            "print(json.dumps({'args':sys.argv[1:],'environment':sorted(os.environ)}))\n",
            encoding="utf-8",
        )
        self.cli.chmod(0o755)

    def request(self, arm, command, call_id="call-1"):
        request = {
            "arm": arm,
            "database": "task_database",
            "executable": str(self.cli),
            "outputRoot": str(self.root / "artifacts"),
            "callId": call_id,
            "timeoutSeconds": 2,
        }
        if arm == "sql":
            request["command"] = command
        else:
            request.update(
                filesystemPath="/task_database/telemetry.csv",
                structuredPages=True,
                compactPages=False,
                filteredStats=False,
                parameters=command,
            )
        return request

    def test_fs_error_receipts_at_contract_boundary(self):
        base = dict(command="stats", windows=[[0, 1]])
        for args, kind, part in [
            (dict(base, startMs=0), "parameter_conflict", "Remove startMs"),
            (dict(base, aggregates=[]), "invalid_parameter", "is empty"),
            (dict(base, aggregates=["min", "min"]), "invalid_parameter", "aggregates[1] repeats 'min'"),
            (dict(base, aggregates=[{}]), "invalid_parameter", "aggregates[0]"),
            (dict(base, aggregates=["var_samp"]), "unsupported_parameter", "explicit.aggregates unsupported: var_samp"),
            (dict(base, window="explicit", aggregates=["range"]), "unsupported_parameter", "explicit.aggregates unsupported: range"),
            (dict(command="stats", window="fixed", startMs=0, endMs=1), "missing_parameter", "widthMs"),
            (dict(command="cat", startMs=2, endMs=1), "parameter_conflict", "startMs"),
        ]:
            with self.subTest(args=args):
                req = dict(self.request("filesystem", args), filteredStats=True, unifiedWindows=True)
                result = dispatch_request(req)
                self.assertEqual((result["stage"], result["errorKind"]), ("fs_contract", kind))
                self.assertIn(part, result["message"])
                self.assertFalse((self.root / "artifacts").exists())

    def test_fs_errors_from_cli_and_decode_keep_their_origin(self):
        cases = [
            ("print('Msg: java.sql.SQLException: invalid query')", "sql_error", "backend", "invalid query"),
            ("sys.exit('Connection refused')", "connection_error", "backend", "Connection refused"),
            ("sys.exit('Invalid regular expression: [')", "invalid_parameter", "native_fs", "regexp"),
            ("sys.exit('Unknown FIELD column: bogus')", "resource_not_found", "native_fs", "bogus"),
            ("sys.exit('unclassified diagnostic')", "cli_error", "cli", "unclassified diagnostic"),
            ("sys.exit(1)", "cli_error", "cli", "status 1"),
            ("print('time,value'); print('0,1,2')", "result_format_error", "result_decode", "CSV row"),
        ]
        for i, (script, kind, stage, message) in enumerate(cases):
            with self.subTest(script=script):
                self.cli.write_text(f"#!{sys.executable}\nimport sys\n{script}\n")
                result = dispatch_request(self.request("filesystem", {"command": "cat"}, str(i)))
                self.assertEqual((result["errorKind"], result["stage"]), (kind, stage))
                self.assertIn(message, result["message"])
                metadata = json.loads((Path(result["artifactDirectory"]) / "metadata.json").read_text())
                self.assertEqual((metadata["errorKind"], metadata["stage"]), (kind, stage))
        self.cli.write_text(f"#!{sys.executable}\nprint('Error,value'); print('0,1')\n")
        result = dispatch_request(self.request("filesystem", {"command": "cat"}, "csv"))
        self.assertTrue(result["ok"])
        req = self.request("filesystem", {"command": "cat"}, "missing-cli")
        result = dispatch_request(dict(req, executable=str(self.root / "missing-cli")))
        self.assertEqual((result["errorKind"], result["stage"]), ("infrastructure_error", "runner"))

    def test_fixed_window_ranking_precedes_paging_with_exact_ties_and_nulls(self):
        self.cli.write_text(
            f"#!{sys.executable}\nimport sys\n"
            "assert '--windows 0:1,2:3,4:5,6:6' in sys.argv[-1]\n"
            "print('window_index,window_start,window_end,field,max,max_at')\n"
            "print('1,2,3,x,9007199254740993,3')\n"
            "print('3,6,6,x,9007199254740992,6')\n"
            "print('2,4,5,x,9007199254740993,4')\n"
            "print(r'0,0,1,x,\\N,\\N')\n"
        )
        args = dict(command="stats", window="fixed", startMs="1970-01-01T00:00:00Z", endMs=6,
                    measurement="x", widthMs=2, aggregates=["max_at", "max"],
                    sortBy="max", order="desc", top=2, limit=1)
        request = dict(self.request("filesystem", args), filteredStats=True, unifiedWindows=True)
        pages = [execute_request(dict(request, parameters=dict(args, offset=i), callId=str(i)))["page"]
                 for i in range(3)]
        self.assertEqual([p["next_offset"] for p in pages], [1, None, None])
        self.assertEqual([p["rows"][0][0] for p in pages[:2]], [1, 2])
        self.assertEqual(pages[0]["rows"][0][-1], "1970-01-01T00:00:00.003Z")
        self.assertEqual(pages[2]["empty_reason"], "offset_past_end")
        unranked = dict(args, top=4, offset=3)
        self.assertEqual(execute_request(dict(request, parameters=unranked, callId="null"))["page"]["rows"][0][0], 0)

    def test_ranked_segments_cap_the_whole_result_before_pagination(self):
        self.cli.write_text(
            f"#!{sys.executable}\nimport sys, shlex\n"
            "args = shlex.split(sys.argv[-1])\n"
            "limit = int(args[args.index('--limit') + 1])\n"
            "offset = int(args[args.index('--offset') + 1]) if '--offset' in args else 0\n"
            "print('first_time,last_time,duration_ms,sample_count')\n"
            "for i in list(range(6))[offset:offset+limit]: print(f'{i},{i+10},10,3')\n"
        )
        for mode, options in [("variation", {"delta": 1}), ("session", {"gapMs": 10}),
                              ("condition", {"op": "ge", "threshold": "0"})]:
            args = dict(command="stats", measurement="x", window=mode, top=3, limit=2, **options)
            req = dict(self.request("filesystem", args), segmentFunctions=True,
                       predicateRuns=True, unifiedWindows=True)
            for offset, count, next_offset in [(0, 2, 2), (2, 1, None), (3, 0, None), (4, 0, None)]:
                page = execute_request(dict(req, parameters=dict(args, offset=offset),
                                             callId=f"{mode}-{offset}"))["page"]
                self.assertEqual(page["returned_rows"], count)
                self.assertEqual(page["next_offset"], next_offset)
                if not offset:
                    self.assertIn("top=3", page["ranking"])
                elif not count:
                    self.assertEqual(page["empty_reason"], "offset_past_end")

    def test_shortest_duration_is_ranked_before_top_and_paging(self):
        self.cli.write_text(
            f"#!{sys.executable}\nimport sys, shlex\n"
            "p = shlex.split(sys.argv[-1]); assert p[p.index('--order')+1] == 'asc'\n"
            "if 'variation' in p: assert p[p.index('--form')+1] == 'high_plateau'\n"
            "n = int(p[p.index('--limit')+1]); offset = int(p[p.index('--offset')+1]) if '--offset' in p else 0\n"
            "print('first_time,last_time,duration_ms,duration_ties')\n"
            "for t,d in [(30,0),(14,2),(20,2),(1,10)][offset:offset+n]: print(f'{t},{t+d},{d},{2 if d==2 else 1}')\n"
        )
        for kind, fields in [("variation", {"form":"high_plateau"}), ("session", {"gapMs":10})]:
            for offset in range(3):
                args = dict(command="stats", window=kind, measurement="x", order="asc",
                            limit=1, top=2, offset=offset, **fields)
                req = dict(self.request("filesystem", args, f"{kind}-{offset}"),
                           unifiedWindows=True, segmentFunctions=True)
                page = execute_request(req)["page"]
                self.assertEqual(page["next_offset"], 1 if offset == 0 else None)
                self.assertEqual([row[page["columns"].index("duration_ms")] for row in page["rows"]],
                                 [["0"], ["2"], []][offset])
                if offset == 0:
                    self.assertIn("duration ascending", page["ranking"])
                    self.assertIn("global top=2", page["ranking"])

    def test_explicit_aggregate_error_identifies_only_unsupported_names(self):
        args = dict(command="stats", window="explicit", windows=[[0, 1]],
                    measurement="x", aggregates=["count", "var_samp", "sample_count", "var_samp"])
        req = dict(self.request("filesystem", args), filteredStats=True, unifiedWindows=True)
        with self.assertRaises(ValueError) as error:
            execute_request(req)
        self.assertEqual(str(error.exception),
                         "explicit.aggregates unsupported: var_samp, sample_count. Available: "
                         "avg, count, first, last, max, max_at, median, min, min_at, sum")
        alias = {k: v for k, v in args.items() if k != "window"}
        with self.assertRaises(ValueError) as legacy_spelling:
            execute_request(dict(req, parameters=alias))
        self.assertEqual(str(legacy_spelling.exception), str(error.exception))
        fixed = dict(args, window="fixed", startMs=0, endMs=1, widthMs=2)
        del fixed["windows"]
        with self.assertRaisesRegex(ValueError, "fixed.aggregates unsupported: var_samp, sample_count"):
            execute_request(dict(req, parameters=fixed))

    def test_window_errors_use_the_selected_public_mode(self):
        for args, expected in [
            (dict(window="sliding", gapMs=5), "sliding does not accept gapMs"),
            (dict(window="session", form="core"), "session does not accept form"),
            (dict(window="explicit", windows=[[0, 5]], endMs=5), "explicit does not accept endMs"),
            (dict(window="sliding", widthMs=5, aggregates=["avg"]), "sliding missing cadenceMs"),
            (dict(window="condition", op="gt", threshold="0", sortBy="duration_ms"),
             "condition.sortBy='duration_ms' is unsupported. Available: first_time asc/desc"),
            (dict(window="fixed", startMs=0, endMs=9, widthMs=5, aggregates=["var_samp"]),
             "sliding takes one aggregate and requires measurement, widthMs and cadenceMs"),
        ]:
            with self.subTest(args=args):
                req = self.request("filesystem", dict(command="stats", measurement="x", **args))
                with self.assertRaises(ValueError) as error:
                    execute_request(dict(req, filteredStats=True, rollingWindows=True,
                                         predicateRuns=True, segmentFunctions=True, unifiedWindows=True))
                self.assertIn(expected, str(error.exception))

    def test_segment_metric_error_returns_an_endpoint_discovery_request(self):
        args = dict(command="stats", measurement="x", window="variation", delta=0.1,
                    startMs=0, endMs=100, top=2, aggregates=["sample_count", "min", "last"])
        req = dict(self.request("filesystem", args), filteredStats=True,
                   segmentFunctions=True, unifiedWindows=True)
        with self.assertRaisesRegex(ValueError, r"variation.aggregates unsupported: min, last") as error:
            execute_request(req)
        message = str(error.exception)
        retry, _ = json.JSONDecoder().raw_decode(message.split("retry=", 1)[1])
        self.assertEqual(retry, dict(args, aggregates=["sample_count"]))
        self.assertIn("window=explicit", message)
        self.cli.write_text(f"#!{sys.executable}\nprint('first_time,last_time,sample_count')\nprint('0,10,2')\n")
        page = execute_request(dict(req, parameters=retry))["page"]
        self.assertIn("sample_count", page["columns"])
        self.assertNotIn("last", page["columns"])

    def test_window_kinds_reject_conflicts_and_respect_native_capabilities(self):
        for args in [
            dict(window="fixed", startMs=0, endMs=256, widthMs=1),
            dict(window="fixed", startMs=0, endMs=2, widthMs=1, windows=[[0, 1]]),
            dict(window="explicit", windows=[[0, 1]], top=1),
            dict(window="explicit", windows=[[0, 1]], order="desc"),
            dict(window="sliding", aggregates=["avg", "range"]),
            dict(window="sliding", widthMs=10, cadenceMs=1, aggregates=["avg"]),
            dict(window="condition", op="gt", threshold="0"),
            dict(window="session", gapMs=10, aggregates=["sum"]),
            dict(window="variation", function="match"),
        ]:
            with self.subTest(args=args), self.assertRaises(ValueError):
                req = self.request("filesystem", dict(command="stats", measurement="x", **args))
                execute_request(dict(req, filteredStats=True, unifiedWindows=True))
        with self.assertRaisesRegex(ValueError, "disabled"):
            execute_request(self.request("filesystem", dict(command="stats", window="fixed")))

    def test_periodicity_pages_keep_sample_units_and_support_empty_results(self):
        columns = "tag.site,period_samples,correlation,score,pair_count,sample_count"
        values = ["a,4,1.0,0.9,36,40", "a,8,1.0,0.8,32,40"]
        params = {"command": "segments", "measurement": "x", "function": "periodicity"}
        request = self.request("filesystem", params)
        request["segmentFunctions"] = True
        self.cli.write_text(
            f"#!{sys.executable}\nimport sys\n"
            "assert '--function periodicity' in sys.argv[-1]\n"
            f"print({columns!r})\nprint({chr(10).join(values)!r})\n"
        )
        page = execute_request(request)["page"]
        self.assertEqual(list(page)[-1], "rows")
        self.assertIn("period in samples", page["ranking"])
        self.assertIn("pair_count / sample_count descending", page["ranking"])
        self.assertIn("shorter period wins ties", page["ranking"])
        self.assertIn("detail=true", page["ranking"])
        self.assertNotIn("field_meanings", page)
        self.assertEqual(page["query"], "x, all TAGs, inclusive UTC ms [-inf,+inf]")
        bounds = dict(startMs=0, endMs=99, tagName="site", tagOperator="eq", tagValue="a")
        scoped = execute_request(dict(request, callId="scoped", parameters=dict(params, **bounds)))["page"]
        self.assertEqual(scoped["query"], 'x, site eq "a", inclusive UTC ms [0,99]')
        more = dict(params, **bounds, detail=True, limit=1)
        expanded = execute_request(dict(request, callId="details", parameters=more))["page"]
        self.assertEqual(json.loads(expanded["query"].split(" ", 1)[1]), more)
        fields = dict(zip(expanded["columns"], expanded["field_meanings"]))
        self.assertIn("pair_count / sample_count", fields["score"])
        self.assertIn("Pearson", fields["correlation"])
        for key in ("columns", "rows", "next_offset"):
            self.assertEqual(scoped[key], expanded[key])
        later = execute_request(dict(request, callId="later", parameters=dict(more, offset=1)))["page"]
        self.assertEqual(later["field_meanings"], expanded["field_meanings"])
        continuation = execute_request(dict(request, callId="next", parameters=dict(params, offset=1)))["page"]
        self.assertNotIn("field_meanings", continuation)
        self.assertNotIn("ranking", continuation)
        self.assertEqual(list(continuation)[-1], "rows")
        self.assertEqual(page["columns"], columns.split(","))
        self.assertEqual(page["rows"], [values[0].split(",")])
        self.assertEqual(page["next_offset"], 1)
        self.cli.write_text(f"#!{sys.executable}\nprint({columns!r})\n")
        empty = execute_request(dict(request, callId="empty"))["page"]
        self.assertEqual(empty["rows"], [])
        self.assertEqual(empty["columns"], page["columns"])
        self.assertEqual(empty["ranking"], page["ranking"])
        for extra in ({"direction": "rise"}, {"form": "plateau"}, {"detail": "true"}):
            with self.subTest(extra=extra), self.assertRaises(ValueError):
                execute_request(dict(request, parameters=dict(params, **extra)))

    def test_ranked_change_page_keeps_observed_values_and_core_times(self):
        (self.root / "stdout.txt").write_text(
            "first_time,last_time,first_value,last_value,signed_change\n"
            "1000,2000,9007199254740993,9007199254740990,-3\n"
            "3000,4000,4,2,-2\n"
        )
        page = _structured_page(
            {"command": "segments", "function": "lag", "direction": "fall"},
            self.root, compact=True, fixed_path="/d/t.csv",
        )
        row = dict(zip(page["columns"],page["rows"][0]))
        self.assertEqual((row["core_start_ms"],row["core_end_ms"]),("1000","2000"))
        self.assertEqual(row["first_value"], "9007199254740993")
        self.assertEqual(row["signed_change"], "-3")
        self.assertEqual(row["last_sample_utc"], "1970-01-01T00:00:02Z")
        self.assertEqual(page["next_offset"], 1)

        renamed = _structured_page(
            {"command": "segments", "function": "adjacent_change", "direction": "fall"},
            self.root, compact=True, fixed_path="/d/t.csv",
        )
        self.assertEqual(renamed.pop("query"), page.pop("query").replace('"lag"', '"adjacent_change"'))
        self.assertEqual(renamed, page)

    def test_sql_command_is_one_argument_and_model_secrets_are_not_inherited(self):
        command = "SELECT '$(not_a_shell)' FROM task_database.telemetry"
        with patch.dict(
            os.environ,
            {
                "EXP_LLM_API_KEY": "model-secret",
                "BENCHMARK_MODEL_API_KEY": "other-secret",
                "IOTDB_PASSWORD": "database-secret",
            },
        ):
            result = execute_request(self.request("sql", command))
        observed = json.loads(result["stdout"])
        self.assertEqual(observed["args"], ["-disableISO8601", "-e", command])
        self.assertNotIn("EXP_LLM_API_KEY", observed["environment"])
        self.assertNotIn("BENCHMARK_MODEL_API_KEY", observed["environment"])
        self.assertIn("IOTDB_PASSWORD", observed["environment"])
        self.assertTrue(result["ok"])
        artifact = Path(result["artifactDirectory"])
        self.assertEqual(artifact.parent.stat().st_mode & 0o777, 0o700)
        self.assertEqual(artifact.stat().st_mode & 0o777, 0o700)
        self.assertEqual((artifact / "stdout.txt").stat().st_mode & 0o777, 0o600)

    def test_sql_rejects_writes_and_other_databases_before_process_launch(self):
        commands = [
            "DROP DATABASE task_database",
            "SELECT * FROM other_database.telemetry",
            "SELECT * FROM task_database.telemetry; SELECT 1",
        ]
        for index, command in enumerate(commands):
            with self.subTest(command=command):
                with self.assertRaises(ValueError):
                    execute_request(self.request("sql", command, f"denied-{index}"))
        self.assertFalse((self.root / "artifacts").exists())

    def test_filesystem_builds_typed_scoped_read_without_a_model_path(self):
        arguments_path = self.root / "fs-arguments.json"
        self.cli.write_text(
            f"#!{sys.executable}\n"
            "import json,pathlib,sys\n"
            f"pathlib.Path({str(arguments_path)!r}).write_text(json.dumps(sys.argv[1:]))\n"
            "print('time,device,temperature')\n"
            "print('1000,device_2,20.0')\n"
            "print('1100,device_2,21.0')\n"
            "print('1200,device_2,22.0')\n",
            encoding="utf-8",
        )
        allowed = {
            "command": "cat",
            "startMs": 1000,
            "endMs": 1999,
            "measurement": "temperature",
            "limit": 2,
            "offset": 200,
            "tagName": "device",
            "tagOperator": "eq",
            "tagValue": "device_2",
        }
        result = execute_request(self.request("filesystem", allowed, "fs-allowed"))
        self.assertTrue(result["ok"])
        observed = json.loads(arguments_path.read_text(encoding="utf-8"))
        self.assertEqual(
            observed,
            [
                "-disableISO8601",
                "-e",
                "cat --format csv --measurements temperature --start 1000 --end "
                "1999 --limit 3 --offset 200 --tag-filter device eq device_2 "
                "/task_database/telemetry.csv",
            ],
        )
        self.assertEqual(result["resultKind"], "page")
        self.assertEqual(result["stdout"], "")
        self.assertEqual(
            result["page"],
            {
                "columns": ["time", "device", "temperature"],
                "rows": [
                    ["1000", "device_2", "20.0"],
                    ["1100", "device_2", "21.0"],
                ],
                "offset": 200,
                "limit": 2,
                "returned_rows": 2,
                "has_more": True,
                "next_offset": 202,
                "null_value": "\\N",
            },
        )
        artifact = Path(result["artifactDirectory"])
        self.assertIn(
            "1200,device_2,22.0",
            (artifact / "stdout.txt").read_text(encoding="utf-8"),
        )
        for index, parameters in enumerate(
            (
                {"command": "cat", "path": "/other_database/telemetry.csv"},
                {"command": "cat", "startMs": "1000"},
                {"command": "stats", "startMs": 1000},
            )
        ):
            with self.subTest(parameters=parameters):
                with self.assertRaises(ValueError):
                    execute_request(
                        self.request("filesystem", parameters, f"fs-denied-{index}")
                    )

    def test_compact_page_uses_native_numbers_but_preserves_tag_strings(self):
        self.cli.write_text(
            f"#!{sys.executable}\n"
            "print('time,device,temperature')\n"
            "print('1000,007,20.500')\n"
            "print(r'1100,007,\\N')\n",
            encoding="utf-8",
        )
        parameters = {
            "command": "cat",
            "measurement": "temperature",
            "limit": 2,
            "tagName": "device",
            "tagOperator": "eq",
            "tagValue": "007",
        }
        compact_request = self.request("filesystem", parameters, "compact-page")
        compact_request["compactPages"] = True
        compact = execute_request(compact_request)
        artifact = Path(compact["artifactDirectory"])
        standard_page = _structured_page(
            parameters, artifact, fixed_path=compact_request["filesystemPath"]
        )
        self.assertEqual(
            compact["page"]["rows"],
            [[1000, "007", 20.5], [1100, "007", None]],
        )
        self.assertEqual(
            standard_page["rows"],
            [["1000", "007", "20.500"], ["1100", "007", "\\N"]],
        )
        compact_metadata = json.loads((artifact / "metadata.json").read_text())
        self.assertLess(
            compact_metadata["modelOutputBytes"],
            _page_bytes(standard_page),
        )
        self.assertTrue(compact_metadata["compactPages"])

    def test_filesystem_help_is_complete_and_does_not_start_cli(self):
        self.cli.write_text(
            f"#!{sys.executable}\nraise SystemExit('CLI must not start for help')\n",
            encoding="utf-8",
        )
        result = execute_request(
            self.request("filesystem", {"command": "help"}, "fs-help")
        )
        self.assertTrue(result["ok"])
        self.assertEqual(result["resultKind"], "text")
        self.assertIsNone(result["page"])
        self.assertEqual(result["cliProcessMs"], 0.0)
        self.assertIn(
            "Fixed object path: /task_database/telemetry.csv", result["stdout"]
        )
        self.assertIn("startMs (optional integer or string)", result["stdout"])
        self.assertIn("tagOperator (optional enum)", result["stdout"])
        artifact = Path(result["artifactDirectory"])
        self.assertEqual(
            (artifact / "stdout.txt").read_text(encoding="utf-8"), result["stdout"]
        )
        metadata = json.loads((artifact / "metadata.json").read_text(encoding="utf-8"))
        self.assertFalse(metadata["cliStarted"])

    def test_match_uses_segment_page_size_and_resumes_past_five(self):
        self.cli.write_text(
            f"#!{sys.executable}\nimport sys, shlex\n"
            "p = shlex.split(sys.argv[-1])\n"
            "limit = int(p[p.index('--limit')+1]); offset = int(p[p.index('--offset')+1]) if '--offset' in p else 0\n"
            "print('first_time,last_time,distance')\n"
            "for i in list(range(12))[offset:offset+limit]: print(f'{i},{i+1},0')\n"
        )
        scope = dict(command="segments", function="match", measurement="v", refStartMs=0,
                     refEndMs=1, startMs=2, endMs=99)
        def page(**opts):
            request = self.request("filesystem", dict(scope, **opts), f"match-{opts}")
            return execute_request(dict(request, segmentFunctions=True))["page"]
        first = page()
        self.assertEqual(first["returned_rows"], 1)
        self.assertEqual(first["next_offset"], 1)
        rest = page(limit=11, offset=first["next_offset"])
        all_rows = page(limit=12)["rows"]
        self.assertEqual(first["rows"] + rest["rows"], all_rows)
        self.assertEqual(page(limit=5)["rows"], all_rows[:5])
        self.assertIsNone(rest["next_offset"])
        self.assertEqual(page(offset=12)["rows"], [])

    def test_cadence_pages_are_scoped_and_opt_in(self):
        params = dict(
            command="cadence",
            measurement="x",
            tagName="site",
            tagOperator="neq",
            tagValue="c",
            startMs=0,
            endMs=90,
            limit=1,
        )
        request = self.request("filesystem", params, "profile")
        request.update(rollingWindows=True)
        with self.assertRaises(ValueError):
            execute_request(request)
        self.cli.write_text(
            f"#!{sys.executable}\nimport sys\n"
            "cmd=sys.argv[-1]; assert '--start 0' in cmd and '--end 90' in cmd and '--tag-filter site neq c' in cmd\n"
            "print('tag.site,first_time,last_time,sample_count,finite_count,min_delta_ms,max_delta_ms,cadence_ms')\n"
            "print('a,0,90,10,10,10,10,10')\nprint('b,0,90,4,4,30,30,30')\n"
        )
        request.update(samplingCadence=True)
        page = execute_request(request)["page"]
        self.assertEqual(page["next_offset"], 1)
        self.assertEqual(page["rows"], [["a", "0", "90", "10", "10", "10", "10", "10"]])

        # The time-axis summary remains available without enabling sliding windows.
        current = dict(request, rollingWindows=False, callId="timeline",
                       parameters=dict(params, command="stats", timeline="cadence"))
        self.assertEqual(execute_request(current)["page"], page)
        for extra in (dict(cadenceMs=10), dict(window="sliding"), dict(aggregates=["avg"])):
            with self.subTest(extra=extra), self.assertRaisesRegex(ValueError, next(iter(extra))):
                execute_request(dict(current, parameters=dict(current["parameters"], **extra)))
        with self.assertRaisesRegex(ValueError, "samplingCadence"):
            execute_request(dict(current, samplingCadence=False))

    def test_cadence_preserves_the_old_empty_page_and_only_diagnoses_first_page(self):
        self.cli.write_text(
            f"#!{sys.executable}\nimport sys\n"
            "if sys.argv[-1].startswith('cadence '):\n"
            " print('tag.site,first_time,last_time,sample_count,finite_count,min_delta_ms,max_delta_ms,cadence_ms')\n"
            " print('a,0,90,10,10,10,10,10')\n"
            "else: print('tag.site,first_time,last_time,sample_count,score')\n"
        )
        params = dict(
            command="rolling", measurement="x", widthMs=40, cadenceMs=20, metric="avg"
        )
        for call, enabled, offset, expect in (
            ("old", False, 0, False),
            ("new", True, 0, True),
            ("past", True, 1, False),
        ):
            request = self.request("filesystem", dict(params, offset=offset), call)
            request.update(rollingWindows=True, samplingCadence=enabled)
            result = execute_request(request)
            self.assertEqual(result["page"]["rows"], [])
            self.assertEqual("cadence_diagnostic" in result["page"], expect)
            self.assertEqual(
                (Path(result["artifactDirectory"]) / "cadence-diagnostic").exists(),
                expect,
            )
            if expect:
                self.assertIn(
                    "Observed regular period is 10 ms",
                    result["page"]["cadence_diagnostic"],
                )

    def test_rolling_contract_and_ranked_page(self):
        params = dict(
            command="rolling",
            widthMs=40,
            cadenceMs=10,
            measurement="x",
            metric="var_samp",
            order="desc",
            top=2,
            limit=1,
        )
        request = self.request("filesystem", params)
        with self.assertRaises(ValueError):
            execute_request(request)
        request.update(rollingWindows=True, compactPages=True)
        for changes in (
            {"widthMs": 39},
            {"strideSamples": 0},
            {"metric": "sum"},
            {"order": "time"},
        ):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                execute_request(dict(request, parameters=dict(params, **changes)))
        self.cli.write_text(
            f"#!{sys.executable}\n"
            "print('tag.site,first_time,last_time,sample_count,score')\n"
            "print('a,10,40,4,1.5')\nprint('a,20,50,4,1.2')\n"
        )
        page = execute_request(request)["page"]
        self.assertEqual(
            page["rows"],
            [
                [
                    "a",
                    "10",
                    "40",
                    "4",
                    "1.5",
                    "1970-01-01T00:00:00.010Z",
                    "1970-01-01T00:00:00.040Z",
                ]
            ],
        )
        self.assertEqual(page["columns"][-2:], ["first_sample_utc", "last_sample_utc"])
        self.assertIn("inclusive UTC ms=[-inf,+inf]", page["ranking"])
        self.assertIn("var_samp desc per entity", page["ranking"])
        self.assertIn("stride_samples=1", page["ranking"])
        self.assertEqual(page["next_offset"], 1)

    def test_ranked_scope_and_entity_winners_across_pages(self):
        params = dict(
            command="rolling",
            measurement="x",
            metric="avg",
            order="asc",
            widthMs=20,
            cadenceMs=10,
            strideSamples=2,
            top=2,
            startMs=-1000,
            tagName="site",
            tagOperator="neq",
            tagValue="z",
            limit=2,
        )
        self.cli.write_text(
            f"#!{sys.executable}\nimport shlex, sys\n"
            "args=shlex.split(sys.argv[-1])\n"
            "offset=int(args[args.index('--offset')+1]) if '--offset' in args else 0\n"
            "limit=int(args[args.index('--limit')+1])\n"
            "print('tag.site,tag.sensor,first_time,last_time,sample_count,score')\n"
            "rows=['a,1,-10,0,2,1','a,1,10,20,2,1','a,2,30,40,2,1']\n"
            "print(''.join(row+'\\n' for row in rows[offset:offset+limit]), end='')\n"
        )

        def read_page(call_id, **changes):
            request = self.request("filesystem", dict(params, **changes), call_id)
            return execute_request(dict(request, rollingWindows=True))["page"]

        first = read_page("ranked")
        self.assertEqual(
            first["rows"][0][-2:], ["1969-12-31T23:59:59.990Z", "1970-01-01T00:00:00Z"]
        )
        self.assertEqual(first["rows"][1][-2:], [r"\N", r"\N"])
        self.assertEqual(
            first["ranking"],
            '/task_database/telemetry.csv field=x, TAG=site neq "z", '
            "inclusive UTC ms=[-1000,+inf], avg asc per entity (top=2), width=20ms, cadence=10ms, "
            "stride_samples=2, ties=earliest first_time",
        )
        self.assertEqual(first["next_offset"], 2)
        overlap = read_page("middle", offset=1)
        self.assertIsNone(overlap["next_offset"])
        self.assertEqual(overlap["rows"][0], first["rows"][1])
        self.assertEqual(
            overlap["rows"][1][-2:],
            ["1970-01-01T00:00:00.030Z", "1970-01-01T00:00:00.040Z"],
        )
        self.assertEqual(read_page("next", offset=2)["rows"], overlap["rows"][1:])
        empty = read_page("after", offset=3)
        self.assertEqual(empty["rows"], [])
        self.assertIsNone(empty["next_offset"])
        self.assertNotIn("ranking", empty)
        del params["top"]
        chrono = read_page("chronological", order="time")
        self.assertNotIn("ranking", chrono)
        self.assertNotIn("first_sample_utc", chrono["columns"])

    def test_runs_are_opt_in_and_page_complete_segments(self):
        parameters = dict(
            command="runs", measurement="x", op="ge", threshold="-1.20", limit=1
        )
        request = self.request("filesystem", parameters)
        with self.assertRaises(ValueError):
            execute_request(request)
        self.cli.write_text(
            f"#!{sys.executable}\n"
            "print('object,tag.site,field,first_time,last_time,sample_count')\n"
            "print('tbl,A,x,9007199254740993,9007199254740995,2')\n"
            "print('tbl,B,x,9007199254740994,9007199254740994,1')\n",
            encoding="utf-8",
        )
        request.update(predicateRuns=True, compactPages=True)
        page = execute_request(request)["page"]
        self.assertEqual(
            page["columns"],
            [
                "tag.site",
                "first_time",
                "last_time",
                "sample_count",
                "first_sample_utc",
                "last_sample_utc",
            ],
        )
        self.assertEqual(
            page["rows"],
            [
                [
                    "A",
                    "9007199254740993",
                    "9007199254740995",
                    "2",
                    "+287396-10-12T08:59:00.993Z",
                    "+287396-10-12T08:59:00.995Z",
                ]
            ],
        )
        self.assertEqual(page["next_offset"], 1)
        for changes in (
            {"op": "contains"},
            {"threshold": "NaN"},
            {"threshold": "0;foo"},
            {"command": "cat"},
            {"command": "runs", "aggregates": ["min"]},
        ):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                execute_request(dict(request, parameters=dict(parameters, **changes)))

    def test_boundary_contract_and_evidence_are_loaded_on_demand(self):
        request = dict(
            self.request("filesystem", {"command": "boundary"}), coreExpansion=True
        )
        with self.assertRaises(ValueError):
            execute_request(request)
        catalog = execute_request(
            dict(
                request,
                shapeBoundary=True,
                parameters={"command": "help"},
                callId="catalog",
            )
        )
        self.assertIn("- boundary:", catalog["stdout"])
        self.assertNotIn("adverse depth", catalog["stdout"])
        contract = execute_request(dict(request, shapeBoundary=True, callId="contract"))
        self.assertIn("adverse depth", contract["stdout"])
        self.assertIsNone(contract["page"])
        self.cli.write_text(
            f"#!{sys.executable}\nimport sys\nassert sys.argv[-1].startswith('boundary ')\n"
            "print('tag.site,first_time,last_time,left_background_median,right_adverse_depth,right_adverse_steps')\n"
            "print('a,0,10,2,0.2,1')\n"
        )
        params = dict(command="boundary", measurement="x", coreStartMs=2, coreEndMs=4)
        page = execute_request(
            dict(request, shapeBoundary=True, parameters=params, callId="calc")
        )["page"]
        row = dict(zip(page["columns"], page["rows"][0]))
        self.assertEqual(row["right_adverse_depth"], "0.2")
        self.assertEqual(row["first_sample_utc"], "1970-01-01T00:00:00Z")
        with self.assertRaises(ValueError):
            execute_request(
                dict(request, shapeBoundary=True, parameters=dict(params, detail=True))
            )

    def test_expand_is_opt_in_and_preserves_core_and_stops(self):
        params = dict(command="expand", measurement="x", coreStartMs=10, coreEndMs=20)
        request = self.request("filesystem", params)
        with self.assertRaises(ValueError):
            execute_request(request)
        request["coreExpansion"] = True
        self.cli.write_text(
            f"#!{sys.executable}\nimport sys\nassert '--core-start 10 --core-end 20' in sys.argv[-1]\n"
            "print('tag.site,core_start,core_end,core_count,first_time,last_time,sample_count,left_stop,right_stop')\n"
            "print('a,10,20,2,0,30,4,flat,reversal')\n"
            "print('b,10,20,2,1,31,4,reversal,flat')\n"
        )
        full = execute_request(dict(request, callId="baseline"))["page"]
        self.assertIn("left_stop", full["columns"])
        with self.assertRaises(ValueError):
            execute_request(dict(request, parameters=dict(params, detail=True)))
        request["progressiveExpansion"] = True
        page = execute_request(request)["page"]
        self.assertEqual(
            page["columns"], ["tag.site", "first_sample_utc", "last_sample_utc"]
        )
        self.assertEqual(
            page["rows"][1],
            ["b", "1970-01-01T00:00:00.001Z", "1970-01-01T00:00:00.031Z"],
        )
        page = execute_request(
            dict(request, callId="detailed", parameters=dict(params, detail=True))
        )["page"]
        row = dict(zip(page["columns"], page["rows"][0]))
        self.assertEqual(
            [
                row[k]
                for k in (
                    "core_start",
                    "core_end",
                    "core_count",
                    "sample_count",
                    "left_stop",
                    "right_stop",
                )
            ],
            ["10", "20", "2", "4", "flat", "reversal"],
        )
        self.assertEqual(row["first_sample_utc"], "1970-01-01T00:00:00Z")
        for changes in [
            dict(detail="true"),
            dict(coreEndMs=9),
            dict(startMs=11),
            dict(coreEndMs=True),
            dict(command="cat"),
        ]:
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                execute_request(dict(request, parameters=dict(params, **changes)))

    def test_unified_core_policy_execution_and_receipt(self):
        args = dict(command="expand", measurement="x", coreStartMs=1, coreEndMs=2)
        request = dict(self.request("filesystem", args), unifiedWindows=True, coreExpansion=True,
                       progressiveExpansion=True, shapeBoundary=True)
        help_text = execute_request(dict(request, parameters={"command": "help"}))["stdout"]
        self.assertIn("reversalPolicy=stop", help_text)
        self.assertNotIn("- boundary:", help_text)
        self.cli.write_text(
            f"#!{sys.executable}\nimport sys\n"
            "assert '--flat-endpoint exclude' in sys.argv[-1] and '--reversal-policy bridge_short' in sys.argv[-1]\n"
            "print('first_time,last_time,right_bridges')\nprint('0,3,1')\n"
        )
        selected = dict(args, reversalPolicy="bridge_short", flatEndpoint="exclude")
        page = execute_request(dict(request, callId="mixed", parameters=selected))["page"]
        self.assertEqual(page["columns"], ["first_sample_utc", "last_sample_utc"])
        self.assertIn("bridge_short", page["boundary_rule"])
        self.assertIn("exclude", page["boundary_rule"])
        with self.assertRaisesRegex(ValueError, "reversalPolicy"):
            execute_request(dict(request, shapeBoundary=False, parameters=selected))
        with self.assertRaisesRegex(ValueError, "flatEndpoint"):
            execute_request(dict(request, parameters=dict(args, flatEndpoint="all")))
        with self.assertRaisesRegex(ValueError, "flatEndpoint"):
            execute_request(dict(request, parameters=dict(command="cat", flatEndpoint="include")))

    def test_expand_empty_core_distinguishes_first_page_from_end_of_pagination(self):
        params = dict(command="expand", measurement="x", coreStartMs=1, coreEndMs=1)
        self.cli.write_text(f"#!{sys.executable}\nprint('first_time,last_time')\n")
        for offset in (0, 1):
            req = self.request(
                "filesystem", dict(params, offset=offset), call_id=f"empty-{offset}"
            )
            page = execute_request(
                dict(req, coreExpansion=True, progressiveExpansion=True)
            )["page"]
            self.assertEqual(page["rows"], [])
            self.assertEqual(
                page.get("status"), "no_matching_core" if offset == 0 else None
            )

    def test_runs_neighbors_survive_page_projection(self):
        params = dict(
            command="runs",
            measurement="x",
            op="gt",
            threshold="0",
            neighbors="both",
            limit=1,
        )
        req = dict(
            self.request("filesystem", params), predicateRuns=True, compactPages=True
        )
        self.cli.write_text(
            f"#!{sys.executable}\nimport sys\nassert '--neighbors both' in sys.argv[-1]\n"
            "print('tag.site,first_time,last_time,sample_count,predecessor_time,predecessor_value,predecessor_scope,successor_time,successor_value,successor_scope')\n"
            "print(r'A,1,2,2,0,0,outside,\\N,\\N,missing')\n"
        )
        page = execute_request(req)["page"]
        row = dict(zip(page["columns"], page["rows"][0]))
        self.assertEqual(
            (
                row["predecessor_time"],
                row["predecessor_value"],
                row["predecessor_scope"],
            ),
            ("0", "0", "outside"),
        )
        self.assertEqual(
            (row["successor_time"], row["successor_scope"]),
            (page["null_value"], "missing"),
        )
        self.assertIn("first_sample_utc", row)
        for invalid in [
            dict(params, neighbors="bad"),
            dict(command="cat", neighbors="both"),
        ]:
            with self.assertRaises(ValueError):
                execute_request(dict(req, parameters=invalid))

    def test_runs_utc_annotates_only_the_visible_page_head(self):
        path = self.root / "stdout.txt"
        header = "tag.site,first_time,last_time,sample_count\n"
        rows = ["A,1000,1500,2\n", "B,0,1,2\n", "B,-1000,-1,2\n"]
        params = dict(command="runs", order="time_desc", limit=2)

        def page(offset):
            path.write_text(header + "".join(rows[offset:]))
            return _structured_page(
                dict(params, offset=offset), self.root, fixed_path="/d/t.csv"
            )

        head = page(0)
        self.assertEqual(head["next_offset"], 2)
        self.assertEqual(
            head["rows"][0][-2:], ["1970-01-01T00:00:01Z", "1970-01-01T00:00:01.500Z"]
        )
        self.assertEqual(head["rows"][1][-2:], [head["null_value"]] * 2)
        tail = page(head["next_offset"])
        self.assertEqual(
            tail["rows"][0][-2:], ["1969-12-31T23:59:59Z", "1969-12-31T23:59:59.999Z"]
        )
        self.assertIsNone(tail["next_offset"])
        self.assertEqual(page(3)["rows"], [])
        self.assertNotIn("first_sample_utc", page(3)["columns"])

    def test_typed_raw_ablation_keeps_csv_without_page_metadata(self):
        self.cli.write_text(
            f"#!{sys.executable}\nprint('time,device,value')\nprint('1000,device_2,20.0')\n",
            encoding="utf-8",
        )
        request = self.request("filesystem", {"command": "cat", "limit": 2}, "fs-raw")
        request["structuredPages"] = False
        result = execute_request(request)
        self.assertTrue(result["ok"])
        self.assertEqual(result["resultKind"], "text")
        self.assertIsNone(result["page"])
        self.assertEqual(result["stdout"], "time,device,value\n1000,device_2,20.0\n")

    def test_window_stats_resume_rows_across_entities_and_skip_empty_windows(self):
        header = "window_index,window_start,window_end,tag.id,field,count,sum\n"
        data = ("2,10,20,b,v,1,9007199254740993\n"
                "0,5,5,b,v,1,7\n"
                "0,5,5,a,v,1,9\n")
        params = dict(windows=[[5, 5], [6, 6], [10, 20]], limit=2)
        with tempfile.TemporaryDirectory() as directory:
            work = Path(directory)
            (work / "stdout.txt").write_text(header + data)
            first = _stats_windows_page(params, work, "/db/table.csv")
            self.assertEqual([row[3] for row in first["rows"]], ["a", "b"])
            self.assertEqual(first["next_offset"], 2)
            second = _stats_windows_page(dict(params, offset=2), work, "/db/table.csv")
            self.assertEqual(second["rows"][0], [2, "10", "20", "b", "v", "1", "9007199254740993"])
            self.assertFalse(second["has_more"])
            (work / "stdout.txt").write_text(header)
            self.assertEqual(_stats_windows_page(params, work, "/db/table.csv")["rows"], [])

    def test_structured_page_shrinks_at_the_model_byte_budget(self):
        output = self.root / "wide-page"
        output.mkdir()
        rows = ["time,device,value"] + [
            f"{index},device_2,{'x' * 200}" for index in range(500)
        ]
        (output / "stdout.txt").write_text("\n".join(rows) + "\n", encoding="utf-8")
        for offset in (0, 1000):
            with self.subTest(offset=offset):
                page = _structured_page(
                    {"command": "cat", "limit": 500, "offset": offset},
                    output,
                    fixed_path="/db/data.csv",
                )
                self.assertEqual(list(page)[-1], "rows")
                self.assertEqual("field_meanings" in page, offset == 0)
                self.assertLessEqual(_page_bytes(page), MAX_PAGE_RENDER_BYTES)
                self.assertLess(page["returned_rows"], 500)
                self.assertTrue(page["has_more"])
                self.assertEqual(page["next_offset"], offset + page["returned_rows"])

    def test_controlled_baseline_selects_only_the_requested_interface(self):
        patch_path, environment = controlled_baseline(
            "sql",
            "task_database",
            self.root / "trial",
            "/experiment/bin/dsh-exp",
        )
        self.assertEqual(patch_path.name, "dsh-baseline.patch.yml")
        self.assertEqual(environment["EXP_DSH_TOOL_MODE"], "sql")
        self.assertEqual(
            environment["EXP_DSH_TOOLS_MODULE"],
            "file:///experiment/runtime/agent/node_modules/%40deepseek-ai/"
            "dsh-tools/lib/index.js",
        )
        self.assertEqual(environment["EXP_TASK_DATABASE"], "task_database")
        self.assertEqual(
            environment["EXP_IOTDB_TOOL_EXECUTABLE"], "/experiment/bin/iotdb-sql"
        )
        _, fs_environment = controlled_baseline(
            "filesystem",
            "task_database",
            self.root / "fs-trial",
            "/experiment/bin/dsh-exp",
            filesystem_path="/task_database/telemetry.csv",
        )
        self.assertEqual(
            fs_environment["EXP_TASK_FS_PATH"], "/task_database/telemetry.csv"
        )
        self.assertEqual(fs_environment["EXP_FS_STRUCTURED_PAGES"], "true")
        self.assertEqual(fs_environment["EXP_FS_COMPACT_PAGES"], "false")
        self.assertEqual(fs_environment["EXP_FS_FILTERED_STATS"], "false")
        self.assertEqual(fs_environment["EXP_FS_CORE_EXPANSION"], "false")
        self.assertEqual(fs_environment["EXP_FS_PROGRESSIVE_EXPANSION"], "false")
        _, raw_environment = controlled_baseline(
            "filesystem",
            "task_database",
            self.root / "raw-fs-trial",
            "/experiment/bin/dsh-exp",
            filesystem_path="/task_database/telemetry.csv",
            structured_pages=False,
        )
        self.assertEqual(raw_environment["EXP_FS_STRUCTURED_PAGES"], "false")
        self.assertEqual(raw_environment["EXP_FS_COMPACT_PAGES"], "false")
        _, compact_environment = controlled_baseline(
            "filesystem",
            "task_database",
            self.root / "compact-fs-trial",
            "/experiment/bin/dsh-exp",
            progressive_expansion=True,
            filesystem_path="/task_database/telemetry.csv",
            compact_pages=True,
        )
        self.assertEqual(compact_environment["EXP_FS_STRUCTURED_PAGES"], "true")
        self.assertEqual(compact_environment["EXP_FS_COMPACT_PAGES"], "true")
        self.assertEqual(compact_environment["EXP_FS_CORE_EXPANSION"], "true")
        self.assertEqual(compact_environment["EXP_FS_PROGRESSIVE_EXPANSION"], "true")
        _, stats_environment = controlled_baseline(
            "filesystem",
            "task_database",
            self.root / "filtered-stats-trial",
            "/experiment/bin/dsh-exp",
            filesystem_path="/task_database/telemetry.csv",
            compact_pages=True,
            filtered_stats=True,
        )
        self.assertEqual(stats_environment["EXP_FS_FILTERED_STATS"], "true")
        with self.assertRaises(ValueError):
            controlled_baseline(
                "filesystem",
                "task_database; DROP DATABASE x",
                self.root / "trial-2",
                "/experiment/bin/dsh-exp",
            )
        with self.assertRaises(ValueError):
            controlled_baseline(
                "filesystem",
                "task_database",
                self.root / "trial-3",
                "/experiment/bin/dsh-exp",
                filesystem_path="/other_database/telemetry.csv",
            )


if __name__ == "__main__":
    unittest.main()
