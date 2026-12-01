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

import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from receipt_submission import resolve_final_table


class ReceiptSubmissionTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def store(self, name, kind, args, payload, error=False):
        key = hashlib.sha256(name.encode()).hexdigest()[:20]
        folder = self.root / ("call-" + key)
        folder.mkdir()
        (folder / "request.json").write_text(json.dumps(dict(callId=name, kind=kind, arguments=args)))
        (folder / "result.json").write_text(json.dumps(dict(isError=error, content=json.dumps(payload))))
        return {"id": key}

    def select(self, *refs):
        return resolve_final_table({"final_table": {"receipts": list(refs)}}, self.root)["final_table"]

    @staticmethod
    def statement(index, values):
        lines = ["+-----+", "|value|", "+-----+", *["|" + v + "|" for v in values],
                 "+-----+", f"Total line number = {len(values)}"]
        return dict(statement_index=index, is_error=False, truncated=False, stdout="\n".join(lines))

    def test_explicit_batch_index_and_append(self):
        ref = self.store("a", "sql", {}, {"results": [self.statement(0, ["9"]), self.statement(1, ["null", "1.200", "1.200"])]})
        self.assertEqual(self.select(dict(ref, statement=1), dict(ref, statement=0)),
                         {"columns": ["value"], "rows": [[None], ["1.200"], ["1.200"], ["9"]]})

    def test_invalid_selections_never_fall_back(self):
        item = self.statement(0, ["1"])
        ref = self.store("b", "sql", {}, {"results": [item]})
        bad = self.store("c", "sql", {}, {"results": [dict(item, truncated=True)]})
        short = self.store("d", "sql", {}, {"results": [dict(item, stdout=item["stdout"].replace("number = 1", "number = 2"))]})
        for refs in [[dict(ref, statement=2)], [dict(ref, statement=True)], [dict(bad, statement=0)],
                     [dict(short, statement=0)], [dict(ref, statement=0)] * 2, [{"id": "0"*20, "statement": 0}]]:
            with self.subTest(refs=refs), self.assertRaises(ValueError):
                self.select(*refs)
        with self.assertRaises(ValueError):
            resolve_final_table({"final_table": {"receipts": [ref], "columns": ["v"], "rows": [[1]]}}, self.root)

    def test_paged_fs_requires_contiguous_scope(self):
        args = {"command": "head", "path": "/a"}
        first = self.store("page0", "fs", args, {"rows": [{"x": 1}], "has_more": True, "next_offset": 1})
        next_page = self.store("page1", "fs", dict(args, offset=1), {"rows": [{"x": None}], "has_more": False})
        other = self.store("other", "fs", dict(args, path="/b", offset=1), {"rows": [{"x": 42}]})
        self.assertEqual(self.select(first, next_page)["rows"], [[1], [None]])
        for refs in [(first,), (next_page,), (first, other)]:
            with self.assertRaises(ValueError):
                self.select(*refs)

    def test_existing_inline_format(self):
        final = {"final_table": {"columns": ["x"], "rows": [[False]]}}
        self.assertIs(resolve_final_table(final, self.root), final)
