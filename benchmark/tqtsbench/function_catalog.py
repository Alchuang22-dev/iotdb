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

"""Shared, installation-validated function metadata and semantic lookup."""
import json
import re
from pathlib import Path

CATALOG = Path(__file__).with_name("function-catalog.json")

def function_entries(interface, query="", name=None, names=None):
    if interface not in ("sql", "sql-batch", "fs"):
        raise ValueError("Expected sql or fs interface")
    if not isinstance(query, str) or len(query) > 256:
        raise ValueError("Expected a short search string")
    entries = json.loads(CATALOG.read_text())["functions"]
    if names is not None:
        if not isinstance(names, list) or any(not isinstance(n, str) for n in names):
            raise ValueError("Function capability names must be a list of strings")
        known = {e["name"] for e in entries}
        if not set(names) <= known:
            raise ValueError("Unknown function capability")
        entries = [e for e in entries if e["name"] in names]
    tokens = set(re.findall(r"[^\W_]+", query.casefold()))
    if name is not None:
        entries = [e for e in entries if e["name"] == name.upper()]
        if not entries:
            raise ValueError("Unknown function in this directory")
    elif tokens:
        matches = [e for e in entries if e["name"].lower() in tokens or tokens.intersection(e["tags"])]
        entries = matches or (entries if tokens.intersection({"mean", "average", "averages", "avg", "平均"}) else [])
    return [{**{k:v for k,v in e.items() if k not in ("tags", "templates")},
             "template":({"statements": [e["templates"]["sql"]["sql"]]} if interface == "sql-batch" else e["templates"][interface])} for e in entries]

def function_page(interface, query="", name=None, offset=0, limit=20, names=None):
    if type(offset) is not int or offset < 0 or type(limit) is not int or not 1 <= limit <= 40:
        raise ValueError("offset >= 0; limit must be 1..40")
    rows = function_entries(interface, query, name, names)
    page = rows[offset:offset+limit]
    more = offset+len(page) < len(rows)
    return {"rows":page, "matched":len(rows), "offset":offset,
            "next_offset":offset+len(page) if more else None,
            "has_more":more, "is_error":False}
