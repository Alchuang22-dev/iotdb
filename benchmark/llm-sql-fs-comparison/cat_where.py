#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import math
import re

def encode_where(predicate, error):
    """Compile the typed JSON contract to the numeric CLI argument."""
    def leaf(value, path):
        if not isinstance(value, dict) or set(value) != {"field", "op", "values"}:
            raise error(f"{path} requires exactly field, op and values")
        field, op, values = value["field"], value["op"], value["values"]
        if not isinstance(field, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", field):
            raise error(f"{path}.field must name a numeric FIELD")
        if op not in ("eq", "ne", "gt", "ge", "lt", "le", "in"):
            raise error(f"{path}.op allows eq, ne, gt, ge, lt, le and in")
        if not isinstance(values, list) or not 1 <= len(values) <= 64 or (op != "in" and len(values) != 1):
            raise error(f"{path}.values requires one number, or 1..64 for in")
        if any(type(v) not in (int, float) or len(str(v)) > 64 or not math.isfinite(v) for v in values):
            raise error(f"{path}.values requires finite numbers")
        return field + ":" + op + ":" + ",".join(map(str, values))

    if isinstance(predicate, dict) and "all" in predicate:
        if set(predicate) != {"all"} or not isinstance(predicate["all"], list) or not predicate["all"]:
            raise error("where.all requires a nonempty array of leaves and no sibling keys")
        return "@".join(leaf(v, f"where.all[{i}]") for i, v in enumerate(predicate["all"]))
    return leaf(predicate, "where")
