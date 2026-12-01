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

"""Measure record bytes added to the archived E2 tool replies. Run on the experiment host."""

import argparse
import hashlib
import json
from pathlib import Path
from statistics import median


def audit(root):
    source = root / "deliverables/natural/trial-results.json"
    rows = json.loads(source.read_bytes())
    arms = {arm: {(r["q"], r["r"]): r for r in rows if r["arm"] == arm}
            for arm in ("Hauto", "Hopt")}
    if arms["Hauto"].keys() != arms["Hopt"].keys():
        raise ValueError("Incomplete exposure comparison")
    events = []
    sessions = []
    for (question, repeat), trial in arms["Hauto"].items():
        calls = {c["id"]: c for c in trial["calls"]}
        used = {x["source_call"] for x in trial["refs"] if x["mode"] == "default"}
        baseline = arms["Hopt"][question, repeat]
        sessions.append(dict(question=question, repeat=repeat,
                             default_responses=trial["expanded_default"],
                             total_token_delta=trial["tokens"] - baseline["tokens"]))
        for item in trial["rich"]:
            if item["mode"] != "default":
                continue
            ident = item["id"]
            folder = "call-" + hashlib.sha256(ident.encode()).hexdigest()[:20]
            path = (root / "natural/Hauto/trials" / question / f"r{repeat}"
                    / "tool-output" / folder / "result.json")
            original = json.loads(path.read_bytes())["content"]
            payload = json.loads(original)
            if json.dumps(payload, ensure_ascii=False) != original:
                raise ValueError(f"Wire encoding mismatch in {path}")
            if "entries" not in payload or not payload.pop("records"):
                raise ValueError(f"Missing scalar or record view in {path}")
            before = len(json.dumps(payload, ensure_ascii=False).encode())
            after = len(original.encode())
            if after != calls[ident]["bytes"]:
                raise ValueError(f"Archived length mismatch in {path}")
            events.append(dict(question=question, repeat=repeat, call_id=ident,
                               position=item["i"], scalar_bytes=before, full_bytes=after,
                               added_bytes=after-before, matched_later=ident in used))
    if len(events) != sum(s["default_responses"] for s in sessions):
        raise ValueError("Exposure count mismatch")
    sizes = [e["added_bytes"] for e in events]
    return dict(source_sha256=hashlib.sha256(source.read_bytes()).hexdigest(),
                units="UTF-8 tool content bytes; same trajectory, records key removed",
                wire_bytes_added=sum(sizes), median_bytes_added=median(sizes) if sizes else None,
                responses_with_later_match=sum(e["matched_later"] for e in events),
                sessions=sessions, responses=events)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path, help="E2 experiment root")
    print(json.dumps(audit(parser.parse_args().root), ensure_ascii=False, indent=2))
