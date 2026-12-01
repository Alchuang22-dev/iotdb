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

"""Seal the tutor's first mechanism prediction against calls in the audited discovery packet."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import tempfile


def seal(traces, audit_file, card_file, destination):
    audit = {r["q"]: r["projection"] for r in json.loads(audit_file.read_bytes())}
    card = json.loads(card_file.read_bytes())
    for key in ("bottleneck", "sql_alternative", "opportunity", "negative_control", "falsifier"):
        if not isinstance(card.get(key), str) or not card[key].strip():
            raise ValueError(f"Missing prediction: {key}")
    if card.get("choice") not in ("keep_sql", "improve_sql_use", "change_interface", "undecided"):
        raise ValueError("Unknown choice")
    seen = set()
    if not isinstance(card.get("evidence"), list) or not card["evidence"]:
        raise ValueError("Cite at least one observed tool call")
    for ref in card["evidence"]:
        q, call = ref["question"], ref["call_id"]
        if q not in audit or (q, call) in seen:
            raise ValueError("Unknown question or duplicate reference")
        seen.add((q, call))
        data = (traces / q / "events.jsonl").read_bytes()
        if hashlib.sha256(data).hexdigest() != audit[q]:
            raise ValueError(f"Discovery trace changed: {q}")
        events = map(json.loads, data.splitlines())
        if not any(e["type"] == "tool/call" and e["data"]["callId"] == call for e in events):
            raise ValueError(f"Unknown call in {q}: {call}")
    receipt = dict(card=card, sealed_at_utc=datetime.now(timezone.utc).isoformat(),
                   input_audit_sha256=hashlib.sha256(audit_file.read_bytes()).hexdigest(),
                   card_sha256=hashlib.sha256(card_file.read_bytes()).hexdigest())
    with tempfile.NamedTemporaryFile(dir=destination.parent, delete=False) as out:
        temp = Path(out.name)
        out.write((json.dumps(receipt, indent=2, ensure_ascii=False) + "\n").encode())
    try:
        os.link(temp, destination)  # An existing first prediction cannot be overwritten.
    finally:
        temp.unlink()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    for arg in ("traces", "audit", "card", "destination"):
        p.add_argument(arg, type=Path)
    args = p.parse_args()
    seal(args.traces, args.audit, args.card, args.destination)
