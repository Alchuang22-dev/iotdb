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

"""Freeze an evaluator protocol, check an interface snapshot and dispatch its registered runner."""

import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


def read(path):
    return json.loads(path.read_text())


def write(path, value):
    with tempfile.NamedTemporaryFile("w", dir=path.parent, delete=False) as stream:
        json.dump(value, stream, indent=2, ensure_ascii=False)
        stream.write("\n")
    os.replace(stream.name, path)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def inventory(directory):
    return {str(f.relative_to(directory)): sha(f) for f in sorted(directory.rglob("*"))
            if f.is_file() and "__pycache__" not in f.parts}


def freeze(work, profile, parent, evaluator, selection, sealed, score_review):
    require(not (work / "state.json").exists(), "Round already frozen")
    spec = read(profile)
    files = spec["files"]
    checks = spec["target"] + spec["preserve"]
    require(files and len(files) == len(set(files)) and
            all(Path(f).name == f and f not in (".", "..") for f in files), "Invalid snapshot files")
    require(set(spec["allowed"]) <= set(files) and spec["entry"] in files and
            spec["entry"] not in spec["allowed"], "Launcher or scope invalid")
    require(spec["target"] and spec["preserve"] and len(set(checks)) == len(checks),
            "Require distinct target and preservation checks")
    require(type(spec["budget"]) is int and spec["budget"] > 0, "Invalid budget")
    if spec["entry"] == "bounded_entry.py":
        require(spec["budget"] == 1, "Bounded comparison admits one proposal per development lane")
        argv = spec["argv"]
        require(argv.count("--arm") == 1 and argv.index("--arm") + 1 < len(argv),
                "Register the comparison arm")
        arm = argv[argv.index("--arm") + 1]
        allowed = set(spec["allowed"])
        fs_files = {"fs-discovery-tools.mjs", "fs_tool_runner.py", "native_fs.py"}
        require(arm in ("S+", "H") and
                (allowed <= {"student-skill.md"} or (arm == "H" and allowed <= fs_files)),
                "Register one edit target: a shared recipe or a hybrid-only FS change")
    require(spec["argv"].count("{selection}") == spec["argv"].count("{output}") == 1,
            "Register the selection and output placeholders")
    ids = [q["id"] for q in read(selection)["selected"]]
    require(ids and len(ids) == len(set(ids)) and
            not set(ids).intersection(read(sealed)["heldout_ids_only"]), "Invalid development split")
    holds = sorted(set(ids).intersection(read(score_review)["strict_score_holds"]))
    if holds:
        require(spec["entry"] in ("run_access_shape.py", "bounded_entry.py") and "--prepare-only" in spec["argv"]
                and "--run" not in spec["argv"],
                "Unresolved scoring contract on selected questions: " + ", ".join(holds))
    # Stage all files before publication. A failed freeze leaves no partial round.
    with tempfile.TemporaryDirectory(dir=work) as tmp:
        frozen = Path(tmp) / "protocol"
        (frozen / "parent").mkdir(parents=True)
        for name in files:
            shutil.copyfile(parent / name, frozen / "parent" / name)
        for name, src in [("check.py", evaluator), ("selection.json", selection), ("profile.json", profile),
                          ("score_review.json", score_review)]:
            shutil.copyfile(src, frozen / name)
        manifest = inventory(frozen)
        dest = work / "protocol"
        if dest.exists():
            require(inventory(dest) == manifest, "Conflicting unpublished protocol")
        else:
            frozen.rename(dest)
    write(work / "state.json", dict(protocol=manifest, sealed_sha256=sha(sealed),
                                    development_ids=ids, strict_score_holds=holds, attempts=[], accepted=None))


def check(work, state, spec, candidate):
    attempts = state["attempts"]
    require(len(attempts) < spec["budget"], "Proposal budget exhausted")
    index = len(attempts) + 1
    # Publish a reservation first so interrupted checks consume their budget.
    item = dict(index=index, status="incomplete")
    attempts.append(item)
    write(work / "state.json", state)
    snapshot = work / f"candidate-{index}"
    snapshot.mkdir()
    parent = work / "protocol/parent"
    for name in spec["files"]:
        shutil.copyfile(candidate / name, snapshot / name)
    files = inventory(snapshot)
    unexpected = [name for name in files if sha(parent / name) != files[name]
                  and name not in spec["allowed"]]
    item.update(files=files, unauthorized_changes=unexpected)
    if not unexpected:
        evaluator = work / "protocol/check.py"
        proc = subprocess.run([sys.executable, "-B", str(evaluator), str(parent), str(snapshot)],
                              capture_output=True, text=True, timeout=180)
        require(proc.returncode == 0, "Evaluator failed: " + proc.stderr[-1000:])
        checks = json.loads(proc.stdout)
        names = set(spec["target"] + spec["preserve"])
        require(isinstance(checks, dict) and set(checks) == names and
                all(type(c["passed"]) is bool for c in checks.values()), "Incomplete evaluator verdict")
        item["checks"] = checks
        item["failed"] = sorted(k for k in checks if not checks[k]["passed"])
    passed = not unexpected and not item.get("failed")
    require(inventory(snapshot) == files and inventory(work / "protocol") == state["protocol"],
            "Inputs changed during contract checks")
    item["status"] = "contract_pass" if passed else "rejected"
    if passed:
        state["accepted"] = index
    write(work / "state.json", state)
    print(json.dumps(dict(attempt=index, status=item["status"], failed=item.get("failed", []),
                          unauthorized=unexpected, accepted=state["accepted"])))
    return 0 if passed else 1


def dispatch(work, state, spec, index):
    require(index == state["accepted"] and index is not None,
            "Requested candidate has no current passing verdict")
    item = state["attempts"][index - 1]
    snapshot = work / f"candidate-{index}"
    require(inventory(snapshot) == item["files"], "Candidate changed after verification")
    bindings = {"{selection}": str(work / "protocol/selection.json"),
                "{output}": str(work / f"benchmark-{index}")}
    argv = [bindings.get(arg, arg) for arg in spec["argv"]]
    return subprocess.run([sys.executable, "-B", str(snapshot / spec["entry"]), *argv],
                          cwd=snapshot).returncode


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("work", type=Path)
    commands = parser.add_subparsers(dest="command", required=True)
    init = commands.add_parser("freeze")
    for key in ("profile", "parent", "evaluator", "selection", "sealed", "score_review"):
        init.add_argument(key, type=Path)
    commands.add_parser("check").add_argument("candidate", type=Path)
    commands.add_parser("dispatch").add_argument("index", type=int)
    args = parser.parse_args()
    work = args.work.resolve()
    work.mkdir(parents=True, exist_ok=True)
    with (work / "lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if args.command == "freeze":
            freeze(work, args.profile, args.parent, args.evaluator, args.selection, args.sealed, args.score_review)
            return 0
        state = read(work / "state.json")
        require(inventory(work / "protocol") == state["protocol"], "Frozen protocol changed")
        spec = read(work / "protocol/profile.json")
        if args.command == "check":
            return check(work, state, spec, args.candidate)
        return dispatch(work, state, spec, args.index)


if __name__ == "__main__":
    os.umask(0o077)
    try:
        sys.exit(main())
    except (ValueError, OSError, KeyError, subprocess.TimeoutExpired) as error:
        sys.exit(str(error))
