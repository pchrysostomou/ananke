"""Isolated CI-tier timings for #282. This branch's timing workflow is never merged."""
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import re
import resource
import subprocess
import sys
import time


def assignment():
    rows = []
    for line in Path("scripts/nightly-shards.txt").read_text().splitlines():
        if line and not line.startswith("#"):
            _, binary, weight, test, _ = line.split("\t")
            rows.append((Decimal(weight), binary, test))
    if len(rows) != len({(binary, test) for _, binary, test in rows}):
        raise ValueError("duplicate binary and test in the source inventory")
    groups = [[] for _ in range(4)]
    costs = [Decimal(0)] * len(groups)
    for weight, binary, test in sorted(rows, key=lambda row: (-row[0], row[1], row[2])):
        group = min(range(len(groups)), key=costs.__getitem__)
        groups[group].append((binary, test))
        costs[group] += weight
    return groups


def build(binaries):
    command = ["cargo", "test", "--locked", "-p", "ananke-sim", "--all-features", "--no-run", "--message-format=json"]
    for binary in binaries:
        command.extend(["--test", binary])
    messages = [json.loads(line) for line in subprocess.check_output(command, text=True).splitlines()]
    if messages[-1] != {"reason": "build-finished", "success": True}:
        raise ValueError("missing Cargo build success")
    paths = {msg["target"]["name"]: Path(msg["executable"]) for msg in messages
             if msg["reason"] == "compiler-artifact" and msg.get("executable")
             and msg["target"]["kind"] == ["test"]}
    if set(paths) != set(binaries):
        raise ValueError("missing debug test binary")
    return paths


def main(group, trial):
    settings = ("ANANKE_SEEDS", "ANANKE_DEEP_SEEDS", "ANANKE_RELEASED_SEEDS")
    if tuple(os.environ.get(key) for key in settings) != ("100", None, None):
        raise ValueError("expected the debug CI seed settings")
    if os.environ.get("RUSTFLAGS") != "-D warnings":
        raise ValueError("expected CI's RUSTFLAGS")
    cases = assignment()[group - 1]
    if trial == 2:
        cases = list(reversed(cases))
    paths = build(sorted({binary for binary, _ in cases}))
    sha = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    digests = {}
    for name, path in paths.items():
        with path.open("rb") as binary:
            digests[name] = hashlib.file_digest(binary, "sha256").hexdigest()
    trees = {directory: subprocess.check_output(
        ["git", "rev-parse", f"HEAD:{directory}"], text=True).strip()
        for directory in ("crates", "sim")}
    print(f"group {group} on {sha}: {len(cases)} whole tests", flush=True)
    with Path(f"d201-ci-{group}-{trial}.jsonl").open("x") as report:
        for binary, name in cases:
            before = resource.getrusage(resource.RUSAGE_CHILDREN)
            start = time.monotonic()
            p = subprocess.run([paths[binary], name, "--exact"], cwd="sim", text=True,
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            elapsed = time.monotonic() - start
            after = resource.getrusage(resource.RUSAGE_CHILDREN)
            if p.returncode or not re.search(r"^test result: ok\. 1 passed; 0 failed; 0 ignored;", p.stdout, re.M):
                print(p.stdout, flush=True)
                raise RuntimeError(f"{binary}::{name} did not pass exactly once")
            row = dict(sha=sha, trees=trees, group=group, trial=trial, seeds=100, profile="debug",
                       binary=binary, name=name, digest=digests[binary],
                       user=after.ru_utime - before.ru_utime, system=after.ru_stime - before.ru_stime,
                       wall=elapsed)
            line = json.dumps(row)
            print(line, file=report, flush=True)
            print("D201 " + line, flush=True)


if __name__ == "__main__":
    group = int(sys.argv[1])
    if group not in range(1, 5):
        raise ValueError("expected a group from 1 through 4")
    trial = int(sys.argv[2])
    if trial not in (1, 2):
        raise ValueError("expected trial 1 or 2")
    main(group, trial)
