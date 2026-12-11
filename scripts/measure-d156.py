"""One-off measurements for #283. This branch's timing workflow is never merged."""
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
            _, binary, weight, test = line.split("\t")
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
    command = ["cargo", "test", "-p", "ananke-sim", "--all-features", "--release", "--no-run", "--message-format=json"]
    for binary in binaries:
        command.extend(["--test", binary])
    messages = [json.loads(line) for line in subprocess.check_output(command, text=True).splitlines()]
    if messages[-1] != {"reason": "build-finished", "success": True}:
        raise ValueError("missing Cargo build success")
    paths = {msg["target"]["name"]: Path(msg["executable"]) for msg in messages
             if msg["reason"] == "compiler-artifact" and msg.get("executable")
             and msg["target"]["kind"] == ["test"]}
    if set(paths) != set(binaries):
        raise ValueError("missing release test binary")
    return paths


def main(group):
    settings = ("ANANKE_SEEDS", "ANANKE_DEEP_SEEDS", "ANANKE_RELEASED_SEEDS")
    if tuple(os.environ.get(key) for key in settings) != ("1000", "100", None):
        raise ValueError("expected D-064 measurement seed settings")
    cases = assignment()[group - 1]
    paths = build(sorted({binary for binary, _ in cases}))
    sha = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    digests = {name: hashlib.sha256(path.read_bytes()).hexdigest() for name, path in paths.items()}
    print(f"group {group} on {sha}: {len(cases)} whole tests", flush=True)
    with Path(f"d156-weights-{group}.jsonl").open("x") as report:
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
            row = dict(sha=sha, binary=binary, name=name, digest=digests[binary],
                       user=after.ru_utime - before.ru_utime, system=after.ru_stime - before.ru_stime,
                       wall=elapsed)
            line = json.dumps(row)
            print(line, file=report, flush=True)
            print("D156 " + line, flush=True)


if __name__ == "__main__":
    group = int(sys.argv[1])
    if group not in range(1, 5):
        raise ValueError("expected a group from 1 through 4")
    main(group)
