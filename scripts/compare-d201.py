"""One matrix job of the measurement-only D-201 comparison branch."""

import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

TABLE = Path("scripts/nightly-shards.txt")
CANDIDATE = Path("scripts/d201-candidate.tsv")
SHARDS = ("1", "2", "3", "4", "5", "6")
ANSI = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")


def groups(path):
    rows = {}
    for line in path.read_text().splitlines():
        if line.startswith("#") or not line:
            continue
        nightly, binary, weight, name, ci = line.split("\t")
        key = (binary, name)
        if key in rows or ci not in SHARDS:
            raise ValueError(f"{path}: invalid assignment for {key}")
        rows[key] = (nightly, weight, ci)
    return rows


def inventory(stdout):
    names = []
    summaries = []
    for line in ANSI.sub("", stdout).splitlines():
        match = re.fullmatch(r"test (.+?) \.\.\. (ok|ignored|FAILED)", line)
        if match:
            names.append(match.groups())
            continue
        match = re.fullmatch(
            r"test result: ok\. (\d+) passed; (\d+) failed; (\d+) ignored; "
            r"(\d+) measured; (\d+) filtered out; finished in [\d.]+s", line
        )
        if match:
            summaries.append(tuple(map(int, match.groups())))
    if not summaries or sum(counts[0] for counts in summaries) != len(names):
        raise ValueError("the libtest verdicts and its totals disagree")
    if any(v != "ok" for _, v in names) or any(row[1:4] != (0, 0, 0) for row in summaries):
        raise ValueError("incomplete or unsuccessful trial")
    return names


def run_tests(command):
    print(" ".join(command), flush=True)
    # Keep compiler and harness streams separate. Runner log timestamps and
    # durations are unnecessary when comparing test names and verdicts.
    result = subprocess.run(command, stdout=subprocess.PIPE, text=True)
    print(result.stdout, flush=True)
    result.check_returncode()
    return inventory(result.stdout)


def main(trial, group):
    if trial not in {"old-1", "new-1", "new-2", "old-2"} or group not in (*SHARDS, "rest"):
        raise ValueError("unknown trial or group")
    settings = ("ANANKE_SEEDS", "ANANKE_RELEASED_SEEDS", "ANANKE_DEEP_SEEDS", "RUSTFLAGS")
    if [os.environ.get(k) for k in settings] != ["100", None, None, "-D warnings"]:
        raise ValueError("CI seed configuration or flags differ")
    base, candidate = groups(TABLE), groups(CANDIDATE)
    if base.keys() != candidate.keys() or any(base[k][:2] != candidate[k][:2] for k in base):
        raise ValueError("the candidate must preserve the test inventory and nightly assignment")
    if not any(base[k][2] != candidate[k][2] for k in base):
        raise ValueError("the candidate has no change to compare")
    if trial.startswith("new"):
        TABLE.write_bytes(CANDIDATE.read_bytes())
    start = time.monotonic()
    names = run_tests(["scripts/nightly.sh", "--ci", group])
    if group == "rest":
        subprocess.run(["scripts/check-nightly-shards.sh"], check=True)
        names.extend(run_tests(["cargo", "test", "--workspace", "--all-features", "--doc"]))
    else:
        expected = sorted(name for (_, name), (_, _, ci) in groups(TABLE).items() if ci == group)
        actual = sorted(name.removesuffix(" - should panic") for name, _ in names)
        if expected != actual:
            raise ValueError(f"libtest ran a different list on group {group}")
    row = {
        "trial": trial, "group": group,
        "head": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
        "cpus": len(os.sched_getaffinity(0)),
        "step_wall": time.monotonic() - start, "tests": sorted(names),
    }
    Path(f"d201-trial-{trial}-{group}.json").write_text(json.dumps(row))


if __name__ == "__main__":
    main(*sys.argv[1:])
