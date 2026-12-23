#!/usr/bin/env python3
"""Builds a D-154 comparison fixture from a real combined premerge log.

usage: make_fixture.py COMBINED_LOG SHARD_TABLE OUT_DIR

The combined log is heavy.sh's: scripts/premerge.sh's stdout and stderr in one file. It
writes OUT_DIR/local/{stdout,stderr,status,head,env} as D-154's local command (the proof's
step 2) would, and OUT_DIR/artifacts/streams-premerge-<shard>/ as the tier's seventeen jobs
would, by the table: each numbered shard runs its rows' tests of ananke-sim's binaries,
`rest` everything else, with sim's binaries at zero tests. Each job's directory holds
stdout.txt, stderr.txt, status.txt, the four lines of settings.txt, and env.txt, the
environment record scripts/premerge-env.sh writes when scripts/nightly.sh takes it in the
workflow's premerge step (TIER_ENV); the local run's is the one scripts/premerge.sh takes
under `env -i` (LOCAL_ENV). Each line a test printed goes to one stream by a hash of its
text, the same on both sides, and to the first shard that runs a test of its binary, since a
combined log cannot say which test printed it. The checkout's own path, which cargo prints as
it compiles, becomes /path/to/ananke, so that the fixture names no local path.

tworun/, beside the fixture this makes, is not made here: it holds the streams of the two
real runs of D-154's two-run check, with the same change of path, and for each the record
scripts/premerge.sh takes (LOCAL_ENV).
"""
import hashlib
import os
import re
import sys

RUNNING = re.compile(r"^\s+Running (.+) \((.+)\)$")
STARTED = re.compile(r"^running (\d+) tests?$")
RESULT = re.compile(r"^test result: ")
VERDICT = re.compile(r"^test (.+?) \.\.\. (ok|FAILED|ignored)$")
SLOW = re.compile(r"^test .+ has been running for over \d+ seconds$")
COMPILING = re.compile(r"^\s+Compiling \S+ v\S+ \((/.+)\)$")
CHECKOUT = "/path/to/ananke"
COMMIT = "0123456789abcdef0123456789abcdef01234567"
TREE = "89abcdef0123456789abcdef0123456789abcdef"
# What scripts/premerge-env.sh writes in the premerge step: the step's seed counts, the
# workflow's RUSTFLAGS and CARGO_TERM_COLOR, and rust-cache's CARGO_INCREMENTAL, every one
# a listed setting with a value its vocabulary holds.
TIER_ENV = ["ANANKE_RELEASED_SEEDS=100", "ANANKE_SEEDS=1000", "CARGO_INCREMENTAL=0",
            "CARGO_TERM_COLOR=always", "RUSTFLAGS=-D warnings"]
# And in scripts/premerge.sh under `env -i`: the script's own three exports.
LOCAL_ENV = ["ANANKE_RELEASED_SEEDS=100", "ANANKE_SEEDS=1000", "RUSTFLAGS=-D warnings"]


def stream_of(line):
    return "stderr" if hashlib.sha1(line.encode()).digest()[0] % 2 else "stdout"


def main(log, table, out):
    lines = open(log, encoding="utf-8").read().splitlines()
    compiled = [m.group(1) for m in map(COMPILING.match, lines) if m]
    if compiled:
        checkout = os.path.commonpath(compiled)
        lines = [line.replace(checkout, CHECKOUT) for line in lines]
    status = None
    local = {"stdout": [], "stderr": []}
    binaries = []  # {desc, path, sim, verdicts, printed}
    current = None
    in_block = False
    for line in lines:
        if line.startswith("heavy.sh: exit "):
            status = int(line.split()[-1])
            continue
        m = RUNNING.match(line)
        if m:
            current = {"desc": m.group(1), "path": m.group(2), "verdicts": [], "printed": [], "declared": None}
            binaries.append(current)
            local["stderr"].append(line)
            in_block = False
            continue
        if line.startswith("premerge: "):
            local["stdout"].append(line)
            continue
        if current is None:
            local["stderr"].append(line)  # the build
            continue
        s = STARTED.match(line)
        if s:
            in_block = True
            current["declared"] = int(s.group(1))
            local["stdout"].append("")
            local["stdout"].append(("RUNNING", len(binaries) - 1))
            continue
        if RESULT.match(line):
            in_block = False
            local["stdout"].append(line)
            continue
        v = VERDICT.match(line)
        if v and in_block:
            current["verdicts"].append((re.sub(r" - should panic$", "", v.group(1)), line))
            local["stdout"].append(line)
            continue
        if SLOW.match(line):
            local["stdout"].append(line)
            continue
        if line.strip() == "":
            continue
        if not in_block:
            local["stderr"].append(line)  # cargo between binaries
            continue
        current["printed"].append(line)
        local[stream_of(line)].append(line)

    # The combined log glued some verdicts into stderr's lines; declare what was found.
    local["stdout"] = [f"running {len(binaries[x[1]]['verdicts'])} tests" if isinstance(x, tuple) else x
                       for x in local["stdout"]]
    for b in binaries:
        b["declared"] = len(b["verdicts"])
    os.makedirs(os.path.join(out, "local"), exist_ok=True)
    for name in ("stdout", "stderr"):
        with open(os.path.join(out, "local", name), "w") as f:
            f.write("\n".join(local[name]) + "\n")
    with open(os.path.join(out, "local", "status"), "w") as f:
        f.write(f"{status}\n")
    with open(os.path.join(out, "local", "head"), "w") as f:
        f.write(f"{COMMIT}\n{TREE}\n")
    with open(os.path.join(out, "local", "env"), "w") as f:
        f.write("".join(f"{line}\n" for line in LOCAL_ENV))

    rows = {}  # (binary, test) -> shard
    for row in open(table, encoding="utf-8"):
        if row.startswith("#") or not row.strip():
            continue
        fields = row.rstrip("\n").split("\t")
        rows[(fields[1], fields[3])] = fields[0]

    # Which binaries are sim's: those after ananke_sim's library and before the next library.
    package = None
    for b in binaries:
        stem = re.sub(r"-[0-9a-f]{16}$", "", os.path.basename(b["path"]))
        if b["desc"] in ("unittests src/lib.rs", "unittests lib.rs"):
            package = stem
        b["sim"] = package == "ananke_sim" and b["desc"].startswith("tests/")
        b["stem"] = stem

    jobs = {s: {"stdout": [], "stderr": []} for s in ["rest"] + [str(i) for i in range(1, 17)]}
    first_shard = {}
    for b in binaries:
        if b["sim"]:
            shards = sorted({rows[(b["stem"], t)] for t, _ in b["verdicts"]}, key=int)
            first_shard[b["stem"]] = shards[0]
    # rest builds the workspace first, as the job does.
    jobs["rest"]["stderr"] += ["   Compiling ananke-env v0.3.0 (/home/runner/work/ananke/ananke/crates/ananke-env)",
                               "    Finished `release` profile [optimized] target(s) in 4m 02s"]
    for b in binaries:
        rest = jobs["rest"]
        rest["stderr"].append(f"     Running {b['desc']} ({b['path']})")
        if b["sim"]:
            rest["stdout"] += ["", "running 0 tests", "",
                               f"test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; {len(b['verdicts'])} filtered out; finished in 0.00s", ""]
            continue
        rest["stdout"] += ["", f"running {b['declared']} tests"]
        for _, line in b["verdicts"]:
            rest["stdout"].append(line)
        for line in b["printed"]:
            rest[stream_of(line)].append(line)
        rest["stdout"] += ["", f"test result: ok. {len(b['verdicts'])} passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.00s", ""]
    rest_stdout_end = "nightly: the rest green at 1000 seeds"
    jobs["rest"]["stdout"].append(rest_stdout_end)

    sim = sorted((b for b in binaries if b["sim"]), key=lambda b: b["stem"])
    for shard in [str(i) for i in range(1, 17)]:
        job = jobs[shard]
        for b in sim:
            mine = [(t, line) for t, line in b["verdicts"] if rows[(b["stem"], t)] == shard]
            if not mine:
                continue
            job["stderr"].append("    Finished `release` profile [optimized] target(s) in 0.40s")
            job["stderr"].append(f"\x1b[1m\x1b[92m     Running\x1b[0m {b['desc']} (target/release/deps/{b['stem']}-fedcba9876543210)")
            job["stdout"] += ["", f"running {len(mine)} test{'s' if len(mine) != 1 else ''}"]
            for _, line in mine:
                job["stdout"].append(line)
            if first_shard[b["stem"]] == shard:
                for line in b["printed"]:
                    job[stream_of(line)].append(line)
            job["stdout"] += ["", f"test result: ok. {len(mine)} passed; 0 failed; 0 ignored; 0 measured; {len(b['verdicts']) - len(mine)} filtered out; finished in 1.00s", ""]
        job["stdout"].append(f"nightly: shard {shard} green at 1000 seeds")

    for shard, job in jobs.items():
        d = os.path.join(out, "artifacts", f"streams-premerge-{shard}")
        os.makedirs(d, exist_ok=True)
        for name in ("stdout", "stderr"):
            with open(os.path.join(d, f"{name}.txt"), "w") as f:
                f.write("\n".join(job[name]) + "\n")
        with open(os.path.join(d, "status.txt"), "w") as f:
            f.write("0\n")
        with open(os.path.join(d, "settings.txt"), "w") as f:
            f.write(f"shard {shard}\n{COMMIT}\n{TREE}\n"
                    "ANANKE_SEEDS=1000 ANANKE_RELEASED_SEEDS=100 ANANKE_DEEP_SEEDS=unset RUSTFLAGS='-D warnings'\n")
        with open(os.path.join(d, "env.txt"), "w") as f:
            f.write("".join(f"{line}\n" for line in TIER_ENV))
    print(f"binaries {len(binaries)}, sim test binaries {len(sim)}, cases {sum(len(b['verdicts']) for b in binaries)}, "
          f"sim cases {sum(len(b['verdicts']) for b in sim)}, table rows {len(rows)}")


if __name__ == "__main__":
    main(*sys.argv[1:4])
