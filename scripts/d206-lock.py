#!/usr/bin/env python3
"""Trial only (D-206): the raft sweep's arms on the node, alone, before and after the lock's change.

python3 -I scripts/d206-lock.py MACHINE   from the repository root.
scripts/d206-node-before.rs is sim/tests/node.rs before the change. Both are built in `sweep`, and
their binaries run in turn on this machine. A line of the result:
T, machine, order, which, binary, test, seeds, workers, wall s, user s, sys s, MiB, lines, sha of the lines
"""
import hashlib, json, os, re, shutil, subprocess, sys, time

machine = sys.argv[1]
root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NODE = os.path.join(root, "sim/tests/node.rs")
SWEEP = "every_seed_passes_on_the_correct_node_under_the_raft_sweeps_arms"
PEAK = "the_node_names_the_same_tied_read_peak_with_one_worker_and_four"
REFERENCE = "every_seed_passes_on_the_correct_node"

info = open("/proc/cpuinfo").read()
print("C", machine, " / ".join(sorted(set(re.findall(r"^model name\s*:\s*(.*)$", info, re.M)))), os.cpu_count(), sep="\t", flush=True)


def build(which):
    command = ["cargo", "test", "--profile", "sweep", "-p", "ananke-sim", "--all-features", "--test", "node", "--test", "ranges", "--no-run", "--message-format=json"]
    out = subprocess.run(command, cwd=root, stdout=subprocess.PIPE, text=True, check=True).stdout
    for line in out.splitlines():
        m = json.loads(line) if line.startswith("{") else {}
        if m.get("reason") == "compiler-artifact" and m.get("executable") and m["target"]["kind"] == ["test"]:
            shutil.copy(m["executable"], f"/tmp/{m['target']['name']}-{which}")
    sha = hashlib.sha256(open(f"/tmp/node-{which}", "rb").read()).hexdigest()
    print("B", machine, which, sha, sep="\t", flush=True)
    return sha


after = open(NODE).read()
shas = [build("after")]
shutil.copy(os.path.join(root, "scripts/d206-node-before.rs"), NODE)
shas.append(build("before"))
open(NODE, "w").write(after)
assert shas[0] != shas[1], "one binary twice"

failed, printed, order = 0, {}, 0


def run(which, binary, test, seeds, workers=None):
    global failed, order
    order += 1
    env = dict(os.environ, ANANKE_SEEDS=str(seeds), ANANKE_DEEP_SEEDS="100")
    env.pop("ANANKE_RELEASED_SEEDS", None)
    if workers:
        env["RAYON_NUM_THREADS"] = str(workers)
    began = time.monotonic()
    with open("/tmp/out.txt", "w+") as log:
        child = subprocess.Popen([f"/tmp/{binary}-{which}", "--exact", test, "--nocapture", "--test-threads=1"], cwd=os.path.join(root, "sim"), env=env, stdout=log, stderr=subprocess.STDOUT)
        _, status, used = os.wait4(child.pid, 0)
        wall = time.monotonic() - began
        child.returncode = os.waitstatus_to_exitcode(status)
        log.seek(0)
        text = log.read()
    if child.returncode or not re.search(r"^test result: ok\. 1 passed; 0 failed;", text, re.M):
        failed += 1
        print(f"FAILED: {which} {test}\n{text[-4000:]}")
    # libtest's own time is the only part of the output that may differ.
    text = re.sub(r"(?m)^(test result: .*; finished in )[0-9.]+s$", r"\1T", text)
    sha = hashlib.sha256(text.encode()).hexdigest()
    first = printed.setdefault((binary, test, seeds), (which, text))
    if text != first[1]:
        failed += 1
        a, b = first[1].split("\n"), text.split("\n")
        n = next((i for i, (x, y) in enumerate(zip(a, b)) if x != y), min(len(a), len(b)))
        print(f"DIFFERENT LINES: {first[0]} has {len(a)}, {which} {len(b)}; the first difference is line {n + 1}:\n{a[n][:1500] if n < len(a) else ''}\n{b[n][:1500] if n < len(b) else ''}")
    print("T", machine, order, which, binary, test, seeds, workers or "-", f"{wall:.3f}", f"{used.ru_utime:.3f}", f"{used.ru_stime:.3f}", f"{used.ru_maxrss / 1024:.0f}", text.count("\n"), sha, sep="\t", flush=True)


run("before", "node", SWEEP, 100)
for workers in (None, 1, 2, 7):
    run("after", "node", SWEEP, 100, workers)
for which in ("before", "after", "after", "before") if int(machine) % 2 else ("after", "before", "before", "after"):
    run(which, "node", SWEEP, 1000)
run("after", "ranges", REFERENCE, 1000)
for which in ("before", "after") * 3:
    run(which, "node", PEAK, 1000)
run("after", "ranges", REFERENCE, 1000)
for (binary, test, seeds), (_, text) in printed.items():
    print(f"--- the lines of {binary} {test} at {seeds} seeds, each cut at 600 characters")
    print("\n".join(l[:600] for l in text.split("\n")))
print("LOCK " + ("ok: every run printed the same lines" if not failed else f"FAILED: {failed}"))
sys.exit(1 if failed else 0)
