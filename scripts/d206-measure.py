#!/usr/bin/env python3
"""Trial only (D-206): runs each test of one part of scripts/d206-plan.tsv alone and times it.

python3 -I scripts/d206-measure.py PART   from the repository root, after the tests are built.
A line of the plan: part, order, kind, binary, test, ANANKE_SEEDS, ANANKE_DEEP_SEEDS.
A line of the result: M, part, order, kind, binary, test, seeds, wall s, user s, sys s, MiB, verdict.
"""
import json, os, re, subprocess, sys, time

part = sys.argv[1]
root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
plan = [l.rstrip("\n").split("\t") for l in open(os.path.join(root, "scripts/d206-plan.tsv")) if l.strip()]
mine = [p for p in plan if p[0] == part]
assert mine, part

try:
    info = open("/proc/cpuinfo").read()
except OSError:
    info = ""
model = set(re.findall(r"^model name\s*:\s*(.*)$", info, re.M))
cache = set(re.findall(r"^cache size\s*:\s*(.*)$", info, re.M))
print("C", part, " / ".join(sorted(model)), " / ".join(sorted(cache)), os.cpu_count(), sep="\t", flush=True)

build = ["cargo", "test", "--profile", "sweep", "-p", "ananke-sim", "--all-features", "--no-run", "--message-format=json"]
out = subprocess.run(build, cwd=root, stdout=subprocess.PIPE, text=True, check=True).stdout
exe = {}
for line in out.splitlines():
    if line.startswith("{"):
        m = json.loads(line)
        if m.get("reason") == "compiler-artifact" and m.get("executable") and m["target"]["kind"] == ["test"]:
            exe[m["target"]["name"]] = m["executable"]

failed = 0
for _, order, kind, binary, test, seeds, deep in mine:
    env = dict(os.environ, ANANKE_SEEDS=seeds)
    for name in ("ANANKE_DEEP_SEEDS", "ANANKE_RELEASED_SEEDS"):
        env.pop(name, None)
    if deep != "-":
        env["ANANKE_DEEP_SEEDS"] = deep
    log = open("/tmp/out.txt", "w+")
    began = time.monotonic()
    child = subprocess.Popen([exe[binary], "--exact", test, "--nocapture", "--test-threads=1"], cwd=os.path.join(root, "sim"), env=env, stdout=log, stderr=subprocess.STDOUT)
    _, status, used = os.wait4(child.pid, 0)
    wall = time.monotonic() - began
    child.returncode = os.waitstatus_to_exitcode(status)
    log.seek(0)
    text = log.read()
    log.close()
    good = child.returncode == 0 and re.search(r"^test result: ok\. 1 passed; 0 failed;", text, re.M) is not None
    if not good:
        failed += 1
        print(text[-4000:])
    print("M", part, order, kind, binary, test, seeds, f"{wall:.3f}", f"{used.ru_utime:.3f}", f"{used.ru_stime:.3f}", f"{used.ru_maxrss / 1024:.0f}", "ok" if good else "FAILED", sep="\t", flush=True)
sys.exit(1 if failed else 0)
