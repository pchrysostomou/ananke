"""The review's probes of scripts/plant.sh with stand-ins, on whatever bash and awk the machine has.

    python3 -I probe.py SCRIPTS_DIR      each line: what, the exit status, the verdict
"""
import json, os, pathlib, shutil, subprocess, sys, tempfile
scripts = pathlib.Path(sys.argv[1]).resolve()
NAME, OTHER = "a::the_named_one", "a::another"
def lib(ok=(), bad=(), prints="", at="--lib", held="", rerun=True, code=101):
    n = len(ok) + len(bad)
    o = f"     Running unittests src/lib.rs (target/debug/deps/a-1)\n\nrunning {n} test{'s' * (n != 1)}\n{prints}"
    o += "".join(f"test {t} ... ok\n" for t in ok) + "".join(f"test {t} ... FAILED\n" for t in bad)
    if bad:
        o += "\nfailures:\n\n" + "".join(f"---- {t} stdout ----\n{held}\n" for t in bad) + "\nfailures:\n" + "".join(f"    {t}\n" for t in bad)
    o += f"\ntest result: {'FAILED' if bad else 'ok'}. {len(ok)} passed; {len(bad)} failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s\n\n"
    return o + (f"error: test failed, to rerun pass `-p a {at}`\n" if bad and rerun else "")
CAUGHT = lib([OTHER], [NAME]); GREEN = lib([NAME, OTHER]); WRONG = lib([NAME], [OTHER])
TEE = {"real": 'exec /usr/bin/tee "$@"', "dies at once": "exit 1", "killed": "kill -9 $$", "stops after a line": 'head -n 1 > "$1"; exit 1', "whole, then 1": '/usr/bin/tee "$@"; exit 1'}
rows = [
    # what, expected exit, case, output, cargo's status, tee, summary
    ("caught, by name", 0, dict(expect="fail", fails=[NAME]), CAUGHT, 101, "real"),
    ("caught, and cargo ends with another status", 0, dict(expect="fail", fails=[NAME]), CAUGHT, 1, "real"),
    ("the named one passes", 1, dict(expect="fail", fails=[NAME]), WRONG, 101, "real"),
    ("nothing fails", 1, dict(expect="fail", fails=[NAME]), GREEN, 0, "real"),
    ("a list and a status of 0", 1, dict(expect="fail", fails=[NAME]), CAUGHT, 0, "real"),
    ("control", 0, dict(expect="pass"), GREEN, 0, "real"),
    ("control, tee dies at once", 3, dict(expect="pass"), GREEN * 4000, 0, "dies at once"),
    ("control, tee is killed", 3, dict(expect="pass"), GREEN * 4000, 0, "killed"),
    ("control, tee stops after a line", 3, dict(expect="pass"), GREEN * 4000, 0, "stops after a line"),
    ("control, tee ends with 1", 3, dict(expect="pass"), GREEN, 0, "whole, then 1"),
    ("nothing fails, tee ends with 1", 3, dict(expect="fail", says=["running"]), GREEN, 0, "whole, then 1"),
    ("caught, tee ends with 1", 3, dict(expect="fail", fails=[NAME]), CAUGHT, 101, "whole, then 1"),
    ("caught, a long list", 0, dict(expect="fail", fails=["a::t0", "a::t2999"]), lib([], [f"a::t{i}" for i in range(3000)]), 101, "real"),
    ("caught, 40,000 lines of output first", 0, dict(expect="fail", fails=[NAME]), lib([OTHER], [NAME], prints="".join(f"line {i} {'x' * 90}\n" for i in range(40000))), 101, "real"),
    ("caught, a byte that is not UTF-8 and a NUL", 0, dict(expect="fail", fails=[NAME], says=["planted"]), lib([OTHER], [NAME], prints="\udcff \0 planted \udcfe\n"), 101, "real"),
    ("caught in the second of three binaries", 0, dict(expect="fail", fails=[NAME]), lib([OTHER]) + CAUGHT + lib([OTHER], at="--test c") + "error: 1 target failed:\n    `-p a --lib`\n", 101, "real"),
    ("the named one passes there and nothing else has it", 1, dict(expect="fail", fails=[NAME]), GREEN + lib([NAME], [OTHER], at="--test b"), 101, "real"),
    ("the tail of the last error names it as a target", 1, dict(expect="fail", fails=["`-p a --lib`"]), lib([], [OTHER]) + "error: 1 target failed:\n    `-p a --lib`\n", 101, "real"),
    ("a name with a space before it", 1, dict(expect="fail", fails=[" " + NAME]), CAUGHT, 101, "real"),
    ("half a name", 1, dict(expect="fail", fails=["the_named_one"]), CAUGHT, 101, "real"),
    ("LIMIT: the replay's list is the last output of a process that ends", 0, dict(expect="fail", fails=[NAME]), f"     Running x\n\nrunning 2 tests\ntest {NAME} ... ok\n" + lib([], [NAME], rerun=False) + "error: test failed, to rerun pass `-p a --lib`\n\nCaused by:\n  process didn't exit successfully: `x` (signal: 6, SIGABRT: process abort signal)\n", 101, "real"),
    ("a doctest fails, and another run of doctests follows it", 1, dict(expect="fail", fails=[NAME]), lib([], [NAME], rerun=False) + lib(["a::second"]) + "all doctests ran in 0.2s; merged doctests compilation took 0.1s\nerror: doctest failed, to rerun pass `-p a --doc`\n", 101, "real"),
]
wrong = 0
print(subprocess.run(["bash", "-c", "echo bash $BASH_VERSION, $(uname -s), $(awk --version 2>&1 < /dev/null | head -1)"], capture_output=True, text=True).stdout.strip())
for what, want, case, output, status, tee in rows:
    top = pathlib.Path(tempfile.mkdtemp(prefix="rev203-"))
    (top / "bin").mkdir(); (top / "t/scripts").mkdir(parents=True); shutil.copy(scripts / "plant.sh", top / "t/scripts/plant.sh")
    (top / "out").write_text(output, errors="surrogateescape"); (top / "status").write_text(str(status))
    for name, body in (("cargo", 'for a in "$@"; do [ "$a" != --no-run ] || exit 0; done; cat "$AT/out" || exit 141; exit "$(cat "$AT/status")"'), ("git", "exit 0"), ("tee", TEE[tee])):
        (top / "bin" / name).write_text("#!/bin/bash\n" + body + "\n"); (top / "bin" / name).chmod(0o755)
    env = {"PATH": f"{top / 'bin'}:{os.environ['PATH']}", "HOME": str(top), "TMPDIR": str(top), "AT": str(top), "LANG": "C.UTF-8", "CASE": json.dumps({"name": "case", "test": "-p a", **case}), "GITHUB_STEP_SUMMARY": str(top / "summary")}
    d = subprocess.run([str(top / "t/scripts/plant.sh")], env=env, capture_output=True, stdin=subprocess.DEVNULL)
    v = [l for l in d.stdout.decode(errors="replace").splitlines() if l.startswith("plant.sh: ")]
    # The verdict has to reach the summary too.
    told = (top / "summary").read_text() if (top / "summary").exists() else ""
    good = d.returncode == want and (len(v) == 1 and v[0].split(": ", 2)[2] in told)
    wrong += not good
    print(f"{'ok  ' if good else 'DIFF'} {what} | want {want}, exit {d.returncode} | {(v or [d.stderr.decode(errors='replace')[-200:]])[-1][:170]}", flush=True)
    shutil.rmtree(top)
# A green verdict that cannot be written to the summary must not pass as green unseen.
print(f"{len(rows)} probes, {wrong} not as I expect")
sys.exit(wrong != 0)
