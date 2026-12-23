"""plant.sh when the disk of its work directory is really full, with the machine's own tee.

    python3 -I full.py NEW_DIR OLD_DIR      the directories that hold a plant.sh
"""
import json, os, pathlib, shutil, subprocess, sys, tempfile
new, old = (pathlib.Path(a).resolve() for a in sys.argv[1:3])
top = pathlib.Path(tempfile.mkdtemp(prefix="rev203-full-"))
small = top / "small"; small.mkdir()
subprocess.run(["sudo", "mount", "-t", "tmpfs", "-o", "size=256k,mode=1777", "tmpfs", str(small)], check=True)
print(subprocess.run("tee --version | head -2; . /etc/os-release; echo $PRETTY_NAME; df -k " + str(small), shell=True, capture_output=True, text=True).stdout.strip())
start = "\nrunning 2 tests\nplanted text\n"
bulk = "".join(f"line {i} {'x' * 90}\n" for i in range(12000))
ok = "test a::x ... ok\ntest a::y ... ok\n\ntest result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s\n\n"
bad = "test a::x ... FAILED\ntest a::y ... ok\n\nfailures:\n\nfailures:\n    a::x\n\ntest result: FAILED. 1 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s\n\nerror: test failed, to rerun pass `-p a --lib`\n"
rows = [
    # what, case, output, cargo's status, what the new script has to do, what the old one did
    ("nothing fails, the text came before the disk was full", dict(expect="fail", says=["planted text"]), start + bulk + ok, 0, 3, 0),
    ("a test fails, by the text", dict(expect="fail", says=["planted text"]), start + bulk + bad, 101, 3, 0),
    ("a test fails, by its name", dict(expect="fail", fails=["a::x"]), start + bulk + bad, 101, 3, 1),
    ("a control", dict(expect="pass"), start + bulk + ok, 0, 3, 1),
    ("the same control and little output", dict(expect="pass"), start + ok, 0, 0, 0),
    ("a test fails and little output", dict(expect="fail", fails=["a::x"]), start + bad, 101, 0, 0),
]
wrong = 0
for label, scripts in (("new", new), ("old", old)):
    for what, case, output, status, want_new, want_old in rows:
        at = pathlib.Path(tempfile.mkdtemp(prefix="case-", dir=top))
        (at / "bin").mkdir(); (at / "t/scripts").mkdir(parents=True); shutil.copy(scripts / "plant.sh", at / "t/scripts/plant.sh")
        (at / "out").write_text(output); (at / "status").write_text(str(status))
        for name, body in (("cargo", 'for a in "$@"; do [ "$a" != --no-run ] || exit 0; done; cat "$AT/out"; exit "$(cat "$AT/status")"'), ("git", "exit 0")):
            (at / "bin" / name).write_text("#!/bin/bash\n" + body + "\n"); (at / "bin" / name).chmod(0o755)
        env = {"PATH": f"{at / 'bin'}:{os.environ['PATH']}", "HOME": str(at), "TMPDIR": str(small), "AT": str(at), "LANG": "C.UTF-8", "CASE": json.dumps({"name": "case", "test": "-p a", **case}), "GITHUB_STEP_SUMMARY": str(at / "summary")}
        d = subprocess.run([str(at / "t/scripts/plant.sh")], env=env, capture_output=True, stdin=subprocess.DEVNULL)
        v = [l for l in d.stdout.decode(errors="replace").splitlines() if l.startswith("plant.sh: ")]
        err = [l for l in d.stderr.decode(errors="replace").splitlines() if l.strip()]
        want = want_new if label == "new" else want_old
        good = d.returncode == want; wrong += not good
        print(f"{'ok  ' if good else 'DIFF'} {label}: {what} | want {want}, exit {d.returncode} | {(v or ['(no verdict)'])[-1][:150]} | {(err or [''])[-1][:120]}", flush=True)
        for p in small.iterdir(): shutil.rmtree(p)
subprocess.run(["sudo", "umount", str(small)])
print(f"{2 * len(rows)} calls, {wrong} not as I expect")
sys.exit(wrong != 0)
