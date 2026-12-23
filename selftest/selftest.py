"""Runs scripts/plant.sh and scripts/plants-dispatch.sh of a tree with stand-ins for cargo and gh.

    python3 -I selftest.py TREE            every outcome and every refusal, one line each
    python3 -I selftest.py TREE plant.sh   the lines of one script alone
    python3 -I selftest.py TREE --mutants  the same with one rule planted out at a time: each
                                           mutant must change at least one line

Nothing is built and nothing is sent. The shell is the one that `env bash` finds.
"""
import base64
import gzip
import json
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile

TREE = pathlib.Path(sys.argv[1]).resolve()
HOME = "/home/some.body"  # what the scripts see as $HOME: a path that is nobody's
NAMED = "lin::tests::a_bad_witness_panics_and_is_never_a_violation"
OTHER = "lin::tests::keys_are_independent"
TEST = "--release -p ananke-sim --lib lin:: -- --nocapture"
WITNESS = "invalid linearization witness"

CARGO = """#!/usr/bin/env bash
{ printf 'cargo'; printf ' <%s>' "$@"; printf ' seeds=%s\\n' "${ANANKE_SEEDS-unset}"; } >> "$STANDIN/calls"
for arg in "$@"; do [ "$arg" != --no-run ] || exit "$(cat "$STANDIN/build")"; done
cat "$STANDIN/stdout"
cat "$STANDIN/stderr" >&2
exit "$(cat "$STANDIN/status")"
"""
GH = """#!/usr/bin/env bash
printf '%s\\0' "$@" > "$STANDIN/gh"
"""

FILE = "one\ntwo\nthree\nfour\nfive\nsix\nseven\neight\nnine\nten\n"


def patch(old, new, start=FILE, path="code.txt"):
    """A patch that turns one line of the file into another."""
    lines = start.splitlines()
    at = lines.index(old)
    lo, hi = max(at - 3, 0), min(at + 4, len(lines))
    body = "".join(("-%s\n+%s\n" % (old, new)) if i == at else " %s\n" % lines[i] for i in range(lo, hi))
    return f"diff --git a/{path} b/{path}\n--- a/{path}\n+++ b/{path}\n@@ -{lo + 1},{hi - lo} +{lo + 1},{hi - lo} @@\n{body}"


def coded(text):
    data = text if isinstance(text, bytes) else text.encode()
    return base64.b64encode(gzip.compress(data, mtime=0)).decode()


def libtest(passed=(), failed=(), prints="", target="--lib", totals=True):
    """What one test binary and cargo print: (stdout, stderr)."""
    n = len(passed) + len(failed)
    out = f"\nrunning {n} test{'' if n == 1 else 's'}\n{prints}"
    if not totals:
        return out, f"error: test failed, to rerun pass `-p ananke-sim {target}`\n\nCaused by:\n  process didn't exit successfully: `ananke_sim-1` (signal: 6, SIGABRT: process abort signal)\n"
    out += "".join(f"test {t} ... ok\n" for t in passed) + "".join(f"test {t} ... FAILED\n" for t in failed)
    if failed:
        out += "\nfailures:\n\nfailures:\n" + "".join(f"    {t}\n" for t in failed)
    out += f"\ntest result: {'FAILED' if failed else 'ok'}. {len(passed)} passed; {len(failed)} failed; 0 ignored; 0 measured; 9 filtered out; finished in 0.00s\n\n"
    return out, f"error: test failed, to rerun pass `-p ananke-sim {target}`\n" if failed else ""


def both(*parts):
    return "".join(p[0] for p in parts), "".join(p[1] for p in parts)


GREEN = libtest([NAMED, OTHER])
# The control of run 51292917913 passes and prints the witness's panic 14 times.
LOUD = libtest([NAMED, OTHER], prints=f"{WITNESS} for key b\"k\": duplicate operation\n" * 14)
CAUGHT = libtest([OTHER], [NAMED], prints="a bad witness was reported as Err(Violation)\n")


class Scripts:
    """A private copy of the two scripts, with the stand-ins first on the path."""

    def __init__(self, change=None):
        self.top = pathlib.Path(tempfile.mkdtemp(prefix="d203-"))
        for name in ("plant.sh", "plants-dispatch.sh"):
            text = (TREE / "scripts" / name).read_text()
            if change and change[0] == name:
                assert text.count(change[1]) == 1, (name, text.count(change[1]), change[1])
                text = text.replace(change[1], change[2])
            path = self.top / "tree" / "scripts" / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
            path.chmod(0o755)
        (self.top / "tree" / "code.txt").write_text(FILE)
        git = ["git", "-C", str(self.top / "tree"), "-c", "init.defaultBranch=main"]
        subprocess.run(git + ["init", "-q"], check=True)
        subprocess.run(git + ["add", "-A"], check=True)
        (self.top / "bin").mkdir()
        for name, text in (("cargo", CARGO), ("gh", GH)):
            (self.top / "bin" / name).write_text(text)
            (self.top / "bin" / name).chmod(0o755)

    def close(self):
        shutil.rmtree(self.top)

    def env(self, at, **more):
        path = f"{self.top / 'bin'}:{os.environ['PATH']}"
        return {"PATH": path, "HOME": HOME, "STANDIN": str(at), "TMPDIR": str(at), "LANG": os.environ.get("LANG", "C"), **more}

    def plant(self, case, said=GREEN, status=0, build=0, base=""):
        """Runs one case. Returns the exit status, the verdict's line, cargo's calls and the file."""
        at = pathlib.Path(tempfile.mkdtemp(prefix="case-", dir=self.top))
        tree = at / "tree"
        shutil.copytree(self.top / "tree", tree)
        subprocess.run(["git", "-C", str(tree), "update-index", "-q", "--refresh"], check=True)
        for name, text in (("stdout", said[0]), ("stderr", said[1]), ("status", str(status)), ("build", str(build)), ("calls", "")):
            (at / name).write_text(text)
        text = case if isinstance(case, str) else json.dumps(case)
        done = subprocess.run([str(tree / "scripts" / "plant.sh")], env=self.env(at, CASE=text, BASE=base, GITHUB_STEP_SUMMARY=str(at / "summary")), capture_output=True, text=True, stdin=subprocess.DEVNULL)
        verdicts = [line for line in (done.stdout + done.stderr).splitlines() if line.startswith("plant.sh:")]
        last = verdicts[-1] if verdicts else (done.stderr.strip().splitlines() or ["(nothing)"])[-1]
        return done.returncode, last, (at / "calls").read_text().splitlines(), (tree / "code.txt").read_text(), done.stdout

    def dispatch(self, manifest, *args, files=None):
        """Starts a manifest. Returns the exit status, the last line and what gh was called with."""
        at = pathlib.Path(tempfile.mkdtemp(prefix="manifest-", dir=self.top))
        for name, text in (files or {}).items():
            (at / name).write_bytes(text if isinstance(text, bytes) else text.encode())
        path = at / "manifest.json"
        if manifest is not None:
            path.write_text(manifest if isinstance(manifest, str) else json.dumps(manifest))
        done = subprocess.run([str(self.top / "tree" / "scripts" / "plants-dispatch.sh"), str(path), *args], env=self.env(at), capture_output=True, text=True, stdin=subprocess.DEVNULL)
        called = (at / "gh").read_text().split("\0")[:-1] if (at / "gh").exists() else None
        return done.returncode, done.stdout + done.stderr, called


def outcomes(s):
    """Yields (what, whether it is as it should be, what came out) for scripts/plant.sh."""
    planted = coded(patch("five", "FIVE"))
    fail = lambda **more: {"name": "case", "test": TEST, "expect": "fail", "patch": planted, **more}
    ok = lambda **more: {"name": "case", "test": TEST, "expect": "pass", **more}

    def row(what, want, says, got, also=True):
        return f"plant.sh: {what}", got[0] == want and says in got[1] and also, f"exit {got[0]}: {got[1]}"

    # Green.
    r = s.plant(fail(fails=[NAMED]), CAUGHT, 101)
    yield row("a caught plant, by the name of its test", 0, "as expected: exit 101, 1 passed, 1 failed", r, "FIVE" in r[3])
    yield row("a caught plant, by a text", 0, "as expected", s.plant(fail(says=["was reported as Err"]), CAUGHT, 101))
    yield row("a caught plant, by the binary that cargo names", 0, "as expected", s.plant(fail(says=["`-p ananke-sim --lib`"]), CAUGHT, 101))
    yield row("a plant that ends its process, by a text", 0, "as expected", s.plant(fail(says=["signal: 6, SIGABRT"]), libtest([NAMED], [OTHER], totals=False), 101))
    r = s.plant(ok())
    yield row("a control", 0, "as expected: exit 0, 2 passed, 0 failed", r, all("seeds=unset" in c for c in r[2]) and len(r[2]) == 2)
    r = s.plant(ok(seeds=1000))
    yield row("a control at 1000 seeds, given as a number", 0, "as expected", r, all("seeds=1000" in c for c in r[2]) and "== ANANKE_SEEDS=1000 cargo test" in r[4])
    for count in ("1", "9", "10", "99", "100", "999", "1000"):
        r = s.plant(ok(seeds=count))
        yield row(f"{count} seeds, given as a text", 0, "as expected", r, len(r[2]) == 2 and all(f"seeds={count}" in c for c in r[2]))
    r = s.plant(ok(test="-- lin::"))
    yield row("a test with nothing before its --", 0, "as expected", r, r[2] == ["cargo <test> <--no-run> seeds=unset", "cargo <test> <--> <lin::> seeds=unset"])
    first = patch("five", "FIVE")
    second = patch("five", "FIVE", path="code.txt").replace("-five\n+FIVE", "-FIVE\n+both")
    r = s.plant(fail(fails=[NAMED], patch=coded(second)), CAUGHT, 101, base=coded(first))
    yield row("a case's patch on top of the base", 0, "as expected", r, "\nboth\n" in r[3])
    yield row("names from two binaries that both ran", 0, "as expected", s.plant(fail(fails=[NAMED, "b::second"]), both(CAUGHT, libtest([], ["b::second"], target="--test b")), 101))

    # Green, and why a control is needed.
    r = s.plant(fail(fails=[NAMED]), libtest([OTHER], [NAMED], prints="No space left on device (os error 28)\n"), 101)
    yield row("LIMIT: the named test fails on a full disk", 0, "as expected", r)
    r = s.plant(fail(says=[WITNESS]), both(LOUD, libtest([], ["b::another"], target="--test b")), 101)
    yield row("LIMIT: another test fails, and a passing one prints the text", 0, "as expected", r)
    two = both(libtest(["tests::round_trip"], [], target="--test a"), libtest([], ["tests::round_trip"], target="--test b"))
    yield row("LIMIT: the name fails in another binary", 0, "as expected", s.plant(fail(fails=["tests::round_trip"]), two, 101))
    yield row("LIMIT: nothing is planted and the test fails already", 0, "as expected", s.plant({k: v for k, v in fail(fails=[NAMED]).items() if k != "patch"}, CAUGHT, 101))

    # Red.
    yield row("the same with the binary in says", 1, "NOT AS EXPECTED: the output does not say: `-p ananke-sim --test a`", s.plant(fail(fails=["tests::round_trip"], says=["`-p ananke-sim --test a`"]), two, 101))
    yield row("a plant that nothing catches", 1, "NOT CAUGHT: exit 0, 2 passed", s.plant(fail(fails=[NAMED])))
    yield row("another test fails, and the named one passes", 1, f"NOT AS EXPECTED: this test did not fail: {NAMED}", s.plant(fail(fails=[NAMED]), libtest([NAMED], [OTHER]), 101))
    yield row("two are named and one fails", 1, f"this test did not fail: {OTHER}", s.plant(fail(fails=[NAMED, OTHER]), CAUGHT, 101))
    yield row("cargo stops before the second binary", 1, "this test did not fail: b::second", s.plant(fail(fails=[NAMED, "b::second"]), CAUGHT, 101))
    yield row("a test fails, and the text is missing", 1, "NOT AS EXPECTED: the output does not say: was reported as Ok", s.plant(fail(says=["was reported as Ok"]), CAUGHT, 101))
    yield row("one of two texts is missing", 1, "the output does not say: nowhere", s.plant(fail(says=["was reported as", "nowhere"]), CAUGHT, 101))
    yield row("a control that fails", 1, "NOT AS EXPECTED: exit 101, 1 passed, 1 failed", s.plant(ok(), CAUGHT, 101))
    yield row("a control that ends its process", 1, "NOT AS EXPECTED: exit 101", s.plant(ok(), libtest([NAMED], [OTHER], totals=False), 101))
    yield row("no test is selected, a control", 3, "no test ran", s.plant(ok(), libtest()))
    yield row("no test is selected, a plant", 3, "no test ran", s.plant(fail(fails=[NAMED]), libtest()))
    r = s.plant(fail(fails=[NAMED]), CAUGHT, 101, build=101)
    yield row("the tests do not build", 3, "the tests do not build", r, len(r[2]) == 1)
    r = s.plant(fail(fails=[NAMED], patch=coded(patch("five", "5").replace("-five", "-cinq"))), CAUGHT, 101)
    yield row("the patch does not apply", 3, "the case patch does not apply", r, r[2] == [])
    r = s.plant(fail(fails=[NAMED]), CAUGHT, 101, base=coded(first.replace("-five", "-cinq")))
    yield row("the base does not apply", 3, "the base patch does not apply", r, r[2] == [])
    r = s.plant(fail(fails=[NAMED], patch="not base64!"), CAUGHT, 101)
    yield row("the patch does not decode", 3, "the case patch does not decode", r, r[2] == [])
    r = s.plant(fail(), CAUGHT, 101)
    yield row("a plant with neither fails nor says", 3, "must name the tests or say what the output shows", r, r[2] == [])
    yield row("a plant whose lists are empty", 3, "must name the tests or say what the output shows", s.plant(fail(fails=[], says=[""]), CAUGHT, 101))
    yield row("no test", 3, "the case names no test", s.plant({"name": "case", "expect": "pass"}))
    yield row("no name", 3, "the case has no name", s.plant({"test": TEST, "expect": "pass"}))
    yield row("an outcome that is neither", 3, "expect is neither pass nor fail", s.plant(ok(expect="green")))
    wrong = [0, 1001, 10000, 1.5, -1, 99999999999999999999999, True, False, None, [20], {}, "", "0", "00", "01", "0020", "0000001000", "010000", "10000", "1001", "18446744073709551616", "abc", "12x", "+5", "-5", " 5", "5 5", "1e3", "0x10", "\u00b2", "\u0661", "\uff11", "10\n00", "default ", "1000;id"]
    for count in wrong:
        r = s.plant(ok(seeds=count))
        yield row(f"seeds {json.dumps(count)}", 3, "seeds is not a count from 1 to 1000", r, r[2] == [])


def refusals(s):
    """Yields the same for scripts/plants-dispatch.sh."""
    control = {"name": "control", "expect": "pass", "test": TEST}
    plant = {"name": "plant", "expect": "fail", "test": TEST, "fails": [NAMED], "patch": "p.patch"}
    files = {"p.patch": patch("five", "FIVE"), "work.patch": patch("nine", "NINE"), "empty.patch": "", "home.patch": patch("five", f"{HOME}/code")}
    good = {"title": "a title", "cases": [control, plant]}
    line = lambda text: (text.strip().splitlines() or ["(nothing)"])[-1]

    def row(what, want, says, got, starts):
        code, text, called = got
        return f"plants-dispatch.sh: {what}", code == want and says in text and (called is not None) == starts, f"exit {code}, gh {'called' if called is not None else 'not called'}: {line(text)}"

    def taken(what, manifest, *args, check=lambda sent: True, files=files):
        got = s.dispatch(manifest, *(args or ("branch",)), files=files)
        sent = None
        if got[2] is not None:
            fields = dict(a.split("=", 1) for a in got[2] if "=" in a)
            sent = {**fields, "cases": json.loads(fields["cases"]), "call": got[2]}
        result = row(what, 0, "characters of inputs", got, True)
        return result[0], result[1] and sent is not None and check(sent), result[2]

    def refused(what, manifest, says, files=files):
        return row(what, 1, says, s.dispatch(manifest, "branch", files=files), False)

    shape = "is not a manifest: its keys are title, base and cases, and scripts/plant.sh gives the fields of a case"
    unzip = lambda text: gzip.decompress(base64.b64decode(text)).decode()
    yield taken("a control and a plant", good, check=lambda sent: sent["call"][:5] == ["workflow", "run", "plants.yml", "--ref", "branch"] and sent["title"] == "a title" and sent["base"] == "" and sent["cases"][0] == control and unzip(sent["cases"][1]["patch"]) == files["p.patch"] and {**sent["cases"][1], "patch": "p.patch"} == plant)
    yield taken("a base for all of them", {**good, "base": "work.patch"}, check=lambda sent: unzip(sent["base"]) == files["work.patch"])
    yield taken("directed runs alone", {"title": "t", "cases": [control, {**control, "name": "again", "patch": "p.patch"}]})
    yield taken("a plant with a text and no name", {"title": "t", "cases": [control, {**{k: v for k, v in plant.items() if k != "fails"}, "says": ["was reported as"]}]})
    for count in (1, 1000, "20", "1000"):
        yield taken(f"seeds {json.dumps(count)}", {"title": "t", "cases": [{**control, "seeds": count}, {**plant, "seeds": count}]}, check=lambda sent, count=count: sent["cases"][0]["seeds"] == count)
    yield taken("a control's seeds as a number, the plant's as a text", {"title": "t", "cases": [{**control, "seeds": 100}, {**plant, "seeds": "100"}]})
    yield taken("256 cases", {"title": "t", "cases": [{**control, "name": f"c{i}"} for i in range(256)]})
    yield taken("texts of the shell", {"title": "$(id) `id`; id", "cases": [{**control, "name": "$(id)"}]}, check=lambda sent: sent["title"] == "$(id) `id`; id" and sent["cases"][0]["name"] == "$(id)")
    got = s.dispatch(good, "branch", "--print", files=files)
    yield row("--print", 0, "2 cases on branch", got, False)

    # A control.
    lone = "no control, a case that expects pass with the same test and seeds and no patch, for:"
    yield refused("a plant alone", {"title": "t", "cases": [plant]}, lone + "\nplant")
    yield refused("the control has a patch", {"title": "t", "cases": [{**control, "patch": "p.patch"}, plant]}, lone)
    yield refused("the control runs another test", {"title": "t", "cases": [{**control, "test": TEST + " --exact"}, plant]}, lone)
    yield refused("the control runs other seeds", {"title": "t", "cases": [{**control, "seeds": 20}, {**plant, "seeds": 1000}]}, lone)
    yield refused("the control gives seeds and the plant none", {"title": "t", "cases": [{**control, "seeds": 20}, plant]}, lone)
    yield refused("the control expects to fail", {"title": "t", "cases": [{**control, "expect": "fail", "fails": [NAMED]}, plant]}, lone + "\ncontrol\nplant")
    yield refused("one of two plants has none", {"title": "t", "cases": [control, plant, {**plant, "name": "second", "test": "-p b"}]}, lone + "\nsecond")

    # Keys, and what they hold.
    yield refused("a misspelt key of the manifest", {**good, "bsae": "work.patch"}, shape)
    yield refused("a misspelt key of a case", {"title": "t", "cases": [{**control, "say": ["x"]}]}, shape)
    yield refused("no title", {"cases": [control]}, shape)
    yield refused("an empty title", {**good, "title": ""}, shape)
    yield refused("a title that is a number", {**good, "title": 3}, shape)
    yield refused("an empty base", {**good, "base": ""}, shape)
    yield refused("a base that is null", {**good, "base": None}, shape)
    yield refused("no cases", {"title": "t"}, shape)
    yield refused("an empty list of cases", {"title": "t", "cases": []}, shape)
    yield refused("257 cases", {"title": "t", "cases": [{**control, "name": f"c{i}"} for i in range(257)]}, shape)
    yield refused("two cases of one name", {"title": "t", "cases": [control, control]}, shape)
    yield refused("a case with no name", {"title": "t", "cases": [{"expect": "pass", "test": TEST}]}, shape)
    yield refused("a case with no test", {"title": "t", "cases": [{"name": "c", "expect": "pass"}]}, shape)
    yield refused("a test of two lines", {"title": "t", "cases": [{**control, "test": "-p a\n--lib"}]}, shape)
    yield refused("a name of two lines", {"title": "t", "cases": [{**control, "name": "a\nb"}]}, shape)
    yield refused("an outcome that is neither", {"title": "t", "cases": [{**control, "expect": "maybe"}]}, shape)
    yield refused("a plant with neither fails nor says", {"title": "t", "cases": [control, {k: v for k, v in plant.items() if k != "fails"}]}, shape)
    yield refused("a plant with an empty fails", {"title": "t", "cases": [control, {**plant, "fails": []}]}, shape)
    yield refused("a plant with an empty text", {"title": "t", "cases": [control, {**plant, "says": [""]}]}, shape)
    yield refused("a says that is no list", {"title": "t", "cases": [control, {**plant, "says": "x"}]}, shape)
    yield refused("a fails that holds a number", {"title": "t", "cases": [control, {**plant, "fails": [1]}]}, shape)
    yield refused("a patch that is empty", {"title": "t", "cases": [{**control, "patch": ""}]}, shape)
    yield refused("a patch that is null", {"title": "t", "cases": [{**control, "patch": None}]}, shape)
    yield refused("a case that is a text", {"title": "t", "cases": ["control"]}, shape)
    yield refused("a list", [control], shape)
    yield refused("no JSON", "{", shape)
    yield refused("an empty file", "", shape)
    yield refused("two manifests in one file", json.dumps(good) + "\n" + json.dumps(good), shape)
    yield refused("two manifests, the first with a misspelt key", json.dumps({**good, "bsae": "work.patch"}) + "\n" + json.dumps(good), shape)
    yield refused("no file", None, shape)
    for count in (0, 1001, 10000, 1.5, -1, 99999999999999999999999, True, False, None, [20], "", "0", "00", "01", "0020", "0000001000", "010000", "10000", "18446744073709551616", "abc", "+5", " 5", "5\n", "10\n00", "\u00b2", "\u0661"):
        yield refused(f"seeds {json.dumps(count)}", {"title": "t", "cases": [{**control, "seeds": count}]}, shape)

    # What would become public, and what is not there.
    path = f"{HOME}/code/x"
    home = "holds the path of the home directory"
    yield refused("the home path in the title", {**good, "title": f"see {path}"}, home)
    yield refused("the home path in a name", {"title": "t", "cases": [{**control, "name": path}]}, home)
    yield refused("the home path in a test", {"title": "t", "cases": [{**control, "test": f"--manifest-path {path}"}]}, home)
    yield refused("the home path in says", {"title": "t", "cases": [control, {**plant, "says": [path]}]}, home)
    yield refused("the home path in fails", {"title": "t", "cases": [control, {**plant, "fails": [path]}]}, home)
    yield refused("the home path, escaped as JSON allows", json.dumps({**good, "title": path}).replace("/", "\\/").replace("some", "\\u0073ome"), home)
    yield refused("the home path in a long manifest", {"title": path, "cases": [{**control, "name": f"{i} " + "x" * 2000} for i in range(200)]}, home)
    yield refused("the home path in a patch", {"title": "t", "cases": [control, {**plant, "patch": "home.patch"}]}, "home.patch holds the path of the home directory")
    yield refused("the home path in the base", {**good, "base": "home.patch"}, "home.patch holds the path of the home directory")
    yield refused("a patch that is not there", {"title": "t", "cases": [control, {**plant, "patch": "none.patch"}]}, "none.patch is missing or empty")
    yield refused("a patch file that is empty", {"title": "t", "cases": [control, {**plant, "patch": "empty.patch"}]}, "empty.patch is missing or empty")
    big = {**files, "big.patch": os.urandom(60000)}
    yield refused("more than GitHub takes", {"title": "t", "cases": [control, {**plant, "patch": "big.patch"}]}, "too large for one run", files=big)

    # Calls that are wrong get the usage text, which shows the control and says why.
    for what, args in (("no ref", ()), ("an empty ref", ("",)), ("a third argument", ("branch", "--prnt")), ("a fourth argument", ("branch", "--print", "x"))):
        code, text, called = s.dispatch(good, *args, files=files)
        shown = '{"name": "control", "expect": "pass"' in text and "needs a control" in text and "--no-fail-fast" in text and "set -euo" not in text and not any(l.startswith("#") for l in text.splitlines())
        yield f"plants-dispatch.sh: {what}", code == 2 and called is None and shown, f"exit {code}, gh {'called' if called is not None else 'not called'}, usage text {'shown' if shown else 'NOT shown'}"


def run(change=None, only=None):
    """Yields every line, or the lines of one script."""
    s = Scripts(change)
    try:
        if only in (None, "plant.sh"):
            yield from outcomes(s)
        if only in (None, "plants-dispatch.sh"):
            yield from refusals(s)
    finally:
        s.close()


# One rule planted out at a time: (file, text, its replacement).
MUTANTS = [
    ("plant.sh", "[1-9] | [1-9][0-9] | [1-9][0-9][0-9] | 1000)", "[0-9]*)"),
    ("plant.sh", "[1-9] | [1-9][0-9] | [1-9][0-9][0-9] | 1000)", "[0-9] | [0-9][0-9] | [0-9][0-9][0-9] | 1000)"),
    ("plant.sh", "[1-9] | [1-9][0-9] | [1-9][0-9][0-9] | 1000)", "[1-9] | [1-9][0-9] | [1-9][0-9][0-9] | [1-9][0-9][0-9][0-9])"),
    ("plant.sh", "[1-9] | [1-9][0-9] | [1-9][0-9][0-9] | 1000)", "[1-9] | [1-9][0-9] | [1-9][0-9][0-9])"),
    ("plant.sh", 'if has("seeds") then .seeds else "default" end', '.seeds // "default"'),
    ("plant.sh", "export ANANKE_SEEDS=$seeds", "ANANKE_SEEDS=$seeds"),
    ("plant.sh", "build=(test)", "build=(test --all-features)"),
    ("plant.sh", '[ "$started" -gt 0 ] || report 3 "no test ran"', ":"),
    ("plant.sh", 'grep -qxF -- "    $text"', 'grep -qF -- "$text"'),
    ("plant.sh", 'done <<<"$says"', 'done <<<""'),
    ("plant.sh", 'done <<<"$fails"', 'done <<<""'),
    ("plant.sh", 'fail) [ "$status" -ne 0 ] || report 1 "NOT CAUGHT: exit 0, $passed passed" ;;', "fail) ;;"),
    ("plant.sh", '--no-run || report 3 "the tests do not build"', "--no-run || :"),
    ("plant.sh", 'git apply --index "$work/$1.patch" || report 3 "the $1 patch does not apply"', 'git apply --index "$work/$1.patch" || :'),
    ("plant.sh", '    apply base "${BASE:-}"\n', ""),
    ("plant.sh", '[ "$expect" = pass ] || [ -n "$says$fails" ] || report 3', '[ "$expect" = pass ] || [ -n "$says$fails" ] || : report 3'),
    ("plants-dispatch.sh", '(keys - ["title", "base", "cases"] == [])\n    and ', ""),
    ("plants-dispatch.sh", "length == 1 and (.[0] | manifest)", ".[0] | manifest"),
    ("plants-dispatch.sh", "length == 1 and (.[0] | manifest)", "all(.[]; manifest)"),
    ("plants-dispatch.sh", " and all(.[]; case)", ""),
    ("plants-dispatch.sh", '(keys - ["name", "test", "expect", "fails", "says", "patch", "seeds"] == [])\n    and ', ""),
    ("plants-dispatch.sh", ' and absent_or("base"; line)', ""),
    ("plants-dispatch.sh", ' and absent_or("patch"; line)', ""),
    ("plants-dispatch.sh", 'absent_or("fails"; lines) and ', ""),
    ("plants-dispatch.sh", ' and absent_or("says"; lines)', ""),
    ("plants-dispatch.sh", ' and (test("[\\\\r\\\\n]") | not)', ""),
    ("plants-dispatch.sh", '    and absent_or("seeds"; tostring | test("\\\\A([1-9][0-9]{0,2}|1000)\\\\z"));', "    ;"),
    ("plants-dispatch.sh", "\\\\A([1-9][0-9]{0,2}|1000)\\\\z", "^([1-9][0-9]{0,2}|1000)$"),
    ("plants-dispatch.sh", "\\\\A([1-9][0-9]{0,2}|1000)\\\\z", "\\\\A([0-9]{1,3}|1000)\\\\z"),
    ("plants-dispatch.sh", "\\\\A([1-9][0-9]{0,2}|1000)\\\\z", "\\\\A[1-9][0-9]{0,3}\\\\z"),
    ("plants-dispatch.sh", 'case $texts in *"$HOME"*)', 'case $texts in "")'),
    ("plants-dispatch.sh", "texts=$(jq -r '.. | strings' \"$manifest\")", 'texts=$(cat "$manifest")'),
    ("plants-dispatch.sh", "texts=$(jq -r '.. | strings' \"$manifest\")", "texts=$(jq -r .title \"$manifest\")"),
    ("plants-dispatch.sh", '    ! grep -qF -- "$HOME" "$dir/$1" || fail "$1 holds the path of the home directory"\n', ""),
    ("plants-dispatch.sh", '[ -z "$alone" ] || fail', '[ -z "$alone" ] || : fail'),
    ("plants-dispatch.sh", 'select(.expect == "pass" and (has("patch") | not))', 'select(.expect == "pass")'),
    ("plants-dispatch.sh", 'select(.expect == "pass" and (has("patch") | not))', 'select(has("patch") | not)'),
    ("plants-dispatch.sh", 'def run: [.test, (.seeds // "" | tostring)];', "def run: [.test];"),
    ("plants-dispatch.sh", 'def run: [.test, (.seeds // "" | tostring)];', 'def run: [(.seeds // "" | tostring)];'),
    ("plants-dispatch.sh", 'def run: [.test, (.seeds // "" | tostring)];', "def run: [.test, .seeds];"),
    ("plants-dispatch.sh", 'all($controls[]; . != $run)', 'any($controls[]; . != $run)'),
    ("plants-dispatch.sh", '[ -z "${2:-}" ]', "[ $# -lt 2 ]"),
    ("plants-dispatch.sh", "and length <= 256 and", "and length <= 9999 and"),
    ("plants-dispatch.sh", '\n    and ([.cases[].name] | length == (unique | length));', ";"),
    ("plants-dispatch.sh", '[ "$size" -le 65000 ] || fail', '[ "$size" -le 65000 ] || : fail'),
    ("plants-dispatch.sh", '[ "${3:-}" != --print ] || exit 0', ":"),
]


def main():
    shell = subprocess.run(["bash", "-c", "echo bash $BASH_VERSION on $(uname -s), $(jq --version), $(git --version)"], capture_output=True, text=True).stdout.strip()
    print(shell)
    if "--mutants" in sys.argv:
        assert all(ok for _, ok, _ in run()), "the scripts themselves are not as they should be"
        missed = 0
        for change in MUTANTS:
            wrong = [what for what, ok, _ in run(change, change[0]) if not ok]
            missed += not wrong
            print(f"{'caught by ' + str(len(wrong)) if wrong else 'NOT CAUGHT'}: {change[0]}: {change[1][:70]!r} -> {change[2][:50]!r}" + (f": first {wrong[0]}" if wrong else ""), flush=True)
        print(f"{len(MUTANTS)} mutants, {missed} not caught")
        return missed != 0
    calls = wrong = 0
    for what, ok, got in run(only=next((a for a in sys.argv[2:] if a.endswith(".sh")), None)):
        calls, wrong = calls + 1, wrong + (not ok)
        print(f"{'ok  ' if ok else 'DIFF'} {what} | {got}", flush=True)
    print(f"{calls} calls, {wrong} not as they should be")
    return wrong != 0


sys.exit(main())
