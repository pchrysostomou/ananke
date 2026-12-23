#!/usr/bin/env python3
"""Trial only (D-206): plants on scripts/check-nightly-shards.sh.

python3 -I scripts/d206-plants.py [ARGS FOR THE CHECK]   from the repository root, after the tests are built.
Each plant changes the table or the workflow, runs the check, which must fail with the words named,
and puts the files back. The check must pass before the first plant and after the last one.
"""
import os, re, subprocess, sys, time

root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TABLE, FLOW = os.path.join(root, "scripts/nightly-shards.txt"), os.path.join(root, ".github/workflows/nightly.yml")
clean = {p: open(p, encoding="utf-8").read() for p in (TABLE, FLOW)}
args = sys.argv[1:]


def check():
    began = time.monotonic()
    p = subprocess.run(["bash", "scripts/check-nightly-shards.sh", *args], cwd=root, capture_output=True, text=True)
    return p.returncode, p.stdout + p.stderr, time.monotonic() - began


def once(text, old, new):
    assert text.count(old) == 1, (text.count(old), old[:80])
    return text.replace(old, new)


rows = [l for l in clean[TABLE].split("\n") if l and not l.startswith("#")]
N = int(re.search(r"^# shards: (\d+)$", clean[TABLE], re.M)[1])
heavy = next(l for l in rows if l.split("\t")[1] == "ranges")  # a sweep, not a pin
last = [l for l in rows if l.split("\t")[0] == str(N)]


def total(text, n):
    """the header of shard n with the sum of its rows"""
    t = sum(round(float(l.split("\t")[2]) * 10) for l in text.split("\n") if l.startswith(f"{n}\t"))
    return re.sub(rf"^# shard {n}: .*$", f"# shard {n}: {t // 10}.{t % 10} cpu s", text, flags=re.M)


def lost(text):
    return total(once(text, heavy + "\n", ""), heavy.split("\t")[0])


def doubled(text, into):
    f = heavy.split("\t")
    return total(once(text, f"# shard {into}: ", f"{into}\t" + "\t".join(f[1:]) + f"\n# shard {into}: "), into)


def emptied(text, header):
    """shard N's rows in shard N - 1, with a header left for N or not"""
    for l in last:
        text = once(text, l + "\n", "")
    text = once(text, f"# shard {N}: ", "\n".join(re.sub(rf"^{N}\t", f"{N - 1}\t", l) for l in last) + f"\n# shard {N}: ")
    text = total(total(text, N - 1), N)
    return text if header else re.sub(rf"^# shard {N}: .*\n", "", text, flags=re.M)


matrix = lambda text, old, new: once(text, old, new)
P = [
    ("a shard missing from the matrix", {FLOW: lambda t: matrix(t, f', "{N}"]', "]")}, "the nightly matrix must run each numbered group and rest once"),
    ("rest missing from the matrix", {FLOW: lambda t: matrix(t, '["rest", ', "[")}, "the nightly matrix must run each numbered group and rest once"),
    ("a shard twice in the matrix", {FLOW: lambda t: matrix(t, f', "{N}"]', f', "{N}", "{N}"]')}, "the nightly matrix must run each numbered group and rest once"),
    ("a shard too many in the matrix", {FLOW: lambda t: matrix(t, f', "{N}"]', f', "{N}", "{N + 1}"]')}, "the nightly matrix must run each numbered group and rest once"),
    ("a row lost, its header summed again", {TABLE: lost}, "tests in no shard"),
    ("a row doubled in its own shard", {TABLE: lambda t: total(once(t, heavy + "\n", heavy + "\n" + heavy + "\n"), heavy.split("\t")[0])}, "rows listed twice"),
    ("a row doubled in another shard", {TABLE: lambda t: doubled(t, 1 if heavy.split("\t")[0] != "1" else 2)}, "rows listed twice"),
    ("a shard with no row, its header at 0.0", {TABLE: lambda t: emptied(t, True)}, f"column 1 must contain every group from 1 to {N}"),
    ("a shard that rows, header and matrix lost together", {TABLE: lambda t: emptied(t, False), FLOW: lambda t: matrix(t, f', "{N}"]', "]")}, f"column 1 must contain every group from 1 to {N}"),
    ("a header that lies", {TABLE: lambda t: re.sub(r"^# shard 7: .*$", "# shard 7: 1.0 cpu s", t, flags=re.M)}, "shard 7's header says 1.0 cpu s, its rows total"),
    ("a header missing", {TABLE: lambda t: re.sub(r"^# shard 7: .*\n", "", t, flags=re.M)}, "must have one header for each shard"),
    ("a header for a shard that is not there", {TABLE: lambda t: t + f"# shard {N + 1}: 0.0 cpu s\n"}, "must have one header for each shard"),
    ("the number of shards missing", {TABLE: lambda t: once(t, f"# shards: {N}\n", "")}, "must say once how many shards the nightly has"),
    ("the number of shards there twice", {TABLE: lambda t: once(t, f"# shards: {N}\n", f"# shards: {N}\n" * 2)}, "must say once how many shards the nightly has"),
    ("the number of shards one too low", {TABLE: lambda t: once(t, f"# shards: {N}\n", f"# shards: {N - 1}\n")}, f"rows that are not <nightly 1-{N - 1}>"),
    ("the number of shards one too high", {TABLE: lambda t: once(t, f"# shards: {N}\n", f"# shards: {N + 1}\n")}, f"column 1 must contain every group from 1 to {N + 1}"),
    ("a row in a shard past the last one", {TABLE: lambda t: once(t, last[-1], re.sub(rf"^{N}\t", f"{N + 1}\t", last[-1]))}, f"rows that are not <nightly 1-{N}>"),
    ("a row that names a test under an old name", {TABLE: lambda t: once(t, heavy, heavy.replace(heavy.split("\t")[3], heavy.split("\t")[3] + "_as_it_was"))}, "the table names tests that do not exist"),
    ("a row with no CI shard", {TABLE: lambda t: once(t, heavy, heavy.rsplit("\t", 1)[0])}, "rows that are not <nightly"),
]
bad = 0
code, out, took = check()
print(f"clean: exit {code} in {took:.0f} s: {out.strip().splitlines()[-1]}", flush=True)
bad += code != 0
for name, edits, words in P:
    try:
        for path, edit in edits.items():
            text = edit(clean[path])
            assert text != clean[path], name
            open(path, "w", encoding="utf-8").write(text)
        code, out, took = check()
    finally:
        for path, text in clean.items():
            open(path, "w", encoding="utf-8").write(text)
    said = [l for l in out.split("\n") if l.startswith("check-nightly-shards: ")]
    good = code != 0 and any(words in l for l in said)
    bad += not good
    print(f"{'caught' if good else 'NOT CAUGHT'}: {name}: exit {code}: {' | '.join(said)}", flush=True)
code, out, took = check()
print(f"clean again: exit {code}: {out.strip().splitlines()[-1]}", flush=True)
bad += code != 0
print("PLANTS " + ("ok" if not bad else f"FAILED: {bad}") + f", {len(P)} plants")
sys.exit(1 if bad else 0)
