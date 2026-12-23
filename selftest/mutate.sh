#!/bin/bash
# Each case copies the EQUAL baseline, changes one thing, and checks that
# d154_compare.py reports it (or, for the interleaving cases, still reports EQUAL).
#
# It runs the d154_compare.py of the directory above its own, and reads
# scripts/premerge-env.sh from the checkout ananke-d154m beside that directory (case c of the
# fifth round's). A case that fails prints what it looked for and the end of the tool's
# report, which can hold the home directory and the login name: the output of a run that
# fails is not for posting. Run it from a directory whose path holds no value that the tool
# hides: under one named after a session's id, two cases that look for a path of case/ fail.
set -u
here=$(cd "$(dirname "$0")" && pwd)
compare=$here/../d154_compare.py
pass=0; fail=0

default_args=(artifacts local/stdout local/stderr --local-status local/status --local-head local/head
    --local-env local/env --show 5)
run() { # name expected_exit grep_pattern [the tool's arguments, if not the default ones]
    local name=$1 expected=$2 pattern=$3
    shift 3
    [ $# -gt 0 ] || set -- "${default_args[@]}"
    local out
    out=$(cd "$here/case" && python3 -I "$compare" "$@" 2>&1)
    local code=$?
    if [ "$code" -eq "$expected" ] && grep -qE -- "$pattern" <<< "$out"; then
        echo "PASS  $name (exit $code)"; pass=$((pass + 1))
    else
        echo "FAIL  $name (exit $code, wanted $expected and /$pattern/)"; fail=$((fail + 1))
        sed -n '/^Verdict/,$p' <<< "$out" | head -12
    fi
}
# As run, with several patterns, each of which must match, but one that starts with ! must
# not. The tool's arguments follow --.
run_all() { # name expected_exit pattern... -- the tool's arguments
    local name=$1 expected=$2 unmet="" p
    shift 2
    local patterns=()
    while [ "$1" != "--" ]; do patterns+=("$1"); shift; done
    shift
    local out
    out=$(cd "$here/case" && python3 -I "$compare" "$@" 2>&1)
    local code=$?
    for p in "${patterns[@]}"; do
        if [ "${p#!}" != "$p" ]; then
            ! grep -qE -- "${p#!}" <<< "$out" || unmet="$unmet $p"
        else
            grep -qE -- "$p" <<< "$out" || unmet="$unmet /$p/"
        fi
    done
    ! grep -q '^Traceback (most recent call last)' <<< "$out" || unmet="$unmet !Traceback"
    if [ "$code" -eq "$expected" ] && [ -z "$unmet" ]; then
        echo "PASS  $name (exit $code)"; pass=$((pass + 1))
    else
        echo "FAIL  $name (exit $code, wanted $expected; unmet:$unmet)"; fail=$((fail + 1))
        sed -n '/^Verdict/,$p' <<< "$out" | head -12
    fi
}

# Edits an environment record. -NAME drops NAME's line, and +LINE adds LINE where its name
# sorts, as scripts/premerge-env.sh orders them; then each ^LINE goes before all of these, in
# the order given, so that the first is the record's line 1. =empty leaves the record empty,
# and =cut takes the last line's line feed away.
edit_record() { # file op...
    python3 -I - "$@" <<'EOF8'
import re, sys
path, ops = sys.argv[1], sys.argv[2:]
lines = open(path, encoding="utf-8").read().split("\n")[:-1]


def name(line):
    return re.sub(r"^(unlisted|unexpected): ", "", line).split("=")[0]


for op in ops:
    if op[0] == "-":
        assert any(name(line) == op[1:] for line in lines), op
        lines = [line for line in lines if name(line) != op[1:]]
    elif op[0] == "+":
        lines = sorted([*lines, op[1:]], key=name)
lines[:0] = [op[1:] for op in ops if op[0] == "^"]
text = "" if "=empty" in ops else "".join(line + "\n" for line in lines)
open(path, "w", encoding="utf-8").write(text[:-1] if "=cut" in ops else text)
EOF8
}
fresh() { rm -rf "$here/case"; cp -R "$here/base" "$here/case"; }
A=$here/case/artifacts

fresh
run "baseline" 0 "^Verdict: EQUAL"

fresh  # a test that ran locally did not run in the tier
f=$A/streams-premerge-3/stdout.txt
victim=$(grep -m1 -E '^test .* \.\.\. ok$' "$f")
grep -vxF -- "$victim" "$f" > "$f.new" && mv "$f.new" "$f"
run "a case dropped from shard 3" 1 "only in the local run: 1 "

fresh  # a test ran twice: in its shard and in rest, as a broken --skip would
line=$(grep -m1 -E '^test .* \.\.\. ok$' "$A/streams-premerge-7/stdout.txt")
python3 -I - "$A/streams-premerge-rest/stdout.txt" "$line" <<'EOF'
import sys
p, line = sys.argv[1], sys.argv[2]
s = open(p).read().splitlines()
i = s.index("running 0 tests")
s.insert(i + 1, line)
s[i] = "running 1 test"
open(p, "w").write("\n".join(s) + "\n")
EOF
run "a case run twice (shard 7 and rest)" 1 "only in the tier: 1 "

fresh  # a case's verdict differs
f=$A/streams-premerge-12/stdout.txt
victim=$(grep -m1 -E '^test .* \.\.\. ok$' "$f")
python3 -I - "$f" "$victim" <<'EOF'
import sys
p, v = sys.argv[1], sys.argv[2]
s = open(p).read().replace(v + "\n", v[:-2] + "FAILED\n", 1)
open(p, "w").write(s)
EOF
run "a verdict changed in shard 12" 1 "FAILED"

fresh  # one rate record's figure differs
f=$(grep -lE 'caught on [0-9]+' "$A"/streams-premerge-*/std*.txt | head -1)
python3 -I - "$f" <<'EOF'
import re, sys
p = sys.argv[1]
s = open(p).read()
s = re.sub(r"caught on (\d+)", lambda m: f"caught on {int(m.group(1)) + 1}", s, count=1)
open(p, "w").write(s)
EOF
run "a rate record's figure changed" 1 "rate records differ"

fresh  # a record printed twice in the tier (multiplicity)
f=$(grep -lE 'caught on [0-9]+' "$A"/streams-premerge-*/stdout.txt | head -1)
python3 -I - "$f" <<'EOF'
import re, sys
p = sys.argv[1]
lines = open(p).read().splitlines()
i = next(i for i, l in enumerate(lines) if re.search(r"caught on \d+", l))
lines.insert(i, lines[i])
open(p, "w").write("\n".join(lines) + "\n")
EOF
run "a rate record duplicated (multiplicity)" 1 "x1  stdout"

fresh  # the same record moved from stdout to stderr
f=$(grep -lE 'caught on [0-9]+' "$A"/streams-premerge-*/stdout.txt | head -1)
python3 -I - "$f" <<'EOF'
import re, sys, os
p = sys.argv[1]
lines = open(p).read().splitlines()
i = next(i for i, l in enumerate(lines) if re.search(r"caught on \d+", l))
moved = lines.pop(i)
open(p, "w").write("\n".join(lines) + "\n")
e = os.path.join(os.path.dirname(p), "stderr.txt")
with open(e, "a") as f:
    f.write(moved + "\n")
EOF
run "a record on the other stream" 1 "records with the stream and binary ignored: equal"

fresh  # a job failed
echo 1 > "$A/streams-premerge-5/status.txt"
run "shard 5 exited 1" 1 "an exit status is not 0"

fresh  # the local run failed
echo "heavy.sh: exit 101" > "$here/case/local/status"
run "the local run exited 101" 1 "an exit status is not 0"

fresh  # one job checked out another commit
sed -i '' '2s/.*/fedcba9876543210fedcba9876543210fedcba98/' "$A/streams-premerge-9/settings.txt"
run "shard 9 names another commit" 1 "the jobs do not name one head"

fresh  # the local run was on another tree
printf '%s\n%s\n' 0123456789abcdef0123456789abcdef01234567 1111111111111111111111111111111111111111 > "$here/case/local/head"
run "the local run on another tree" 1 "is not the jobs'"

fresh  # the deep sweep ran in the tier (ANANKE_DEEP_SEEDS leaked)
f=$(grep -l 'ANANKE_DEEP_SEEDS is not set: skipped' "$A"/streams-premerge-*/std*.txt | head -1)
sed -i '' 's/^ANANKE_DEEP_SEEDS is not set: skipped$/correct engine, deep levels: 1000 seeds/' "$f"
run "the deep-levels sweep ran in the tier" 1 "did not report ANANKE_DEEP_SEEDS unset"

fresh  # settings with the deep sweep set
sed -i '' 's/ANANKE_DEEP_SEEDS=unset/ANANKE_DEEP_SEEDS=1000/' "$A/streams-premerge-14/settings.txt"
run "shard 14's settings name ANANKE_DEEP_SEEDS=1000" 1 "lack ANANKE_DEEP_SEEDS=unset"

fresh  # the local run was at 10 000 seeds
sed -i '' 's/^premerge: green at 1000 seeds/premerge: green at 10000 seeds/' "$here/case/local/stdout"
run "the local run at another seed count" 1 "does not say 1000 seeds"

fresh  # a job's streams are missing
rm -rf "$A/streams-premerge-11"
run "shard 11 missing" 1 "shard 11's streams are missing"

fresh  # interleaving: another thread's line between libtest's name and its verdict
f=$(grep -lE 'caught on [0-9]+' "$A"/streams-premerge-*/stdout.txt | head -1)
python3 -I - "$f" <<'EOF'
import re, sys
p = sys.argv[1]
lines = open(p).read().splitlines()
r = next(i for i, l in enumerate(lines) if re.search(r"caught on \d+", l) and not l.startswith("test "))
start = max(i for i, l in enumerate(lines[:r]) if l.startswith("running "))
end = next(i for i in range(r, len(lines)) if lines[i].startswith("test result: "))
t = next(i for i in range(start, end) if re.match(r"^test .* \.\.\. ok$", lines[i]))
record = lines[r]
name_part = lines[t][:-2]          # "test X ... "
lines[t] = name_part + record      # "test X ... <record>"
lines.insert(t + 1, "ok")          # the verdict on its own line
del lines[r if r < t else r + 1]
open(p, "w").write("\n".join(lines) + "\n")
EOF
run "a record between a name and its verdict (reassembled)" 0 "reassembled a verdict"

fresh  # interleaving: another thread's line glued after the verdict
f=$(grep -lE 'caught on [0-9]+' "$A"/streams-premerge-*/stdout.txt | head -1)
python3 -I - "$f" <<'EOF'
import re, sys
p = sys.argv[1]
lines = open(p).read().splitlines()
r = next(i for i, l in enumerate(lines) if re.search(r"caught on \d+", l) and not l.startswith("test "))
start = max(i for i, l in enumerate(lines[:r]) if l.startswith("running "))
end = next(i for i in range(r, len(lines)) if lines[i].startswith("test result: "))
t = next(i for i in range(start, end) if re.match(r"^test .* \.\.\. ok$", lines[i]))
record = lines[r]
lines[t] = lines[t] + record       # "test X ... ok<record>"
lines.insert(t + 1, "")            # libtest's own newline, now alone
del lines[r if r < t else r + 1]
open(p, "w").write("\n".join(lines) + "\n")
EOF
run "a record glued after a verdict (reassembled)" 0 "reassembled a verdict"

fresh  # the local run stopped at its first failing binary, as cargo test does by default
python3 -I - "$here/case/local/stdout" "$here/case/local/stderr" <<'EOF'
import sys
out, err = sys.argv[1], sys.argv[2]
o = open(out).read().splitlines()
e = open(err).read().splitlines()
# keep the first 30 binaries
k = [i for i, l in enumerate(e) if " Running " in l][30]
open(err, "w").write("\n".join(e[:k]) + "\n")
n = [i for i, l in enumerate(o) if l.startswith("running ") and l.endswith(("tests", "test"))][30]
open(out, "w").write("\n".join(o[:n - 1] + [l for l in o if l.startswith("premerge: ")][-2:]) + "\n")
EOF
run "the local run stopped after 30 binaries" 1 "test cases differ"

# --- D-154's second round: the verifier's findings 1 to 4 and 10 ---------------------

fresh  # 1: every thread id in a panic's first line differs between the sides, and nothing else
python3 -I - "$A" <<'EOF2'
import glob, os, re, sys
for p in glob.glob(os.path.join(sys.argv[1], "*", "std*.txt")):
    s = open(p).read()
    s = re.sub(r"^(thread '.*' )\((\d+)\)( panicked at )", lambda m: f"{m.group(1)}({int(m.group(2)) + 1000003}){m.group(3)}", s, flags=re.M)
    open(p, "w").write(s)
EOF2
run "thread ids differ, nothing else" 0 "^ +14 / +14  the thread id in a panic's first line"

fresh  # 1: the rewrite keeps a panic's thread name
sed -i '' "s/^thread 'rng::tests::below_zero_panics' (/thread 'rng::tests::below_zero_panic' (/" "$here/case/local/stderr"
run "a panic's thread name differs" 1 "rate records differ"

fresh  # 1: the rewrite keeps a panic's location
sed -i '' 's|panicked at crates/ananke-env/src/rng.rs:30:9:|panicked at crates/ananke-env/src/rng.rs:31:9:|' "$here/case/local/stderr"
run "a panic's location differs" 1 "rate records differ"

fresh  # 2: one more process printed the backtrace note in the tier (a binary split across shards)
python3 -I - "$A/streams-premerge-7/stderr.txt" <<'EOF2'
import sys
p = sys.argv[1]
lines = open(p).read().splitlines()
i = next(i for i, l in enumerate(lines) if "Running" in l)  # coloured: "\x1b[92m     Running\x1b[0m"
lines.insert(i + 1, "note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace")
open(p, "w").write("\n".join(lines) + "\n")
EOF2
run "the backtrace note once more in the tier" 0 "^ +5 / +4  the panic hook's"

fresh  # 2: one process fewer printed it locally
python3 -I - "$here/case/local/stderr" <<'EOF2'
import sys
p = sys.argv[1]
lines = open(p).read().splitlines()
i = next(i for i, l in enumerate(lines) if l.startswith("note: run with `RUST_BACKTRACE=1`"))
del lines[i]
open(p, "w").write("\n".join(lines) + "\n")
EOF2
run "the backtrace note once less locally" 0 "^ +4 / +3  the panic hook's"

fresh  # 3: the local run built the dev profile
sed -i '' -e 's/Finished `release` profile \[optimized\]/Finished `dev` profile [unoptimized + debuginfo]/' \
    -e 's|(target/release/|(target/debug/|' "$here/case/local/stderr"
run "the local run in the dev profile" 1 "the tier built the .release. \[optimized\] profile and the local run the .dev. \[unoptimized \+ debuginfo\] profile"

fresh  # 3: both sides built a profile named sweep (D-197)
for f in "$A"/*/stderr.txt "$here/case/local/stderr"; do
    sed -i '' -e 's/`release` profile/`sweep` profile/' -e 's|target/release/|target/sweep/|' "$f"
done
run "both sides in a profile named sweep" 0 "one profile on each side, the same: .sweep. \[optimized\]"

fresh  # 3: one binary of rest came from another profile's directory
python3 -I - "$A/streams-premerge-rest/stderr.txt" <<'EOF2'
import sys
p = sys.argv[1]
s = open(p).read().replace("(target/release/deps/", "(target/debug/deps/", 1)
open(p, "w").write(s)
EOF2
run "a Running path outside the profile's directory" 1 "1 .Running. path\(s\) are not under the .release. profile's directory, release"

fresh  # 3: one job's Finished line names another profile
python3 -I - "$A/streams-premerge-4/stderr.txt" <<'EOF2'
import sys
p = sys.argv[1]
s = open(p).read().replace("`release` profile [optimized]", "`bench` profile [optimized]", 1)
open(p, "w").write(s)
EOF2
run "a job's Finished line names another profile" 1 "the tier: cargo's .Finished. lines name 2 profiles"

fresh  # 3: the same profile name with other settings
sed -i '' 's/`release` profile \[optimized\]/`release` profile [optimized + debuginfo]/' "$here/case/local/stderr"
run "the local profile's settings differ" 1 "the local run the .release. \[optimized \+ debuginfo\] profile"

fresh  # 3: no Finished line locally
sed -i '' '/Finished `release` profile/d' "$here/case/local/stderr"
run "no Finished line locally" 1 "the local run: no cargo .Finished. line names a profile"

fresh  # 4: the baseline's tier sets colour and incremental builds, which are tolerated
run "colour and incremental tolerated" 0 "tolerated: CARGO_TERM_COLOR: the tier 'always', the local run unset"

fresh  # 4: a variable that changes the run, set locally
edit_record "$here/case/local/env" "+RUST_BACKTRACE=1"
run "RUST_BACKTRACE=1 in the local env" 1 "DIFFERENT: RUST_BACKTRACE: the tier unset, the local run '1'"

fresh  # 4: a profile override in every job, whose name the record gives alone
for f in "$A"/*/env.txt; do edit_record "$f" "+unlisted: CARGO_PROFILE_RELEASE_DEBUG"; done
run "CARGO_PROFILE_RELEASE_DEBUG in every job" 1 \
    "^  - shard 16's env\.txt names CARGO_PROFILE_RELEASE_DEBUG alone: it is not on the list$"

fresh  # 4: RUSTFLAGS differs, so the record gives its name alone too
for f in "$A"/*/env.txt; do edit_record "$f" -RUSTFLAGS "+unexpected: RUSTFLAGS"; done
run "RUSTFLAGS differs in the tier" 1 "DIFFERENT: RUSTFLAGS: the tier '<unexpected>', the local run '-D warnings'"

fresh  # 4: one job's environment differs from the others'
edit_record "$A/streams-premerge-6/env.txt" "+RUST_TEST_THREADS=1"
run "one job's environment differs" 1 "the jobs' environments differ"

fresh  # 4: the local environment sets the seed count
edit_record "$here/case/local/env" -ANANKE_SEEDS "+ANANKE_SEEDS=10000"
run "ANANKE_SEEDS=10000 in the local env" 1 "DIFFERENT: ANANKE_SEEDS: the tier '1000', the local run '10000'"

fresh  # 4: no local environment given
run "no --local-env" 1 "the local run's environment was not given" \
    artifacts local/stdout local/stderr --local-status local/status --local-head local/head --show 5

fresh  # 4: a job with no environment record
rm "$A/streams-premerge-2/env.txt"
run "shard 2 records no environment" 1 "^  - shard 2 lacks env\.txt$"

# 10: the two-run check's mode, on the streams of the two real runs of the cheap set on
# 26a1504, each with the record scripts/premerge.sh takes under env -i
fresh2() { rm -rf "$here/case"; mkdir -p "$here/case"; cp -R "$here/tworun" "$here/case/tworun"; }
two_args=(--two-local tworun/run1.stdout tworun/run1.stderr tworun/run2.stdout tworun/run2.stderr
    --status-a tworun/run1.status --status-b tworun/run2.status --env-a tworun/run1.env --env-b tworun/run2.env --show 5)
R=$here/case/tworun

fresh2
run "two-local: the two real runs" 0 "^Verdict: EQUAL" "${two_args[@]}"

fresh2  # the thread ids are what differs, and they are counted
run "two-local: 13 thread ids rewritten on each side" 0 "^ +13 / +13  the thread id in a panic's first line" "${two_args[@]}"

fresh2
sed -i '' 's/^the smallest entry-carrier costs 86 bytes/the smallest entry-carrier costs 87 bytes/' "$R/run2.stdout"
run "two-local: a record changed in run B" 1 "rate records differ" "${two_args[@]}"

fresh2
python3 -I - "$R/run2.stdout" <<'EOF2'
import re, sys
p = sys.argv[1]
lines = open(p).read().splitlines()
i = next(i for i, l in enumerate(lines) if re.match(r"^test .* \.\.\. ok$", l))
del lines[i]
open(p, "w").write("\n".join(lines) + "\n")
EOF2
run "two-local: a case dropped from run B" 1 "test cases differ" "${two_args[@]}"

fresh2
edit_record "$R/run2.env" "+RUST_BACKTRACE=1"
run "two-local: RUST_BACKTRACE=1 in run B's env" 1 "DIFFERENT: RUST_BACKTRACE" "${two_args[@]}"

fresh2
sed -i '' -e 's/Finished `release` profile \[optimized\]/Finished `dev` profile [unoptimized + debuginfo]/' \
    -e 's|(target/release/|(target/debug/|' "$R/run2.stderr"
run "two-local: run B in the dev profile" 1 "run A built the .release. \[optimized\] profile and run B the .dev." "${two_args[@]}"

fresh2
echo 101 > "$R/run2.status"
run "two-local: run B exited 101" 1 "run B's exit status is 101" "${two_args[@]}"

# --- D-154's third round: --two-tier, and an environment file that cannot be read ---------

# Two runs of the tier on one head: each side is a copy of the baseline's artifacts, as
# `gh run download` writes them.
fresh3() { rm -rf "$here/case"; mkdir -p "$here/case"; cp -R "$here/base/artifacts" "$here/case/a"; cp -R "$here/base/artifacts" "$here/case/b"; }
tier_args=(--two-tier a b --show 5)
TA=$here/case/a
TB=$here/case/b

fresh3
run_all "two-tier: identical copies" 0 "^Verdict: EQUAL" "^   lines, by job and stream: equal$" -- "${tier_args[@]}"

fresh3  # #334: the same D-049 figure summed in another order, one ulp apart
python3 -I - "$TA/streams-premerge-1/stderr.txt" "$TB/streams-premerge-1/stderr.txt" <<'EOF3'
import re, sys
for path, value in zip(sys.argv[1:], ("0.8", "0.7999999999999999")):
    s = open(path).read()
    s, n = re.subn(r"(to_installed: RuleCounts \{[^}]*?expected_as_built: )[0-9.]+", lambda m: m.group(1) + value, s)
    assert n == 1, n
    open(path, "w").write(s)
EOF3
run_all "two-tier: a D-049 f64 field, 0.8 in run A and 0.7999999999999999 in run B" 1 "^Verdict: DIFFERENT \(1\):$" \
    "^  - 2 rate records differ$" "expected_as_built: 0\.7999999999999999" -- "${tier_args[@]}"

fresh3  # every thread id in a panic's first line differs between the runs, and nothing else
python3 -I - "$TB" <<'EOF3'
import glob, os, re, sys
n = 0
for p in glob.glob(os.path.join(sys.argv[1], "*", "std*.txt")):
    s = open(p).read()
    s, k = re.subn(r"^(thread '.*' )\((\d+)\)( panicked at )", lambda m: f"{m.group(1)}({int(m.group(2)) + 1000003}){m.group(3)}", s, flags=re.M)
    n += k
    open(p, "w").write(s)
assert n == 14, n
EOF3
run_all "two-tier: every thread id changed in run B" 0 "^Verdict: EQUAL" "^ +14 / +14  the thread id in a panic's first line" \
    "^     only in run B: 14 \(14 distinct\)$" -- "${tier_args[@]}"

fresh3
rm -rf "$TB/streams-premerge-11"
run_all "two-tier: shard 11 missing in run B" 1 "^Verdict: INCOMPLETE \(1\):$" "^  - run B: shard 11's streams are missing$" \
    "^   cases: equal$" "^   records: equal$" -- "${tier_args[@]}"

fresh3  # the job that prints the deep-levels sweep's line: its absence is INCOMPLETE alone
rm -rf "$TB/streams-premerge-2"
run_all "two-tier: shard 2, with the deep-levels line, missing in run B" 1 "^Verdict: INCOMPLETE \(1\):$" \
    "^  - run B: shard 2's streams are missing$" -- "${tier_args[@]}"

fresh3  # each run must skip the deep-levels sweep once, even where the two runs agree
for f in "$TA/streams-premerge-2/stdout.txt" "$TB/streams-premerge-2/stdout.txt"; do
    sed -i '' 's/^ANANKE_DEEP_SEEDS is not set: skipped$/correct engine, deep levels: 1000 seeds/' "$f"
done
run_all "two-tier: the deep-levels sweep ran in both runs" 1 "^Verdict: DIFFERENT \(1\):$" \
    "^  - the deep-levels sweep did not report ANANKE_DEEP_SEEDS unset exactly once in each run$" -- "${tier_args[@]}"

fresh3  # each job's nightly.sh line must say 1000 seeds
sed -i '' 's/^nightly: shard 4 green at 1000 seeds$/nightly: shard 4 green at 20 seeds/' "$TB/streams-premerge-4/stdout.txt"
run_all "two-tier: run B's shard 4 green at 20 seeds" 1 "^Verdict: DIFFERENT \(1\):$" \
    "^  - run B: 16 of the 17 jobs printed nightly.sh's green line at 1000 seeds$" -- "${tier_args[@]}"

fresh3  # the variable the tier-against-local comparison tolerates is compared strictly here
for f in "$TB"/*/env.txt; do edit_record "$f" -CARGO_INCREMENTAL "+CARGO_INCREMENTAL=1"; done
run_all "two-tier: CARGO_INCREMENTAL differs between the runs" 1 "^Verdict: DIFFERENT \(1\):$" \
    "DIFFERENT: CARGO_INCREMENTAL: run A '0', run B '1'" "!tolerated" -- "${tier_args[@]}"

fresh3
echo 1 > "$TB/streams-premerge-5/status.txt"
run_all "two-tier: shard 5 exited 1 in run B" 1 "^Verdict: DIFFERENT \(1\):$" "^  - run B: shard 5 exited 1$" -- "${tier_args[@]}"

fresh3
for f in "$TB"/*/settings.txt; do sed -i '' '2s/.*/fedcba9876543210fedcba9876543210fedcba98/' "$f"; done
run_all "two-tier: run B on another commit" 1 "^Verdict: DIFFERENT \(1\):$" "run B commit fedcba9876543210fedcba9876543210fedcba98" \
    -- "${tier_args[@]}"

fresh3  # a missing job is left out of the other checks, so a difference beside it is its own
rm -rf "$TB/streams-premerge-11"
sed -i '' 's/expected_as_built: 8.149999999999999,/expected_as_built: 8.15,/' "$TB/streams-premerge-1/stderr.txt"
run_all "two-tier: shard 11 missing and a D-049 field changed in run B" 1 "^Verdict: DIFFERENT and INCOMPLETE \(2\):$" \
    "^  - 2 rate records differ$" "^  - run B: shard 11's streams are missing$" -- "${tier_args[@]}"

fresh3  # what a job lacks is INCOMPLETE alone: its environment is not compared as a difference
rm "$TB/streams-premerge-2/env.txt"
run_all "two-tier: run B's shard 2 records no environment" 1 "^Verdict: INCOMPLETE \(1\):$" \
    "^  - run B: shard 2 lacks env\.txt$" -- "${tier_args[@]}"

fresh3  # nor is the head its missing settings.txt cannot name
rm "$TB/streams-premerge-3/settings.txt"
run_all "two-tier: run B's shard 3 lacks settings.txt" 1 "^Verdict: INCOMPLETE \(1\):$" "^  - run B: shard 3 lacks settings.txt$" \
    -- "${tier_args[@]}"

fresh3  # a job for a shard that --shards does not name would go uncompared
cp -R "$TA/streams-premerge-16" "$TA/streams-premerge-17"
cp -R "$TB/streams-premerge-16" "$TB/streams-premerge-17"
run_all "two-tier: a job of a shard --shards does not name" 1 "^Verdict: INCOMPLETE \(2\):$" \
    "^  - run A: streams-premerge-17 is a job of a shard --shards does not name" -- "${tier_args[@]}"

fresh3
run_all "two-tier: one directory twice" 2 "A_DIR and B_DIR are one directory" -- --two-tier a ./a

fresh  # an environment file that cannot be read is a failure, not a traceback
run_all "--local-env names a file that does not exist" 1 \
    "^  - --local-env: unreadable: \[Errno 2\] No such file or directory: 'local/missing-env'$" "!Traceback" -- \
    artifacts local/stdout local/stderr --local-status local/status --local-head local/head --local-env local/missing-env --show 5

fresh2
run_all "two-local: --env-b names a file that does not exist" 1 \
    "^  - --env-b: unreadable: \[Errno 2\] No such file or directory: 'tworun/missing.env'$" "!Traceback" -- \
    --two-local tworun/run1.stdout tworun/run1.stderr tworun/run2.stdout tworun/run2.stderr \
    --status-a tworun/run1.status --status-b tworun/run2.status --env-a tworun/run1.env --env-b tworun/missing.env --show 5

# --- D-154's fourth round: the round-3 verifier's two --two-tier findings ------------------

fresh3  # finding 1: no job of run B records an environment, so the runs' are not compared
rm "$TB"/*/env.txt
run_all "two-tier: no job of run B records an environment" 1 "^Verdict: INCOMPLETE \(17\):$" \
    "^     -> not compared: no job of run B recorded an environment$" "!environment variable\(s\) differ" \
    -- "${tier_args[@]}"

fresh3  # finding 2: a verdict changed in run B
f=$TB/streams-premerge-12/stdout.txt
victim=$(grep -m1 -E '^test .* \.\.\. ok$' "$f")
python3 -I - "$f" "$victim" <<'EOF4'
import sys
p, v = sys.argv[1], sys.argv[2]
s = open(p).read()
assert v + "\n" in s
open(p, "w").write(s.replace(v + "\n", v[:-2] + "FAILED\n", 1))
EOF4
run_all "two-tier: a verdict changed in run B" 1 "^Verdict: DIFFERENT \(1\):$" "^  - 2 test cases differ$" \
    -- "${tier_args[@]}"

fresh3  # finding 2: run B built in the dev profile
for f in "$TB"/*/stderr.txt; do
    sed -i '' -e 's/Finished `release` profile \[optimized\]/Finished `dev` profile [unoptimized + debuginfo]/' \
        -e 's|target/release/|target/debug/|g' "$f"
done
run_all "two-tier: run B in the dev profile" 1 "^Verdict: DIFFERENT \(1\):$" \
    "^  - run A built the .release. \[optimized\] profile and run B the .dev. \[unoptimized \+ debuginfo\] profile$" \
    -- "${tier_args[@]}"

fresh3  # finding 2: one job's environment differs inside run B
edit_record "$TB/streams-premerge-6/env.txt" "+RUST_TEST_THREADS=1"
run_all "two-tier: one job's environment differs inside run B" 1 "^Verdict: DIFFERENT \(1\):$" \
    "^  - run B: the jobs' environments differ: 2 different ones$" -- "${tier_args[@]}"

fresh3  # finding 2: a rate record duplicated in run B (multiplicity)
f=$(grep -lE 'caught on [0-9]+' "$TB"/streams-premerge-*/stdout.txt | head -1)
python3 -I - "$f" <<'EOF4'
import re, sys
p = sys.argv[1]
lines = open(p).read().splitlines()
i = next(i for i, l in enumerate(lines) if re.search(r"caught on \d+", l))
lines.insert(i, lines[i])
open(p, "w").write("\n".join(lines) + "\n")
EOF4
run_all "two-tier: a rate record duplicated in run B" 1 "^Verdict: DIFFERENT \(1\):$" "^  - 1 rate records differ$" \
    -- "${tier_args[@]}"

# --- D-154's fourth round: the environment record is scripts/premerge-env.sh's ------------
# A name written alone, a value for a name that is not on the list, and a listed value that
# its vocabulary does not hold each fail, and no value but a vocabulary's is ever printed.

fresh
edit_record "$A/streams-premerge-3/env.txt" "+unlisted: CARGO_REGISTRY_TOKEN"
run_all "shard 3's record names CARGO_REGISTRY_TOKEN alone" 1 "^Verdict: DIFFERENT or INCOMPLETE \(1\):$" \
    "^  - shard 3's env\.txt names CARGO_REGISTRY_TOKEN alone: it is not on the list$" \
    -- "${default_args[@]}"

fresh
edit_record "$here/case/local/env" "+unlisted: CARGO_REGISTRY_TOKEN"
run_all "the local record names CARGO_REGISTRY_TOKEN alone" 1 "^Verdict: DIFFERENT or INCOMPLETE \(1\):$" \
    "^  - the local run's environment record \(--local-env\) names CARGO_REGISTRY_TOKEN alone: it is not on the list$" \
    -- "${default_args[@]}"

fresh
edit_record "$A/streams-premerge-3/env.txt" "^CARGO_REGISTRY_TOKEN=s3cr3tvalue"
run_all "shard 3's record gives CARGO_REGISTRY_TOKEN a value" 1 "^Verdict: DIFFERENT or INCOMPLETE \(1\):$" \
    "^  - shard 3's env\.txt: line 1 gives a value for CARGO_REGISTRY_TOKEN, which is not on the list; the value is not shown$" \
    "!s3cr3tvalue" -- "${default_args[@]}"

fresh  # the form for a value that spans lines, which the script no longer writes, is any other line
edit_record "$A/streams-premerge-9/env.txt" -RUSTFLAGS "^multiline: RUSTFLAGS"
run_all "shard 9's record: multiline: RUSTFLAGS" 1 \
    "^  - shard 9's env\.txt: line 1 is neither NAME=value nor a name alone; it is not shown$" \
    "^  - shard 9's env\.txt does not give the proof's settings: no RUSTFLAGS=-D warnings line$" -- "${default_args[@]}"

fresh3
edit_record "$TB/streams-premerge-3/env.txt" "^CARGO_REGISTRY_TOKEN=s3cr3tvalue"
run_all "two-tier: run B's shard 3 gives CARGO_REGISTRY_TOKEN a value" 1 "^Verdict: DIFFERENT \(1\):$" \
    "^  - run B: shard 3's env\.txt: line 1 gives a value for CARGO_REGISTRY_TOKEN, which is not on the list; the value is not shown$" \
    "^7\. Every line that differs between the runs" "!s3cr3tvalue" -- "${tier_args[@]}"

fresh2
edit_record "$R/run2.env" "^CARGO_REGISTRY_TOKEN=s3cr3tvalue"
run_all "two-local: --env-b gives CARGO_REGISTRY_TOKEN a value" 1 "^Verdict: DIFFERENT or INCOMPLETE \(1\):$" \
    "^  - run B's environment record \(--env-b\): line 1 gives a value for CARGO_REGISTRY_TOKEN, which is not on the list; the value is not shown$" \
    "^6\. Every line that differs between the runs" "!s3cr3tvalue" -- "${two_args[@]}"

fresh2  # the second guard: a stream's line that gives such a value is hidden where it is printed,
# in the records' difference and in the listing of raw lines, which --show 100 lists whole
echo "CARGO_REGISTRY_TOKEN=s3cr3tvalue" >> "$R/run2.stdout"
run_all "two-local: a line of run B's stdout gives CARGO_REGISTRY_TOKEN a value" 1 "^  - 1 rate records differ$" \
    "^       x1  stdout \| \(outside any binary\) \| <line not shown: it names CARGO_REGISTRY_TOKEN, which is not on the list>$" \
    "^       x1  stdout \| <line not shown: it names CARGO_REGISTRY_TOKEN, which is not on the list>$" "!s3cr3tvalue" \
    "!raise --show" -- "${two_args[@]:0:13}" --show 100

# --- D-154's fifth round: the record's other failures, the allowlist tie, the output guard --

ere() { printf '%s' "$1" | sed 's/[][\.*^$()+?{}|]/\\&/g'; }  # a text as an ERE that matches it alone
login=$(python3 -I -c 'import getpass; print(getpass.getuser())')

fresh  # a: a record line that is neither NAME=value nor a name alone is named by its number alone
f=$A/streams-premerge-3/env.txt
echo "garbage s3cr3tvalue" >> "$f"
n=$(wc -l < "$f" | tr -d ' ')
run_all "shard 3's record: a line that is neither NAME=value nor a name alone" 1 \
    "^  - shard 3's env\.txt: line $n is neither NAME=value nor a name alone; it is not shown$" \
    "!s3cr3tvalue" "!garbage" -- "${default_args[@]}"

fresh  # b: a record that gives a listed setting twice, with the same value
edit_record "$A/streams-premerge-5/env.txt" "+RUSTFLAGS=-D warnings"
run_all "shard 5's record gives RUSTFLAGS twice" 1 "^Verdict: DIFFERENT or INCOMPLETE \(1\):$" \
    "^  - shard 5's env\.txt gives RUSTFLAGS twice$" -- "${default_args[@]}"

# c: the list's tie. The tool's copy of the list, the twelve names and each one's vocabulary,
# must be scripts/premerge-env.sh's, read here from the script's own text: the lines of its
# `case "$name"`, which give each name a vocabulary, and those of its `allowed`, which give
# each vocabulary its values. Then the script runs under env -i, as the workflow and the
# local step run it, with every listed name, names next to them and names off the list all set
# to one value, for each value of a battery; the record it writes must be, byte for byte, the
# one that the tool's `listed` and `allowed` give. So a name or a value that one side lists and
# the other does not fails the case, whichever side it is. In the tier's environment and in
# the local run's the script must write the baseline's two records. And the tool, given a
# record the script made as --local-env, must fail on exactly the names off the list, each by
# its name alone, and on ANANKE_DEEP_SEEDS, and print the listed settings and none of the
# other values.
envscript=$here/../../ananke-d154m/scripts/premerge-env.sh
fresh
(cd "$here/case" && python3 -I - "$compare" "$envscript" > tie.report 2>&1) <<'EOF5'
import importlib.util, re, subprocess, sys

compare, script = sys.argv[1], sys.argv[2]
unmet = []

# The tool, read without leaving a __pycache__ beside it.
sys.dont_write_bytecode = True
spec = importlib.util.spec_from_file_location("d154_compare", compare)
tool = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tool)
FAMILIES = ("RUST", "CARGO", "ANANKE")
DIGITS = "[0-9]{1,9}"
tool_list = {name: vocabulary.pattern if isinstance(vocabulary, re.Pattern) else frozenset(vocabulary)
             for name, vocabulary in tool.ENV_LISTED.items()}

# The script's list, from its text. Every line must be of a form this case knows, so that a
# line added to either block is read or fails the case.
text = open(script, encoding="utf-8").read()


def block(pattern, what):
    found = re.findall(pattern, text, re.S | re.M)
    if len(found) != 1:
        unmet.append(f"the script holds {len(found)} of {what}, in the form this case reads, not one")
        return []
    return [line.strip() for line in found[0].split("\n") if not line.strip().startswith("#")]


COUNT_LINE = """count) case "$2" in '' | *[!0123456789]* | ??????????*) ;; *) return 0 ;; esac ;;"""
WORD = r"(?:'[^']*'|\w+)"
vocabularies = {}
for line in block(r'^allowed\(\) \{\n    case "\$1" in\n(.*?)\n    esac\n    return 1\n\}$', "`allowed`"):
    values = re.fullmatch(rf'(\w+)\) case "\$2" in ({WORD}(?: \| {WORD})*)\) return 0 ;; esac ;;', line)
    if line == COUNT_LINE:
        vocabularies["count"] = DIGITS
    elif values and values.group(1) not in vocabularies:
        vocabularies[values.group(1)] = frozenset(v.strip("'") for v in re.findall(WORD, values.group(2)))
    else:
        unmet.append(f"the script's `allowed` holds a line this case cannot read: {line!r}")
script_list = {}
names = block(r'^    case "\$name" in\n(.*?)\n    esac$', '`case "$name"`')
if names[-2:] != ["RUST* | CARGO* | ANANKE*) vocabulary=none ;;", "*) continue ;;"]:
    unmet.append("the script's names do not end with the three families and the rest")
for line in names[:-2]:
    entry = re.fullmatch(r"(\w+(?: \| \w+)*)\) vocabulary=(\w+) ;;", line)
    if not entry or entry.group(2) not in vocabularies:
        unmet.append(f"the script's names hold a line this case cannot read: {line!r}")
        continue
    for name in entry.group(1).split(" | "):
        if name in script_list:
            unmet.append(f"the script lists {name} twice")
        script_list.setdefault(name, vocabularies[entry.group(2)])


def told(vocabulary):
    return vocabulary if isinstance(vocabulary, str) else "|".join(sorted(vocabulary)) if vocabulary else "not listed"


for name in sorted(set(tool_list) | set(script_list)):
    if tool_list.get(name) != script_list.get(name):
        unmet.append(f"{name}: the tool's vocabulary is {told(tool_list.get(name))}, "
                     f"the script's {told(script_list.get(name))}")

# Names off the list, each with a value of its own: tokens and paths; flags and settings of
# other names; and names that are not identifiers, which bash 3.2 lists all the same.
UNLISTED = {"CARGO_HOME": "/home/someone/.cargo", "CARGO_REGISTRY_TOKEN": "s3cr3tvalue",
            "RUSTC_WRAPPER": "/srv/s3cr3t/sccache", "CARGO_REGISTRIES_X_TOKEN": "s3cr3t-x-token",
            "CARGO_TARGET_DIR": "/home/someone/target", "CARGO_BUILD_TARGET_DIR": "/home/someone/build-target",
            "RUSTC": "/home/someone/bin/rustc", "RUSTC_WORKSPACE_WRAPPER": "/srv/s3cr3t/clippy-driver",
            "RUSTDOC": "/home/someone/bin/rustdoc", "RUSTUP_HOME": "/home/someone/.rustup",
            "RUSTDOCFLAGS": "-D s3cr3tdoc", "CARGO_ENCODED_RUSTFLAGS": "-Ls3cr3tencoded",
            "CARGO_BUILD_RUSTFLAGS": "-L s3cr3tbuild", "CARGO_BUILD_TARGET": "s3cr3t-target",
            "CARGO_PROFILE_RELEASE_DEBUG": "s3cr3tdebug", "RUSTUP_TOOLCHAIN": "s3cr3ttoolchain",
            "RUST_LOG": "s3cr3tlog", "RUST*X": "s3cr3tstar", "CARGO-X": "s3cr3thyphen", "ANANKE.X": "s3cr3tdot"}
# Names next to listed ones, and names of no family, which the record leaves out.
NEXT = ["RUST", "CARGO", "ANANKE", "RUSTFLAG", "RUSTFLAGS_", "RUSTFLAGSX", "ANANKE_SEED", "ANANKE_SEEDS2",
        "ANANKE_SEEDS_DEEP", "CARGO_BUILD_JOB", "CARGO_INCREMENTALS", "CARGO_TERM_COLORS", "RUST_BACKTRACE_",
        "RUST_TEST_THREAD", "RUSTFLAGs", "rustflags", "Rust_LOG", "MY_RUSTFLAGS", "XCARGO_HOME", "PREMERGE_ENV_RECORD"]
# Each vocabulary's values, and values next to them.
VALUES = ["", "0", "1", "2", "9", "00", "01", "-1", "+1", " 1", "1 ", "1\n", "\n1", "1\n2", "1\t", "1\r", "1.0", "1e3",
          "0x10", "1_000", "100", "1000", "0001000", "10000", "123456789", "000000000", "1234567890", "0123456789",
          "\uff11\uff10", "\u0661", "\u00b2", "-D warnings", "-Dwarnings", "-D  warnings", " -D warnings", "-D warnings ",
          "-D warnings\n", "-D", "warnings", "-D warnings -C target-cpu=native", "-d warnings", "--deny warnings",
          "auto", "always", "never", "Always", "AUTO", "alway", "alwayss", "full", "short", "Full", "SHORT", "full\n",
          "full short", "true", "false", "yes", "no", "on", "off", "unset", "<unexpected>", "*", "?", "[0-9]", "0|1",
          "/srv/x", "s3cr3tvalue"]


def made(env):
    """The record the script writes in env, which it starts from with nothing else in it."""
    ran = subprocess.run(["env", "-i", *(f"{k}={v}" for k, v in env.items()), script], capture_output=True)
    if ran.returncode != 0 or ran.stderr:
        unmet.append(f"the script exited {ran.returncode} and wrote {ran.stderr!r}")
    return ran.stdout.decode("utf-8", errors="replace")


def wanted(env):
    """The record the script must write in env, by the tool's own `listed` and `allowed`."""
    record = []
    for name in sorted(name for name in env if name.startswith(FAMILIES)):
        if not tool.listed(name):
            record.append(f"unlisted: {name}\n")
        elif tool.allowed(name, env[name]):
            record.append(f"{name}={env[name]}\n")
        else:
            record.append(f"unexpected: {name}\n")
    return "".join(record)


names = sorted({*tool_list, *script_list, *UNLISTED, *NEXT})
given = 0
for value in VALUES:
    env = dict.fromkeys(names, value)
    got, want = made(env).split("\n"), wanted(env).split("\n")
    given += sum("=" in line for line in want)
    if got != want:
        unmet.append(f"with {value!r}, the script writes {sorted(set(got) - set(want))} where the tool's list gives "
                     f"{sorted(set(want) - set(got))}")

# The baseline's records are the script's, in the tier's environment and in the local run's.
LOCAL = {"ANANKE_SEEDS": "1000", "ANANKE_RELEASED_SEEDS": "100", "RUSTFLAGS": "-D warnings",
         "HOME": "/home/someone", "PREMERGE_ENV_RECORD": "/srv/x"}
for what, env, path in (
    ("the tier's", {**LOCAL, "CARGO_INCREMENTAL": "0", "CARGO_TERM_COLOR": "always"}, "artifacts/streams-premerge-1/env.txt"),
    ("the local run's", LOCAL, "local/env"),
):
    if made(env) != open(path, encoding="utf-8").read():
        unmet.append(f"in {what} environment the script does not write the baseline's {path}")

# The tool reads a record the script made: every listed name with a value its vocabulary holds,
# and every name off the list.
LISTED = {**dict.fromkeys(script_list, "1"), "ANANKE_SEEDS": "1000", "ANANKE_RELEASED_SEEDS": "100",
          "RUSTFLAGS": "-D warnings", "CARGO_TERM_COLOR": "never", "RUST_BACKTRACE": "full"}
record = made({**LISTED, **UNLISTED})
with open("tie.env", "w", encoding="utf-8") as f:
    f.write(record)
ran = subprocess.run([sys.executable, "-I", compare, "artifacts", "local/stdout", "local/stderr",
                      "--local-status", "local/status", "--local-head", "local/head",
                      "--local-env", "tie.env", "--show", "5"], capture_output=True, text=True)
out = ran.stdout + ran.stderr
where = "  - the local run's environment record (--local-env)"
failures = sorted(line for line in out.splitlines() if line.startswith(where))
expected = sorted([*(f"{where} names {name} alone: it is not on the list" for name in UNLISTED),
                   f"{where} does not give the proof's settings: an ANANKE_DEEP_SEEDS line"])
if ran.returncode != 1 or failures != expected:
    unmet.append(f"the tool exited {ran.returncode}; its failures lack {sorted(set(expected) - set(failures))} "
                 f"and add {sorted(set(failures) - set(expected))}")
shown = " ".join(f"{name}='{value}'" if " " in value else f"{name}={value}" for name, value in sorted(LISTED.items()))
if f"     the local run (--local-env): {shown}" not in out.splitlines():
    unmet.append("the tool does not print the record's listed settings, each with its value")
for hidden in ("/home/someone", "s3cr3t"):
    if hidden in record or hidden in out:
        unmet.append(f"{hidden!r}, of a value off the list, is in the record or in the report")

for line in unmet:
    print(line)
print(f"{len(tool_list)} names in {len(set(tool_list.values()))} vocabularies, {len(names) - len(tool_list)} other names, "
      f"{len(VALUES)} values, {given} lines NAME=value")
sys.exit(1 if unmet else 0)
EOF5
if [ $? -eq 0 ]; then
    echo "PASS  the list's tie to premerge-env.sh, names and vocabularies ($(tail -1 "$here/case/tie.report"))"
    pass=$((pass + 1))
else
    echo "FAIL  the list's tie to premerge-env.sh, names and vocabularies"; fail=$((fail + 1))
    head -12 "$here/case/tie.report"
fi

fresh2  # d: the output guard, on the real home directory: a cargo line under it is printed from ~
printf '   Compiling x v0.1.0 (%s/code/x)\n' "$HOME" | cat - "$R/run2.stderr" > "$R/run2.stderr.new"
mv "$R/run2.stderr.new" "$R/run2.stderr"
run_all "two-local: a cargo line under \$HOME, printed from ~" 0 \
    "^       x1  stderr \|    Compiling x v0\.1\.0 \(~/code/x\)$" \
    "!$(ere "$HOME")" "!$(ere "$login")" "!$(ere "$(basename "$HOME")")" -- "${two_args[@]:0:13}" --show 1000

fresh  # e: a profile name read from cargo's Finished line is hidden wherever it is printed, a failure included
sed -i '' 's/Finished `release` profile/Finished `CARGO_REGISTRY_TOKEN=leak9` profile/' "$here/case/local/stderr"
run_all "the local Finished line names a profile CARGO_REGISTRY_TOKEN=leak9" 1 \
    "^  - <line not shown: it names CARGO_REGISTRY_TOKEN, which is not on the list>$" \
    "!leak9" -- "${default_args[@]}"

fresh  # f: no job of the tier records an environment, so the sides' are not compared
rm "$A"/*/env.txt
run_all "no job of the tier records an environment" 1 "^Verdict: DIFFERENT or INCOMPLETE \(17\):$" \
    "^     -> not compared: no job of the tier recorded an environment$" \
    "^  - shard 2 lacks env\.txt$" "!environment variable\(s\) differ" -- "${default_args[@]}"

fresh2  # g: the guard's four sources, with a home directory that is a link and a login name of the case's own
mkdir -p "$here/case/home-d154-real"
ln -s "$here/case/home-d154-real" "$here/case/home-d154-link"
{
    printf '   Compiling a v0.1.0 (%s/code/a)\n' "$here/case/home-d154-link"  # the home directory
    printf '   Compiling b v0.1.0 (%s/code/b)\n' "$(cd "$here/case/home-d154-real" && pwd -P)"  # its real path
    printf '   Compiling c v0.1.0 (/srv/D154LOGIN/c)\n'  # getpass.getuser()'s login name, in capitals
    printf '   Compiling d v0.1.0 (/srv/home-d154-link/d)\n'  # the home directory's last component
    cat "$R/run2.stderr"
} > "$R/run2.stderr.new" && mv "$R/run2.stderr.new" "$R/run2.stderr"
HOME=$here/case/home-d154-link LOGNAME=d154login run_all "two-local: the guard's four sources" 0 \
    "\(~/code/a\)$" "\(~/code/b\)$" "\(/srv/<user>/c\)$" "\(/srv/<user>/d\)$" "!home-d154" \
    "![dD]154[lL][oO][gG][iI][nN]" -- "${two_args[@]:0:13}" --show 1000

fresh2  # h: the guard covers stderr too: a usage error naming a path under the home directory
run_all "a usage error under \$HOME, printed from ~" 2 "error: no such file: ~/\.d154-no-such-dir/x$" \
    "!$(ere "$HOME")" "!$(ere "$login")" -- --two-local "$HOME/.d154-no-such-dir/x" tworun/run1.stderr \
    tworun/run2.stdout tworun/run2.stderr

# --- D-154's sixth round: the round-5 verifier's findings ---------------------------------

anycase() { # a text as an ERE that matches it alone, in any case (bash 3.2 has no ${c,,})
    local text=$1 out="" c i
    for ((i = 0; i < ${#text}; i++)); do
        c=${text:i:1}
        case $c in
            [[:alpha:]]) out+="[$(tr '[:upper:]' '[:lower:]' <<< "$c")$(tr '[:lower:]' '[:upper:]' <<< "$c")]" ;;
            *) out+=$(ere "$c") ;;
        esac
    done
    printf '%s' "$out"
}

fresh3  # 1: the name of a job's directory that --two-tier does not compare is hidden like a line
cp -R "$TB/streams-premerge-4" "$TB/streams-premerge-CARGO_REGISTRY_TOKEN=s3cr3tvalue"
run_all "two-tier: run B holds a directory streams-premerge-CARGO_REGISTRY_TOKEN=s3cr3tvalue" 1 \
    "^Verdict: INCOMPLETE \(1\):$" \
    "^   run B: <line not shown: it names CARGO_REGISTRY_TOKEN, which is not on the list>: a job of a shard --shards does not name, not compared$" \
    "^  - run B: <line not shown: it names CARGO_REGISTRY_TOKEN, which is not on the list> is a job of a shard --shards does not name, so it was not compared$" \
    "!s3cr3tvalue" -- "${tier_args[@]}"

fresh2  # 2: a line is hidden whole where it mentions a name that is not on the list, = or no =, and a
# listed name before it is passed over and not named; --show 100 lists every line whole. The
# seventh round adds a name of each family: RUSTC_WRAPPER, ANANKE_TOKEN, and CARGO_HOME, which is
# not a registry's.
cat >> "$R/run2.stdout" <<'EOF6'
CARGO_REGISTRY_TOKEN: s3cr3tcolon
CARGO_REGISTRY_TOKEN s3cr3tspace
CARGO_REGISTRY_TOKEN='s3cr3tquoted'
export CARGO_REGISTRY_TOKEN=s3cr3texport
RUST_BACKTRACE=1 CARGO_REGISTRY_TOKEN: s3cr3tafter
RUSTC_WRAPPER: s3cr3trust
ANANKE_TOKEN=s3cr3tananke
CARGO_HOME s3cr3thome
EOF6
run_all "two-local: CARGO_REGISTRY_TOKEN in four forms, after a listed name, and a name of each family, in run B's stdout" 1 \
    "^  - 8 rate records differ$" \
    "^       x1  stdout \| <line not shown: it names CARGO_REGISTRY_TOKEN, which is not on the list>$" \
    "^       x1  stdout \| <line not shown: it names RUSTC_WRAPPER, which is not on the list>$" \
    "^       x1  stdout \| <line not shown: it names ANANKE_TOKEN, which is not on the list>$" \
    "^       x1  stdout \| <line not shown: it names CARGO_HOME, which is not on the list>$" \
    "!it names RUST_BACKTRACE" \
    "!s3cr3tcolon" "!s3cr3tspace" "!s3cr3tquoted" "!s3cr3texport" "!s3cr3tafter" \
    "!s3cr3trust" "!s3cr3tananke" "!s3cr3thome" "!raise --show" \
    -- "${two_args[@]:0:13}" --show 100

# 3: the account's own home directory and login name, from the password database by the uid,
# when HOME, LOGNAME and USER all name another account
real_home=$(python3 -I -c 'import os, pwd; print(pwd.getpwuid(os.getuid()).pw_dir)')
real_home_real=$(python3 -I -c 'import os, pwd; print(os.path.realpath(pwd.getpwuid(os.getuid()).pw_dir))')
real_login=$(python3 -I -c 'import os, pwd; print(pwd.getpwuid(os.getuid()).pw_name)')
fresh2
mkdir -p "$here/case/home-d154-other"
{
    printf '   Compiling a v0.1.0 (%s/code/a)\n' "$real_home"  # the account's home directory
    printf '   Compiling b v0.1.0 (%s/code/b)\n' "$real_home_real"  # its real path
    printf '   Compiling c v0.1.0 (/srv/%s/c)\n' "$(tr '[:lower:]' '[:upper:]' <<< "$real_login")"  # its login, in capitals
    cat "$R/run2.stderr"
} > "$R/run2.stderr.new" && mv "$R/run2.stderr.new" "$R/run2.stderr"
HOME=$here/case/home-d154-other LOGNAME=d154other USER=d154other \
    run_all "two-local: HOME, LOGNAME and USER name another account" 0 \
    "\(~/code/a\)$" "\(~/code/b\)$" "\(/srv/<user>/c\)$" "!$(ere "$real_home")" "!$(ere "$real_home_real")" \
    "!$(anycase "$real_login")" -- "${two_args[@]:0:13}" --show 1000

fresh2  # 3: the last component of the home directory's real path is a login name, where HOME is a
# link: its real path directly followed by a dot is not a path the home step rewrites
mkdir -p "$here/case/home-d154-real"
ln -s "$here/case/home-d154-real" "$here/case/home-d154-link"
{
    printf '   Compiling e v0.1.0 (%s.old/e)\n' "$(cd "$here/case/home-d154-real" && pwd -P)"
    cat "$R/run2.stderr"
} > "$R/run2.stderr.new" && mv "$R/run2.stderr.new" "$R/run2.stderr"
HOME=$here/case/home-d154-link run_all "two-local: the last component of the home directory's real path" 0 \
    "/<user>\.old/e\)$" "!home-d154" -- "${two_args[@]:0:13}" --show 1000

# 4: the output guard in main mode and in --two-tier, on stderr and on stdout
fresh
run_all "main: a usage error under \$HOME, printed from ~" 2 "error: no such directory: ~/\.d154-no-such-dir/x$" \
    "!$(ere "$HOME")" "!$(ere "$login")" -- "$HOME/.d154-no-such-dir/x" local/stdout local/stderr

fresh3
run_all "two-tier: a usage error under \$HOME, printed from ~" 2 "error: no such directory: ~/\.d154-no-such-dir/x$" \
    "!$(ere "$HOME")" "!$(ere "$login")" -- --two-tier "$HOME/.d154-no-such-dir/x" b

fresh3
printf '   Compiling x v0.1.0 (%s/code/x)\n' "$HOME" | cat - "$TB/streams-premerge-4/stderr.txt" > "$here/case/stderr.new"
mv "$here/case/stderr.new" "$TB/streams-premerge-4/stderr.txt"
run_all "two-tier: a cargo line under \$HOME in run B's shard 4, printed from ~" 0 \
    "^       x1  shard 4 \| stderr \|    Compiling x v0\.1\.0 \(~/code/x\)$" \
    "!$(ere "$HOME")" "!$(ere "$login")" "!$(ere "$(basename "$HOME")")" -- --two-tier a b --show 1000

fresh
printf 'heavy.sh: exit 0\nheavy.sh: its log is %s/.d154-heavy.log\n' "$HOME" > "$here/case/local/status"
run_all "main: a --local-status whose last line names \$HOME, printed from ~" 1 \
    "exit None \(unparsed last line: 'heavy\.sh: its log is ~/\.d154-heavy\.log'\)$" \
    "!$(ere "$HOME")" "!$(ere "$login")" -- "${default_args[@]}"

# --- D-154's seventh round: the round-6 verifier's findings ---------------------------------

# Adds lines to a stream: those after "--" go after the first line that starts a libtest block
# of one test or more, and the others before the stream's last line, a blank one.
add_lines() { # file line... [-- line...]
    python3 -I - "$@" <<'EOF7'
import sys
path, rest = sys.argv[1], sys.argv[2:]
end, block = (rest[:rest.index("--")], rest[rest.index("--") + 1:]) if "--" in rest else (rest, [])
lines = open(path, encoding="utf-8").read().split("\n")
assert lines[-2:] == ["", ""], lines[-2:]
lines[-2:-2] = end
i = next(i for i, l in enumerate(lines) if l.startswith("running ") and l != "running 0 tests")
lines[i + 1:i + 1] = block
open(path, "w", encoding="utf-8").write("\n".join(lines))
EOF7
}

fresh2  # 1: a name is a mention right after a letter, a digit or an escape: escaped \n and \0 in
# Debug output (a captured Output, a /proc environ), a TAB in an ignored verdict's reason (printed
# as \t in the count of verdicts), and a test whose name holds a TAB and whose verdict never comes
# (printed as \t in the problem). And a listed name read on over a dot, a hyphen or a lower-case
# letter is another name: RUST_BACKTRACE.x, RUST_BACKTRACE-x, RUST_BACKTRACEx.
add_lines "$R/run2.stdout" \
    'stdout: "PATH=/usr/bin\nCARGO_REGISTRIES_PRIV_TOKEN=s3cr3tnewline\n"' \
    'environ: "PATH=/usr/bin\0RUSTC_WRAPPER=s3cr3tnul\0"' \
    'RUST_BACKTRACE.x=s3cr3tdot' 'RUST_BACKTRACE-x=s3cr3thyphen' 'RUST_BACKTRACEx=s3cr3tlower' \
    -- "$(printf 'test d154_tab ... ignored, \tANANKE_TOKEN=s3cr3ttab')" \
    "$(printf 'test d154_pending \tRUSTC_WORKSPACE_WRAPPER=s3cr3tpending ... ')"
run_all "two-local: names after an escape or a TAB, and listed names read on, in run B's stdout" 1 \
    "^   run B: [0-9]+ cases in [0-9]+ binaries with a case, [0-9]+ binary runs; verdicts <line not shown: it names ANANKE_TOKEN, which is not on the list>$" \
    "^   PROBLEM: <line not shown: it names RUSTC_WORKSPACE_WRAPPER, which is not on the list>$" \
    "^       x1  stdout \| <line not shown: it names CARGO_REGISTRIES_PRIV_TOKEN, which is not on the list>$" \
    "^       x1  stdout \| <line not shown: it names RUSTC_WRAPPER, which is not on the list>$" \
    "^       x1  stdout \| <line not shown: it names RUST_BACKTRACE\.x, which is not on the list>$" \
    "^       x1  stdout \| <line not shown: it names RUST_BACKTRACE-x, which is not on the list>$" \
    "^       x1  stdout \| <line not shown: it names RUST_BACKTRACEx, which is not on the list>$" \
    "!s3cr3tnewline" "!s3cr3tnul" "!s3cr3tdot" "!s3cr3thyphen" "!s3cr3tlower" "!s3cr3ttab" "!s3cr3tpending" \
    -- "${two_args[@]:0:13}" --show 100

fresh3  # 1: colour codes in settings.txt are stripped before a name is looked for: around a name, and
# inside one, where the name is whole only once they are stripped
python3 -I - "$TB" <<'EOF7'
import os, sys
for shard, extra in (("4", " \x1b[1mCARGO_REGISTRY_TOKEN\x1b[0m=s3cr3tsgr"),
                     ("5", " CAR\x1b[1mGO_REGISTRY_TOKEN\x1b[0m=s3cr3tsplit")):
    path = os.path.join(sys.argv[1], f"streams-premerge-{shard}", "settings.txt")
    lines = open(path, encoding="utf-8").read().split("\n")
    lines[3] += extra
    open(path, "w", encoding="utf-8").write("\n".join(lines))
EOF7
run_all "two-tier: colour codes around and inside CARGO_REGISTRY_TOKEN in run B's settings.txt" 0 \
    "^      <line not shown: it names CARGO_REGISTRY_TOKEN, which is not on the list>$" \
    "!s3cr3tsgr" "!s3cr3tsplit" -- "${tier_args[@]}"

fresh2  # 1: and in a status file's last line, inside a name and around one
printf '0\nRU\033[1mSTC_WRAPPER\033[0m=s3cr3tsplitstatus\n' > "$R/run1.status"
printf '0\n\033[1mRUSTC_WRAPPER\033[0m=s3cr3tsgrstatus\n' > "$R/run2.status"
run_all "two-local: colour codes inside and around RUSTC_WRAPPER in the status files' last lines" 1 \
    "^   run A: None \(unparsed last line: '<line not shown: it names RUSTC_WRAPPER, which is not on the list>'\)$" \
    "^   run B: None \(unparsed last line: '<line not shown: it names RUSTC_WRAPPER, which is not on the list>'\)$" \
    "!s3cr3tsplitstatus" "!s3cr3tsgrstatus" -- "${two_args[@]}"

fresh2  # 2b: a line that names a variable that is not on the list is hidden whole, so a value before
# its name is not printed either; each such name is named once, in order, and a listed one never
add_lines "$R/run2.stdout" \
    's3cr3tbefore (from CARGO_REGISTRY_TOKEN)' \
    '("s3cr3ttuple", "RUSTC_WRAPPER")' \
    'RUSTC_WRAPPER=s3cr3tmany1 RUST_BACKTRACE=1 ANANKE_TOKEN=s3cr3tmany2 CARGO_HOME=s3cr3tmany3 RUSTC_WRAPPER=s3cr3tmany4'
run_all "two-local: values before their names, and several names on one line, in run B's stdout" 1 \
    "^  - 3 rate records differ$" \
    "^       x1  stdout \| <line not shown: it names CARGO_REGISTRY_TOKEN, which is not on the list>$" \
    "^       x1  stdout \| <line not shown: it names RUSTC_WRAPPER, which is not on the list>$" \
    "^       x1  stdout \| <line not shown: it names RUSTC_WRAPPER, ANANKE_TOKEN, CARGO_HOME, which are not on the list>$" \
    "!s3cr3tbefore" "!s3cr3ttuple" "!s3cr3tmany" -- "${two_args[@]:0:13}" --show 100

fresh2  # 2a: the values of the tool's own secrets are hidden wherever they are printed: alone, on the
# line after their name, within a line, the longest first, before the home step, and each line of
# one that spans lines. CARGO_REGISTRY_TOKEN's name is both off the list and a secret's;
# RUSTC_WRAPPER's is off the list alone; D154_GH_TOKEN's, D154_SESSION's and D154_DEPLOY_KEY's
# are a secret's alone, and D154_SESSION's value starts with D154_GH_TOKEN's.
add_lines "$R/run2.stdout" \
    'cio-d154-own-registry-token' \
    'CARGO_REGISTRY_TOKEN=' \
    '        "cio-d154-own-registry-token",' \
    'D154_GH_TOKEN=' \
    'ghp_d154ownghtoken' \
    'got ghp_d154ownghtoken from the keychain' \
    "wrapper: $HOME/.d154ownwrapper/sccache" \
    'session ghp_d154ownghtoken-d154sessiontail' \
    'd154ownkeyline0123456789'
CARGO_REGISTRY_TOKEN=cio-d154-own-registry-token RUSTC_WRAPPER="$HOME/.d154ownwrapper/sccache" \
D154_GH_TOKEN=ghp_d154ownghtoken D154_SESSION=ghp_d154ownghtoken-d154sessiontail \
D154_DEPLOY_KEY=$'-----BEGIN D154 KEY-----\nd154ownkeyline0123456789\n-----END D154 KEY-----' \
    run_all "two-local: the tool's own secret values in run B's stdout" 1 \
    "^  - 9 rate records differ$" \
    "^       x1  stdout \| <value not shown>$" \
    "^       x1  stdout \|         \"<value not shown>\",$" \
    "^       x1  stdout \| <line not shown: it names CARGO_REGISTRY_TOKEN, which is not on the list>$" \
    "^       x1  stdout \| D154_GH_TOKEN=$" \
    "^       x1  stdout \| got <value not shown> from the keychain$" \
    "^       x1  stdout \| wrapper: <value not shown>$" \
    "^       x1  stdout \| session <value not shown>$" \
    "!d154-own-registry" "!d154ownghtoken" "!d154ownwrapper" "!d154sessiontail" "!d154ownkeyline" \
    -- "${two_args[@]:0:13}" --show 100

fresh2  # 3: a status file's unparsed last line is printed as split at line feeds alone, so a value
# that a carriage return or a form feed parts from its name is not printed alone
printf '0\nRUSTC_WRAPPER=\rs3cr3tcr\n' > "$R/run1.status"
printf '0\nCARGO_REGISTRY_TOKEN=\fs3cr3tff\n' > "$R/run2.status"
run_all "two-local: status files whose last line a carriage return or a form feed splits" 1 \
    "^   run A: None \(unparsed last line: '<line not shown: it names RUSTC_WRAPPER, which is not on the list>'\)$" \
    "^   run B: None \(unparsed last line: '<line not shown: it names CARGO_REGISTRY_TOKEN, which is not on the list>'\)$" \
    "!s3cr3tcr" "!s3cr3tff" -- "${two_args[@]}"

fresh  # 3: and in main mode, a last line that NEL and U+2028 split
python3 -I -c 'import sys; open(sys.argv[1], "w", encoding="utf-8").write("heavy.sh: exit 0\nRUSTC_WRAPPER=\x85ANANKE_TOKEN=\u2028s3cr3tnells\n")' \
    "$here/case/local/status"
run_all "main: a --local-status whose last line NEL and U+2028 split" 1 \
    "exit None \(unparsed last line: '<line not shown: it names RUSTC_WRAPPER, ANANKE_TOKEN, which are not on the list>'\)$" \
    "!s3cr3tnells" -- "${default_args[@]}"

fresh2  # 3: how a status is read does not change: a last status that a carriage return or a form
# feed splits off still parses
printf 'heavy.sh: exit 1\rheavy.sh: exit 0\n' > "$R/run1.status"
printf 'x\f0\n' > "$R/run2.status"
run_all "two-local: status files whose last status a carriage return or a form feed splits off" 0 \
    "^   run A: 0 \(tworun/run1\.status\)$" "^   run B: 0 \(tworun/run2\.status\)$" "^Verdict: EQUAL" \
    -- "${two_args[@]}"

fresh  # 5: the password database's sources, in process: an account whose home directory is a link,
# under a HOME, LOGNAME and USER that name another account; then no password database at all, where
# the tool still imports, and HOME and getuser() still guard
mkdir -p "$here/case/pw"
(cd "$here/case" && python3 -I - "$compare" "$here/case/pw" > pw.report 2>&1) <<'EOF7'
import importlib.util, os, sys

compare, scratch = sys.argv[1], os.path.realpath(sys.argv[2])
sys.dont_write_bytecode = True  # no __pycache__ beside the tool


def load():
    spec = importlib.util.spec_from_file_location("d154_compare", compare)
    tool = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(tool)
    return tool


tool = load()
real, link = os.path.join(scratch, "acct-real"), os.path.join(scratch, "acct-link")
os.mkdir(real)
os.symlink(real, link)
unmet = []


class Account:  # the password database's entry for the uid, whose home directory is a link
    pw_name = "d154acct"
    pw_dir = link


import pwd
pwd.getpwuid = lambda uid: Account
os.environ.update(HOME=os.path.join(scratch, "elsewhere"), LOGNAME="d154else", USER="d154else")
redact = tool.redactor()
for line, want in ((f"({link}/x)", "(~/x)"), (f"({real}/y)", "(~/y)"), ("(/srv/D154ACCT/z)", "(/srv/<user>/z)")):
    if redact(line) != want:
        unmet.append(f"{line!r} is printed {redact(line)!r}, not {want!r}")

sys.modules["pwd"] = None  # no password database: import pwd fails
os.environ.update(HOME=link, LOGNAME="d154else", USER="d154else")
try:
    redact = load().redactor()
except Exception as e:
    unmet.append(f"with no password database, the tool fails: {e!r}")
else:
    for line, want in ((f"({real}/w)", "(~/w)"), ("(/srv/D154ELSE/v)", "(/srv/<user>/v)")):
        if redact(line) != want:
            unmet.append(f"with no password database, {line!r} is printed {redact(line)!r}, not {want!r}")
print("\n".join(unmet) or "all as wanted")
sys.exit(1 if unmet else 0)
EOF7
if [ $? -eq 0 ]; then
    echo "PASS  the password database's sources in process, and no password database"; pass=$((pass + 1))
else
    echo "FAIL  the password database's sources in process, and no password database"; fail=$((fail + 1))
    head -12 "$here/case/pw.report"
fi

# --- D-154's eighth round: the record has a file of its own, and a fixed vocabulary ----------
# scripts/premerge.sh and scripts/nightly.sh take the record themselves, after their own
# exports and before cargo, each job's artifact carries it in env.txt, and settings.txt has
# its four lines alone.

# Runs one shape in each of the four places the tool reads a record: a job of the tier and the
# local run, compared with each other, and run B's, of two runs of the tier and of two local
# runs. The ops edit the record (edit_record), and the count is the failures' in each verdict.
# A pattern is run_all's, with WHERE for the record's name in the report, and one that starts
# with a place's number and a colon is for that place alone.
each_record() { # name count op... -- pattern...
    local name=$1 count=$2 ops=() given=() patterns args p n where kind
    shift 2
    while [ "$1" != "--" ]; do ops+=("$1"); shift; done
    shift
    given=("$@")
    for n in 1 2 3 4; do
        kind="DIFFERENT or INCOMPLETE"
        case $n in
            1)
                fresh; edit_record "$A/streams-premerge-3/env.txt" "${ops[@]}"
                where="shard 3's env\.txt"; args=("${default_args[@]}")
                ;;
            2)
                fresh; edit_record "$here/case/local/env" "${ops[@]}"
                where="the local run's environment record \(--local-env\)"; args=("${default_args[@]}")
                ;;
            3)
                fresh3; edit_record "$TB/streams-premerge-3/env.txt" "${ops[@]}"
                where="run B: shard 3's env\.txt"; args=("${tier_args[@]}"); kind=DIFFERENT
                ;;
            4)
                fresh2; edit_record "$R/run2.env" "${ops[@]}"
                where="run B's environment record \(--env-b\)"; args=("${two_args[@]}")
                ;;
        esac
        patterns=("^Verdict: $kind \($count\):$" "!s3cr3t")
        for p in "${given[@]}"; do
            case $p in
                "$n":*) p=${p#?:} ;;
                [1-4]:*) continue ;;
            esac
            patterns+=("${p//WHERE/$where}")
        done
        run_all "$name: $(tr -d '\\' <<< "$where")" 1 "${patterns[@]}" -- "${args[@]}"
    done
}

# Each kind of line that is not NAME=value of a listed name with a value of its vocabulary, one
# after the other from the record's line 1. A name alone fails by its name, which bash 3.2 may
# give though it is not an identifier; what holds a value, or is of no form the script writes,
# by its line's number. And a carriage return ends no line.
neither=()
for n in 7 8 9 10 11 12 13 14 15 16; do
    neither+=("^  - WHERE: line $n is neither NAME=value nor a name alone; it is not shown$")
done
each_record "every kind of line that fails" 17 \
    '^unlisted: RUST*X' \
    '^unexpected: CARGO_BUILD_JOBS' \
    $'^RUST_BACKTRACE=1\rs3cr3treturn' \
    '^RUST_LOG=s3cr3tlog' \
    '^unlisted: RUST_MIN_STACK' \
    '^unexpected: RUSTC_WRAPPER' \
    '^multiline: RUST_TEST_THREADS' \
    '^s3cr3tgarbage' \
    '^' \
    '^HOME=s3cr3thome' \
    '^unlisted: RUSTC=s3cr3talone' \
    '^unlisted: RUST s3cr3tspace' \
    $'^unlisted: RUST\033[1ms3cr3tescape' \
    '^CARGO-Y=s3cr3tidentifier' \
    '^unlisted: rust_log' \
    '^ RUST_TEST_NOCAPTURE=1' \
    -- \
    "^  - WHERE names RUST\*X alone: it is not on the list$" \
    "^  - WHERE names CARGO_BUILD_JOBS alone: its value is outside its vocabulary$" \
    "^  - WHERE: line 3 gives RUST_BACKTRACE a value outside its vocabulary; the value is not shown$" \
    "^  - WHERE: line 4 gives a value for RUST_LOG, which is not on the list; the value is not shown$" \
    "^  - WHERE: line 5 calls RUST_MIN_STACK unlisted, but it is on the list$" \
    "^  - WHERE: line 6 calls RUSTC_WRAPPER unexpected, but it is not on the list$" \
    "${neither[@]}" \
    "2:^     DIFFERENT: RUST_BACKTRACE: the tier unset, the local run '<unexpected>'$" \
    "4:^     DIFFERENT: CARGO_BUILD_JOBS: run A unset, run B '<unexpected>'$"

# A name given twice fails, whatever the two forms: a value twice, a name alone and then a
# value, and a name alone twice.
each_record "names given twice" 7 \
    '^RUST_LIB_BACKTRACE=0' '^RUST_LIB_BACKTRACE=0' '^unexpected: CARGO_BUILD_JOBS' '^CARGO_BUILD_JOBS=8' \
    '^unlisted: RUSTC' '^unlisted: RUSTC' -- \
    "^  - WHERE gives RUST_LIB_BACKTRACE twice$" \
    "^  - WHERE gives CARGO_BUILD_JOBS twice$" \
    "^  - WHERE gives RUSTC twice$"

# The proof's settings. A record that gives none of them, and gives ANANKE_DEEP_SEEDS, by its
# value or by its name alone; and nothing is added to a record that lacks what the scripts
# export, which is compared as it is.
each_record "none of the proof's settings, and ANANKE_DEEP_SEEDS" 3 \
    -ANANKE_SEEDS '+ANANKE_SEEDS=01000' -ANANKE_RELEASED_SEEDS -RUSTFLAGS '+unexpected: RUSTFLAGS' \
    '+ANANKE_DEEP_SEEDS=1000' -- \
    "^  - WHERE names RUSTFLAGS alone: its value is outside its vocabulary$" \
    "^  - WHERE does not give the proof's settings: no ANANKE_SEEDS=1000 line, no ANANKE_RELEASED_SEEDS=100 line, no RUSTFLAGS=-D warnings line, an ANANKE_DEEP_SEEDS line$"
each_record "ANANKE_DEEP_SEEDS by its name alone" 3 '+unexpected: ANANKE_DEEP_SEEDS' -- \
    "^  - WHERE names ANANKE_DEEP_SEEDS alone: its value is outside its vocabulary$" \
    "^  - WHERE does not give the proof's settings: an ANANKE_DEEP_SEEDS line$"
each_record "no ANANKE_SEEDS and no RUSTFLAGS, and none added" 2 -ANANKE_SEEDS -RUSTFLAGS -- \
    "^  - WHERE does not give the proof's settings: no ANANKE_SEEDS=1000 line, no RUSTFLAGS=-D warnings line$" \
    "1:^     jobs 3: ANANKE_RELEASED_SEEDS=100 CARGO_INCREMENTAL=0 CARGO_TERM_COLOR=always$" \
    "2:^     the local run \(--local-env\): ANANKE_RELEASED_SEEDS=100$" \
    "2:^     DIFFERENT: ANANKE_SEEDS: the tier '1000', the local run unset$" \
    "2:^     DIFFERENT: RUSTFLAGS: the tier '-D warnings', the local run unset$" \
    "3:^     run B: jobs 3: ANANKE_RELEASED_SEEDS=100 CARGO_INCREMENTAL=0 CARGO_TERM_COLOR=always$" \
    "4:^     run B \(--env-b\): ANANKE_RELEASED_SEEDS=100$"

# An empty record is a failure that says so, and is not compared; and so is a record whose
# last line no line feed ends.
each_record "an empty record" 1 =empty -- \
    "^  - WHERE is empty: it gives none of the proof's settings$" \
    "2:^     the local run \(--local-env\): empty$" \
    "2:^     -> not compared: the local run gives no environment$" \
    "4:^     run B \(--env-b\): empty$" \
    "4:^     -> not compared: run B gives no environment$"
each_record "a record cut short" 1 =cut -- \
    "1:^  - WHERE: no line feed ends line 5, the last, so it may be cut short$" \
    "2:^  - WHERE: no line feed ends line 3, the last, so it may be cut short$" \
    "3:^  - WHERE: no line feed ends line 5, the last, so it may be cut short$" \
    "4:^  - WHERE: no line feed ends line 3, the last, so it may be cut short$"

# Every record wrong alike: no two differ, and each fails for itself, on both sides, in every
# mode.
wrong=(-ANANKE_RELEASED_SEEDS '+ANANKE_RELEASED_SEEDS=1000')
fresh
for f in "$A"/*/env.txt "$here/case/local/env"; do edit_record "$f" "${wrong[@]}"; done
run_all "ANANKE_RELEASED_SEEDS=1000 in every record" 1 "^Verdict: DIFFERENT or INCOMPLETE \(18\):$" \
    "^  - shard rest's env\.txt does not give the proof's settings: no ANANKE_RELEASED_SEEDS=100 line$" \
    "^  - the local run's environment record \(--local-env\) does not give the proof's settings: no ANANKE_RELEASED_SEEDS=100 line$" \
    "^     -> the same, but for the variables set for colour and incremental builds$" -- "${default_args[@]}"
fresh3
for f in "$TA"/*/env.txt "$TB"/*/env.txt; do edit_record "$f" "${wrong[@]}"; done
run_all "two-tier: ANANKE_RELEASED_SEEDS=1000 in every record of both runs" 1 "^Verdict: DIFFERENT \(34\):$" \
    "^  - run A: shard 16's env\.txt does not give the proof's settings: no ANANKE_RELEASED_SEEDS=100 line$" \
    "^  - run B: shard rest's env\.txt does not give the proof's settings: no ANANKE_RELEASED_SEEDS=100 line$" \
    "^     -> the same$" -- "${tier_args[@]}"
fresh2
for f in "$R/run1.env" "$R/run2.env"; do edit_record "$f" "${wrong[@]}"; done
run_all "two-local: ANANKE_RELEASED_SEEDS=1000 in both records" 1 "^Verdict: DIFFERENT or INCOMPLETE \(2\):$" \
    "^  - run A's environment record \(--env-a\) does not give the proof's settings: no ANANKE_RELEASED_SEEDS=100 line$" \
    "^  - run B's environment record \(--env-b\) does not give the proof's settings: no ANANKE_RELEASED_SEEDS=100 line$" \
    "^     -> the same$" -- "${two_args[@]}"

# What a failed run leaves behind. A job whose nightly.sh stopped before the record, or could
# not open its file, holds no env.txt; one whose recorder failed holds an empty one. Nothing
# ran after either, so the streams hold an error at most, and the status is not 0. The local
# run is the same.
stopped() { # its stdout, stderr, status and record, and "missing" or "empty" for the record
    : > "$1"
    echo "scripts/premerge-env.sh: the record was not taken" > "$2"
    echo 1 > "$3"
    if [ "$5" = missing ]; then rm "$4"; else : > "$4"; fi
}
job=streams-premerge-3
for what in missing empty; do
    if [ "$what" = missing ]; then
        said="shard 3 lacks env\.txt"
        local_said="--local-env: unreadable: \[Errno 2\] No such file or directory: 'local/env'"
    else
        said="shard 3's env\.txt is empty: it gives none of the proof's settings"
        local_said="the local run's environment record \(--local-env\) is empty: it gives none of the proof's settings"
    fi
    fresh
    stopped "$A/$job/stdout.txt" "$A/$job/stderr.txt" "$A/$job/status.txt" "$A/$job/env.txt" "$what"
    run_all "shard 3 stopped at its record, $what, with status 1" 1 "^   shard 3: 'shard 3', .*, exit 1$" \
        "^  - $said$" "^  - an exit status is not 0, or is missing$" -- "${default_args[@]}"
    fresh3
    stopped "$TB/$job/stdout.txt" "$TB/$job/stderr.txt" "$TB/$job/status.txt" "$TB/$job/env.txt" "$what"
    run_all "two-tier: run B's shard 3 stopped at its record, $what, with status 1" 1 \
        "^  - run B: $said$" "^  - run B: shard 3 exited 1$" -- "${tier_args[@]}"
    fresh
    stopped "$here/case/local/stdout" "$here/case/local/stderr" "$here/case/local/status" "$here/case/local/env" "$what"
    run_all "the local run stopped at its record, $what, with status 1" 1 "^   local: 1$" \
        "^  - $local_said$" "^     -> not compared: the local run gives no environment$" \
        "^  - an exit status is not 0, or is missing$" -- "${default_args[@]}"
done

fresh  # an env.txt that is there and cannot be read is a failure of its own, and says why
chmod 000 "$A/streams-premerge-3/env.txt"
run_all "shard 3's env.txt cannot be read" 1 "^Verdict: DIFFERENT or INCOMPLETE \(1\):$" \
    "^  - shard 3's env\.txt: unreadable: \[Errno 13\] Permission denied: 'artifacts/streams-premerge-3/env\.txt'$" \
    -- "${default_args[@]}"
fresh3
chmod 000 "$TB/streams-premerge-3/env.txt"
run_all "two-tier: run B's shard 3's env.txt cannot be read" 1 "^Verdict: INCOMPLETE \(1\):$" \
    "^  - run B: shard 3's env\.txt: unreadable: \[Errno 13\] Permission denied: 'b/streams-premerge-3/env\.txt'$" \
    -- "${tier_args[@]}"

fresh  # git rev-parse failed as it wrote the head: step 2 stops there, with the head file alone
echo HEAD > "$here/case/local/head"
rm "$here/case/local/stdout" "$here/case/local/stderr" "$here/case/local/status" "$here/case/local/env"
run_all "the local step stopped at its head: junk in --local-head, and no other file" 2 \
    "error: no such file: local/stdout$" -- "${default_args[@]}"
fresh  # and junk there, a byte that is not UTF-8 included, beside streams and no status, reads as no
# head and no status, not as a traceback
printf 'HEAD\n\377 s3cr3tjunk\n' > "$here/case/local/head"
rm "$here/case/local/status"
run_all "junk in --local-head, and no --local-status file" 1 "^Verdict: DIFFERENT or INCOMPLETE \(2\):$" \
    "^   local: commit None, tree None, exit None \(unreadable: \[Errno 2\] No such file or directory: 'local/status'\)$" \
    "^  - the local run's head None None is not the jobs'$" "^  - an exit status is not 0, or is missing$" \
    "!s3cr3tjunk" -- "${default_args[@]}"

# settings.txt has exactly four lines, and the record is never read from it
fresh
echo "s3cr3tfifth" >> "$A/streams-premerge-3/settings.txt"
sed -i '' '4d' "$A/streams-premerge-4/settings.txt"
run_all "settings.txt of five lines in shard 3, of three in shard 4" 1 "^Verdict: DIFFERENT or INCOMPLETE \(3\):$" \
    "^  - shard 3's settings\.txt has 5 line\(s\), not 4$" "^  - shard 4's settings\.txt has 3 line\(s\), not 4$" \
    "^  - shard 4's settings lack ANANKE_SEEDS=1000, ANANKE_RELEASED_SEEDS=100, ANANKE_DEEP_SEEDS=unset, RUSTFLAGS='-D warnings'$" \
    "!s3cr3t" -- "${default_args[@]}"
fresh3
echo "s3cr3tfifth" >> "$TB/streams-premerge-3/settings.txt"
run_all "two-tier: settings.txt of five lines in run B's shard 3" 1 "^Verdict: DIFFERENT \(1\):$" \
    "^  - run B: shard 3's settings\.txt has 5 line\(s\), not 4$" "!s3cr3t" -- "${tier_args[@]}"
fresh  # the layout before this round: the record at settings.txt's end, and no env.txt
cat "$A/streams-premerge-3/env.txt" >> "$A/streams-premerge-3/settings.txt"
rm "$A/streams-premerge-3/env.txt"
run_all "shard 3's record at the end of settings.txt, and no env.txt" 1 "^Verdict: DIFFERENT or INCOMPLETE \(2\):$" \
    "^  - shard 3 lacks env\.txt$" "^  - shard 3's settings\.txt has 9 line\(s\), not 4$" \
    "^     the tier, in 16 jobs' env\.txt alike: " -- "${default_args[@]}"

# Between the tier and the local run CARGO_TERM_COLOR and CARGO_INCREMENTAL alone may differ;
# between two runs of the tier, or two local runs, nothing may.
others=('+CARGO_BUILD_JOBS=8' '+RUST_BACKTRACE=full' '+RUST_LIB_BACKTRACE=short' '+RUST_MIN_STACK=8388608'
    '+RUST_TEST_NOCAPTURE=1' '+RUST_TEST_THREADS=8')
others_differ="6 environment variable\(s\) differ: CARGO_BUILD_JOBS, RUST_BACKTRACE, RUST_LIB_BACKTRACE, RUST_MIN_STACK, RUST_TEST_NOCAPTURE, RUST_TEST_THREADS"
colour=(-CARGO_TERM_COLOR '+CARGO_TERM_COLOR=never' -CARGO_INCREMENTAL '+CARGO_INCREMENTAL=1')
fresh
edit_record "$here/case/local/env" "${others[@]}" '+CARGO_TERM_COLOR=never' '+CARGO_INCREMENTAL=1'
run_all "every other listed setting in the local record" 1 "^Verdict: DIFFERENT or INCOMPLETE \(1\):$" \
    "^  - $others_differ$" "^     DIFFERENT: RUST_MIN_STACK: the tier unset, the local run '8388608'$" \
    "^     tolerated: CARGO_TERM_COLOR: the tier 'always', the local run 'never' " \
    "^     tolerated: CARGO_INCREMENTAL: the tier '0', the local run '1' " -- "${default_args[@]}"
fresh
for f in "$A"/*/env.txt; do edit_record "$f" "${others[@]}"; done
run_all "every other listed setting in every job's record" 1 "^Verdict: DIFFERENT or INCOMPLETE \(1\):$" \
    "^  - $others_differ$" "^     DIFFERENT: RUST_BACKTRACE: the tier 'full', the local run unset$" -- "${default_args[@]}"
fresh3
for f in "$TB"/*/env.txt; do edit_record "$f" "${colour[@]}"; done
run_all "two-tier: CARGO_TERM_COLOR and CARGO_INCREMENTAL differ in run B" 1 "^Verdict: DIFFERENT \(1\):$" \
    "^  - 2 environment variable\(s\) differ: CARGO_INCREMENTAL, CARGO_TERM_COLOR$" "!tolerated" -- "${tier_args[@]}"
fresh2
edit_record "$R/run2.env" '+CARGO_TERM_COLOR=never' '+CARGO_INCREMENTAL=1'
run_all "two-local: CARGO_TERM_COLOR and CARGO_INCREMENTAL in run B alone" 1 "^Verdict: DIFFERENT or INCOMPLETE \(1\):$" \
    "^  - 2 environment variable\(s\) differ: CARGO_INCREMENTAL, CARGO_TERM_COLOR$" "!tolerated" -- "${two_args[@]}"

fresh2  # a line that gives a listed name a value outside its vocabulary is hidden whole, as one that
# names a variable off the list is, however the = and the value are written; and where a line does
# both, it says both
add_lines "$R/run2.stdout" \
    'RUSTFLAGS=-D warnings -L /srv/s3cr3tflag' \
    "export RUSTFLAGS='-D warnings -C link-arg=s3cr3tquoted'" \
    'RUSTFLAGS = "s3cr3tspaced"' \
    "RUSTFLAGS+=' -L /srv/s3cr3tplus'" \
    's3cr3tbefore CARGO_INCREMENTAL=2' \
    'env["ANANKE_SEEDS"] = "s3cr3tindex"' \
    'ANANKE_DEEP_SEEDS=1234567890' \
    'RUST_BACKTRACE=fulls3cr3tglued' \
    $'CARGO_TERM\033[1m_COLOR=s3cr3tcolour' \
    'RUST_MIN_STACK=s3cr3tone RUST_TEST_THREADS=8 CARGO_BUILD_JOBS=s3cr3ttwo RUST_MIN_STACK=s3cr3tthree' \
    'CARGO_HOME=s3cr3thome RUST_LIB_BACKTRACE=s3cr3tboth'
run_all "two-local: listed names with values outside their vocabularies in run B's stdout" 1 \
    "^  - 11 rate records differ$" \
    "^       x1  stdout \| <line not shown: it gives RUSTFLAGS a value outside its vocabulary>$" \
    "^       x1  stdout \| <line not shown: it gives CARGO_INCREMENTAL a value outside its vocabulary>$" \
    "^       x1  stdout \| <line not shown: it gives ANANKE_SEEDS a value outside its vocabulary>$" \
    "^       x1  stdout \| <line not shown: it gives ANANKE_DEEP_SEEDS a value outside its vocabulary>$" \
    "^       x1  stdout \| <line not shown: it gives RUST_BACKTRACE a value outside its vocabulary>$" \
    "^       x1  stdout \| <line not shown: it gives CARGO_TERM_COLOR a value outside its vocabulary>$" \
    "^       x1  stdout \| <line not shown: it gives RUST_MIN_STACK, CARGO_BUILD_JOBS values outside their vocabularies>$" \
    "^       x1  stdout \| <line not shown: it names CARGO_HOME, which is not on the list, and gives RUST_LIB_BACKTRACE a value outside its vocabulary>$" \
    "!s3cr3t" "!1234567890" "!raise --show" -- "${two_args[@]:0:13}" --show 100

fresh2  # and a line that gives it one its vocabulary holds, or gives it none, is printed as it is
add_lines "$R/run2.stdout" \
    'ANANKE_SEEDS=1000 ran 200 seeds' \
    "RUSTFLAGS='-D warnings' and (RUST_BACKTRACE=full), CARGO_TERM_COLOR=never." \
    'RUSTFLAGS=-D warnings' \
    'RUST_MIN_STACK = "8388608"' \
    'RUST_TEST_THREADS is not set' \
    'note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace'
run_all "two-local: listed names with values of their vocabularies in run B's stdout" 1 \
    "^  - 5 rate records differ$" \
    "^       x1  stdout \| ANANKE_SEEDS=1000 ran 200 seeds$" \
    "^       x1  stdout \| RUSTFLAGS='-D warnings' and \(RUST_BACKTRACE=full\), CARGO_TERM_COLOR=never\.$" \
    "^       x1  stdout \| RUSTFLAGS=-D warnings$" \
    "^       x1  stdout \| RUST_MIN_STACK = \"8388608\"$" \
    "^       x1  stdout \| RUST_TEST_THREADS is not set$" \
    "^       x1  stdout \| note: run with .RUST_BACKTRACE=1. environment variable to display a backtrace$" \
    "!line not shown" -- "${two_args[@]:0:13}" --show 100

fresh  # the seed settings line is printed with the two words nightly.yml writes there in place of a
# value, and hidden with any other value; a stream's line may hold neither word
sed -i '' "s/RUSTFLAGS='-D warnings'/RUSTFLAGS=<unexpected>/" "$A/streams-premerge-3/settings.txt"
sed -i '' "s|RUSTFLAGS='-D warnings'|RUSTFLAGS='-D warnings -L /srv/s3cr3tflag'|" "$A/streams-premerge-4/settings.txt"
sed -i '' 's/ANANKE_DEEP_SEEDS=unset/ANANKE_DEEP_SEEDS=s3cr3tdeep/' "$A/streams-premerge-5/settings.txt"
printf '%s\n' 'before ANANKE_DEEP_SEEDS=unset' 'before RUSTFLAGS=<unexpected>' >> "$here/case/local/stdout"
run_all "the settings line's two words, and other values there" 1 "^Verdict: DIFFERENT or INCOMPLETE \(4\):$" \
    "^      ANANKE_SEEDS=1000 ANANKE_RELEASED_SEEDS=100 ANANKE_DEEP_SEEDS=unset RUSTFLAGS='-D warnings'$" \
    "^      ANANKE_SEEDS=1000 ANANKE_RELEASED_SEEDS=100 ANANKE_DEEP_SEEDS=unset RUSTFLAGS=<unexpected>$" \
    "^      <line not shown: it gives RUSTFLAGS a value outside its vocabulary>$" \
    "^      <line not shown: it gives ANANKE_DEEP_SEEDS a value outside its vocabulary>$" \
    "^       x1  stdout \| \(outside any binary\) \| <line not shown: it gives ANANKE_DEEP_SEEDS a value outside its vocabulary>$" \
    "^       x1  stdout \| \(outside any binary\) \| <line not shown: it gives RUSTFLAGS a value outside its vocabulary>$" \
    "^  - shard 3's settings lack RUSTFLAGS='-D warnings'$" "^  - shard 4's settings lack RUSTFLAGS='-D warnings'$" \
    "^  - shard 5's settings lack ANANKE_DEEP_SEEDS=unset$" "!s3cr3t" -- "${default_args[@]}"

# The tool's own value of a listed variable is hidden wherever it is printed where its vocabulary
# does not hold it, and is left as it is where it does.
own=('linked with -C link-arg=/srv/d154ownflag here' 'denied by -D warnings' 'a stack of 16777216 bytes')
fresh2
add_lines "$R/run2.stdout" "${own[@]}"
RUSTFLAGS='-C link-arg=/srv/d154ownflag' RUST_MIN_STACK=16777216 \
    run_all "two-local: the tool's own RUSTFLAGS outside its vocabulary, and RUST_MIN_STACK within" 1 \
    "^  - 3 rate records differ$" "^       x1  stdout \| linked with <value not shown> here$" \
    "^       x1  stdout \| a stack of 16777216 bytes$" "!d154ownflag" -- "${two_args[@]:0:13}" --show 100
fresh2
add_lines "$R/run2.stdout" "${own[@]}"
RUSTFLAGS='-D warnings' run_all "two-local: the tool's own RUSTFLAGS within its vocabulary" 1 \
    "^  - 3 rate records differ$" "^       x1  stdout \| denied by -D warnings$" "!value not shown" \
    -- "${two_args[@]:0:13}" --show 100

# Nothing that is posted names an account, an email or a local path: the tool, this script,
# make_fixture.py, base/ and tworun/. /home/runner is the GitHub runner's, and /home/someone an
# example's. What is found is named by its file and line alone.
(cd "$here" && python3 -I - "$compare" mutate.sh make_fixture.py base tworun > case/named.report 2>&1) <<'EOF8'
import getpass, os, pwd, re, sys

account = pwd.getpwuid(os.getuid())
homes = {os.path.expanduser("~"), account.pw_dir}
homes |= {os.path.realpath(home) for home in homes}
logins = {getpass.getuser(), account.pw_name, *(os.path.basename(home) for home in homes)}
KINDS = {
    "a home directory": "|".join(re.escape(home) for home in homes),
    "a login name": rf"(?i:(?<![a-z0-9])(?:{'|'.join(map(re.escape, logins))})(?![a-z0-9]))",
    "a local path": r"/(?:Users|home)/(?!(?:runner|someone)\b)[\w.-]|/(?:private/tmp|var/folders)/[\w.-]",
    "an email address": r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+",
    "a GitHub account": r"-R (?!OWNER/)[\w.-]+/|github\.com/[\w-]|[\w.-]+/[\w.-]+@v[0-9]",
}
paths = []
for given in sys.argv[1:]:
    paths += [os.path.join(d, f) for d, _, files in os.walk(given) for f in files] if os.path.isdir(given) else [given]
found = []
for path in sorted(paths):
    for number, line in enumerate(open(path, encoding="utf-8", errors="replace").read().split("\n"), 1):
        found += [f"{os.path.basename(path)}, line {number}: {kind}" for kind, p in KINDS.items() if re.search(p, line)]
print("\n".join(found) or f"{len(paths)} files")
sys.exit(1 if found or len(paths) < 90 else 0)
EOF8
if [ $? -eq 0 ]; then
    echo "PASS  no account, email or local path in the tool, the self-test and its fixtures ($(tail -1 "$here/case/named.report"))"
    pass=$((pass + 1))
else
    echo "FAIL  no account, email or local path in the tool, the self-test and its fixtures"; fail=$((fail + 1))
    head -12 "$here/case/named.report"
fi

fresh  # leaves case/ as the baseline, with none of the links and paths the cases above made
echo "passed $pass, failed $fail"
[ "$fail" -eq 0 ]
