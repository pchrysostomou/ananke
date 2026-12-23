#!/usr/bin/env python3
r"""Compare D-154's premerge tier on GitHub with a local run of scripts/premerge.sh, or one
run of the tier with another.

usage:
  python3 -I d154_compare.py ARTIFACTS_DIR LOCAL_STDOUT LOCAL_STDERR
                             [--local-status FILE] [--local-head FILE]
                             [--local-env ENV_RECORD] [--shards rest,1,2,...,16] [--show N]
  python3 -I d154_compare.py --two-tier A_DIR B_DIR [--shards rest,1,2,...,16] [--show N]
  python3 -I d154_compare.py --two-local A_STDOUT A_STDERR B_STDOUT B_STDERR
                             [--status-a FILE --status-b FILE]
                             [--env-a ENV_RECORD --env-b ENV_RECORD] [--show N]

ARTIFACTS_DIR is what `gh run download <run id> -R OWNER/ananke -D ARTIFACTS_DIR`
wrote for a run of nightly.yml with tier=premerge (or both): one directory per job,
streams-premerge-<shard>, holding settings.txt, env.txt, stdout.txt, stderr.txt and
status.txt (the step's exit status). settings.txt has exactly four lines: the shard, the
commit, the tree and the seed settings. env.txt is the environment record (below), which
scripts/nightly.sh takes itself, after its own export and before cargo. Other artifacts
there (failing-traces-<shard>) are ignored.

LOCAL_STDOUT and LOCAL_STDERR are scripts/premerge.sh's two streams, written to separate
files from the start. --local-status names a file holding the run's exit status, either
the number alone or heavy.sh's log, whose last line is "heavy.sh: exit N". --local-head
names a file holding `git rev-parse HEAD 'HEAD^{tree}'` of the worktree the script ran in.
--local-env names the ENV_RECORD that scripts/premerge.sh took itself, after its own exports
and before cargo, into the file PREMERGE_ENV_RECORD named (D-154, the proof's step 2). A
status or environment file that cannot be read is a failure, reported as such.

The environment record is scripts/premerge-env.sh's on both sides, and gives the environment
cargo runs in: one line, ended by a line feed, for each exported RUST*, CARGO* and ANANKE*
variable, in name order. Twelve settings are on the list, each with its vocabulary, the
values a record may give for it. This tool keeps its own copy (ENV_LISTED, below):
  RUSTFLAGS                                 -D warnings, exactly
  ANANKE_SEEDS, ANANKE_RELEASED_SEEDS,      1 to 9 digits
  ANANKE_DEEP_SEEDS, CARGO_BUILD_JOBS,
  RUST_TEST_THREADS, RUST_MIN_STACK
  CARGO_TERM_COLOR                          auto, always or never
  CARGO_INCREMENTAL, RUST_TEST_NOCAPTURE    0 or 1
  RUST_BACKTRACE, RUST_LIB_BACKTRACE        0, 1, full or short
A listed setting's line is NAME=value where its vocabulary holds the value, and
"unexpected: NAME" where it does not. Any other variable's is "unlisted: NAME", whatever its
value: a flag of another name, a build profile's setting, a path, a token. Reading a record,
on either side and in every mode, the comparison fails:
  - where the record is missing, cannot be read or is empty, and it says which;
  - on "unexpected: NAME" and on "unlisted: NAME", naming NAME and nothing else. bash 3.2
    lists a name that is not an identifier, such as RUST*X, as the environment holds it, so
    NAME can be one, of any printable ASCII characters but a space and an =;
  - on NAME=value for a NAME that is not on the list, and for a value that NAME's vocabulary
    does not hold, giving NAME and the line's number and never the value;
  - on "unlisted: NAME" for a NAME that is on the list, and on "unexpected: NAME" for one that
    is not, giving NAME and the line's number: the two lists are then not the same;
  - on any other line, which it does not show, and names only by its number;
  - on a NAME the record has already given, in whatever form, naming NAME;
  - on a last line that no line feed ends, since it may be cut short, by its number;
  - where the record does not give the proof's settings, the lines ANANKE_SEEDS=1000,
    ANANKE_RELEASED_SEEDS=100 and RUSTFLAGS=-D warnings, or gives ANANKE_DEEP_SEEDS in any
    form, naming what it lacks or should not hold.
Nothing is added to what a record gives. The scripts took it after their own exports, so a
setting that is wrong or missing there is wrong or missing where cargo ran.

The record is uploaded in a public artifact and this report is posted on GitHub, where
AGENTS.md §3 forbids environment dumps, tokens and home-directory paths, and where a flag or
a profile's setting can carry private text in ordinary letters (D-154; Astra's reviews,
#266, comment 7892160908, and PR #339, comments 7894139024 and 7894198197). What the tool
hides, and what it does not:
  - Of a record, it prints and compares the listed settings alone, each with a value its
    vocabulary holds, or as <unexpected> where the record gives it another. No other value,
    nor any other part of a line but a name, is ever printed.
  - Every text it prints from a stream, a status file or settings.txt, and the name of a
    job's directory that --two-tier does not compare, in a section, a difference, a
    problem or a listing of raw lines, is hidden whole in two cases, read once its colour
    codes are stripped:
      - where it mentions a RUST*, CARGO* or ANANKE* name that is not on the list. It prints
        as "<line not shown: it names NAME, which is not on the list>". A mention is such a
        name anywhere in the text, even right after a letter, a digit or an escape such as
        \n, \t or \0 in Debug output, read on over letters, digits, _, . and -. So NAME=v,
        export NAME=v, NAME: v, NAME v, ("NAME", "v"), v (from NAME) and ("v", "NAME") each
        print without v;
      - where it mentions a listed name that an = follows, directly or after white space and
        at most two punctuation characters, and what follows the = is not a value its
        vocabulary holds. It prints as "<line not shown: it gives NAME a value outside its
        vocabulary>". The value may stand in quotes, and is read to the next white space, less
        closing punctuation; but RUSTFLAGS's, which holds a space, is read to the end of the
        text where it stands in none, since more flags may follow it. The seed settings line
        of settings.txt is read the same way, but for the two words nightly.yml writes there
        in place of a value, ANANKE_DEEP_SEEDS=unset and RUSTFLAGS=<unexpected>.
    Each case names each such name once, in the order they first appear ("NAME1, NAME2, which
    are"), and a text that is both says both. The listings of raw lines read the two streams
    alone, never settings.txt or a record, so for a record this is a second guard.
  - The value of every variable in the tool's own environment that is 8 or more
    characters long and that a record would not give, that of a RUST*, CARGO* or ANANKE*
    name that is not on the list, or of a listed one whose vocabulary does not hold it, and
    the value of every one whose name holds TOKEN, SECRET, PASSWORD, PASSWD, CREDENTIAL,
    AUTH, KEY, COOKIE or SESSION in any case, prints as <value not shown> wherever it
    appears in a line the tool prints, whatever else the line holds (the output guard,
    below).
  - Not hidden, an accepted residual risk: any other value, in a text that names no
    variable that is not on the list and gives no listed one a value outside its vocabulary
    after an =. That is a value printed on a line apart from its name, as on the line after
    it in pretty Debug ({:#?}), or a value printed with no name at all; a listed setting's
    value in a form without an =, as in RUSTFLAGS: v or ("RUSTFLAGS", "v"), and what follows
    one of its values after white space, as v does in ANANKE_SEEDS=1000 v; and a value after
    a name in another case, such as cargo_registry_token, which is not a mention. And the
    hiding text prints each name as it reads it, so a value that holds RUST, CARGO or ANANKE
    in capitals prints from there, up to the first character that is not a letter, a digit,
    _, . or -, as a name.
    The mitigations: the local premerge runs under env -i, so its environment holds no
    value of a name off the list beyond what the scripts set; the tier's streams are
    public artifacts already; and the report is checked before it is posted.

AGENTS.md §3 forbids local paths there too, and a path can carry the login name. So a
report for the PR is produced from the download directory, the one that holds what
`gh run download` wrote, with every argument relative to it: the header echoes the
arguments as they were given, and then names no local path. And every line the tool
prints, to stdout or to stderr, argparse's usage errors and a traceback included, passes
one more guard on its way out, which no section can go around:
  - first the values of the tool's own environment that are hidden, as above, become
    <value not shown> wherever they appear, the longest first, and so does each line of
    such a value that spans lines, where that line is itself 8 or more characters long.
    This step comes first so that a value that holds the home directory is hidden whole.
    A shorter value, and the value of any other variable, is left as it is;
  - then the user's home directory becomes ~ wherever a path starts with it: $HOME/code/x
    is printed ~/code/x. The home directory is os.path.expanduser("~"), which reads HOME,
    and the password database's for the user's uid, pwd.getpwuid(os.getuid()).pw_dir, each
    with its real path where that differs;
  - then every occurrence left of the login name, in any case, becomes <user>: the login
    name as getpass.getuser() gives it, which reads LOGNAME and USER first, and as the
    password database gives it, pw_name, and the last component of HOME's home directory
    and of its real path.
So a HOME and a LOGNAME that name another account hide neither the user's own home
directory nor the user's own login name. Where there is no password database (pwd), HOME
and getuser() remain.

The comparison is Astra's rule (#266, comment 7602557581), the same on each side:
  1. every job's commit and tree, and the local run's;
  2. the settings: the tier's settings.txt, premerge.sh's and nightly.sh's last lines, the
     deep-levels sweep's own line when ANANKE_DEEP_SEEDS is unset, the build profile and
     the environment (both below);
  3. the exit statuses;
  4. the multiset, with multiplicity, of (binary, test, verdict). A binary is cargo's
     `Running` line on stderr, paired in order with libtest's `running N tests` block
     on stdout, and named by its package and target, so that sim's tests/node.rs and
     ananke-raft's tests/node.rs stay apart;
  5. the complete sweep rate records, with multiplicity: every whole line a test
     printed, keyed by its stream and its binary.

The build profile. On each side every cargo `Finished` line must name one profile, with
its settings in brackets (`release` [optimized]), and every `Running` path must sit under
that profile's directory in the target directory, where cargo puts its output: debug for
dev and test, release for release and bench, the profile's own name for any other. Both
sides must name the same profile. Which profile it is is reported, not required: D-197
moves the optimized sweeps to a profile of their own once D-154 merges.

The environment. The tier's is the listed settings each job's env.txt gives, and every
job's must be the same. The local run's is the listed settings the --local-env record gives.
Each is compared as its record gives it, and both are printed. They are compared only when a
job of the tier and the local run each recorded an environment, and otherwise the report says
they were not compared: a record that is missing or empty is a failure of its own already. A
setting that differs between the sides, or that one side lacks, is a difference, except for
these two, which the workflow and the actions it uses set for colour and for incremental
builds:
  - CARGO_TERM_COLOR: nightly.yml's own `env:` sets it to `always`. It colours cargo's
    status lines, and the comparison strips colour codes.
  - CARGO_INCREMENTAL: the workflow's cache action (rust-cache@v2) exports 0 to every later
    step of the job (its src/restore.ts: `core.exportVariable("CARGO_INCREMENTAL", 0)`). A
    release build is not incremental anyway.
No toolchain action runs: the workflow installs the toolchain with a shell step,
`rustup toolchain install`, which exports nothing. actions/checkout and
actions/upload-artifact export none of these variables, and the runner image sets none of
them (its Rust install script only prepends $HOME/.cargo/bin to PATH).

Normalised, and counted on each side in the report: the thread id in a panic's first
line. Since Rust 1.89 that line carries the OS thread id,
`thread '<name>' (<id>) panicked at <file>:<line>:<column>:`, which differs on every run
and between platforms, so `^thread '(.*)' \(\d+\) panicked at ` becomes
`thread '\1' (<tid>) panicked at ` on both sides before anything is counted. No other part
of a rate record is normalised.

Set aside, and counted on each side in the report: libtest's per-binary `running N tests`
and `test result:` lines and its failure summaries, which differ by construction when a
binary's tests are split across jobs; libtest's "has been running for over 60 seconds"
lines, which depend on timing; the panic hook's line "note: run with `RUST_BACKTRACE=1`
environment variable to display a backtrace", which a process prints once, at its first
panic, so that its count follows how the shard table splits a binary's panicking tests
into processes (locally a binary is one process; on GitHub a sim binary is one process per
shard); cargo's own lines (build, `Finished`, `Running`, errors), once the profile is read
from them; the two scripts' own status lines (premerge.sh's machine state and wall time,
nightly.sh's verdict line); heavy.sh's lines; blank lines; and ANSI colour codes, which are
stripped from every line before anything is read.

--two-tier compares two runs of the tier on one head with each other, as D-154's proof
does before it compares the tier with a local run (Claude on #266, comment 7891069193):
any difference between them is a run-to-run defect. A_DIR and B_DIR are each what
`gh run download <run id> -R OWNER/ananke -D <dir>` wrote for one run, and each is
read as ARTIFACTS_DIR is. Every job of --shards must be in both, and a job uploaded for a
shard that --shards does not name is reported, since it would go uncompared. Each run must
pass the tier's own checks: its jobs name one head, every job's settings.txt has its four
lines and the premerge's settings, every job's environment record passes the reading above,
the proof's settings included, every job prints nightly.sh's green line at 1000 seeds and
exits 0, every job's environment is the same, and, when both runs hold every job, the
deep-levels sweep says once in each that it skipped. A check that a run fails on its own, a
record's included, is that run's failure, like a red job. The two runs must then name the
same head, build the same profile and record the same environment, with no exception, since
both ran the same workflow; the environments are compared only when each run has a job that
recorded one, and otherwise the report says they were not compared. The cases and the rate
records are compared over the jobs both runs hold, with the same normalisation and the same
lines set aside, and every line that differs between the runs, by job and stream, is listed
before anything is set aside or normalised. The verdict is EQUAL; DIFFERENT where a check
failed, an empty environment record among them; INCOMPLETE where a job, or a file of one, its
env.txt included, is missing from either run, or a job was not compared; or DIFFERENT and
INCOMPLETE. What is missing is left out of the other checks, so a DIFFERENT beside an
INCOMPLETE is a difference of its own.

--two-local compares two local runs of one command, as D-154's two-run check does: the
cases, the rate records and the profile, and the exit statuses and environment records
where they are given, which must then be equal, with no exception; each record is read as
above, and must give the proof's settings. The normalisation and the lines set aside are the
same, and it lists every line that differs between the two runs before anything is set aside
or normalised.

Exit status: 0 when everything compares equal (for the tier: every job and the local run
name one commit and tree, the settings are the premerge's, the profile and the environment
are the same, and every exit status is 0; for --two-tier: the verdict EQUAL); 1 otherwise;
2 on a usage error.
"""

import argparse
import collections
import getpass
import os
import re
import shlex
import sys

ANSI = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)")
CARGO_STATUS = re.compile(
    r"^\s+(Compiling|Checking|Finished|Downloaded|Downloading|Updating|Blocking|Locking|"
    r"Adding|Removing|Fresh|Dirty|Building|Waiting|Removed|Installing|Installed|Replacing|"
    r"Fetching|Unpacking|Packaging|Verifying|Archiving|Packaged|Summary|Executable|Fixed|"
    r"Migrating|Documenting|Scraping|Generated)\b"
)
CARGO_RUNNING = re.compile(r"^\s+Running (.+) \((.+)\)$")
CARGO_DOCTESTS = re.compile(r"^\s+Doc-tests (\S+)$")
# cargo's `Finished` line, as cargo prints it since 1.77 and before.
CARGO_FINISHED_ANY = re.compile(r"^\s+Finished\b")
CARGO_FINISHED = re.compile(r"^\s+Finished (?:`([^`]+)` profile|(\S+)) \[([^\]]*)\] target\(s\) in ")
# Where cargo puts a profile's output in the target directory; any other profile, its name.
PROFILE_DIRECTORIES = {"dev": "debug", "test": "debug", "release": "release", "bench": "release"}
# What cargo itself prints once tests run: a failing binary, and the list of failed
# targets that --no-fail-fast ends with. Anything else after the first binary is a test's.
CARGO_TEST_ERROR = re.compile(
    r"^error: (test failed, to rerun pass |\d+ targets? failed:|could not compile |could not execute process )"
    r"|^warning: build failed, waiting for other jobs to finish"
)
CARGO_ERROR_TARGET = re.compile(r"^\s+`(-p |--)[^`]*`$")
LIBTEST_RUNNING = re.compile(r"^running (\d+) tests?$")
LIBTEST_RESULT = re.compile(r"^test result: (ok|FAILED)\. ")
LIBTEST_VERDICT = re.compile(r"^test (.+?) \.\.\. (ok|FAILED|ignored(?:, .*)?)$")
LIBTEST_STARTED = re.compile(r"^test (.+?) \.\.\. (.*)$")
LIBTEST_SLOW = re.compile(r"^test (.+) has been running for over \d+ seconds$")
LATE_VERDICT = re.compile(r"^(ok|FAILED|ignored)(.*)$")
GLUED_VERDICT = re.compile(r"^(ok|FAILED|ignored)(.+)$")
SCRIPT_LINE = re.compile(r"^(premerge|nightly|ci|heavy\.sh): ")
HASH_SUFFIX = re.compile(r"-[0-9a-f]{16}(\.exe)?$")
# A panic's first line since Rust 1.89, and what it becomes on both sides.
PANIC_THREAD_ID = re.compile(r"^thread '(.*)' \(\d+\) panicked at ")
PANIC_THREAD_ID_REPLACEMENT = r"thread '\1' (<tid>) panicked at "
THREAD_ID = "the thread id in a panic's first line (rewritten to <tid>)"
# The panic hook prints this once per process, at the process's first panic.
BACKTRACE_NOTE = "note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace"
BACKTRACE_NOTE_ASIDE = "the panic hook's `RUST_BACKTRACE=1` note, once per process"
DEEP_UNSET = "ANANKE_DEEP_SEEDS is not set: skipped"
EXPECTED_SETTINGS = ("ANANKE_SEEDS=1000", "ANANKE_RELEASED_SEEDS=100", "ANANKE_DEEP_SEEDS=unset")
SHA = re.compile(r"^[0-9a-f]{40}$")
# settings.txt's lines: the shard, the commit, the tree and the seed settings.
SETTINGS_LINES = 4
# The settings whose values an environment record may give, each with its vocabulary, the
# values it may give: scripts/premerge-env.sh's list, the same names and the same values.
COUNT = re.compile(r"[0-9]{1,9}")  # the vocabulary of a count: 1 to 9 digits
ENV_LISTED = {
    "RUSTFLAGS": ("-D warnings",),
    "ANANKE_SEEDS": COUNT, "ANANKE_RELEASED_SEEDS": COUNT, "ANANKE_DEEP_SEEDS": COUNT,
    "CARGO_BUILD_JOBS": COUNT, "RUST_TEST_THREADS": COUNT, "RUST_MIN_STACK": COUNT,
    "CARGO_TERM_COLOR": ("auto", "always", "never"),
    "CARGO_INCREMENTAL": ("0", "1"), "RUST_TEST_NOCAPTURE": ("0", "1"),
    "RUST_BACKTRACE": ("0", "1", "full", "short"), "RUST_LIB_BACKTRACE": ("0", "1", "full", "short"),
}
# An environment record's lines (scripts/premerge-env.sh): a listed setting's NAME=value, and
# the name alone of a listed one whose value its vocabulary does not hold, or of any other
# RUST*, CARGO* or ANANKE* variable. bash 3.2 lists a name that is not an identifier, such as
# RUST*X, as the environment holds it, so a name alone may be any printable ASCII characters
# but a space, which could pass for what follows a name, and an =, which no name holds.
ENV_LINE = re.compile(r"((?:RUST|CARGO|ANANKE)[A-Za-z0-9_]*)=(.*)", re.S)
ENV_NAME_ALONE = re.compile(r"(unlisted|unexpected): ((?:RUST|CARGO|ANANKE)[!-<>-~]*)")
# What every environment record must give, the proof's settings, and what none may name.
PROOF_LINES = ("ANANKE_SEEDS=1000", "ANANKE_RELEASED_SEEDS=100", "RUSTFLAGS=-D warnings")
PROOF_UNSET = "ANANKE_DEEP_SEEDS"
# A listed setting whose value its vocabulary does not hold, in an environment the tool prints.
UNEXPECTED = "<unexpected>"
# What nightly.yml writes in the seed settings line in place of a value.
SETTINGS_WORDS = {"ANANKE_DEEP_SEEDS": "unset", "RUSTFLAGS": UNEXPECTED}
# A mention of a variable of the record's three families anywhere in a line, in any form:
# the name wherever it starts, even right after a letter, a digit or an escape such as \n,
# \t or \0 in Debug output, read on over letters, digits, _, . and -. `shown` hides a whole
# text that mentions one whose name is not on the list. The family is the record's: RUST,
# CARGO or ANANKE in capitals.
ENV_MENTION = re.compile(r"(?:RUST|CARGO|ANANKE)[A-Za-z0-9_.\-]*")
# The = that gives a mentioned variable a value, directly after the name or after white space
# and at most two punctuation characters, as in NAME = v, NAME+=v or ["NAME"] = "v".
ENV_GIVES = re.compile(r"(?:\s*[^\w\s=]{1,2})?\s*=\s*")
# The names whose values the output guard hides, wherever they appear in a printed line, when
# the tool's own environment holds them with 8 or more characters: any name that holds one of
# these in any case, beside the RUST*, CARGO* and ANANKE* variables a record would not give.
SECRET_NAME = re.compile(r"TOKEN|SECRET|PASSWORD|PASSWD|CREDENTIAL|AUTH|KEY|COOKIE|SESSION", re.IGNORECASE)
# The variables the workflow and the actions it uses set for colour and incremental builds.
ENV_TOLERATED = {
    "CARGO_TERM_COLOR": "nightly.yml's env sets it to always, for colour",
    "CARGO_INCREMENTAL": "the workflow's rust-cache@v2 exports 0, for incremental builds",
}
# The jobs of nightly.yml's matrix (D-156).
DEFAULT_SHARDS = "rest," + ",".join(str(i) for i in range(1, 17))
JOB_UPLOAD = re.compile(r"^streams-premerge-(.+)$")


def listed(name):
    """Whether an environment record may give the variable's value."""
    return name in ENV_LISTED


def allowed(name, value):
    """Whether a listed setting's vocabulary holds the value."""
    vocabulary = ENV_LISTED[name]
    return bool(COUNT.fullmatch(value)) if vocabulary is COUNT else value in vocabulary


def shown_values(vocabulary):
    """What may follow a listed name's = in a text that `shown` prints: a value the vocabulary
    holds, in quotes or in none, then closing punctuation, and then white space or the end of
    the text. A value that holds a space and stands in no quotes must end the text, since what
    follows it may be more of the value."""
    values = COUNT.pattern if vocabulary is COUNT else "|".join(map(re.escape, vocabulary))
    spaced = vocabulary is not COUNT and any(" " in value for value in vocabulary)
    closing, end = r"[)\]}>\"'`,.;:!?]*", r"\s*\Z" if spaced else r"(?:\s|\Z)"
    return re.compile(rf"([\"'])(?:{values})\1{closing}(?:\s|\Z)|(?:{values}){closing}{end}")


ENV_SHOWN = {name: shown_values(vocabulary) for name, vocabulary in ENV_LISTED.items()}


def shown(text, words=None):
    """A text the tool read, as it prints it. Its colour codes are stripped first, before
    anything else. Then none of it is printed, but "<line not shown: it ...>", in two cases:
      - it mentions a RUST*, CARGO* or ANANKE* name that is not on the list (ENV_MENTION):
        "it names NAME, which is not on the list". So whatever the form, NAME=v, NAME: v,
        v (from NAME) or ("v", "NAME"), nothing of the text is printed but such names;
      - it mentions a listed name that an = follows (ENV_GIVES), and what follows the = is
        not a value the name's vocabulary holds (ENV_SHOWN): "it gives NAME a value outside
        its vocabulary".
    Each case names each such name once, in the order they first appear. `words` gives, by
    name, a word that may stand in place of a value: the seed settings line's (SETTINGS_WORDS).
    What this does not hide: a value in a text that is neither, as a value printed on a line
    apart from its name, or with no name; a listed setting's value in a form without an =, and
    what follows one of its values after white space; a value after a name in another case,
    such as cargo_registry_token; and the names it prints, as it reads them, from RUST, CARGO
    or ANANKE up to the first character that is not a letter, a digit, _, . or -, so that a
    value that holds one of the three in capitals prints from there."""
    text = ANSI.sub("", text)
    unlisted, outside = [], []
    for mention in ENV_MENTION.finditer(text):
        name = mention.group()
        if not listed(name):
            names = unlisted
        else:
            gives = ENV_GIVES.match(text, mention.end())
            if not gives or ENV_SHOWN[name].match(text, gives.end()):
                continue
            if words and name in words and re.match(re.escape(words[name]) + r"(?:\s|\Z)", text[gives.end():]):
                continue
            names = outside
        if name not in names:
            names.append(name)
    reasons = []
    if unlisted:
        reasons.append(f"names {', '.join(unlisted)}, which {'is' if len(unlisted) == 1 else 'are'} not on the list")
    if outside:
        what = "a value outside its vocabulary" if len(outside) == 1 else "values outside their vocabularies"
        reasons.append(f"gives {', '.join(outside)} {what}")
    return f"<line not shown: it {', and '.join(reasons)}>" if reasons else text


def redactor():
    """The output guard's rewriting of a line, in three steps.
      1. The values of this process's own secrets become <value not shown> wherever they
         appear in the line, the longest first: the value of every variable in the tool's own
         environment that is 8 or more characters long and that either a record would not
         give, a RUST*, CARGO* or ANANKE* one that `listed` rejects or whose value `allowed`
         does, or whose name holds TOKEN, SECRET, PASSWORD, PASSWD, CREDENTIAL, AUTH, KEY,
         COOKIE or SESSION in any case (SECRET_NAME); and each line of such a value that spans
         lines, where that line is itself 8 or more characters long, since the guard rewrites
         a line at a time. A shorter value, and the value of any other variable, is left as it
         is. This step comes first, so that a value that holds the home directory is hidden
         whole.
      2. The home directory, and its real path where that differs, becomes ~ where a path
         starts with it (where the path does not go on with a letter, digit, underscore, dot
         or hyphen). The home directory is HOME's and the password database's for the uid.
      3. Every occurrence left of the login name, in any case, becomes <user>. The login name
         is getpass.getuser()'s, which reads LOGNAME and USER first, the password database's
         for the uid, and the last component of HOME's home directory and of its real path.
    So a HOME and a LOGNAME that name another account hide neither the user's own home
    directory nor the user's own login name. Where there is no password database (pwd), or no
    entry in it for the uid, HOME and getuser() remain."""
    home = os.path.expanduser("~")
    homes = {home, os.path.realpath(home)}
    logins = {os.path.basename(home), os.path.basename(os.path.realpath(home))}
    try:
        logins.add(getpass.getuser())
    except Exception:  # no login name to be found; the other sources remain
        pass
    try:  # the account itself, by its uid, whatever HOME, LOGNAME and USER say
        import pwd  # the password database, which not every platform has
        account = pwd.getpwuid(os.getuid())
        logins.add(account.pw_name)
        if os.path.isabs(account.pw_dir):
            homes.update((account.pw_dir, os.path.realpath(account.pw_dir)))
    except Exception:  # no password database, or no entry for the uid; the other sources remain
        pass
    homes = {path for path in homes if os.path.isabs(path) and path != os.sep}
    logins.discard("")

    def alternatives(texts):
        """The texts as one pattern, the longest first, so that a text that is part of a longer
        one, a home directory in its own real path (/var/x in /private/var/x) or a value at
        the start of another, does not cut the longer one in two."""
        return "|".join(re.escape(text) for text in sorted(texts, key=len, reverse=True))

    secrets = set()
    for name, value in os.environ.items():
        family = name.startswith(("RUST", "CARGO", "ANANKE"))
        if (family and not (listed(name) and allowed(name, value))) or SECRET_NAME.search(name):
            secrets.update(text for text in (value, *value.splitlines()) if len(text) >= 8)

    secret_pattern = re.compile(alternatives(secrets)) if secrets else None
    home_pattern = re.compile(f"(?:{alternatives(homes)})(?![\\w.-])") if homes else None
    login_pattern = re.compile(alternatives(logins), re.IGNORECASE) if logins else None

    def redact(line):
        if secret_pattern:
            line = secret_pattern.sub("<value not shown>", line)
        if home_pattern:
            line = home_pattern.sub("~", line)
        if login_pattern:
            line = login_pattern.sub("<user>", line)
        return line

    return redact


class Redacted:
    """A text stream that writes each whole line to `stream` once `redact` has rewritten it. The
    tool's stdout and stderr are two of these (main), so that no section can print around the
    guard: print, argparse's usage errors and a traceback all write through them."""

    def __init__(self, stream, redact):
        self.stream = stream
        self.redact = redact
        self.partial = ""  # the text written since the last line feed

    def write(self, text):
        *lines, self.partial = (self.partial + text).split("\n")
        for line in lines:
            self.stream.write(self.redact(line) + "\n")
        return len(text)

    def writelines(self, texts):
        for text in texts:
            self.write(text)

    def flush(self):
        if self.partial:
            self.stream.write(self.redact(self.partial))
            self.partial = ""
        self.stream.flush()

    def __getattr__(self, name):  # encoding, isatty and the like: the stream's own
        return getattr(self.stream, name)


def read_lines(path):
    """The file's lines with colour codes and carriage returns removed, and how many had codes."""
    with open(path, "rb") as f:
        text = f.read().decode("utf-8", errors="replace")
    lines, coloured = [], 0
    for raw in text.split("\n"):
        clean = ANSI.sub("", raw).rstrip("\r")
        coloured += clean != raw.rstrip("\r")
        lines.append(clean)
    if lines and lines[-1] == "":
        lines.pop()
    return lines, coloured


class Side:
    """Everything one side ran: the jobs of the tier, or a local run."""

    def __init__(self, name):
        self.name = name
        self.cases = collections.Counter()  # (binary, test, verdict)
        self.records = collections.Counter()  # (stream, binary, line)
        self.aside = collections.Counter()  # category -> lines set aside
        self.normalised = collections.Counter()  # category -> lines rewritten
        self.profiles = collections.Counter()  # (profile, its bracketed settings) -> `Finished` lines
        self.running_dirs = collections.Counter()  # a `Running` path's profile directory -> lines
        self.raw = collections.Counter()  # (stream, line) before anything is set aside
        self.script_lines = []  # (source, line)
        self.problems = []
        self.reassembled = []
        self.binaries_run = collections.Counter()

    def merge(self, other):
        for mine, theirs in (
            (self.cases, other.cases), (self.records, other.records), (self.aside, other.aside),
            (self.normalised, other.normalised), (self.profiles, other.profiles),
            (self.running_dirs, other.running_dirs), (self.raw, other.raw),
            (self.binaries_run, other.binaries_run),
        ):
            mine.update(theirs)
        self.script_lines.extend(other.script_lines)
        self.problems.extend(other.problems)
        self.reassembled.extend(other.reassembled)

    def add_record(self, stream, binary, line):
        """Counts a line a test printed, once the note is set aside and the thread id rewritten."""
        if line.strip() == BACKTRACE_NOTE:
            self.aside[BACKTRACE_NOTE_ASIDE] += 1
            return
        line, rewritten = PANIC_THREAD_ID.subn(PANIC_THREAD_ID_REPLACEMENT, line, count=1)
        self.normalised[THREAD_ID] += rewritten
        self.records[(stream, binary, line)] += 1


class Failures(list):
    """The checks that failed, in order. `lack` adds one that failed because something to
    compare is missing; only --two-tier's verdict tells the two kinds apart."""

    def __init__(self):
        super().__init__()
        self.incomplete = set()  # the indices of the failures `lack` added

    def lack(self, message):
        self.incomplete.add(len(self))
        self.append(message)


def parse_streams(stdout_path, stderr_path, source, sim_only):
    """Reads one job's (or a local run's) two streams into a Side.

    sim_only says that every binary in these streams is ananke-sim's, as in a numbered
    shard, where scripts/nightly.sh runs `cargo test -p ananke-sim --test <binary>`."""
    side = Side(source)
    side.normalised[THREAD_ID] += 0
    out, out_coloured = read_lines(stdout_path)
    err, err_coloured = read_lines(stderr_path)
    side.aside["lines that carried colour codes (stripped)"] += out_coloured + err_coloured
    side.raw.update(("stdout", line) for line in out)
    side.raw.update(("stderr", line) for line in err)

    # stderr: cargo's Running lines name the binaries in order; a test's own lines between
    # two of them belong to the first.
    binaries = []
    package = "ananke_sim" if sim_only else "?"
    err_records = []  # (index of the binary, line)
    for line in err:
        if CARGO_FINISHED_ANY.match(line):
            finished = CARGO_FINISHED.match(line)
            if finished:
                side.profiles[(finished.group(1) or finished.group(2), finished.group(3))] += 1
            else:
                side.profiles[("an unread `Finished` line", line.strip())] += 1
        running = CARGO_RUNNING.match(line)
        doctests = CARGO_DOCTESTS.match(line)
        if running:
            # A package's binaries run together, its library's first, so the library's
            # crate names the package of the targets after it: sim's tests/node.rs and
            # ananke-raft's tests/node.rs print the same description and stem.
            description, path = running.group(1), running.group(2)
            stem = HASH_SUFFIX.sub("", os.path.basename(path))
            target = description[len("unittests "):] if description.startswith("unittests ") else ""
            if target in ("src/lib.rs", "lib.rs"):
                package = stem
            binaries.append(f"{package} {description}")
            # target/<profile directory>/deps/<binary>, or .../examples/<binary>.
            side.running_dirs[os.path.dirname(os.path.dirname(path))] += 1
            side.aside["cargo `Running` lines"] += 1
        elif doctests:
            binaries.append(f"{doctests.group(1)} doctests")
            side.aside["cargo `Doc-tests` lines"] += 1
        elif SCRIPT_LINE.match(line):
            side.script_lines.append((f"{source} stderr", line))
            side.aside["the scripts' own status lines"] += 1
        elif line.strip() == "":
            side.aside["blank lines"] += 1
        elif not binaries:
            # Before any binary runs, stderr is the build's: cargo's status lines, and
            # rustc's diagnostics if the build fails, which fails the run anyway.
            side.aside["cargo's build output before the first binary"] += 1
        elif CARGO_STATUS.match(line) or CARGO_TEST_ERROR.match(line) or CARGO_ERROR_TARGET.match(line):
            side.aside["cargo's status and test-failure lines"] += 1
        else:
            err_records.append((len(binaries) - 1, line))

    # stdout: libtest's blocks, one per binary, in the order cargo ran them.
    blocks = []  # each: {"verdicts": [(test, verdict)], "declared": n}
    out_records = []  # (index of the block or -1, line)
    current = None
    in_failures = False
    pending = []  # test names whose verdict a printed line split from them
    for line in out:
        started = LIBTEST_RUNNING.match(line)
        if started:
            current = len(blocks)
            blocks.append({"verdicts": [], "declared": int(started.group(1))})
            in_failures = False
            side.aside["libtest `running N tests` lines"] += 1
            continue
        if LIBTEST_RESULT.match(line):
            side.aside["libtest `test result:` lines"] += 1
            if pending:
                side.problems.append(f"{source}: no verdict found for {pending} in block {current}")
                pending = []
            current, in_failures = None, False
            continue
        verdict = LIBTEST_VERDICT.match(line)
        if verdict and current is not None:
            blocks[current]["verdicts"].append((verdict.group(1), verdict.group(2)))
            continue
        if LIBTEST_SLOW.match(line):
            side.aside["libtest `has been running for over 60 seconds` lines"] += 1
            continue
        if current is not None and line == "failures:":
            in_failures = True
            side.aside["libtest failure summaries"] += 1
            continue
        if in_failures:
            side.aside["libtest failure summaries"] += 1
            continue
        started_test = LIBTEST_STARTED.match(line)
        if started_test and current is not None:
            # libtest writes "test <name> ... ", the verdict and the newline as three
            # writes, and another test thread's whole line can land between any two.
            # Either the verdict came first and that line is glued after it, or the line
            # came first and the verdict starts a later line.
            name, tail = started_test.group(1), started_test.group(2)
            glued = GLUED_VERDICT.match(tail)
            if glued:
                blocks[current]["verdicts"].append((name, glued.group(1)))
                tail = glued.group(2)
            else:
                pending.append(name)
            if tail.strip():
                out_records.append((current, tail))
            side.reassembled.append(f"{source}: '{line}'")
            continue
        late = LATE_VERDICT.match(line)
        if late and pending and current is not None:
            blocks[current]["verdicts"].append((pending.pop(0), late.group(1)))
            if late.group(2).strip():
                out_records.append((current, late.group(2)))
            side.reassembled.append(f"{source}: '{line}'")
            continue
        if SCRIPT_LINE.match(line):
            side.script_lines.append((f"{source} stdout", line))
            side.aside["the scripts' own status lines"] += 1
            continue
        if line.strip() == "":
            side.aside["blank lines"] += 1
            continue
        out_records.append((-1 if current is None else current, line))
    if pending:
        side.problems.append(f"{source}: no verdict found for {pending} before the end of stdout")
    if current is not None:
        side.problems.append(
            f"{source}: block {current} has no `test result:` line; its binary may have died mid-run"
        )

    if len(binaries) != len(blocks):
        side.problems.append(
            f"{source}: {len(binaries)} binaries on stderr but {len(blocks)} libtest blocks on stdout; "
            "the unpaired ones are named by their position"
        )

    def name(index, kind):
        if index < 0:
            return "(outside any binary)"
        if kind == "block":
            return binaries[index] if index < len(binaries) else f"(block {index} with no Running line)"
        return binaries[index]

    for index, block in enumerate(blocks):
        binary = name(index, "block")
        side.binaries_run[binary] += 1
        for test, verdict in block["verdicts"]:
            side.cases[(binary, test, verdict)] += 1
        if len(block["verdicts"]) != block["declared"]:
            side.problems.append(
                f"{source}: {binary} declared {block['declared']} tests and reported "
                f"{len(block['verdicts'])} verdicts"
            )
    for index, line in out_records:
        side.add_record("stdout", name(index, "block"), line)
    for index, line in err_records:
        side.add_record("stderr", name(index, "running"), line)
    return side


def read_status(path):
    """A status file's exit status and the file; or None and why. The status is read from the
    file's last non-blank line, as text mode and str.splitlines split it, at a carriage return,
    a form feed and the like too: "heavy.sh: exit N", or N alone. A last line that is neither
    is printed from the file read again in binary and split at line feeds alone, so that no
    other character can part a value from a name earlier on its line: its last whole non-blank
    line, through `shown`. How the status is read does not change with what is printed."""
    if path is None:
        return None, "not given"
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            lines = [l.strip() for l in f.read().splitlines() if l.strip()]
    except OSError as e:
        return None, f"unreadable: {e}"
    if not lines:
        return None, "empty"
    last = lines[-1]
    m = re.fullmatch(r"heavy\.sh: exit (\d+)", last) or re.fullmatch(r"(\d+)", last)
    if not m:
        try:
            with open(path, "rb") as f:
                whole = [l.decode("utf-8", errors="replace").strip() for l in f.read().split(b"\n")]
        except OSError as e:
            return None, f"unparsed last line, and the file could not be read again: {e}"
        whole = [l for l in whole if l]
        return None, f"unparsed last line: {shown(whole[-1] if whole else '')!r}"
    return int(m.group(1)), path


def read_head(path):
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            lines = [l.strip() for l in f.read().splitlines() if l.strip()]
    except OSError:
        return None, None
    commit = lines[0] if len(lines) > 0 and SHA.match(lines[0]) else None
    tree = lines[1] if len(lines) > 1 and SHA.match(lines[1]) else None
    return commit, tree


def read_record_lines(path):
    """A file's lines, split at line feeds alone, so that no other character, a carriage
    return included, can split a value into a line of its own; and whether a line feed ends
    the last one."""
    with open(path, "rb") as f:
        lines = f.read().decode("utf-8", errors="replace").split("\n")
    if lines[-1] == "":
        lines.pop()
        return lines, True
    return lines, False


def parse_env(lines, where):
    """Reads an environment record (scripts/premerge-env.sh's), and checks it on its own: the
    listed settings it gives, each with a value its vocabulary holds, or UNEXPECTED where the
    record gives it in any other form; and its failures, those of its lines and then the
    proof's settings it lacks. Of the record, a failure holds a variable's name and a line's
    number at most: never a value, nor any other part of a line. `where` names the record in
    them."""
    env, given, failures = {}, set(), []
    for number, line in enumerate(lines, 1):
        alone = ENV_NAME_ALONE.fullmatch(line)
        assignment = ENV_LINE.fullmatch(line)
        if alone:
            form, name = alone.groups()
            value = UNEXPECTED
            if listed(name) != (form == "unexpected"):
                failures.append(f"{where}: line {number} calls {name} {form}, but it is "
                                f"{'' if listed(name) else 'not '}on the list")
            elif form == "unexpected":
                failures.append(f"{where} names {name} alone: its value is outside its vocabulary")
            else:
                failures.append(f"{where} names {name} alone: it is not on the list")
        elif assignment:
            name, value = assignment.groups()
            if not listed(name):
                failures.append(f"{where}: line {number} gives a value for {name}, which is not on the list; "
                                "the value is not shown")
            elif not allowed(name, value):
                value = UNEXPECTED
                failures.append(f"{where}: line {number} gives {name} a value outside its vocabulary; "
                                "the value is not shown")
        else:
            failures.append(f"{where}: line {number} is neither NAME=value nor a name alone; it is not shown")
            continue
        if name in given:
            failures.append(f"{where} gives {name} twice")
        given.add(name)
        if listed(name):
            env[name] = value
    unmet = [f"no {line} line" for line in PROOF_LINES if line not in lines]
    if PROOF_UNSET in given:
        unmet.append(f"an {PROOF_UNSET} line")
    if unmet:
        failures.append(f"{where} does not give the proof's settings: {', '.join(unmet)}")
    return env, failures


def read_env(path, where):
    """An environment record's listed settings and its failures, as `parse_env` gives them, and
    None. The settings are None where there are none to compare: the record is empty, which is
    its failure, or its file cannot be read, and then the third is why, as read_status says it."""
    try:
        lines, ended = read_record_lines(path)
    except OSError as e:
        return None, [], f"unreadable: {e}"
    if not lines:
        return None, [f"{where} is empty: it gives none of the proof's settings"], None
    env, failures = parse_env(lines, where)
    if not ended:
        failures.append(f"{where}: no line feed ends line {len(lines)}, the last, so it may be cut short")
    return env, failures, None


def show_env(env):
    """Listed settings as NAME=value, in name order."""
    return " ".join(f"{k}={shlex.quote(v)}" for k, v in sorted(env.items())) or "(none)"


def env_value(env, key):
    return repr(env[key]) if key in env else "unset"


def compare_env(left, right, left_name, right_name, tolerated, failures):
    """Prints how two environments differ; a difference outside `tolerated` is a failure."""
    differing = sorted(k for k in set(left) | set(right) if left.get(k) != right.get(k))
    hard = [k for k in differing if k not in tolerated]
    for key in differing:
        values = f"{left_name} {env_value(left, key)}, {right_name} {env_value(right, key)}"
        if key in tolerated:
            print(f"     tolerated: {key}: {values} ({tolerated[key]})")
        else:
            print(f"     DIFFERENT: {key}: {values}")
    if hard:
        failures.append(f"{len(hard)} environment variable(s) differ: {', '.join(hard)}")
        return
    if differing:
        print("     -> the same, but for the variables set for colour and incremental builds")
    else:
        print("     -> the same")


def describe_profile(side, failures):
    """Prints a side's build profile, checks it is one and that every binary was built in it,
    and returns it, or None."""
    profiles = sorted(side.profiles)
    finished = sum(side.profiles.values())
    running = sum(side.running_dirs.values())
    dirs = shown(", ".join(f"{d} ({c})" for d, c in sorted(side.running_dirs.items())) or "none")
    if not profiles:
        print(f"   profile: {side.name}: no cargo `Finished` line names one; `Running` paths under {dirs}")
        failures.append(f"{side.name}: no cargo `Finished` line names a profile")
        return None
    names = shown(", ".join(f"`{name}` [{settings}] ({side.profiles[(name, settings)]})"
                            for name, settings in profiles))
    print(f"   profile: {side.name}: {names}, from {finished} `Finished` line(s); "
          f"{running} `Running` path(s) under {dirs}")
    if len(profiles) > 1:
        failures.append(f"{side.name}: cargo's `Finished` lines name {len(profiles)} profiles: {names}")
        return None
    name, settings = profiles[0]
    directory = PROFILE_DIRECTORIES.get(name, name)
    outside = sum(c for d, c in side.running_dirs.items() if os.path.basename(d) != directory)
    if outside:
        failures.append(shown(
            f"{side.name}: {outside} `Running` path(s) are not under the `{name}` profile's directory, {directory}"
        ))
    return profiles[0]


def compare_profiles(left, right, failures):
    left_profile = describe_profile(left, failures)
    right_profile = describe_profile(right, failures)
    if left_profile and right_profile:
        if left_profile == right_profile:
            print(shown(f"   -> one profile on each side, the same: `{left_profile[0]}` [{left_profile[1]}]"))
        else:
            failures.append(shown(
                f"{left.name} built the `{left_profile[0]}` [{left_profile[1]}] profile and "
                f"{right.name} the `{right_profile[0]}` [{right_profile[1]}] profile"
            ))


def find_job_dir(root, shard):
    for candidate in (f"streams-premerge-{shard}", shard):
        path = os.path.join(root, candidate)
        if os.path.isdir(path):
            return path
    return None


class Run:
    """One run of the tier, as `gh run download` wrote it."""

    def __init__(self, name):
        self.name = name
        self.side = Side(name)  # every job whose two streams are there, merged
        self.jobs = {}  # shard -> that job's Side
        self.heads = collections.Counter()  # (commit, tree) -> the jobs whose settings.txt names it
        self.statuses = {}  # shard -> its exit status, or None
        self.envs = {}  # shard -> the listed settings its env.txt gives
        self.lacking = {}  # shard -> the files its upload lacks


def read_tier(root, shards, name, failures, prefix=""):
    """Reads one run of the tier from what `gh run download` wrote to root, and prints each
    job's head, settings and exit status. What a job lacks is a failure of its own (`lack`),
    and the checks that would read it are not made. An environment record's failures are the
    run's own, like a red job's. `prefix` names the run in what is printed and failed, where
    two runs are read."""
    run = Run(name)
    for shard in shards:
        job = find_job_dir(root, shard)
        if job is None:
            print(f"   {prefix}shard {shard}: MISSING (no streams-premerge-{shard})")
            failures.lack(f"{prefix}shard {shard}'s streams are missing")
            continue
        files = {n: os.path.join(job, n)
                 for n in ("settings.txt", "env.txt", "stdout.txt", "stderr.txt", "status.txt")}
        missing = [n for n, p in files.items() if not os.path.isfile(p)]
        run.lacking[shard] = missing
        if missing:
            failures.lack(f"{prefix}shard {shard} lacks {', '.join(missing)}")
        settings = []
        if "settings.txt" not in missing:
            settings, _ = read_record_lines(files["settings.txt"])
            if len(settings) != SETTINGS_LINES:
                failures.append(f"{prefix}shard {shard}'s settings.txt has {len(settings)} line(s), "
                                f"not {SETTINGS_LINES}")
        named_shard = settings[0] if settings else "?"
        commit = settings[1] if len(settings) > 1 and SHA.match(settings[1]) else None
        tree = settings[2] if len(settings) > 2 and SHA.match(settings[2]) else None
        seeds = settings[3] if len(settings) > 3 else ""
        if "env.txt" not in missing:
            env, record_failures, unreadable = read_env(files["env.txt"], f"{prefix}shard {shard}'s env.txt")
            if unreadable:
                failures.lack(f"{prefix}shard {shard}'s env.txt: {unreadable}")
            failures.extend(record_failures)
            if env is not None:
                run.envs[shard] = env
        status, _ = read_status(files["status.txt"]) if "status.txt" not in missing else (None, "")
        run.statuses[shard] = status
        print(f"   {prefix}shard {shard}: {shown(named_shard)!r}, commit {commit}, tree {tree}, exit {status}")
        print(f"      {shown(seeds, SETTINGS_WORDS)}")
        if "settings.txt" not in missing:
            run.heads[(commit, tree)] += 1
            if named_shard != f"shard {shard}":
                failures.append(f"{prefix}shard {shard}'s settings name {shown(named_shard)!r}")
            absent = [s for s in EXPECTED_SETTINGS if s not in seeds.split()]
            if "RUSTFLAGS='-D warnings'" not in seeds:
                absent.append("RUSTFLAGS='-D warnings'")
            if absent:
                failures.append(f"{prefix}shard {shard}'s settings lack {', '.join(absent)}")
        if "stdout.txt" not in missing and "stderr.txt" not in missing:
            job_side = parse_streams(files["stdout.txt"], files["stderr.txt"], f"{prefix}shard {shard}",
                                     shard != "rest")
            run.jobs[shard] = job_side
            run.side.merge(job_side)
    return run


def run_head(run, failures, prefix=""):
    """Prints the head a run's jobs name and returns it as (commit, tree); None if they name
    several, or if no job's settings.txt is there to name one."""
    if not run.heads:
        print(f"   -> {prefix}no job's settings.txt is there to name a head")
        return None
    if len(run.heads) == 1:
        (commit, tree), = run.heads
        print(f"   -> {prefix}every job names commit {commit} and tree {tree}")
        if commit is None or tree is None:
            failures.append(f"{prefix}a job's settings name no commit or tree")
        return commit, tree
    print(f"   -> {prefix}the jobs name {len(run.heads)} different heads: {dict(run.heads)}")
    failures.append(f"{prefix}the jobs do not name one head")
    return None


def deep_skips(side):
    """How many times the deep-levels sweep said, on one side, that ANANKE_DEEP_SEEDS was unset."""
    return sum(c for (_, _, line), c in side.records.items() if line == DEEP_UNSET)


def check_green_lines(side, jobs, failures, prefix=""):
    """Checks that each of a side's `jobs` jobs printed scripts/nightly.sh's green line at 1000 seeds."""
    lines = [l for _, l in side.script_lines if re.match(r"nightly: (shard \S+|the rest) green at ", l)]
    at_1000 = sum(l.endswith(" green at 1000 seeds") for l in lines)
    if len(lines) != jobs or at_1000 != jobs:
        failures.append(f"{prefix}{at_1000} of the {jobs} jobs printed nightly.sh's green line at 1000 seeds")


def recorded_env(run, failures, prefix=""):
    """Prints the environment a run's jobs recorded, checks that every job's is the same, and
    returns it (the most common one, if they differ)."""
    distinct = collections.defaultdict(list)
    for shard, env in run.envs.items():
        distinct[tuple(sorted(env.items()))].append(shard)
    if len(distinct) > 1:
        failures.append(f"{prefix}the jobs' environments differ: {len(distinct)} different ones")
        for env, named in sorted(distinct.items(), key=lambda kv: -len(kv[1])):
            print(f"     {prefix}jobs {', '.join(named)}: {show_env(dict(env))}")
    recorded = dict(max(distinct.items(), key=lambda kv: len(kv[1]))[0]) if distinct else {}
    print(f"     {run.name}, in {len(run.envs)} jobs' env.txt"
          f"{' alike' if len(distinct) == 1 else ' (the most common)'}: {show_env(recorded)}")
    return recorded


def show_counter_diff(title, left, right, left_name, right_name, show):
    """Prints left - right and right - left with multiplicities; returns the number of differing items."""
    only_left = left - right
    only_right = right - left
    total = sum(only_left.values()) + sum(only_right.values())
    if total == 0:
        print(f"   {title}: equal")
        return 0
    print(f"   {title}: DIFFERENT")
    for label, diff in ((f"only in {left_name}", only_left), (f"only in {right_name}", only_right)):
        if not diff:
            continue
        print(f"     {label}: {sum(diff.values())} ({len(diff)} distinct)")
        for item, count in sorted(diff.items(), key=lambda kv: tuple(map(str, kv[0])))[:show]:
            print(f"       x{count}  {' | '.join(shown(str(part)) for part in item)}")
        if len(diff) > show:
            print(f"       ... and {len(diff) - show} more distinct items (raise --show)")
    return total


def compare_cases(left, right, show, failures):
    for side in (left, right):
        verdicts = collections.Counter()
        for (_, _, verdict), count in side.cases.items():
            verdicts[verdict] += count
        binaries = {binary for binary, _, _ in side.cases}
        print(f"   {side.name}: {sum(side.cases.values())} cases in {len(binaries)} binaries with a case, "
              f"{sum(side.binaries_run.values())} binary runs; verdicts {shown(str(dict(verdicts)))}")
    differences = show_counter_diff("cases", left.cases, right.cases, left.name, right.name, show)
    if differences:
        failures.append(f"{differences} test cases differ")
        by_name, by_name_right = collections.Counter(), collections.Counter()
        for (b, t, v), c in left.cases.items():
            by_name[(t, v)] += c
        for (b, t, v), c in right.cases.items():
            by_name_right[(t, v)] += c
        show_counter_diff("cases with the binary ignored", by_name, by_name_right, left.name, right.name, show)
    print(f"   per binary (cases in {left.name} / in {right.name}):")
    names = sorted({b for b, _, _ in left.cases} | {b for b, _, _ in right.cases})
    for binary in names:
        l = sum(c for (b, _, _), c in left.cases.items() if b == binary)
        r = sum(c for (b, _, _), c in right.cases.items() if b == binary)
        print(f"     {'  ' if l == r else '!='} {l:5d} / {r:5d}  {shown(binary)}")


def compare_records(left, right, show, failures):
    for side in (left, right):
        per_stream = collections.Counter()
        for (stream, _, _), count in side.records.items():
            per_stream[stream] += count
        print(f"   {side.name}: {dict(per_stream)}, {len(side.records)} distinct")
    print(f"   normalised first: {THREAD_ID}: {left.normalised[THREAD_ID]} in {left.name}, "
          f"{right.normalised[THREAD_ID]} in {right.name}")
    differences = show_counter_diff("records", left.records, right.records, left.name, right.name, show)
    if differences:
        failures.append(f"{differences} rate records differ")
        loose_left, loose_right = collections.Counter(), collections.Counter()
        for (s, b, line), c in left.records.items():
            loose_left[(line,)] += c
        for (s, b, line), c in right.records.items():
            loose_right[(line,)] += c
        show_counter_diff("records with the stream and binary ignored", loose_left, loose_right,
                          left.name, right.name, show)


def show_aside(left, right, show, failures):
    print(f"   lines in {left.name} / in {right.name}")
    for category in sorted(set(left.aside) | set(right.aside)):
        print(f"   {left.aside[category]:7d} / {right.aside[category]:7d}  {category}")
    print("   normalised, and compared once rewritten:")
    for category in sorted(set(left.normalised) | set(right.normalised)):
        print(f"   {left.normalised[category]:7d} / {right.normalised[category]:7d}  {category}")
    for side in (left, right):
        for note in side.reassembled[:show]:
            print(f"   reassembled a verdict that a printed line split: {shown(note)}")
        for problem in side.problems:
            print(f"   PROBLEM: {shown(problem)}")
            failures.append(shown(problem))


def verdict(failures, equal_text):
    print()
    if failures:
        print(f"Verdict: DIFFERENT or INCOMPLETE ({len(failures)}):")
        for failure in failures:
            print(f"  - {failure}")
        return 1
    print(f"Verdict: EQUAL. {equal_text}")
    return 0


def two_tier_verdict(failures, equal_text):
    """EQUAL; DIFFERENT where a check failed; INCOMPLETE where something was missing; or both."""
    print()
    if not failures:
        print(f"Verdict: EQUAL. {equal_text}")
        return 0
    failed = [f for i, f in enumerate(failures) if i not in failures.incomplete]
    lacking = [f for i, f in enumerate(failures) if i in failures.incomplete]
    groups = [(kind, listed) for kind, listed in (("DIFFERENT", failed), ("INCOMPLETE", lacking)) if listed]
    print(f"Verdict: {' and '.join(kind for kind, _ in groups)} ({len(failures)}):")
    for kind, listed in groups:
        if len(groups) > 1:
            print(f"  {kind}:")
        for failure in listed:
            print(f"  - {failure}")
    return 1


def two_tier(argv):
    parser = argparse.ArgumentParser(prog="d154_compare.py --two-tier", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("a_dir")
    parser.add_argument("b_dir")
    parser.add_argument("--shards", default=DEFAULT_SHARDS)
    parser.add_argument("--show", type=int, default=40)
    args = parser.parse_args(argv)
    for path in (args.a_dir, args.b_dir):
        if not os.path.isdir(path):
            parser.error(f"no such directory: {path}")
    if os.path.realpath(args.a_dir) == os.path.realpath(args.b_dir):
        parser.error("A_DIR and B_DIR are one directory; give the downloads of two runs")
    shards = [s.strip() for s in args.shards.split(",") if s.strip()]
    if not shards:
        parser.error("--shards names no shard")

    failures = Failures()
    print("D-154: two runs of the premerge tier on GitHub, compared with each other")
    print(f"  run A: {args.a_dir}")
    print(f"  run B: {args.b_dir}")
    print()

    print("1. Every job's head, settings and exit status")
    runs = []
    for name, root in (("run A", args.a_dir), ("run B", args.b_dir)):
        run = read_tier(root, shards, name, failures, f"{name}: ")
        for entry in sorted(os.listdir(root)):
            upload = JOB_UPLOAD.match(entry)
            if upload and upload.group(1) not in shards and os.path.isdir(os.path.join(root, entry)):
                print(f"   {name}: {shown(entry)}: a job of a shard --shards does not name, not compared")
                failures.lack(f"{name}: {shown(entry)} is a job of a shard --shards does not name, "
                              "so it was not compared")
        runs.append(run)
    a, b = runs
    heads = [run_head(run, failures, f"{run.name}: ") for run in runs]
    if None not in heads:
        if heads[0] == heads[1]:
            print("   -> both runs name that head")
        else:
            failures.append(f"run A names commit {heads[0][0]} and tree {heads[0][1]}, "
                            f"run B commit {heads[1][0]} and tree {heads[1][1]}")
    common = [shard for shard in shards if shard in a.jobs and shard in b.jobs]
    print(f"   -> both runs hold the streams of {len(common)} of the {len(shards)} jobs; "
          "what follows compares those")
    if not common:
        return two_tier_verdict(failures, "")
    sides = []
    for run in runs:
        side = Side(run.name)
        for shard in common:
            side.merge(run.jobs[shard])
        sides.append(side)
    a_side, b_side = sides

    print()
    print("2. Settings")
    for run in runs:
        for source, line in run.side.script_lines:
            print(f"   {source}: {shown(line)}")
    deep = [deep_skips(side) for side in sides]
    print(f"   {DEEP_UNSET!r}: printed {deep[0]} time(s) in run A, {deep[1]} in run B, in the jobs both hold")
    if len(common) == len(shards) and deep != [1, 1]:
        failures.append("the deep-levels sweep did not report ANANKE_DEEP_SEEDS unset exactly once in each run")
    for run in runs:
        check_green_lines(run.side, len(run.jobs), failures, f"{run.name}: ")
    compare_profiles(a_side, b_side, failures)
    print("   environment: the listed settings cargo ran with in each job, as its env.txt gives them,"
          " compared with no exception")
    envs = [recorded_env(run, failures, f"{run.name}: ") for run in runs]
    if all(run.envs for run in runs):
        compare_env(envs[0], envs[1], "run A", "run B", {}, failures)
    else:
        lacking = " and ".join(run.name for run in runs if not run.envs)
        print(f"     -> not compared: no job of {lacking} recorded an environment")

    print()
    print("3. Exit statuses")
    for run in runs:
        print(f"   {run.name}: " + ", ".join(f"{s} {run.statuses.get(s)}" for s in shards))
        for shard in shards:
            if shard not in run.statuses:
                continue  # its streams are missing, as said above
            status = run.statuses[shard]
            if status is None and "status.txt" not in run.lacking[shard]:
                failures.lack(f"{run.name}: shard {shard}'s status.txt holds no exit status")
            elif status is not None and status != 0:
                failures.append(f"{run.name}: shard {shard} exited {status}")

    print()
    print("4. Test cases: the multiset of (binary, test, verdict)")
    compare_cases(a_side, b_side, args.show, failures)
    print()
    print("5. Rate records: every whole line a test printed, by stream and binary, with multiplicity")
    compare_records(a_side, b_side, args.show, failures)
    print()
    print("6. Set aside, not compared (lines on each side)")
    show_aside(a_side, b_side, args.show, failures)
    print()
    print("7. Every line that differs between the runs, by job and stream, before anything is set aside or normalised")
    raw = []
    for run in runs:
        lines = collections.Counter()
        for shard in common:
            for (stream, line), count in run.jobs[shard].raw.items():
                lines[(f"shard {shard}", stream, line)] += count
        raw.append(lines)
    if not show_counter_diff("lines, by job and stream", raw[0], raw[1], "run A", "run B", args.show):
        print("   (two runs almost always differ at least in libtest's timings: check that A_DIR and B_DIR"
              " hold two different runs)")
    return two_tier_verdict(failures, "Every job in both runs, one head, the premerge's settings, one profile, "
                            "the same environment with no exception, every exit 0, the same cases and verdicts "
                            "and the same rate records.")


def two_local(argv):
    parser = argparse.ArgumentParser(prog="d154_compare.py --two-local", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    for name in ("a_stdout", "a_stderr", "b_stdout", "b_stderr"):
        parser.add_argument(name)
    for name in ("--status-a", "--status-b"):
        parser.add_argument(name, metavar="FILE")
    for name in ("--env-a", "--env-b"):
        parser.add_argument(name, metavar="ENV_RECORD")
    parser.add_argument("--show", type=int, default=40)
    args = parser.parse_args(argv)
    for path in (args.a_stdout, args.a_stderr, args.b_stdout, args.b_stderr):
        if not os.path.isfile(path):
            parser.error(f"no such file: {path}")
    if (args.env_a is None) != (args.env_b is None):
        parser.error("give both --env-a and --env-b, or neither")

    failures = []
    a = parse_streams(args.a_stdout, args.a_stderr, "run A", False)
    b = parse_streams(args.b_stdout, args.b_stderr, "run B", False)
    print("D-154: two local runs of one command")
    print(f"  run A: {args.a_stdout} (stdout), {args.a_stderr} (stderr)")
    print(f"  run B: {args.b_stdout} (stdout), {args.b_stderr} (stderr)")

    print()
    print("1. Exit statuses")
    for label, path in (("run A", args.status_a), ("run B", args.status_b)):
        status, source = read_status(path)
        print(f"   {label}: {status} ({source})")
        if path is not None and status != 0:
            failures.append(f"{label}'s exit status is {status}")

    print()
    print("2. Settings")
    compare_profiles(a, b, failures)
    if args.env_a is not None:
        print("   environment: the listed settings cargo ran with in each run, as its environment record gives them")
        envs = []
        for label, option, path in (("run A", "--env-a", args.env_a), ("run B", "--env-b", args.env_b)):
            env, record_failures, unreadable = read_env(path, f"{label}'s environment record ({option})")
            if unreadable:
                failures.append(f"{option}: {unreadable}")
            failures.extend(record_failures)
            print(f"     {label} ({option}): {unreadable or (show_env(env) if env is not None else 'empty')}")
            envs.append(env)
        if None not in envs:
            compare_env(envs[0], envs[1], "run A", "run B", {}, failures)
        else:
            lacking = " and ".join(label for label, env in zip(("run A", "run B"), envs) if env is None)
            print(f"     -> not compared: {lacking} gives no environment")
    else:
        print("   environment: not given")

    print()
    print("3. Test cases: the multiset of (binary, test, verdict)")
    compare_cases(a, b, args.show, failures)
    print()
    print("4. Rate records: every whole line a test printed, by stream and binary, with multiplicity")
    compare_records(a, b, args.show, failures)
    print()
    print("5. Set aside, not compared (lines on each side)")
    show_aside(a, b, args.show, failures)
    print()
    print("6. Every line that differs between the runs before anything is set aside or normalised")
    show_counter_diff("lines, by stream", a.raw, b.raw, "run A", "run B", args.show)
    return verdict(failures, "Same cases and verdicts, same rate records, one profile"
                   f"{', the same environment' if args.env_a else ''}"
                   f"{', every exit 0' if args.status_a or args.status_b else ''}.")


def main(argv):
    # The output guard, before anything is printed: every line on either stream passes it.
    redact = redactor()
    sys.stdout = Redacted(sys.stdout, redact)
    sys.stderr = Redacted(sys.stderr, redact)
    if argv and argv[0] == "--two-tier":
        return two_tier(argv[1:])
    if argv and argv[0] == "--two-local":
        return two_local(argv[1:])
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("artifacts")
    parser.add_argument("local_stdout")
    parser.add_argument("local_stderr")
    parser.add_argument("--local-status", metavar="FILE")
    parser.add_argument("--local-head", metavar="FILE")
    parser.add_argument("--local-env", metavar="ENV_RECORD")
    parser.add_argument("--shards", default=DEFAULT_SHARDS)
    parser.add_argument("--show", type=int, default=40)
    args = parser.parse_args(argv)
    for path in (args.local_stdout, args.local_stderr):
        if not os.path.isfile(path):
            parser.error(f"no such file: {path}")
    if not os.path.isdir(args.artifacts):
        parser.error(f"no such directory: {args.artifacts}")

    failures = Failures()
    shards = [s.strip() for s in args.shards.split(",") if s.strip()]
    print("D-154: the premerge tier on GitHub against scripts/premerge.sh run locally")
    print(f"  tier:  {args.artifacts}")
    print(f"  local: {args.local_stdout} (stdout), {args.local_stderr} (stderr)")
    print()

    # 1 to 3: the jobs, their heads, settings and statuses.
    print("1. Every job's head, settings and exit status")
    run = read_tier(args.artifacts, shards, "the tier", failures)
    tier = run.side
    local = parse_streams(args.local_stdout, args.local_stderr, "the local run", False)
    local_status, status_source = read_status(args.local_status)
    local_commit, local_tree = read_head(args.local_head) if args.local_head else (None, None)
    print(f"   local: commit {local_commit}, tree {local_tree}"
          f"{'' if args.local_head else ' (no --local-head given)'}, exit {local_status} ({status_source})")
    head = run_head(run, failures)
    if head is not None:
        if args.local_head and (local_commit, local_tree) != head:
            failures.append(f"the local run's head {local_commit} {local_tree} is not the jobs'")
        elif args.local_head:
            print("   -> the local run's head and tree are the jobs'")
    if not args.local_head:
        failures.append("the local run's head was not given (--local-head)")

    print()
    print("2. Settings")
    for source, line in tier.script_lines + local.script_lines:
        print(f"   {source}: {shown(line)}")
    tier_deep = deep_skips(tier)
    local_deep = deep_skips(local)
    print(f"   {DEEP_UNSET!r}: printed {tier_deep} time(s) in the tier, {local_deep} locally")
    if tier_deep != 1 or local_deep != 1:
        failures.append("the deep-levels sweep did not report ANANKE_DEEP_SEEDS unset exactly once on each side")
    local_lines = [line for _, line in local.script_lines]
    green = [l for l in local_lines if l.startswith("premerge: green at ") or l.startswith("premerge: FAILED at ")]
    if not green or "at 1000 seeds, the released phases' sweeps at 100," not in green[-1]:
        failures.append("premerge.sh's last line does not say 1000 seeds and the released phases' 100")
    check_green_lines(tier, len(shards), failures)
    compare_profiles(tier, local, failures)
    print("   environment: the listed settings cargo ran with on each side, as each side's"
          " environment record gives them")
    tier_env, local_env = recorded_env(run, failures), None
    if args.local_env:
        local_env, record_failures, unreadable = read_env(
            args.local_env, "the local run's environment record (--local-env)")
        if unreadable:
            failures.append(f"--local-env: {unreadable}")
        failures.extend(record_failures)
        print("     the local run (--local-env): "
              f"{unreadable or (show_env(local_env) if local_env is not None else 'empty')}")
    else:
        print("     the local run: not given (--local-env)")
        failures.append("the local run's environment was not given (--local-env)")
    # A side with no environment to compare has failed already, for a record that is missing or empty.
    if not run.envs:
        print("     -> not compared: no job of the tier recorded an environment")
    elif local_env is None:
        print("     -> not compared: the local run gives no environment")
    else:
        compare_env(tier_env, local_env, "the tier", "the local run", ENV_TOLERATED, failures)

    print()
    print("3. Exit statuses")
    print("   the tier: " + ", ".join(f"{s} {run.statuses.get(s)}" for s in shards))
    print(f"   local: {local_status}")
    if any(run.statuses.get(s) != 0 for s in shards) or local_status != 0:
        failures.append("an exit status is not 0, or is missing")

    print()
    print("4. Test cases: the multiset of (binary, test, verdict)")
    compare_cases(tier, local, args.show, failures)

    print()
    print("5. Rate records: every whole line a test printed, by stream and binary, with multiplicity")
    compare_records(tier, local, args.show, failures)

    print()
    print("6. Set aside, not compared (lines on each side)")
    show_aside(tier, local, args.show, failures)

    return verdict(failures, "Same cases and verdicts, same rate records, the premerge's settings, one profile, "
                   "the same environment but for colour and incremental builds, one head, every exit 0.")


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
