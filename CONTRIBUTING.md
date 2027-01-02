# Contributing to ananke

ananke is built to be read as much as run. These are the working agreements every change
follows. Tools enforce many of them. The code, the tests and the documents cite the others by
the headings below.

## Before you write code

Read, in full and in this order, [docs/BOOTSTRAP_PROMPT.md](docs/BOOTSTRAP_PROMPT.md) for what is
being built and why, [docs/SPEC.md](docs/SPEC.md) for how, and [docs/DECISIONS.md](docs/DECISIONS.md)
for why this over that. A phase's section of SPEC.md is frozen once that phase is tagged: a
later change needs an entry in DECISIONS.md.

**Design changes go through DECISIONS.md first.** If SPEC.md and DECISIONS.md do not
answer a design question, write a `D-nnn` entry with context, the decision, the
alternatives considered and the consequences, open a pull request with the entry
before the code, and wait for its approval. When stuck on a distributed-systems question, cite
the paper (Raft, Percolator, Calvin, Spanner, the FoundationDB testing talk) in the entry.

- Entries are never deleted. A later entry supersedes an earlier one and says so.
- The next free number is at the bottom of the file. An open pull request may hold it already,
  and `main` cannot show that: look there too.
- A choice that is the maintainer's stays PROPOSED until they make it, and no measurement makes
  it for them. Each place in the code that assumes such a choice carries `// PROPOSED(D-nnn)`.

**Scope stays inside the phase.** Anything tempting that the current phase does not need
becomes a GitHub issue with its phase label and one line of justification
([docs/BACKLOG.md](docs/BACKLOG.md)), not a change. The issues labelled
`good first issue` are the approachable ones; `help wanted` marks the ones that need a
design conversation first.

## The gate

CI green on a pull request's exact head is the gate (D-152). CI runs, on GitHub's machines:
rustfmt, clippy with warnings denied, the direct-I/O check, `cargo doc` with warnings as errors,
every test at 100 seeds, the check that the nightly's shard table names every sweep once, the
doctests, and beside them `scripts/gate.sh` itself at its 20 seeds.

- A branch may be pushed before any local run. Its pull request opens as a draft and is marked
  ready only when CI is green on its head.
- A green run counts for a head only if the run checked out that head's tree, as its log shows.
- Nothing is approved or merged on a head without that green.
- What CI finds red is fixed by a new commit, never by rewriting a pushed one.

```sh
scripts/gate.sh
```

runs the same checks on your machine, at 20 seeds, in this order: `cargo fmt --all -- --check`,
`cargo clippy --workspace --all-targets --all-features -- -D warnings`,
`scripts/check-direct-io.sh`, `cargo doc --workspace --no-deps`, `cargo test --profile sweep
--workspace --all-targets`, `scripts/check-nightly-shards.sh` and the doctests. Run it as that
one command when a change must be checked before it is pushed, never as separate lines whose
failures can be missed: it stops at the first failure (`set -euo pipefail`).

If you stop a gate, stop its whole process group (`kill -- -$(ps -o pgid= -p PID | tr -d ' ')`).
The script starts `cargo`, which starts tests that bind ports and hold the build lock, and those
go on without it. A gate that was stopped prints no verdict: read its log instead of waiting for
one.

`cargo test -p ananke-server --test outside` stops and kills three real nodes by a plan that a seed draws, and
judges their answers (D-325). `--test cuts` cuts the network between them by such a plan (D-333). Each prints its
seed. `ANANKE_OUTSIDE_SEED=SEED` in front of it repeats the plan, and not the run.

## The four tiers

Sweeps run `ANANKE_SEEDS` consecutive seeds (D-040):

| Tier | Seeds | Where |
|---|---|---|
| the gate | 20 | `scripts/gate.sh`, in CI and by hand |
| CI | 100 | every push to a pull request |
| the premerge | 1 000 | the nightly workflow's jobs with `tier=premerge` or `tier=both`, or `scripts/premerge.sh` by hand (D-154) |
| the nightly | 10 000 | the nightly workflow on GitHub, the only place ten thousand run |

- All four build in the `sweep` profile, release with debug assertions and overflow checks on
  (D-197, D-205). Only CI's workspace job builds tests in the dev profile: it builds every test
  target, and runs the tests outside `sim/tests` and the doctests. Once a day `nightly-dev.yml`
  runs the gate's 20 seeds in that profile, on `main` (D-206).
- A sweep of a released phase's system, Phase 1's storage sweeps and Phase 2's one-group Raft
  sweeps, runs `released_seeds()`. Only the premerge lowers that, to CI's hundred, so the
  premerge's thousand is the current phase's, and the thousand-seed assertions of those sweeps
  run in the nightly alone (D-094).
- Every sweep runs its seeds in parallel through `ananke_sim::sweep` (`sim/parallel.rs`). Each
  seed's simulation is independent, so a trace and a failing seed mean the same whichever way
  the sweep ran.
- A new test in `sim/tests` gets its row in `scripts/nightly-shards.txt` in the commit that adds
  it. The table's first lines say how to weigh and place it (D-064, D-206). Run one group with
  `scripts/nightly.sh <shard>` or `scripts/nightly.sh --ci <shard>`.
- `scripts/plants-dispatch.sh MANIFEST REF` runs chosen tests on GitHub, with or without a
  planted defect, a job for each case (D-203).

A failing seed writes its trace to `sim/out/<scenario>-<seed>.jsonl`; `npx moirae replay` opens
it in the studio. A seed that found a bug stays in the gate as a named test, with the bug in its
doc comment.

## Determinism first

Nothing outside `crates/ananke-env` touches the real world directly. `std::time`,
`std::fs`, `std::net`, `tokio::net`, `tokio::time`, `tokio::fs`, `rand`,
`std::collections::HashMap` and thread or task spawning are banned by `clippy.toml`. Time is
`ananke_env::Instant` and `WallTime` (D-013), hash maps are `DetHashMap` and `DetHashSet` seeded
from `Environment::rng()` (D-014), and everything goes through the `Environment` trait, so that
the same code runs under the real environment and the simulator.

Only `ananke-env`'s `real` module and the edge files `time.rs` and `collections.rs` may carry
`allow(clippy::disallowed_*)`. `scripts/check-direct-io.sh` is the textual second check: it
fails if any other file carries the allow, and it confines `rayon`, the sweep driver's thread
pool, to `sim/parallel.rs` (D-040). Both run in CI.

`unsafe` is denied everywhere except `crates/ananke-storage`, the only crate that may
`#![allow(unsafe_code)]`, and that crate so far has none. The first block there brings a
`// SAFETY:` comment and a Miri job in CI with it, and so does every later one.

## Every fault-model test comes as a pair

A test that injects faults must run a known-buggy variant that the sweep catches and a
correct one that it passes, under the same seeds. A sweep that only passes may not be
injecting the fault; one that only fails may be failing correct code. The pair is what
shows the fault model tells a bug from correct code. The shape is a `Variant` enum on the
code under test, a scenario `Report::check` that expects different things of each
variant, and a sweep test that asserts both; the correct variant is the default that
ships. `Journal::sync_dir_on_rotate`, `wal::Variant` and `engine::Variant` are the
first examples.

## A pinned seed asserts its mechanism

A test that pins a seed a sweep found must assert the specific thing the seed was pinned for,
never just that it is green:

- the buggy variant still fails the seed, with the violation it was pinned for, and the correct
  server's trace still reaches the situation that the fix handles;
- or, when a later change has moved the seed's schedule away from that situation, the situation
  is absent. That is asserted too, with the reason in the comment, so the day the schedule
  reaches it again the test says so and the pin can be upgraded.

A bare `check().unwrap()` on a pinned seed proves only that the seed is green. A seed's schedule
moves whenever a fault arm is added, a record changes size or a draw changes, so a pin that
asserts only green silently stops meaning anything.

## An assertion belongs where the statistics support it

A variant caught on under 5 % of seeds asserts its catch from the thousand-seed tier on,
`seeds() >= 1000`: the premerge and the nightly, and for a released phase's sweep, which runs
`released_seeds()`, the nightly alone (D-094). It never asserts it at the gate's twenty or CI's
hundred. At 3 %, twenty seeds catch nothing more than half the time and a hundred about one time
in twenty, so an assertion there fails a tree with nothing wrong the day a change redraws the
schedules. A thousand miss about once in 10^13.

- Every tier still asserts that the fault fired, injected or in the shape it aims at, wherever
  that is itself well above 5 %, so a sweep that passes is known to have injected it. Every tier
  prints the catch rate.
- A coverage counter asserted above zero, a state that the correct server's sweep must reach, is
  the same draw and follows the same rule.
- The rate is over the seeds that the assertion sees. For a variant run on a share of the tier
  (`high_rate_share` in `sim/tests/engine.rs`) it is over that share, and for a counter of events
  it is over the seeds that saw one, not over the events.

A rate is measured before it is asserted. The rule and the audit of every such assertion are
D-061.

## Every state transition emits a trace event

If a change cannot be seen in the moirae studio, it did not happen. Add a
`TraceEvent` and its bridge line in `crates/ananke-env/src/moirae.rs` with the code, and
keep the event's fields plain: the sweeps' oracles read them. A scenario's trace is
`Sim::to_moirae` JSONL, and CI pins its hash (`sim/tests/echo.rs`). A deliberate change updates
the constant in the same commit and says why.

## A pull request's life

1. **It makes one change** and opens as a draft. Its body says what changes and why, the issue it
   closes, who reviews it, and, once it is true, `CI green on <head sha>, tree <hash>`.
2. **One adversarial review of one exact commit,** by somebody who did not write the change. The
   reviewer checks that CI is green on that head and tree, and then tries to refute the change:
   - *The test can fail.* Plant the fix out, see the test fail, and say so. A plant's job is green
     for any failure, so it does not show why the test failed: read its output, and the control's,
     the same tests without the plant, both run with `-- --nocapture`, because libtest hides what
     a passing test prints.
   - *A pinned seed asserts its mechanism,* and an assertion sits where its statistics support it.
     A new fault arm or draw moves every schedule: the older pins must still reach their
     situations.
   - *A fault-model test runs a buggy variant and a correct one,* and the rules on determinism
     and `unsafe` hold.
   - *No check got weaker:* no bound or tolerance widened, no `#[ignore]`, no lowered number of
     seeds, no new `allow(clippy::disallowed_*)`, no exclusion from an analysis.
   - *A changed trace hash says why,* in the same commit.
   - *DECISIONS.md was only appended to,* apart from its last line, which names the next number.
   - *It makes one change, and its prose matches its code.*
3. **The verdict names the full hash.** Each finding has a number, the file and line, the concrete
   way it fails, and whether it blocks. What blocks is a correctness bug, a broken rule of this
   file or a failure that was reproduced. A seed that fails on the head blocks. A finding outside
   the change becomes an issue of its own and does not block.
4. **The author answers every finding:** "fixed in `<sha>`", or why not. Any push after an
   approval voids it, and the next review covers only what changed since, and the answers. What is
   still disputed after two rounds goes to the maintainer.
5. **When `main` moves, the author merges it into the branch.** A pushed branch is never rewritten
   and never force-pushed. The last line of DECISIONS.md and the headers of
   `scripts/nightly-shards.txt` are computed again in that merge.

Nothing is pushed to `main` directly, and no tag is moved or deleted. CI, the workflows, the
analysis settings and the repository's settings change only where an entry of DECISIONS.md that the
maintainer approved names the change.

Commits carry their author's own identity, as author and as committer. Before a push,
`git log --format='%an %cn' origin/main..HEAD | sort -u` prints one line. If it prints another,
mend the commits before they leave your machine. Use `origin/main`: a local `main` can be stale.
Commit messages and texts on GitHub carry no trailer lines:
`git log --format=%B origin/main..HEAD | grep -iE 'co-authored-by|generated with'` prints nothing.

At the end of a piece of work, bring the "Current status" section at the bottom of
[docs/BOOTSTRAP_PROMPT.md](docs/BOOTSTRAP_PROMPT.md) up to date.

## Merging

The maintainer merges, and only when all of these hold:

- the approval names the current head;
- the head contains the current `main`, so the tree that lands is the tree that was checked;
- every required check is green on that exact head: CI, the premerge, the ten thousand seeds of
  the nightly, and the static analysis.

The premerge counts when a run of the nightly workflow with `tier=premerge` or `tier=both` passed
on that head, every job naming its commit and tree, or when `scripts/premerge.sh` did (D-154).
The nightly counts when a `nightly` or `both` run passed on that head, every job naming its commit
and tree, so a green `both` run is both checks. Runs of chosen tests (D-203) are evidence for a
review and no check of a pull request. GitHub keeps a run's logs for 90 days, so a pull request, a
review or an entry that links a run also states its outcome in words.

Nothing is merged while CI, the premerge or the nightly is red on `main`, except the fix for the
red. After each merge, look at CI on the new `main` and run the premerge there.

## Several approved pull requests in one

Approved pull requests may be merged together, in one combined pull request (D-202):

- Its branch starts from `main` and merges each exact approved head with `git merge --no-ff`. Its
  body lists each head with the comment that approves it.
- Only `docs/DECISIONS.md`, `docs/BOOTSTRAP_PROMPT.md` and `scripts/nightly-shards.txt` are
  resolved by hand. What conflicts anywhere else is first brought up to date on its own branch
  and reviewed again.
- It carries no change of its own.
- An independent reviewer checks the merges, and how the changes act together.
- Every check above runs on the combined head. If one is red, the pull request that caused it
  leaves. A new branch is built without it, or with its new head once that is approved. The red
  branch gets no further commit.
- Its body names the issues to close. After the merge, check that each pull request shows as
  merged and that nothing else was closed.

## Reporting a bug

- Search the open issues first, and add to one that is there.
- One issue for each distinct failure, not one for each seed. The title says what is violated.
- The body gives the command, run from the repository root, the seeds, the commit, the violation
  as it was printed, and which variant fails. The labels are `bug` and the phase.
- A buggy variant that fails is the fault model at work and no bug.
- A measured bound that trips beyond its tier is reported once, and never widened.
- Run a timing-sensitive test once more, alone, before you report it.
- The fix is a pull request of its own, with a test that fails without it, and it shows that
  failure.

## What never goes into a public text

The repository, its issues and its runs are public. None of them gets an environment dump, a
token, the output of `gh auth`, a private conversation, or an absolute path of somebody's home
directory: write paths from the repository's root.

## Style

Boring, documented Rust. `missing_docs` is a warning promoted to an error in CI, so every
public item has a sentence. Comments say why, not what. Commit messages say what changed
and why, in prose, and name the DECISIONS entry they implement.

## Licence

Contributions are accepted under the project's dual licence, MIT or Apache-2.0 at the
user's option. Every published crate carries copies of `LICENSE-MIT` and `LICENSE-APACHE` in its
own directory, copies and not symlinks, so that `cargo package` bundles them.
