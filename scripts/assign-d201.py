"""Generate the trial table from two isolated CI-tier trials per registered test."""

from collections import defaultdict
import csv
from datetime import datetime
import itertools
import json
from pathlib import Path
from statistics import median
import subprocess
import sys

ORDER = (1, 4, 5, 6, 3, 2)
TABLE = Path("scripts/nightly-shards.txt")


def inventory():
    assignments = {}
    for line in TABLE.read_text().splitlines():
        if line and not line.startswith("#"):
            _, binary, _, name, group = line.split("\t")
            key = (binary, name)
            if key in assignments:
                raise ValueError(f"duplicate inventory row {key}")
            assignments[key] = int(group)
    return assignments


def measurements(directory, expected):
    by_key = defaultdict(dict)
    heads = set()
    for path in sorted(directory.rglob("d201-ci-*.jsonl")):
        for line in path.read_text().splitlines():
            row = json.loads(line)
            key, trial = (row["binary"], row["name"]), row["trial"]
            if key not in expected or trial not in (1, 2) or trial in by_key[key]:
                raise ValueError(f"unexpected or repeated timing: {key}, trial {trial}")
            if row["seeds"] != 100 or row["profile"] != "debug":
                raise ValueError(f"wrong tier for {key}")
            heads.add((row["sha"], row["trees"]["sim"], row["trees"]["crates"]))
            by_key[key][trial] = row
    if len(heads) != 1 or by_key.keys() != expected.keys():
        raise ValueError("the measurements must cover one head and the full inventory")
    (head, sim, crates), = heads
    sources = subprocess.check_output(
        ["git", "rev-parse", "HEAD:sim", "HEAD:crates"], text=True
    ).splitlines()
    if sources != [sim, crates]:
        raise ValueError("the trial sources differ from the measured simulation or crates")
    costs = {}
    report = []
    ratios = []
    for key in sorted(expected):
        if set(by_key[key]) != {1, 2}:
            raise ValueError(f"missing trial for {key}")
        rows = [by_key[key][trial] for trial in (1, 2)]
        wall = [r["wall"] for r in rows]
        cpu = [r["user"] + r["system"] for r in rows]
        if min(wall) <= 0 or min(cpu) < 0:
            raise ValueError(f"invalid timing for {key}")
        costs[key] = median(wall), median(cpu)
        ratios.extend(c / w for c, w in zip(cpu, wall))
        report.append({"binary": key[0], "name": key[1], "wall": wall, "cpu": cpu,
                       "digests": [r["digest"] for r in rows],
                       "wall_spread": max(wall) - min(wall), "cpu_spread": max(cpu) - min(cpu)})
    return costs, max(1.0, max(ratios)), report, head


def setup_and_workspace(history):
    setup = []
    workspace = []
    for path in sorted(history.glob("*.json")):
        if not path.stem.isdigit():
            continue
        jobs = json.loads(path.read_text())["jobs"]
        for job in jobs:
            if not job["name"].endswith("(100 seeds)"):
                continue
            start = datetime.fromisoformat(job["started_at"])
            if job["name"].startswith("Workspace"):
                workspace.append((datetime.fromisoformat(job["completed_at"]) - start).total_seconds())
            else:
                run = next(step for step in job["steps"] if step["name"] == "Run shard")
                setup.append((datetime.fromisoformat(run["started_at"]) - start).total_seconds())
    return median(setup), median(workspace)


def group_seconds(keys, costs, capacity, setup):
    # nightly.sh --ci runs one binary at a time. Its tests can overlap, limited
    # by the slowest single case or their aggregate CPU cost at measured capacity.
    binaries = defaultdict(list)
    for key in sorted(keys):
        binaries[key[0]].append(costs[key])
    return setup + sum(max(max(w for w, _ in tests), sum(c for _, c in tests) / capacity)
                       for tests in binaries.values())


def finish(durations, workspace):
    slots = [0.0, 0.0, 0.0]
    for duration in [*(durations[g] for g in ORDER), workspace]:
        slot = min(range(3), key=slots.__getitem__)
        slots[slot] += duration
    return max(slots)


def propose(old, costs, capacity, setup, workspace):
    def duration(keys):
        return group_seconds(keys, costs, capacity, setup)

    old_groups = {g: {k for k in old if old[k] == g} for g in ORDER}
    balanced = {g: set() for g in ORDER}
    for key in sorted(costs, key=lambda k: (-costs[k][0], -costs[k][1], k)):
        group = min(ORDER, key=lambda g: (duration(balanced[g]), len(balanced[g]), g))
        balanced[group].add(key)

    # Try the real group mapping as well as a best dispatch permutation. A
    # mapping that starts slightly slower can benefit more from single moves.
    candidates = []
    for grouping in (old_groups, balanced):
        times = {g: duration(keys) for g, keys in grouping.items()}

        def rank(targets):
            elapsed = finish({g: times[t] for g, t in zip(ORDER, targets)}, workspace)
            moves = sum(old[k] != g for g, t in zip(ORDER, targets) for k in grouping[t])
            return elapsed, moves, targets

        best_mapping = min(itertools.permutations(ORDER), key=rank)
        for mapping in dict.fromkeys((ORDER, best_mapping)):
            groups = {g: grouping[t].copy() for g, t in zip(ORDER, mapping)}
            elapsed, totals = refine(groups, duration, workspace)
            new = {key: g for g, keys in groups.items() for key in keys}
            candidates.append((elapsed, sum(old[k] != new[k] for k in old), new, totals))
    elapsed, _, new, totals = min(candidates, key=lambda candidate: candidate[:2])
    old_time = finish({g: duration(keys) for g, keys in old_groups.items()}, workspace)
    return new, old_time, elapsed, totals


def refine(groups, duration, workspace):
    # Move one test at a time when this shortens the predicted critical path.
    times = {g: duration(keys) for g, keys in groups.items()}
    best = finish(times, workspace)
    while True:
        picked = None
        for source in ORDER:
            if len(groups[source]) <= 1:
                continue
            for key in sorted(groups[source]):
                without = duration(groups[source] - {key})
                for dest in ORDER:
                    if source == dest:
                        continue
                    with_key = duration(groups[dest] | {key})
                    elapsed = finish({**times, source: without, dest: with_key}, workspace)
                    if elapsed < best - 0.01:
                        best = elapsed
                        picked = source, dest, key, without, with_key
        if picked is None:
            break
        source, dest, key, without, with_key = picked
        times[source], times[dest] = without, with_key
        groups[source].remove(key)
        groups[dest].add(key)
    return best, times


def main(measure_dir, history_dir):
    old = inventory()
    costs, capacity, records, head = measurements(measure_dir, old)
    setup, workspace = setup_and_workspace(history_dir)
    new, old_time, predicted, totals = propose(old, costs, capacity, setup, workspace)
    lines = []
    for line in TABLE.read_text().splitlines():
        if line and not line.startswith("#"):
            cols = line.split("\t")
            cols[4] = str(new[(cols[1], cols[3])])
            line = "\t".join(cols)
        lines.append(line)
    Path("scripts/d201-candidate.tsv").write_text("\n".join(lines) + "\n")
    old_totals = {g: group_seconds([k for k in old if old[k] == g], costs, capacity, setup)
                  for g in ORDER}
    proof = dict(measurement_head=head, per_test=records, observed_capacity=capacity, setup=setup, workspace=workspace,
                 predicted_old_finish=old_time, predicted_new_finish=predicted,
                 old_group_seconds=old_totals, candidate_group_seconds=totals, moved=sum(old[k] != new[k] for k in old))
    (measure_dir / "d201-proposal.json").write_text(json.dumps(proof, indent=2))
    with Path("scripts/d201-costs.tsv").open("w", newline="") as output:
        writer = csv.writer(output, delimiter="\t", lineterminator="\n")
        writer.writerow(("binary", "test", "wall_1_s", "wall_2_s", "wall_spread_s",
                         "cpu_1_s", "cpu_2_s", "cpu_spread_s", "old_group", "new_group"))
        for record in records:
            key = record["binary"], record["name"]
            values = (*record["wall"], record["wall_spread"], *record["cpu"], record["cpu_spread"])
            writer.writerow((*key, *(f"{value:.6f}" for value in values), old[key], new[key]))
    print({k: v for k, v in proof.items() if k != "per_test"})


if __name__ == "__main__":
    main(*(Path(arg) for arg in sys.argv[1:]))
