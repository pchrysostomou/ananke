# D-154: the material of its proof of no loss

This branch is never merged. It holds what a reader needs to repeat the comparison that
D-154 asks for (`docs/DECISIONS.md`, "The proof of no loss"), and nothing of the database.
The report is on PR #339.

- `d154_compare.py`: the comparison. Its first lines say how to call it and what it checks.
- `local/`: the laptop's run of `scripts/premerge.sh` on `6c06b0b`: its two streams, exit
  status, commit and tree, and environment record. In `stderr` the checkout's path is
  written `/path/to/ananke`, in the seven lines where cargo prints it.
- `github/`: the streams of the two GitHub runs, `A` (51283107065) and `B` (51283123646), as
  `gh run download` gives them. GitHub deletes its own copies on 2027-03-23.
- `reports/`: the three comparisons, and the time of each premerge step on GitHub.
- `selftest/`: the tool's own test. It changes a copy of real output in one place at a time
  and checks that the tool sees it.

To repeat the comparison, from this directory:

```
python3 -I d154_compare.py --two-tier github/A github/B
python3 -I d154_compare.py github/A local/stdout local/stderr --local-status local/status \
    --local-head local/head --local-env local/env
```

To run the self-test, put a checkout of `6c06b0b` beside this directory under the name
`ananke-d154m`, whose `scripts/premerge-env.sh` one case runs, then `bash selftest/mutate.sh`.
