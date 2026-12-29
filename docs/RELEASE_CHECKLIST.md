# What has to be so before a release

From 0.5.0 on, a release goes out only when each line of its column has its yes (D-292). A line that
has none holds the release back. "Who says yes" is a run with its address, the maintainer, or a
person outside.

- **Alpha:** to try, and not for real data. The next release may need a new cluster, and says so.
- **Beta:** each release reads the disk of the one before. There is none before Phase 4, since
  transactions change what is on the disk.
- **1.0:** for real data.

| | Alpha | Beta | 1.0 | Who says yes |
|---|---|---|---|---|
| All tests, and the night of 10,000 seeds, on that very commit | yes | yes | yes | the runs |
| Known faults that lose or change data, or give an old value | each named, with a way around | none | none | the issues with the label `data` |
| Real nodes under kills, stops, cut networks, full disks, a loss of power, a replaced disk | yes | yes | yes | the runs |
| Load without a pause; memory within its bound; not slower than the release before by a fifth | five hours a night, seven nights | a week | a month | the runs; from beta on a machine that stays up |
| The published file itself, on each system that it is for: three nodes, a write, a kill, a read | yes | yes | yes | a run for each system |
| An update from the release before, one node at a time, without a loss | not promised, and the notes say so | yes | yes | a test that runs both |
| Backup and restore | with the whole cluster stopped | while it runs | while it runs | a test |
| Somebody outside has set it up with the README alone | one person | five | five | their reports |
| Jepsen | no | our own test with its library | by somebody outside | the report |
| A review of its security by somebody outside | no | no | yes | the report |
| The notes name each known fault and what to do | yes | yes | yes | the reviewer |
| The tag and the publishing | yes | yes | yes | the maintainer |
