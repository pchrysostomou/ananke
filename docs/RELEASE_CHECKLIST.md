# What has to be so before a release

From 0.5.0 on, a release goes out only when each line of its column has its yes (D-292). A line that
has none holds the release back. "Who says yes" is a run with its address, a reviewer who has not
written the release, the maintainer, or a person outside. The label `data` is for each known fault
that can lose or change data, or give an old value, also where a disk that lies or a person's
mistake has to come first (#23, #460). Whoever files or reviews such an issue sets it.

- **Alpha:** to try, and not for real data. The next release may need a new cluster, and says so.
- **Beta:** each release reads the disk of the one before. There is none before Phase 4 has ended,
  since transactions change what is on the disk.
- **1.0:** for real data.

| | Alpha | Beta | 1.0 | Who says yes |
|---|---|---|---|---|
| All tests, and the night of 10,000 seeds (as many different runs of the simulator), on that very commit | yes | yes | yes | the runs |
| Known faults that lose or change data, or give an old value | each named, with a way around | none | none | the reviewer, from the issues with the label `data` |
| A node knows who it is (#43), and a node with a new disk is a full member again (#457) | yes | yes | yes | both issues, each ended by a change with its test |
| Until Phase 6: the program refuses every address but a local one, unless its file says `insecure_network = true`, and the notes say what that opens | yes | yes | yes | a test, and the reviewer |
| Real nodes under kills, stops, cut networks, full disks, a loss of power, a replaced disk, one that is not mounted, an old one that comes back | in each of the seven nights, the last on that very commit | in each night of the week, the last on that very commit | in each night of the month, the last on that very commit | the runs |
| Load without a pause; memory within its bound; not slower than the release before by a fifth (0.5.0 is the first one measured, and its numbers are written down) | five hours a night, seven nights | a week | a month | the runs; from beta on a machine that stays up |
| The very file that is to be published, on each system that it is for: three nodes, a write, a kill, a read | yes | yes | yes | a run for each system |
| An update from the release before, one node at a time, without a loss | not promised, and the notes say so | yes | yes | a test that runs both |
| Backup and restore | with the whole cluster stopped | while it runs | while it runs | a test |
| Somebody outside has set it up with the README alone | one person | five | five | their reports |
| Jepsen, the tests from outside that other databases are judged by | no | our own test with its library | by somebody outside | the report |
| A review of its security by somebody outside | no | no | yes | the report |
| Every crate that it depends on is in the version that the tests ran with, and none of them was withdrawn | yes | yes | yes | the reviewer, on the day of the tag |
| The notes name each known fault and what to do | yes | yes | yes | the reviewer |
| The tag and the publishing | yes | yes | yes | the maintainer |
