# When a store that was built after a loss votes again: the rule and its proof

A store that a re-seed built has lost what the old one had promised. RAFT.md §1 says when it votes
again (D-315, D-316). This file says why that is safe. Who changes the rule reads it first. The test
`crates/ananke-raft/tests/votes_after_a_loss.rs` searches the orders of events on small groups; what
it leaves out is said at the end. The whole rule holds there, and without any one of its parts the
test finds what goes wrong.

S is a server, S1 its first store, S2, S3 … those that re-seeds built after each loss. The *place*
of an entry is (term, index), and places are compared as Raft compares logs.

The proof takes it that S1 says nothing more once S2 is there. After a re-seed that is so, since both
are on one disk. With `replace` the old disk can still run, and another node hears S1 until it has S2
on the list on its own disk (D-314). *The loss is then the moment at which the last of the others has
it there.* From there on nobody hears S1, and S2 gives its first answer only behind that (D-323). So
whatever S1 said that somebody took was said before the loss, and the fence of S2 is appended after
it. What a node took from S1 may still count with it later: a leader that writes an entry more slowly
than S1 did commits it by S1's yes at a time when it hears only S2.

S1's own yes and its own vote are no message, so S1 can still win a term, commit an entry or answer a
client after the loss. It does so by what others said to it before their own writes. Each such
majority has one of them in it, so S1 stood, or sent the entry, before the loss. And it hears nothing
that is said behind those writes, no fence of S2 either.

## The rule

1. **The mark.** S2 says in each answer to an append that a re-seed built it. Until it is told, it
   gives no vote and no pre-vote, does not stand and confirms no read.
2. **The fence.** A leader that gets the mark appends an empty entry, one for each *store*, by its
   number (D-042). It counts a marked store only once the fence of that store is committed. The
   number 0 is no store yet and gets none.
3. **The word.** The leader says it once that fence is committed **and this store has acknowledged
   it**. It names the store, and no other store takes it. A store takes it in the leader's own term
   alone, and it is durable with that term.
4. **From then on** it is a store like any other, over a start and an install too. At a start it
   owes the longest promise it can have given (D-215).
5. **The answer to a request for a vote** counts only for the store that asked (D-312).

The rule holds only where a host sets `rebuilt_stores_vote` beside `names_stores`.

## The proof

**Used of Raft.** A store's term never falls, it votes once in a term, and both are durable before
the answer. A candidate's log does not change while it stands, and its entries are of terms below
its own. A leader counts only on entries of its own term, and one place has one content as long as
its term has one leader. The configuration in force is the last one in the log, and the next goes in
only behind its commit. *Neighbours* are a configuration and its next one, or two next ones behind
the same committed one: there is a set of voters of which both ask a majority. What a change waits
for besides (D-231, D-317) is not used: it is there so that a group goes on.

**A told store holds its fence.** S2 acknowledged its fence F to the leader of term W, so its log
held F then. F is committed. By A below each leader of a later term has F and cuts nothing off
before it, and one of an earlier term is refused. A start and an install keep what was acknowledged.
So S2's log holds F whenever it votes or stands. And it votes for nobody in term W itself: F is an
entry of W, and whoever stands in W has entries of lower terms alone.

**A.** If a leader L of term T commits E, every leader N of a term T' > T has E in the log it stood
with. **B.** A term has one leader. Both by induction on the term, and within T' in the order in
which its leaders won: let N be the first of them that breaks A or B. Then T' had at most one other
leader when N won, N', and N' has all that lower terms commit. Those by whose votes N won had heard
nobody but N' in T' until then. So nothing there cut off E, nor a fence that a lower term committed,
nor one of T' itself, which is an entry of N'.

*A for T'.* Suppose N lacks entries that lower terms committed. Take as E the one **committed first
in time**, by L in T. If E's configuration were neither N's nor its neighbour, N would lack a
configuration that was committed earlier, or have one that only a log with E can have. So the
majority that E was counted on and N's votes share a server X. It counted with store a and voted
with store v.
- *a = v.* As in Raft: X had E when it voted, N's log is as new, and its last entry comes from a
  leader that has E.
- *a > v, the vote came from an earlier store.* L counted a, so a's fence was committed before E: by
  L, or by the leader whose word a had, in a term not above T. X voted before v was lost, the fence
  was appended after that, and N's log was fixed before X voted (point 5: the vote is for *this*
  standing). So N lacks the fence, which was committed before E. That contradicts the choice of E.
- *a < v, the vote came from a later store.* v holds its fence F, committed in a term W < T' by a
  leader M. N's log is as new as v's, so its last entry is of a term from W to T' - 1, and its
  leader is M or, by A for lower terms, has F. So N has F. And E lies before F. W > T: M has E by A,
  in the log it stood with. W = T: M is L by B, and a acknowledged E before the loss, while F was
  appended after it. W < T: L had F by A in the log it stood with, but it stood before a
  acknowledged E, so before the loss. This cannot be. So N has E. ∎

*B for T'.* So N has A, and N' led T' before it. By A both have every configuration committed below
T', so theirs are the same or neighbours, and a server X voted for both. One store votes for one
server in a term. If N and N' are two stores of one server, or X's votes are from two, take the
later store and its fence F, committed in a term W < T'. The other candidate stood before the loss,
so without F. By A it has F. ∎

**Reads.** L of term T confirms a read with a majority of answers of its term. Suppose that leaders
of later terms won before the read, and let N be the one of the lowest such term. By A it has each
configuration that was committed up to T, and L has them too. One that a term between the two
committed would have had a leader there, who won before N. So L's configuration and N's are the same
or neighbours, and some X voted for N and then answered in T. It did so with a later store, which
had been told in a term up to T. N stood without that store's fence, and by A it does not lead.
**Leases.** The word
comes with an append, so the store ignores requests for one shortest election timeout from there.
What the lost store had promised is older and ends sooner. A start forgets it, so a told store waits
then as every voter does.

**The right half of a split** (D-316). It has no mark where the split's entry lies behind the index
at which the log of the parent's store ended as the word came. *If the lost store had a vote in the
right half, the split lies before the fence, so not behind that index:* the right half exists only
once the split is committed, by a leader of a term U. The vote came before the loss, so that commit
did too, and the fence was appended after it, by M of term W. W > U: M has the split by A in the log
it stood with. W = U: M committed it itself, by B. W < U: the leader of U had the fence in the log
it stood with, and stood before the loss. This cannot be. The word comes only from the leader that
appended the fence, in that leader's own term: so in this last case the fence was committed in term
W. And a store that never had the right half never had one of its right halves either.

**A range that was made after the loss** (D-326). It gets no mark from an install, and its
placeholder votes, where a replica X of this node held a key of it at a lower generation *after the
loss*: X was not frozen for a merge, and it has its word and had applied the index that the word
names, or has no mark. *Then the lost store never had a vote in it.* Call it R. It holds its start
key as long as it lives, and along the ownership of a key generations strictly rise (SHARD.md §1).
If R had been there before X held that key, it would have lost it to X, and would have ended. So R
was made later, out of what X gave away after the state in which X held it here. X gives keys away
in two ways:
- *By a split.* Its entry stands in X's log, behind that state.
- *By a merge.* Its entry stands in the log of X's left neighbour and not in X's. But it is proposed
  only once X is frozen, and the freeze is an entry in X's log (SHARD.md §6). X was not frozen in
  that state, so the freeze lies behind it.

So either entry lies behind X's fence, or in the log of an X that was made after the loss itself. An
entry that was committed before the loss lies before the fence, as above. So the split or the freeze
came after the loss, and R after that.

*A frozen X shows nothing.* Its log goes on behind the freeze, so its fence and its word can lie
there too. The merge can then be older than the loss, and so can a split by which the left neighbour
made R out of X's old keys, and the lost store can have voted in R. Where X had its word before the
freeze, or was made after the loss itself, it would still be right, and R gets a mark all the same.
Where node 3 is the only second vote that R can get, R then stands still for good (ananke#536).

An install that takes keys from X writes down which, and X's generation. So this can still be shown
once X has let go of them. The vote, that note and the end of an older note ask the same one
question of X (`shown` in `made_after.rs`). For a vote, R's key and generation come from the node's
replica of the meta range, and while that has no record of R the node is silent. The meta range
hears of R from whoever led R's parent at the split, from each leader of R, and from each replica of
R that asks for votes in vain. A record there can have lost its front to another range, and then it
does not begin at R's start. So it counts only where R never gained a key by a merge: then R has had
each of its keys since it was made.

The other ways in which a key leaves a range, or a replica leaves this node, by reading:
- *A freeze that was taken back.* X is freed only once its left neighbour has given that attempt up
  for good (SHARD.md §6), so no merge took the keys. X shows them again. Its next freeze lies behind.
- *A replica that was collected and made again.* It has a new store, with a mark or with a proof, and
  the word names that store. What the old one gave away stays true. The node knows it until that
  range is made here again or the node starts, and then a range can get a mark.
- *A node that left the configuration and came back.* A replica that stayed here has its store, its
  log and its word, and shows what it had applied. One that was collected is the case before.
- *An install that covers the keys of a neighbour.* It ends that replica as a whole and writes no
  note of it. The range that took the keys in shows them from there on, by its own word.
- *The left neighbour has applied the merge here, and X's replica is still there.* X leaves the
  node's table in the step in which the neighbour's span grows, so it is not asked any more. Until
  then it is frozen, or its freeze lies ahead of it and so behind its fence.
- *An X that is the left neighbour itself and has just grown.* It holds the new keys by an entry of
  its own log that it has applied. It shows them once it has applied what its word names, and what it
  gives away after that it gives away as above, whether it grew before the fence or behind it.
- *A split on a node that is no voter there.* The keys go and no note is written, so the right half
  gets a mark if it comes here later.

## Each part left out

The first four points are the shortest courses that the test finds on three servers. It plays five
of them on real cores too, once with the part left out in the core and once with the whole rule. The
two others, a marked store that confirms reads and one fence for a server, it does not play. For the
points behind them it needs a change of the voters or five servers, and the promise has time in it,
which the model has not.

- *the mark, or silence before the word.* A and B stand in term 1. C votes for B and loses its
  store, and its next one votes for A in the same term: two lead it.
- *the fence.* A leads term 1 and B term 2, both with C's vote. B loses its store. Its next one
  takes an entry of A, and A counts it and commits: the leader of term 2 lacks that entry.
- *the commit before the word.* A leads term 1 and B term 2, both with C's vote. B loses its store.
  A appends the fence of the next one, which takes it and is told at once: with it A still confirms
  a read, though term 2 has a leader. The same comes where a marked store confirms reads.
- *the number in the word, or a fence for each store.* A leads term 1 with B's vote. B loses its
  store, and the next one is told and votes for C in term 2. It is lost too. The third takes A's
  word, which was for the second or stands on its fence, and confirms a read of A, though C leads
  term 2.
- *the fence in the store's own log, beside a change of the voters.* A leads term 1 with C's vote,
  and B stands in term 2, which nobody has heard yet. A puts D in C's place, and C has taken the
  first half of that change when it loses its store. The fence of its next one is committed by A and
  D, the new voters, and C2 is told with an empty log. It votes for B, which goes by the old voters:
  B leads term 2 without what was committed. In this row the test still keeps a told store from
  voting in the term of its word, which the rule that is built has from the fence. So the row leaves
  out one part, and is not that rule with one line less.
- *the bound answer, on five servers.* Of five, X1 votes for N1, and the answer is slow. N1 is lost,
  N2 is told. X1 is lost, its next store is told, and more is committed. N2 stands in the same term,
  and X1's old answer counts for it.
- *the promise at a start.* S2 promises, starts anew, and votes a moment later, while the old leader
  reads by its lease.

## What is held by reading alone

- *A placeholder* holds nothing of the log. It votes only on an engine that never held the range,
  and that no re-seed built or that shows that the range was made after the loss (D-251, D-326). Its
  term and vote stand where the replica has its own, and whoever makes the replica reads them. So it
  is the first store with an empty log. Without a store it says the number 0 and counts nowhere.
- *An install* makes the term, the vote, the kept tail, the mark, the word with its index and the
  number durable at once. One that kept the word and lost the tail would break the rule.
- *A replica that was collected and made again* has a new number and, on a rebuilt engine, the mark.
  The word for the one before does not fit it.
- *That a range was made after the loss* is searched in small worlds alone. The search asks the code
  for the comparison of keys and generations, for what a replica and a record of the meta range
  show, for the parts that an install writes down and for the descriptor of a merge. That all else
  there is as in the code, and which orders it leaves out, is by reading (the head of
  `crates/ananke-shard/src/made_after/orders.rs`).
- *Merges* are in neither the proof of A and B nor the model of the votes (D-316 has them by
  reading). The search for a range that was made after the loss has them. That a number is never
  drawn twice is assumed.

## What rests on what

*The model* searched three servers with three terms, three entries and two losses (3,833,964
states), and at the seeds of the premerge check and the night also four entries (20,774,487), four
servers beside a change of the voters with one loss (14,427,915), and five servers with two terms
(32,097,402). It leaves out an order where another one that it tries does no less: a loss, a word
and an entry wait until somebody can tell, a server acknowledges all that it has, and who stands
waits until it has won. So an entry that nobody has taken never lies before a configuration there.
The test compares this with a search that leaves out no order, for each broken rule and the whole
one, on small groups: at most three servers with two terms and three entries, or three terms and
two, and four servers with two entries. It asks whether both find something wrong, not whether they
find the same. In both searches an answer arrives at once, what nobody can ask for any more is
forgotten, and servers that differ in name alone are taken for one. So the comparison shows nothing
of these three. Without the last two each rule came to something wrong exactly where it had before,
on five sizes of three servers (run 53059167560). The answer for a lost store is compared from a
course of its own. Beside the test the whole rule held with no order left out on three servers at
the size above (22,075,053 states) and beside the change of the voters (76,457,976; runs 53053139982
and 53054569174).

The one change that the model has, D for C with two terms and three entries, waits for less than the
code's (D-231, D-317). For that change and at that size it allows what the code allows and more. It
has no time, no snapshots, splits, merges or placeholders that become replicas, and no more than two
losses. It has no start without a loss either: by reading that adds nothing, since all but the role
is on the disk.

*The search for a range that was made after the loss* goes through all orders of splits, freezes,
merges, installs, words and losses of node 3 on three nodes, and takes the one log of each range as
given. The whole rule holds in four worlds at each tier (up to 528,082 states: three keys, two
splits, two merges) and in six more at night (up to 21,276,740, where the two merges can be taken
back too). Without one of its parts an order is found in which a second store votes where an earlier
one had a vote: 4 events with a replica that has a mark, 5 without the index in the word, 5 without
the generation, 8 where a part counts that another store wrote down, 12 with a frozen replica, and
16 with a record of a range that gained keys. Six shortcuts are compared with a search that has none
of them, for the whole rule and each broken one: on the smallest world at each tier, and on four
more at night.

*The real cores* play the shortest courses without the mark, without the fence,
with the word before the commit, with the word for another store, and with a marked store that
votes. Five more are played by hand in `sim/cores/tests/votes_again.rs`.

On random schedules of real cores and nodes: D-315, D-316 and D-317, each with its runs. The proof
alone: any number of servers, terms, losses and changes.

## The strict rule, which is not built

The word could come at the commit of the fence, and the store could then compare each candidate with
the fence's place as long as its own log ends before it. That gives the vote back after one round
trip instead of one fill. It needs the place in the word, on the disk, in each install and in each
comparison, and on three servers without a change nothing shows it when one forgets it.
