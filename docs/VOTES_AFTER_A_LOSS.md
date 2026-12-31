# When a store that was built after a loss votes again: the rule and its proof

A store that a re-seed built has lost what the old one had promised. RAFT.md §1 says when it votes
again (D-315, D-316). This file says why that is safe. Who changes the rule reads it first. The test
`crates/ananke-raft/tests/votes_after_a_loss.rs` tries every order of events on small groups. The
whole rule holds there, and without any one of its parts the test finds what goes wrong.

S is a server, S1 its first store, S2, S3 … those that re-seeds built after each loss. The *place*
of an entry is (term, index), and places are compared as Raft compares logs.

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
its own. A leader counts only on entries of its own term, and one place has one content. The
configuration in force is the last one in the log, and the next goes in only behind its commit, so
two neighbours share a set of voters. What a change waits for besides (D-231, D-317) is not used: it
is there so that a group goes on.

**A told store holds its fence.** S2 acknowledged its fence F to the leader of term W, so its log
held F then. F is committed. By A below each leader of a later term has F and cuts nothing off
before it, and one of an earlier term is refused. A start and an install keep what was acknowledged.
So S2's log holds F whenever it votes or stands. And it votes for nobody in term W itself: F is an
entry of W, and whoever stands in W has entries of lower terms alone.

**A.** If a leader L of term T commits E, every leader N of a term T' > T has E in the log it stood
with. **B.** A term has one leader. Both by induction on the term.

*A for T'.* Suppose N lacks entries that lower terms committed. Take as E the one **committed first
in time**, by L in T. If E's configuration were no neighbour of N's, N would lack a configuration
that was committed earlier, or have one that only a log with E can have. So the majority that E was
counted on and N's votes share a server X. It counted with store a and voted with store v.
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

*B for T'.* Let N and N' both lead T'. By A both have every configuration committed below T', so
theirs are neighbours, and a server X voted for both. One store votes for one server in a term. If N
and N' are two stores of one server, or X's votes are from two, take the later store and its fence
F, committed in a term W < T'. The other candidate stood before the loss, so without F. By A it has
F. ∎

**Reads.** L of term T confirms a read with a majority of answers of its term. If N led a later term
before, some X voted for N and then answered in T, so with a later store, which had been told in a
term up to T. N stood without that store's fence, and by A it does not lead. **Leases.** The word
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

## Each part left out

The first four are the shortest courses that the test finds on three servers. It plays them on real
cores too, once with the part left out in the core and once with the whole rule. For the others it
needs a change of the voters or five servers, and the promise has time in it, which the model has
not.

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

- *A placeholder* holds nothing of the log. It votes only on an engine that never held the range and
  that no re-seed built (D-251). Its term and vote stand where the replica has its own, and whoever
  makes the replica reads them. So it is the first store with an empty log. Without a store it says
  the number 0 and counts nowhere.
- *An install* makes the term, the vote, the kept tail, the mark, the word with its index and the
  number durable at once. One that kept the word and lost the tail would break the rule.
- *A replica that was collected and made again* has a new number and, on a rebuilt engine, the mark.
  The word for the one before does not fit it.
- *Merges* are in neither the proof nor the model (D-316 has them by reading). That a number is
  never drawn twice is assumed.

## What rests on what

*The model* tried every order on three servers with three terms, three entries and two losses
(2,971,334 states), and at the seeds of the premerge check and the night also with four entries
(14,749,006), on four servers beside a change of the voters with one loss (12,575,677), and on five
servers with two terms (31,321,768). Its change of the voters waits for less than the code's (D-231,
D-317), so it tries every order that the code allows and more, and what holds there holds in the
code. It leaves out time, snapshots, splits, merges, placeholders that become replicas, and more
than two losses. *The real cores* play the shortest courses without the mark, without the fence,
with the word before the commit, with the word for another store, and with a marked store that
votes. Five more are played by hand in `sim/cores/tests/votes_again.rs`.

On random schedules of real cores and nodes: D-315, D-316 and D-317, each with its runs. The proof
alone: any number of servers, terms, losses and changes.

## The strict rule, which is not built

The word could come at the commit of the fence, and the store could then compare each candidate with
the fence's place as long as its own log ends before it. That gives the vote back after one round
trip instead of one fill. It needs the place in the word, on the disk, in each install and in each
comparison, and on three servers without a change nothing shows it when one forgets it.
