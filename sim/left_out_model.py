#!/usr/bin/env python3
"""A model of one Raft range whose servers change (issue 349).

May a server that its own latest configuration leaves out stand for election while that
configuration is not committed? Is that safe, and is it enough?

    python3 -I model.py plain      the model below against one that keeps terms, votes and messages
    python3 -I model.py bugs       planted Raft bugs, each with its shortest schedule
    python3 -I model.py safety     nothing goes wrong whoever stands
    python3 -I model.py stuck      states no server can lead out of, rule by rule
    python3 -I model.py first      the shortest schedule to each kind of stuck state
    python3 -I model.py drive      whoever can win ends in a leader that stays, rule by rule
Numbers after "safety" and "stuck" pick the bounds, w=1,2 the rules, s=60 the seconds for each.

THE WORLD. Servers 1..N. The range starts on C0 with one committed entry (index 1, term 0) that
stands for all the history up to a checkpoint; every server holds it. An entry is a pair (term,
kind): a plain entry (a no-op or a client's write), a joint configuration or a plain one. A
configuration is in force from its append and reverts when its entry is truncated.

THE ORDER. Raft's messages carry their sender's term and raise their receiver to it, so nothing
that happens in term t can cause anything in a term below t. Every history can therefore be put in
the order of its terms without changing what any server saw: first all of term 1, late messages
included, then all of term 2, and so on. A phase of the model is one term. It has one leader (a
term without one changes no log, and term and vote matter only inside a term). Any message may be
lost, repeated or late: a late append of term t is an append taken later in phase t. "plain" checks
this against a second model that keeps the terms, the votes and every message ever sent.

A PHASE. A server stands and wins on the logs as the last phase left them, appends its no-op, and
then, in any order: writes; accepts a change; appends the joint entry; an addressee takes any prefix
of its log; the commit index moves to the highest entry of this term a quorum holds; the final entry
follows the committed joint one; a leader the final entry leaves out goes when it commits. Any
server may crash at any point: what is left of it is its log, and what it knew to be committed may
be lost (its commit index is not on the disk, only what it applied is).

NOT HERE: pre-vote (it only stops candidacies, and at rest it asks the same servers the same test
on the logs), leases and timers (they only refuse), quarantined stores, collected replicas."""

import sys
import time
from array import array
from itertools import combinations, permutations

# ---------------------------------------------------------------------- configurations
# A configuration is one number: the voters as a mask, and above them the new voters while joint.
NB = 8
LOW = (1 << NB) - 1
POP = [bin(m).count("1") for m in range(1 << NB)]


def mask(servers):
    m = 0
    for s in servers:
        m |= 1 << (s - 1)
    return m


def names(m):
    return "{" + ",".join(str(s + 1) for s in range(NB) if m >> s & 1) + "}"


def config(c):
    return names(c & LOW) + ("+" + names(c >> NB) if c >> NB else "")


def members(c):
    return (c & LOW) | (c >> NB)


class Quorums(dict):
    """cfg -> a table over masks: Configuration::has_majority, or a planted error in it."""

    def __init__(self, n, bug=""):
        super().__init__()
        self.size, self.bug = 1 << n, bug

    def __missing__(self, c):
        old, new = c & LOW, c >> NB

        def major(m, voters):
            return POP[m & voters] * 2 > POP[voters]

        if not new:
            table = bytes(major(m, old) for m in range(self.size))
        elif self.bug == "merged":
            table = bytes(major(m, old | new) for m in range(self.size))
        elif self.bug == "newonly":
            table = bytes(major(m, new) for m in range(self.size))
        elif self.bug == "oldonly":
            table = bytes(major(m, old) for m in range(self.size))
        else:
            table = bytes(major(m, old) and major(m, new) for m in range(self.size))
        self[c] = table
        return table


# ---------------------------------------------------------------------- logs, interned
# A log is a number; everything about it is looked up. ENT the entries, CH the logs of its prefixes
# by length (CH[l][0] is None), KEY what the vote compares, CFG/CFGI the configuration in force and
# its index, PRV/PRVI the one before it, FST the first index of its last term, NCF its configurations.
ENT, CH, LEN, KEY, CFG, CFGI, PRV, PRVI, FST, NCF = ([] for _ in range(10))
EXT, CPL, APP, STALE = {}, {}, {}, {}
INDEX_FIRST = False


def reset(c0, index_first=False):
    global INDEX_FIRST
    for table in (ENT, CH, LEN, KEY, CFG, CFGI, PRV, PRVI, FST, NCF):
        table.clear()
    for table in (EXT, CPL, APP, STALE):
        table.clear()
    INDEX_FIRST = index_first
    ENT.append(((0, c0),))
    CH.append((None, 0))
    LEN.append(1)
    KEY.append(32 if index_first else 1)
    CFG.append(c0)
    CFGI.append(1)
    PRV.append(0)
    PRVI.append(0)
    FST.append(1)
    NCF.append(0)
    return 0


def ext(log, term, kind):
    key = (log, term, kind)
    new = EXT.get(key)
    if new is not None:
        return new
    new = len(LEN)
    EXT[key] = new
    length = LEN[log] + 1
    ENT.append(ENT[log] + ((term, kind),))
    CH.append(CH[log] + (new,))
    LEN.append(length)
    KEY.append(length * 32 + term if INDEX_FIRST else term * 32 + length)
    FST.append(FST[log] if ENT[log][-1][0] == term else length)
    if kind:
        CFG.append(kind)
        CFGI.append(length)
        PRV.append(CFG[log])
        PRVI.append(CFGI[log])
        NCF.append(NCF[log] + 1)
    else:
        for table in (CFG, CFGI, PRV, PRVI, NCF):
            table.append(table[log])
    return new


def common(a, b):
    """The length of the prefix two logs share."""
    key = a << 20 | b
    v = CPL.get(key)
    if v is None:
        ca, cb = CH[a], CH[b]
        v = 1
        top = min(len(ca), len(cb))
        while v < top and ca[v] == cb[v]:
            v += 1
        v -= 1
        CPL[key] = v
    return v


def takes(log, lead):
    """What `log` can become when its server takes a prefix of the leader's log: Figure 2's rule,
    what agrees is kept and only a conflict truncates. The prefixes it holds already change nothing."""
    key = log << 20 | lead
    v = APP.get(key)
    if v is None:
        v = APP[key] = CH[lead][common(log, lead) + 1:]
    return v


def show(log):
    """b the base; n2 a plain entry of term 2; J2{..}+{..} a joint one; K2{..} a plain configuration."""
    out = ["b"]
    for term, kind in ENT[log][1:]:
        out.append(f"n{term}" if not kind else ("J" if kind >> NB else "K") + str(term) + config(kind))
    return " ".join(out)


# ---------------------------------------------------------------------- a set of 64-bit hashes
class Seen:
    """States as 64-bit hashes in one flat table: 8 bytes each, no objects."""

    def __init__(self, bits=16):
        self.bits, self.count = bits, 0
        self.table = array("Q", bytes(8 << bits))

    def add(self, x):
        """True when x is new."""
        h = (x * 0x9E3779B97F4A7C15 ^ (x >> 61) * 0xD6E8FEB86659FD93 ^ (x >> 122) * 0xA0761D6478BD642F) \
            & 0xFFFFFFFFFFFFFFFF
        h = ((h ^ (h >> 31)) * 0xBF58476D1CE4E5B9 & 0xFFFFFFFFFFFFFFFF)
        h = (h ^ (h >> 29)) or 1
        table, m = self.table, (1 << self.bits) - 1
        i = h & m
        while True:
            v = table[i]
            if not v:
                break
            if v == h:
                return False
            i = (i + 1) & m
        table[i] = h
        self.count += 1
        if self.count * 3 > 2 << self.bits:
            self.grow()
        return True

    def grow(self):
        old, self.bits = self.table, self.bits + 1
        self.table = table = array("Q", bytes(8 << self.bits))
        m = (1 << self.bits) - 1
        for v in old:
            if v:
                i = v & m
                while table[i]:
                    i = (i + 1) & m
                table[i] = v


# ---------------------------------------------------------------------- symmetry
def first_targets(n, c0, targets):
    """Before the first change no server but the first leader (1) and the voters of C0 is told from
    its like, so the first change ever goes to one target of each orbit only."""
    voters = [s for s in range(1, n) if c0 >> s & 1]
    others = [s for s in range(n) if not c0 >> s & 1]
    seen, keep = set(), []
    for t in targets:
        if t in seen:
            continue
        keep.append(t)
        for a in permutations(voters):
            for b in permutations(others):
                to = dict(zip(voters + others, a + b))
                to[0] = 0
                seen.add(sum(1 << to[s] for s in range(n) if t >> s & 1))
    return set(keep)


def all_targets(n, sizes):
    return [sum(1 << s for s in c) for k in sizes for c in combinations(range(n), k)]


# ---------------------------------------------------------------------- the safety search
LB = 20                                         # bits for a log's number
LM = (1 << LB) - 1


def stale(log, cfg):
    """A log whose server kept a configuration that was truncated away (a planted bug)."""
    if CFG[log] == cfg:
        return log
    key = (log, cfg)
    new = STALE.get(key)
    if new is None:
        new = STALE[key] = len(LEN)
        for table in (ENT, CH, LEN, KEY, CFG, CFGI, PRV, PRVI, FST, NCF):
            table.append(table[log])
        CFG[new] = cfg
    return new


class Safety:
    """Every log a range can reach, with the longest log ever committed beside it.

    stand   who may stand: "any" (every voter of its configuration, and every server that holds a
            configuration entry past the base, committed or not, whoever that entry leaves out),
            "member" (D-033: the voters of the configuration in force only)
    own     "no": a left-out server's vote for itself does not count; "counts": it does
    vote    "whole": the voter compares its whole log; "before": a voter that its latest
            configuration leaves out compares its log as it was before that entry
    A leader may send any prefix of its log to any server, may wait with the final entry as long as
    it likes, and needs no learner to catch up: all of it more than the code does."""

    def __init__(self, n=4, c0=(1, 2, 3), sizes=(1, 2, 3, 4), terms=3, lmax=7, lwrite=3, changes=2,
                 stand="any", own="no", vote="whole", bug="", whole=False):
        self.n, self.c0, self.terms, self.lmax, self.lwrite = n, mask(c0), terms, lmax, lwrite
        self.whole = whole                      # no use of symmetry, and terms without a leader
        self.cmax, self.stand, self.own, self.vote, self.bug = 2 * changes, stand, own, vote, bug
        self.targets = all_targets(n, sizes)
        self.first = set(self.targets) if whole else first_targets(n, self.c0, self.targets)
        self.base = reset(self.c0, bug == "indexfirst")
        self.quo = Quorums(n, bug)
        self.top = LB * n
        self.two = {}
        self.wrong = None
        self.states = self.settled = self.steps = self.elections = self.leftout = self.commits = 0

    # -- voting
    def grants(self, voter, cand):
        """Whether a server whose log is `voter` grants a candidate whose log is `cand`."""
        if self.bug == "nolog" or KEY[voter] <= KEY[cand]:
            return True
        return False

    def grants_before(self, s, voter, cand):
        if KEY[voter] <= KEY[cand]:
            return True
        i = CFGI[voter]
        return i > 1 and not members(CFG[voter]) >> s & 1 and KEY[CH[voter][i - 1]] <= KEY[cand]

    def voters_for(self, logs, c):
        lc, e = logs[c], 1 << c
        for s in range(self.n):
            if s != c and (self.grants_before(s, logs[s], lc) if self.vote == "before"
                           else self.grants(logs[s], lc)):
                e |= 1 << s
        return e

    def may(self, c, log):
        return members(CFG[log]) >> c & 1 or (self.stand == "any" and CFGI[log] > 1)

    def elects(self, c, log, e):
        cfg = CFG[log]
        if self.quo[cfg][e]:
            return True
        if self.own == "counts" and not members(cfg) >> c & 1:
            sides = (cfg & LOW, cfg >> NB) if cfg >> NB else (cfg,)
            return all((POP[e & side] + 1) * 2 > POP[side] for side in sides)
        return False

    def two_leaders(self, logs):
        """Two servers that can both win the next term: the servers split between them, each voter
        voting once. The second may ask after the first has led and truncated a voter's log."""
        can = [c for c in range(self.n) if self.may(c, logs[c])]
        ask = {c: self.voters_for(logs, c) for c in can}
        for a in can:
            if not self.elects(a, logs[a], ask[a]):
                continue
            la = logs[a]
            for b in can:
                if a == b:
                    continue
                lb, eb = logs[b], ask[b]
                for v in range(self.n):
                    if not eb >> v & 1:
                        d = common(logs[v], la) + 1
                        if d <= LEN[la] and KEY[CH[la][d]] <= KEY[lb]:
                            eb |= 1 << v
                key = (CFG[la], CFG[lb], ask[a], eb, a, b)
                hit = self.two.get(key)
                if hit is None:
                    hit = self.two[key] = self.split(*key)
                if hit:
                    return a, b
        return None

    def split(self, _cfg_a, _cfg_b, ea, eb, a, b):
        la, lb = (next(i for i in range(len(CFG)) if CFG[i] == c) for c in (_cfg_a, _cfg_b))
        if self.bug == "twovotes":
            return self.elects(a, la, ea) and self.elects(b, lb, eb)
        ea &= ~(1 << b)
        eb &= ~(1 << a)
        both = ea & eb
        sub = both
        while True:
            if self.elects(a, la, ea & ~sub) and self.elects(b, lb, eb & ~both | sub):
                return True
            if not sub:
                return False
            sub = (sub - 1) & both

    # -- one state's steps
    def successors(self, st, say=None):
        n, bug = self.n, self.bug
        logs = [st >> LB * s & LM for s in range(n)]
        cl = st >> self.top & LM
        head = st >> self.top + LB
        term, c = head & 7, head >> 3
        out = []
        # the next term: any server that may stand, on the logs as they are
        if term < self.terms:
            for w in range(n):
                lw = logs[w]
                if not self.may(w, lw) or LEN[lw] >= self.lmax:
                    continue
                if not term and w and not self.whole:
                    continue                    # the first leader is server 1: the others are its like
                e = self.voters_for(logs, w)
                if not self.elects(w, lw, e):
                    continue
                self.elections += 1
                if not members(CFG[lw]) >> w & 1:
                    self.leftout += 1
                if not (LEN[lw] >= LEN[cl] and CH[lw][LEN[cl]] == CH[cl][LEN[cl]]):
                    self.wrong = (f"server {w + 1} leads term {term + 1} with [{show(lw)}] and lacks what was "
                                  f"committed: [{show(cl)}]", st)
                    return out
                for t in range(term + 1, self.terms + 1 if self.whole else term + 2):
                    new = self.grow(lw, t, 0)
                    out.append(st + (new - lw << LB * w) + ((t | w << 3) - head << self.top + LB))
                if say is not None:
                    who = [s + 1 for s in range(n) if e >> s & 1 and s != w]
                    left = "" if members(CFG[lw]) >> w & 1 else " (its configuration leaves it out)"
                    say.append(f"server {w + 1}{left} wins term {term + 1}; {names(mask(who))} would grant it; "
                               f"its log [{show(new)}]")
        if not term:
            return out
        lead = logs[c]
        length, cfg, ci, first, chain = LEN[lead], CFG[lead], CFGI[lead], FST[lead], CH[lead]
        done = LEN[cl] if LEN[cl] >= first else 0            # its commit index, once in its term
        shift = LB * c
        office = not (done >= ci and not members(cfg) >> c & 1)
        # any other server takes a prefix of the leader's log
        for s in range(n):
            if s == c:
                continue
            ls = logs[s]
            if bug == "truncall":
                news = [x for x in chain[2:] if x != ls]
            elif bug == "norevert":
                k = common(ls, lead)
                news = [stale(x, CFG[ls]) if CFGI[ls] > k >= CFGI[x] or (ls in self.kept() and CFGI[x] <= k) else x
                        for x in chain[k + 1:]]
            else:
                news = takes(ls, lead)
            for new in news:
                out.append(st + (new - ls << LB * s))
                if say is not None:
                    say.append(f"server {s + 1} takes leader {c + 1}'s log up to {LEN[new]}: [{show(new)}]")
        if not office:
            return out
        if length < self.lwrite:
            new = self.grow(lead, term, 0)
            out.append(st + (new - lead << shift))
            if say is not None:
                say.append(f"leader {c + 1} appends a write: [{show(new)}]")
        # a change
        if not cfg >> NB and (done or bug == "early") and (ci <= done or bug in ("stacked", "early")) \
                and length + (1 if bug == "direct" else 2) <= self.lmax and NCF[lead] + 2 <= self.cmax:
            fresh = ci == 1 and all(CFGI[x] == 1 for x in logs)
            for t in self.targets:
                if t == cfg or fresh and t not in self.first:
                    continue
                new = self.grow(lead, term, t if bug == "direct" else cfg | t << NB)
                out.append(st + (new - lead << shift))
                if say is not None:
                    say.append(f"leader {c + 1} appends {'the new' if bug == 'direct' else 'the joint'} "
                               f"configuration: [{show(new)}]")
        if cfg >> NB and (ci <= done or bug == "soon") and length < self.lmax:
            new = self.grow(lead, term, cfg >> NB)
            out.append(st + (new - lead << shift))
            if say is not None:
                say.append(f"leader {c + 1} appends the final configuration: [{show(new)}]")
        # the commit index
        low = max(LEN[cl], 1 if bug == "oldterm" else first - 1)
        for i in range(length, low, -1):
            on, p = 1 << c, chain[i]
            for s in range(n):
                if s != c and LEN[logs[s]] >= i and CH[logs[s]][i] == p:
                    on |= 1 << s
            ok = self.quo[cfg][on]
            if not ok and bug == "selfcount" and not cfg >> NB and not cfg >> c & 1:
                ok = (POP[on & cfg] + 1) * 2 > POP[cfg]
            if ok:
                self.commits += 1
                out.append(st + (p - cl << self.top))
                if say is not None:
                    say.append(f"leader {c + 1} commits up to {i}: {names(on)} hold it")
                break
        return out

    def kept(self):
        return set(STALE.values())

    def grow(self, log, term, kind):
        if self.bug == "norevert" and log in self.kept():
            pure = CH[log][LEN[log]]
            new = ext(pure, term, kind)
            return new if kind else stale(new, CFG[log])
        return ext(log, term, kind)

    def start(self):
        return 0                                # every log the base, nothing newer committed, no leader yet

    def settle(self, st, rest):
        logs = [st >> LB * s & LM for s in range(self.n)]
        self.settled += 1
        if (st >> self.top + LB & 7) < self.terms or rest:
            pair = self.two_leaders(logs)
            if pair:
                a, b = pair
                self.wrong = (f"servers {a + 1} [{show(logs[a])}] and {b + 1} [{show(logs[b])}] can both win one "
                              "term", st)

    def exhaust(self, limit=None, seconds=590):
        """The whole space, depth first, states kept as hashes only."""
        seen, rest = Seen(), Seen()
        low = (1 << self.top) - 1
        stack = [self.start()]
        seen.add(stack[0] + 1)
        began = time.process_time()
        self.capped = False
        while stack:
            st = stack.pop()
            self.states += 1
            if rest.add((st & low) + 1):
                self.settle(st, True)
                if self.wrong:
                    break
            out = self.successors(st)
            if self.wrong:
                break
            self.steps += len(out)
            for new in out:
                if seen.add(new + 1):
                    stack.append(new)
            if not self.states & 0xFFFF and (time.process_time() - began > seconds
                                             or limit and self.states >= limit):
                self.capped = True
                break
        self.seconds = time.process_time() - began
        if len(LEN) > LM:
            raise SystemExit("too many logs for the packing")
        return self

    def shortest(self, limit=1500000):
        """Breadth first, with parents, up to the first thing that is wrong."""
        start = self.start()
        parent = {start: None}
        layer = [start]
        began = time.process_time()
        self.capped = False
        while layer and not self.wrong:
            nxt = []
            for st in layer:
                self.states += 1
                self.settle(st, True)
                if self.wrong:
                    break
                out = self.successors(st)
                if self.wrong:
                    break
                for new in out:
                    if new not in parent:
                        parent[new] = st
                        nxt.append(new)
            layer = nxt
            if len(parent) > limit:
                self.capped = True
                break
        self.seconds = time.process_time() - began
        self.path = []
        if self.wrong:
            st = self.wrong[1]
            back = [st]
            while parent[st] is not None:
                st = parent[st]
                back.append(st)
            back.reverse()
            for a, b in zip(back, back[1:]):
                say = []
                out = self.successors(a, say)
                self.path.append(say[out.index(b)])
        return self


# ---------------------------------------------------------------------- the plain model
class Plain:
    """The same range with nothing put in order: every server has its term, its vote and its role,
    every candidate the votes it has counted, and every term the log its leader sent, what it was
    answered and whether it is still in office. Steps of different terms mix as they like. What it
    leaves out can only refuse: a vote request that is not granted raises its receiver's term."""

    def __init__(self, like):
        self.m = like                           # a Safety object: the bounds and the rules

    def start(self):
        n = self.m.n
        return (tuple((0, 0, 0, 0, 0) for _ in range(n)), (None,) * (self.m.terms + 1), 0)

    def successors(self, st):
        m, n = self.m, self.m.n
        servers, sent, cl = st
        logs = [s[2] for s in servers]
        out = []

        def put(s, value, rec=None, t=0, committed=None):
            new = servers if s is None else servers[:s] + (value,) + servers[s + 1:]
            recs = sent if rec is None else sent[:t] + (rec,) + sent[t + 1:]
            out.append((new, recs, cl if committed is None else committed))

        def off(s):
            """The records with server s out of office."""
            return tuple(r if r is None or r[0] != s or not r[4] else r[:4] + (0,) + r[5:] for r in sent)

        for c in range(n):
            term, vote, log, role, got = servers[c]
            if role != 2 and term < m.terms and m.may(c, log) and LEN[log] < m.lmax:
                out.append((servers[:c] + ((term + 1, c + 1, log, 1, 1 << c),) + servers[c + 1:], sent, cl))
            if role == 1:                       # its votes come in, or enough of them have
                for v in range(n):
                    vt, vv, vl, vr, vg = servers[v]
                    if v == c or got >> v & 1 or not members(CFG[log]) >> v & 1:
                        continue
                    if vt < term or (vt == term and vv == 0 and vr == 0):
                        if m.grants(vl, log):
                            new = list(servers)
                            new[v] = (term, c + 1, vl, 0, 0)
                            new[c] = (term, vote, log, 1, got | 1 << v)
                            out.append((tuple(new), off(v), cl))
                if m.quo[CFG[log]][got]:
                    if sent[term] is not None:
                        m.wrong = ("two leaders in a term", st)
                    lead = ext(log, term, 0)
                    acks = tuple(LEN[lead] if s == c else 0 for s in range(n))
                    put(c, (term, vote, lead, 2, 0), (c, lead, acks, 0, 1), term)
            if role == 2:                       # it may lose its office at any time
                out.append((servers[:c] + ((term, vote, log, 0, 0),) + servers[c + 1:], off(c), cl))
                _, lead, acks, done, _ = sent[term]
                cfg, ci, length = CFG[lead], CFGI[lead], LEN[lead]

                def grow(kind):
                    new = ext(lead, term, kind)
                    put(c, (term, vote, new, 2, 0),
                        (c, new, acks[:c] + (length + 1,) + acks[c + 1:], done, 1), term)

                if length < m.lwrite:
                    grow(0)
                if not cfg >> NB and done and ci <= done and length + 2 <= m.lmax and NCF[lead] + 2 <= m.cmax:
                    for t in m.targets:
                        if t != cfg:
                            grow(cfg | t << NB)
                if cfg >> NB and done and ci <= done and length < m.lmax:
                    grow(cfg >> NB)
                for i in range(length, max(done, FST[lead] - 1), -1):
                    on = sum(1 << s for s in range(n) if acks[s] >= i)
                    if m.quo[cfg][on]:
                        p = CH[lead][i]
                        if not (LEN[p] >= LEN[cl] and CH[p][LEN[cl]] == cl or
                                LEN[p] < LEN[cl] and CH[cl][LEN[p]] == p):
                            m.wrong = ("two entries committed at one index", st)
                        gone = ci <= i and not members(cfg) >> c & 1
                        out.append((servers[:c] + ((term, vote, lead, 0 if gone else 2, 0),) + servers[c + 1:],
                                    sent[:term] + ((c, lead, acks, i, 0 if gone else 1),) + sent[term + 1:],
                                    p if LEN[p] > LEN[cl] else cl))
                        break
        for t in range(1, m.terms + 1):         # an append of any term, however old
            rec = sent[t]
            if rec is None:
                continue
            c, lead, acks, done, office = rec
            for s in range(n):
                term, vote, log, role, got = servers[s]
                if s == c or term > t:
                    continue
                k = common(log, lead)
                for e in range(1, LEN[lead] + 1):
                    new = CH[lead][e] if e > k else log
                    if new == log and acks[s] >= e and term == t and role == 0:
                        continue
                    ack = acks[:s] + (max(acks[s], e),) + acks[s + 1:]
                    recs = list(off(s)) if term < t else list(sent)
                    recs[t] = (c, lead, ack, done, recs[t][4])
                    out.append((servers[:s] + ((t, vote if term == t else 0, new, 0, 0),) + servers[s + 1:],
                                tuple(recs), cl))
        return out

    def tidy(self, st):
        """Forgets what can no longer matter: a term's record once every server is past the term."""
        servers, sent, cl = st
        low = min(s[0] for s in servers)
        if any(sent[t] is not None for t in range(1, low)):
            sent = (None,) * low + sent[low:]
        return servers, sent, cl

    def exhaust(self, limit=30000000, seconds=580):
        start = self.start()
        seen, stack = Seen(), [start]
        seen.add(hash(start) & 0xFFFFFFFFFFFFFFFF)
        shapes = set()
        self.states = 0
        self.capped = False
        began = time.process_time()
        while stack:
            st = stack.pop()
            self.states += 1
            shapes.add((tuple(s[2] for s in st[0]), st[2]))
            for new in self.successors(st):
                new = self.tidy(new)
                if seen.add(hash(new) & 0xFFFFFFFFFFFFFFFF):
                    stack.append(new)
            if self.m.wrong or seen.count > limit or time.process_time() - began > seconds:
                self.capped = not self.m.wrong
                break
        self.seconds = time.process_time() - began
        self.shapes = shapes
        return self


def shapes_of(model):
    """The logs and the longest committed log of every state of the ordered model."""
    start = model.start()
    seen, stack, shapes = {start}, [start], set()
    while stack:
        st = stack.pop()
        shapes.add((tuple(st >> LB * s & LM for s in range(model.n)), st >> model.top & LM))
        for new in model.successors(st):
            if new not in seen:
                seen.add(new)
                stack.append(new)
        if model.wrong:
            break
    return shapes, len(seen)


# ---------------------------------------------------------------------- the progress search
RULES = ("D-033", "R", "T", "L", "R+", "T+", "R-old", "vote-before")
RULE_TEXT = {
    "D-033": "only a voter of the configuration in force stands",
    "R": "or the entry is past its commit index and it was a voter of the configuration before",
    "T": "or the entry is past its commit index (the thesis: whoever it was before)",
    "L": "T, or its log holds the entry that leaves it out and reaches past its commit index",
    "R+": "R, also when it knows the entry is committed",
    "T+": "T, also when it knows the entry is committed",
    "R-old": "R, but it needs both majorities of the configuration before",
    "vote-before": "D-033, and a voter its uncommitted latest entry leaves out compares its log before that entry",
}
KNOWN_STANDS = {"D-033": "member", "vote-before": "member", "R": "before", "R+": "before", "R-old": "before",
                "T": "left", "L": "left", "T+": "left"}


def may_stand(rule, s, log, known):
    if members(CFG[log]) >> s & 1:
        return True
    if rule in ("D-033", "vote-before"):
        return False
    if rule in ("R", "R-old"):
        return known < CFGI[log] and members(PRV[log]) >> s & 1
    if rule == "T":
        return known < CFGI[log]
    if rule == "L":
        return CFGI[log] > 1 and known < LEN[log]
    if rule == "R+":
        return members(PRV[log]) >> s & 1
    return CFGI[log] > 1                        # T+


def votes(rule, logs, known, up, c):
    """Who of `up` grants c its vote."""
    lc, e = logs[c], 0
    for s in range(len(logs)):
        if up >> s & 1:
            ls = logs[s]
            if s == c or KEY[ls] <= KEY[lc]:
                e |= 1 << s
            elif rule == "vote-before":
                i = CFGI[ls]
                if known[s] < i and not members(CFG[ls]) >> s & 1 and KEY[CH[ls][i - 1]] <= KEY[lc]:
                    e |= 1 << s
    return e


def electable(rule, logs, known, up, quo):
    """The servers of `up` that can win when nobody else is there to answer."""
    out = []
    for c in range(len(logs)):
        if up >> c & 1 and may_stand(rule, c, logs[c], known[c]):
            cfg = CFG[logs[c]]
            if rule == "R-old" and not members(cfg) >> c & 1:
                cfg = PRV[logs[c]]
            if quo[cfg][votes(rule, logs, known, up, c)]:
                out.append(c)
    return out


class Progress:
    """What a range can be left with when its leader is gone: every server's log, and the last
    configuration entry each can know to be committed (the most it can know: a crash or a lost
    message makes it less, and a server that stands by an uncommitted entry did not know).

    rule    who may stand (RULES)
    feed    "all": a leader keeps answering whoever it once sent to (the code as it is); "voters": it
            stops as the final entry is appended for a server that entry leaves out; "next": it stops
            as the next change is accepted
    hand    a leader the new configuration leaves out hands over to one of its voters once the joint
            entry is committed, and never appends the final entry itself
    exact   what a server knows is kept to the entry, and not only to the last configuration (L needs it)
    learns  "most": a server may hear of a commit from an append that carries nothing new; "taken": the
            first append it takes starts where its log and the leader's part, so a server whose log
            holds something the leader's lacks hears of nothing (the core as it is)

    The steps are those of the core: a change with servers to add appends a no-op and the joint entry
    once each of them has acknowledged it (D-196), a change that only removes appends it at once, and
    the final entry follows in the step that commits the joint one."""

    def __init__(self, n=4, c0=(1, 2, 3), sizes=(1, 2, 3, 4), terms=2, lmax=7, lwrite=3, changes=1,
                 rule="D-033", feed="all", hand=False, whole=False, exact=None, learns="most"):
        self.n, self.c0, self.terms, self.lmax, self.lwrite = n, mask(c0), terms, lmax, lwrite
        self.exact, self.learns = rule == "L" if exact is None else exact, learns
        assert not (self.exact and feed == "next")
        self.cmax, self.rule, self.feed, self.hand, self.whole = 2 * changes, rule, feed, hand, whole
        self.stand = KNOWN_STANDS[rule]
        self.targets = all_targets(n, sizes)
        self.first = set(self.targets) if whole else first_targets(n, self.c0, self.targets)
        reset(self.c0)
        self.quo = Quorums(n)
        self.kat = LB * n                       # where the known indexes start
        self.hat = self.kat + 4 * n             # where the header starts
        self.caps = {}
        self.states = self.settled = self.steps = self.elections = self.leftout = 0
        self.stuck = {}
        self.finds = {}
        self.capped = False

    def unpack(self, st):
        n = self.n
        head = st >> self.hat
        return ([st >> LB * s & LM for s in range(n)], [st >> self.kat + 4 * s & 15 for s in range(n)],
                head & 7, head >> 3 & 7, head >> 6 & 15, head >> 10 & 15, head >> 14)

    def pack(self, logs, known, term, c, done, noop, target):
        st = (term | c << 3 | done << 6 | noop << 10 | target << 14) << self.hat
        for s in range(self.n):
            st |= logs[s] << LB * s | known[s] << self.kat + 4 * s
        return st

    def cap(self, lead, s, noop, target):
        """How much of the leader's log server s was ever sent: nothing, all of it, or up to the entry
        before the one that took it off the leader's list."""
        if members(CFG[lead]) >> s & 1 or target >> s & 1:
            return LEN[lead]
        key = (lead, s, noop)
        v = self.caps.get(key)
        if v is None:
            chain, last = CH[lead], 0
            for i in range(FST[lead], LEN[lead] + 1):
                if members(CFG[chain[i]]) >> s & 1:
                    last = i
            if not last:
                v = 0
            elif self.feed == "all":
                v = LEN[lead]
            elif self.feed == "voters":
                v = last
            else:
                later = [i for i in range(last + 2, LEN[lead] + 1) if CFGI[chain[i]] == i]
                v = later[0] - 1 if later else noop - 1 if noop else LEN[lead]
            self.caps[key] = v
        return v

    def learnt(self, logs, known, c, done, noop, target):
        """What each server can know to be committed once the term is over."""
        lead = logs[c]
        ci, first, chain = CFGI[lead], FST[lead], CH[lead]
        own = done or known[c]
        if done and own >= ci and not members(CFG[lead]) >> c & 1:
            # it left office as it committed, and told nobody: what they heard is what it knew before
            sent = noop or known[c] if self.exact else PRVI[lead] if ci >= first else known[c]
        else:
            sent = own
        out = list(known)
        out[c] = own
        for s in range(self.n):
            if s != c:
                cap = self.cap(lead, s, 0 if self.exact else noop, target)
                if cap:
                    k, top = common(logs[s], lead), sent
                    if self.learns == "taken" and k < LEN[logs[s]]:
                        continue
                    if cap < LEN[lead] and self.feed == "voters":
                        top = min(top, PRVI[chain[PRVI[chain[cap + 1]]]])
                    k = top if k >= top else k if self.exact else CFGI[chain[k]]
                    if k > out[s]:
                        out[s] = k
        return out

    def successors(self, st, say=None):
        n = self.n
        logs, known, term, c, done, noop, target = self.unpack(st)
        out = []
        after = self.learnt(logs, known, c, done, noop, target) if term else known
        if term < self.terms:
            for w in range(n):
                lw = logs[w]
                if LEN[lw] >= self.lmax or not term and w and not self.whole:
                    continue
                cfg = CFG[lw]
                inside = members(cfg) >> w & 1
                if not inside:
                    if self.stand == "member" or CFGI[lw] == 1 or \
                            self.stand == "before" and not members(PRV[lw]) >> w & 1:
                        continue
                    if self.rule == "R-old":
                        cfg = PRV[lw]
                e = votes(self.rule, logs, [1] * n, (1 << n) - 1, w)
                if not self.quo[cfg][e]:
                    continue
                self.elections += 1
                self.leftout += not inside
                new = ext(lw, term + 1, 0)
                knows = list(after)
                if not inside:
                    knows[w] = min(knows[w], self.unsure(lw))
                now = list(logs)
                now[w] = new
                out.append(self.pack(now, knows, term + 1, w, 0, 0, 0))
                if say is not None:
                    who = names(e & ~(1 << w))
                    left = "" if inside else " (its configuration leaves it out)"
                    say.append(f"server {w + 1}{left} wins term {term + 1}, {who} would grant it: [{show(new)}]")
        if not term:
            return out
        lead = logs[c]
        length, cfg, ci, first, chain = LEN[lead], CFG[lead], CFGI[lead], FST[lead], CH[lead]
        for s in range(n):
            if s == c:
                continue
            ls = logs[s]
            news = takes(ls, lead)
            if not news:
                continue
            cap = self.cap(lead, s, noop, target)
            for new in news:
                if LEN[new] > cap:
                    break
                out.append(st + (new - ls << LB * s))
                if say is not None:
                    say.append(f"server {s + 1} takes leader {c + 1}'s log up to {LEN[new]}: [{show(new)}]")
        if done >= ci and not members(cfg) >> c & 1:
            return out                          # it left office as the final entry committed

        def put(new, done2, noop2, target2, text):
            now = list(logs)
            now[c] = new
            out.append(self.pack(now, known, term, c, done2, noop2, target2))
            if say is not None:
                say.append(f"leader {c + 1} {text}: [{show(new)}]")

        if length < self.lwrite:
            put(ext(lead, term, 0), done, noop, target, "appends a write")
        if target:
            if all(LEN[logs[s]] >= noop and CH[logs[s]][noop] == chain[noop]
                   for s in range(n) if target >> s & 1 and not cfg >> s & 1) and length + 2 <= self.lmax:
                put(ext(lead, term, cfg | target << NB), done, 0, 0, "appends the joint configuration")
        elif done >= ci and not cfg >> NB and NCF[lead] + 2 <= self.cmax:
            fresh = ci == 1 and all(CFGI[x] == 1 for x in logs)
            for t in self.targets:
                if t == cfg or fresh and t not in self.first:
                    continue
                if t & ~cfg:
                    if length + 3 <= self.lmax:
                        put(ext(lead, term, 0), done, length + 1, t,
                            f"accepts the change to {names(t)} and appends its no-op")
                elif length + 2 <= self.lmax:
                    put(ext(lead, term, cfg | t << NB), done, 0, 0, "appends the joint configuration")
        for i in range(length, first - 1, -1):
            on, p = 1 << c, chain[i]
            for s in range(n):
                if s != c and LEN[logs[s]] >= i and CH[logs[s]][i] == p:
                    on |= 1 << s
            if self.quo[cfg][on]:
                now = i if self.exact else CFGI[p]
                if now > done:
                    if done < ci <= i and cfg >> NB and not (self.hand and not cfg >> NB + c & 1):
                        if length < self.lmax:
                            put(ext(lead, term, cfg >> NB), now, noop, target,
                                f"commits up to {i} ({names(on)} hold it) and appends the final configuration")
                    else:
                        leaves = self.exact and i >= ci and not members(cfg) >> c & 1
                        put(lead, now, done if leaves else noop, target, f"commits up to {i} ({names(on)} hold it)")
                break
        return out

    def unsure(self, log):
        """The most a left-out server knew when it stood with this log."""
        if self.rule in ("R+", "T+"):
            return LEN[log]                     # these ask nothing about what it knows
        if not self.exact:
            return PRVI[log]
        return (LEN[log] if self.rule == "L" else CFGI[log]) - 1

    # -- at rest
    def judge(self, logs, known, rules):
        """The sets of servers that are up, with a majority on each side of the configuration of the
        longest log among them, and that cannot elect anyone: (up, strong, the rules that could)."""
        n, out = self.n, []
        for t in range(n):
            lt = logs[t]
            if members(CFG[lt]) >> t & 1:
                continue                        # a voter with the longest log and its majorities wins
            quo = self.quo[CFG[lt]]
            under = 0
            for s in range(n):
                if s != t and KEY[logs[s]] <= KEY[lt]:
                    under |= 1 << s
            if not quo[under]:
                continue
            sub = under
            while sub:
                up = sub | 1 << t
                if quo[up] and not electable(rules[0], logs, known, up, self.quo):
                    strong = all(self.quo[CFG[logs[s]]][up] for s in range(n) if up >> s & 1)
                    out.append((up, strong))
                sub = (sub - 1) & under
        return out

    def settle(self, st):
        logs, known, term, c, done, noop, target = self.unpack(st)
        if term:
            known = self.learnt(logs, known, c, done, noop, target)
        return logs, known

    def note(self, logs, known, bad):
        """Counts a settled state in which some set of servers is stuck."""
        ups = {up for up, _ in bad}
        full = (1 << self.n) - 1
        for name, hit in (("weak", True), ("strong", any(s for _, s in bad)), ("all up", full in ups)):
            if hit:
                self.stuck[name] = self.stuck.get(name, 0) + 1
        for other in RULES:
            if other != self.rule:
                left = [up for up, _ in bad if not electable(other, logs, known, up, self.quo)]
                if not left:
                    self.stuck["freed by " + other] = self.stuck.get("freed by " + other, 0) + 1

    def exhaust(self, seconds=590, limit=None, drive=False):
        seen, rest = Seen(), Seen()
        low = (1 << self.hat) - 1
        start = self.pack([0] * self.n, [1] * self.n, 0, 0, 0, 0, 0)
        stack = [start]
        seen.add(start + 1)
        began = time.process_time()
        while stack:
            st = stack.pop()
            self.states += 1
            logs, known = self.settle(st)
            if rest.add((self.pack(logs, known, 0, 0, 0, 0, 0) & low) + 1):
                self.settled += 1
                bad = self.judge(logs, known, (self.rule,))
                if bad:
                    self.note(logs, known, bad)
                if drive:
                    self.drive(logs, known)
            out = self.successors(st)
            self.steps += len(out)
            for new in out:
                if seen.add(new + 1):
                    stack.append(new)
            if not self.states & 0xFFFF and (time.process_time() - began > seconds
                                             or limit and self.states >= limit):
                self.capped = True
                break
        self.seconds = time.process_time() - began
        if len(LEN) > LM:
            raise SystemExit("too many logs for the packing")
        return self

    def drive(self, logs, known):
        """From a state at rest and every set of servers that is up and not stuck: whoever wins, with
        every message delivered among those up, ends in a leader that is a voter of a plain
        configuration all of whose entries are committed."""
        for up in range(1, 1 << self.n):
            can = electable(self.rule, logs, known, up, self.quo)
            for c in can:
                self.follow(list(logs), list(known), up, c, 0)

    def follow(self, logs, known, up, c, depth):
        if depth > 3:
            raise AssertionError(f"no end: {[show(x) for x in logs]} up {names(up)}")
        term = max(ENT[x][-1][0] for x in logs) + 1
        inside = members(CFG[logs[c]]) >> c & 1
        if not inside:
            known[c] = min(known[c], self.unsure(logs[c]))
        logs[c] = ext(logs[c], term, 0)
        done = told = 0
        while True:
            lead = logs[c]
            cfg = CFG[lead]
            for s in range(self.n):
                if s != c and up >> s & 1 and LEN[lead] <= self.cap(lead, s, 0, 0):
                    if common(logs[s], lead) < LEN[lead]:
                        logs[s] = lead
            on = sum(1 << s for s in range(self.n) if up >> s & 1 and common(logs[s], lead) == LEN[lead])
            if not self.quo[cfg][on]:
                raise AssertionError(f"elected and cannot commit: {[show(x) for x in logs]} up {names(up)}")
            told, done = done if self.exact else 0, LEN[lead] if self.exact else CFGI[lead]
            if not cfg >> NB:
                break
            if self.hand and not cfg >> NB + c & 1:
                known2 = self.learnt(logs, known, c, done, 0, 0)
                heirs = [s for s in electable(self.rule, logs, known2, up, self.quo) if cfg >> NB + s & 1]
                if not heirs:
                    raise AssertionError(f"nobody to hand over to: {[show(x) for x in logs]} up {names(up)}")
                return self.follow(logs, known2, up, heirs[0], depth + 1)
            logs[c] = ext(lead, term, cfg >> NB)
        self.drives = getattr(self, "drives", 0) + 1
        if members(cfg) >> c & 1:
            return None
        known2 = self.learnt(logs, known, c, done, told, 0)
        can = electable(self.rule, logs, known2, up, self.quo)
        if not can:
            raise AssertionError(f"the left-out leader went and nobody follows: {[show(x) for x in logs]} "
                                 f"up {names(up)}")
        for w in can:
            self.follow(list(logs), list(known2), up, w, depth + 1)
        return None

    def shortest(self, wanted, limit=1200000, seconds=500):
        """Breadth first with parents; `wanted` maps a name to a test on (logs, known, up, strong)."""
        start = self.pack([0] * self.n, [1] * self.n, 0, 0, 0, 0, 0)
        parent, layer, judged = {start: None}, [start], set()
        wanted = dict(wanted)
        began = time.process_time()
        while layer and wanted:
            nxt = []
            for st in layer:
                self.states += 1
                logs, known = self.settle(st)
                key = self.pack(logs, known, 0, 0, 0, 0, 0)
                if key not in judged:
                    judged.add(key)
                    for up, strong in self.judge(logs, known, (self.rule,)):
                        for name in [k for k, test in wanted.items() if test(logs, known, up, strong)]:
                            del wanted[name]
                            self.finds[name] = (st, up, strong, logs, known)
                    if not wanted:
                        break
                for new in self.successors(st):
                    if new not in parent:
                        parent[new] = st
                        nxt.append(new)
            layer = nxt
            if len(parent) > limit or time.process_time() - began > seconds:
                self.capped = True
                break
        self.seconds = time.process_time() - began
        for name, (st, up, strong, logs, known) in self.finds.items():
            back = [st]
            while parent[st] is not None:
                st = parent[st]
                back.append(st)
            back.reverse()
            path = []
            for a, b in zip(back, back[1:]):
                say = []
                out = self.successors(a, say)
                path.append(say[out.index(b)])
            self.finds[name] = (path, up, strong, logs, known)
        return self

    def tell(self, name):
        path, up, strong, logs, known = self.finds[name]
        out = [f"  {i}. {p}" for i, p in enumerate(path, 1)]
        down = ((1 << self.n) - 1) & ~up
        out.append(f"  then the leader is gone; up {names(up)}" + (f", down {names(down)}" if down else ""))
        for s in range(self.n):
            log = logs[s]
            why = "voter" if members(CFG[log]) >> s & 1 else \
                "left out, knows it is committed" if known[s] >= CFGI[log] and CFGI[log] > 1 else \
                "left out" if CFGI[log] > 1 else "no part of it yet"
            out.append(f"     server {s + 1} {'up  ' if up >> s & 1 else 'down'} [{show(log)}] {why}")
        frees = [r for r in RULES if electable(r, logs, known, up, self.quo)]
        out.append(f"  {'strong' if strong else 'weak only'}; a leader is possible under: {', '.join(frees) or 'none'}")
        return "\n".join(out)


# ---------------------------------------------------------------------- the reports
def peak():
    import resource
    top = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return f"{top >> (20 if sys.platform == 'darwin' else 10)} MB"


def bounds(kw):
    sizes = ",".join(str(k) for k in kw["sizes"])
    return (f"{kw['n']} servers, ranges of {sizes}, {kw['terms']} terms, {kw['changes']} changes, logs to "
            f"{kw['lmax']} (writes to {kw['lwrite']})")


BUGS = {
    "merged": "one majority of both sets merged while joint",
    "newonly": "the new set's majority alone while joint",
    "oldonly": "the old set's majority alone while joint",
    "direct": "the new configuration with no joint one before it",
    "soon": "the final entry before the joint one is committed",
    "oldterm": "an entry of an older term committed by counting (Raft's figure 8)",
    "indexfirst": "votes compare the length before the term",
    "nolog": "votes compare no logs",
    "twovotes": "a server votes twice in one term",
    "truncall": "every append truncates what follows it",
    "norevert": "a truncated configuration stays in force",
    "selfcount": "a leader outside the final configuration counts itself for it",
}


def report_plain():
    print("THE ORDERED MODEL AGAINST ONE THAT KEEPS TERMS, VOTES AND MESSAGES")
    print("The logs and the longest committed log of every state each one reaches.\n")
    for kw in (dict(n=3, sizes=(1, 2, 3), terms=2, lmax=5, lwrite=2, changes=1),
               dict(n=3, sizes=(2, 3), terms=3, lmax=5, lwrite=2, changes=1),
               dict(n=4, sizes=(3,), terms=2, lmax=4, lwrite=2, changes=1)):
        model = Safety(whole=True, **kw)
        mine, count = shapes_of(model)
        plain = Plain(model).exhaust()
        verdict = "the same" if mine == plain.shapes else \
            f"DIFFERENT: {len(mine - plain.shapes)} only ordered, {len(plain.shapes - mine)} only plain"
        print(f"  {bounds(kw)}\n    ordered {count:,} states, plain {plain.states:,} states"
              f"{' (stopped)' if plain.capped else ''}; {len(mine):,} and {len(plain.shapes):,} shapes: {verdict}")


def report_bugs():
    print("PLANTED BUGS: the search must find each, and nothing without one\n")
    for bug, text in BUGS.items():
        kw = dict(n=3, sizes=(1, 2, 3), terms=3, lmax=7, lwrite=3, changes=2)
        if bug == "oldterm":
            kw.update(terms=4, lmax=6, lwrite=2, changes=1)
        s = Safety(stand="member", bug=bug, **kw).shortest()
        print(f"{bug}: {text}\n  {'FOUND in ' + str(len(s.path)) + ' steps' if s.wrong else 'NOT FOUND'}, "
              f"{s.states:,} states")
        for i, step in enumerate(s.path, 1):
            print(f"    {i}. {step}")
        if s.wrong:
            print(f"    => {s.wrong[0]}")
    for stand in ("member", "any"):
        kw = dict(n=3, sizes=(1, 2, 3), terms=4, lmax=7, lwrite=3, changes=2)
        s = Safety(stand=stand, **kw).exhaust()
        print(f"no bug, {stand}: {s.wrong or 'nothing wrong'}, {s.states:,} states, {bounds(kw)}")


SAFE = [
    dict(n=3, sizes=(1, 2, 3), terms=4, lmax=9, lwrite=4, changes=3),
    dict(n=4, sizes=(1, 2, 3, 4), terms=3, lmax=7, lwrite=3, changes=2),
    dict(n=4, sizes=(3,), terms=4, lmax=8, lwrite=3, changes=2),
    dict(n=5, sizes=(3,), terms=3, lmax=7, lwrite=2, changes=2),
    # larger ones, not for a laptop
    dict(n=4, sizes=(1, 2, 3, 4), terms=4, lmax=8, lwrite=3, changes=2),
    dict(n=5, sizes=(3,), terms=4, lmax=8, lwrite=2, changes=2),
]
STUCK = [
    dict(n=3, sizes=(1, 2, 3), terms=4, lmax=9, lwrite=3, changes=2),
    dict(n=4, sizes=(1, 2, 3, 4), terms=2, lmax=8, lwrite=3, changes=2),
    dict(n=4, sizes=(3,), terms=3, lmax=9, lwrite=3, changes=2),
    dict(n=5, sizes=(3,), terms=2, lmax=9, lwrite=2, changes=2),
    dict(n=5, sizes=(3,), terms=3, lmax=7, lwrite=2, changes=1),
    # larger ones, not for a laptop
    dict(n=4, sizes=(1, 2, 3, 4), terms=3, lmax=8, lwrite=2, changes=2),
    dict(n=5, sizes=(3,), terms=3, lmax=9, lwrite=2, changes=2),
    dict(n=3, sizes=(1, 2, 3), terms=4, lmax=12, lwrite=3, changes=3),
    dict(n=4, sizes=(3,), terms=4, lmax=10, lwrite=2, changes=2),
    dict(n=4, sizes=(3,), terms=3, lmax=13, lwrite=2, changes=3),
]
WAYS = [
    ("D-033", {}), ("R", {}), ("T", {}), ("L", {}),
    ("T, and a server hears of a commit only from an append it takes (this core)", dict(rule="T", learns="taken")),
    ("R, and the same", dict(rule="R", learns="taken")),
    ("R+", {}), ("T+", {}), ("R-old", {}), ("vote-before", {}),
    ("D-033, the leader hands over before the final entry", dict(rule="D-033", hand=True)),
    ("D-033, nothing sent to a server the final entry leaves out", dict(rule="D-033", feed="voters")),
    ("D-033, both", dict(rule="D-033", feed="voters", hand=True)),
    ("R, the leader forgets a removed server when it accepts the next change", dict(rule="R", feed="next")),
    ("T, the leader hands over before the final entry", dict(rule="T", hand=True)),
]


def report_safety(which, seconds):
    ways = [("whoever stands (covers D-033, R, T, R+, T+, R-old)", dict(stand="any")),
            ("a left-out voter compares its log before its latest entry, whoever stands",
             dict(stand="any", vote="before")),
            ("a left-out server counts its own vote", dict(stand="any", own="counts"))]
    for i, kw in enumerate(SAFE):
        if which and i + 1 not in which:
            continue
        print(f"SAFETY {i + 1}: {bounds(kw)}")
        for name, way in ways:
            s = Safety(**kw, **way).exhaust(seconds=seconds)
            print(f"  {name}: {'WRONG: ' + s.wrong[0] if s.wrong else 'nothing wrong'}\n    "
                  f"{s.states:,} states{' (stopped, not the whole space)' if s.capped else ''}, {s.settled:,} sets of "
                  f"logs, {s.steps:,} steps, {s.elections:,} elections, {s.leftout:,} of a left-out server, "
                  f"{s.commits:,} commits, {s.seconds:.0f} s, {peak()}", flush=True)


def report_stuck(which, seconds, ways):
    for i, kw in enumerate(STUCK):
        if which and i + 1 not in which:
            continue
        print(f"STUCK {i + 1}: {bounds(kw)}")
        for j, (name, way) in enumerate(WAYS):
            if ways and j + 1 not in ways:
                continue
            p = Progress(**{"rule": name, **kw, **way}).exhaust(seconds=seconds)
            stuck = ", ".join(f"{k} {v:,}" for k, v in p.stuck.items()) or "none"
            print(f"  {name}: {RULE_TEXT.get(name, '')}\n    stuck {stuck}\n    {p.states:,} states{' (stopped, not the whole space)' if p.capped else ''}, "
                  f"{p.settled:,} at rest, {p.steps:,} steps, {p.elections:,} elections, {p.leftout:,} of a left-out "
                  f"server, {p.seconds:.0f} s, {peak()}", flush=True)


def report_drive(which, seconds, ways):
    print("DRIVE: at rest, every set of servers that is up, whoever can win there; every message is delivered.")
    print("It must end in a leader that is a voter of a plain configuration, with its whole log committed.\n")
    small = [
        dict(n=3, sizes=(1, 2, 3), terms=2, lmax=8, lwrite=2, changes=2),
        dict(n=4, sizes=(2, 3), terms=2, lmax=7, lwrite=2, changes=1),
        dict(n=4, sizes=(3,), terms=3, lmax=9, lwrite=2, changes=2),
        dict(n=5, sizes=(3,), terms=2, lmax=7, lwrite=2, changes=1),
    ]
    for i, kw in enumerate(small):
        if which and i + 1 not in which:
            continue
        print(f"DRIVE {i + 1}: {bounds(kw)}")
        for j, (name, way) in enumerate(WAYS):
            if ways and j + 1 not in ways:
                continue
            p = Progress(**{"rule": name, **kw, **way})
            try:
                p.exhaust(seconds=seconds, drive=True)
                end = "every one ends"
            except AssertionError as why:
                end = f"NO: {why}"
            print(f"  {name}: {end}; {p.settled:,} at rest, {getattr(p, 'drives', 0):,} ends"
                  f"{' (stopped, not the whole space)' if p.capped else ''}, {peak()}", flush=True)


def report_first(which):
    def all_up(n):
        return lambda logs, known, up, strong: up == (1 << n) - 1

    def strong(logs, known, up, strong):
        return strong

    def anyone(logs, known, up, strong):
        return True

    asks = [
        ("one voter swapped in three", {"a majority up on every side": strong},
         dict(n=4, sizes=(3,), terms=2, lmax=6, lwrite=2, changes=1), "D-033"),
        ("two voters swapped in three", {"every server up": all_up(5)},
         dict(n=5, sizes=(3,), terms=2, lmax=6, lwrite=2, changes=1), "D-033"),
        ("three to one", {"every server up": all_up(3)},
         dict(n=3, sizes=(1, 2, 3), terms=2, lmax=6, lwrite=2, changes=1), "D-033"),
        ("ranges of one to three", {"any": anyone, "a majority up on every side": strong},
         dict(n=3, sizes=(1, 2, 3), terms=2, lmax=9, lwrite=2, changes=2), "R"),
        ("ranges of three", {"any": anyone, "a majority up on every side": strong},
         dict(n=5, sizes=(3,), terms=1, lmax=9, lwrite=2, changes=2), "R"),
        ("ranges of three, a server added back", {"any": anyone, "a majority up on every side": strong},
         dict(n=4, sizes=(3,), terms=3, lmax=9, lwrite=2, changes=2), "T"),
        ("the same", {"any": anyone}, dict(n=4, sizes=(3,), terms=3, lmax=9, lwrite=2, changes=2), "L"),
        ("one voter swapped in three", {"any": anyone},
         dict(n=5, sizes=(3,), terms=3, lmax=7, lwrite=2, changes=1), "R-old"),
        ("one voter swapped in three", {"any": anyone},
         dict(n=5, sizes=(3,), terms=3, lmax=7, lwrite=2, changes=1), "vote-before"),
        ("one voter swapped in three", {"a majority up on every side": strong},
         dict(n=4, sizes=(3,), terms=3, lmax=7, lwrite=2, changes=1, hand=True), "D-033"),
        ("one voter swapped in three", {"a majority up on every side": strong},
         dict(n=4, sizes=(3,), terms=3, lmax=7, lwrite=2, changes=1, feed="voters"), "D-033"),
    ]
    for i, (title, wanted, kw, rule) in enumerate(asks):
        if which and i + 1 not in which:
            continue
        p = Progress(rule=rule, **kw).shortest(wanted)
        way = (", the leader hands over before the final entry" if kw.get("hand") else "") + \
            (", nothing sent to a server the final entry leaves out" if kw.get("feed") else "")
        print(f"FIRST {i + 1}: {rule}{way}; {title}: {bounds(kw)}\n  {p.states:,} states"
              f"{' (stopped)' if p.capped else ''}, {peak()}")
        for name in wanted:
            if name in p.finds:
                print(f" {name}: {len(p.finds[name][0])} steps\n{p.tell(name)}", flush=True)
            else:
                print(f" {name}: no such state{' found so far' if p.capped else ''}", flush=True)


def main(argv):
    mode = argv[0] if argv else ""
    which = [int(a) for a in argv[1:] if a.isdigit()]
    seconds = next((int(a[2:]) for a in argv if a.startswith("s=")), 570)
    ways = [int(x) for a in argv if a.startswith("w=") for x in a[2:].split(",")]
    if mode == "plain":
        report_plain()
    elif mode == "bugs":
        report_bugs()
    elif mode == "safety":
        report_safety(which, seconds)
    elif mode == "stuck":
        report_stuck(which, seconds, ways)
    elif mode == "drive":
        report_drive(which, seconds, ways)
    elif mode == "first":
        report_first(which)
    else:
        print(__doc__)


if __name__ == "__main__":
    main(sys.argv[1:])
