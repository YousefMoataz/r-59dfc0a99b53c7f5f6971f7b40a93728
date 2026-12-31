#!/usr/bin/env python3
"""master_selftest_records: the records sync (master_netdb) never loses a row or puts it back to an older state. No
broker, no git: the sync repo is a list of commits, the broker a list of messages, each host has a clock of its own.
- a step for each fault: a copy written before the receipt; a write during a pull; an old state sent again and a late
  copy of it; a delete whose receipts are lost; an older flow row; a takeover; a clock that is behind;
- random runs of two masters: lost, late and repeated messages, copies of any age, the seat handed over.
Prints PASS/FAIL per step and RESULT; exit 0 or 1. --seeds N [--first S]: only that many random runs."""
import argparse, asyncio, gzip, json, os, random, shutil, sys, time as real_time, types
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import master_records as R
import master_dbsync as D
import master_netdb as N
import qnx_common as q

RES = []
def step(ok, text):
    RES.append(bool(ok))
    print("%s: %s" % ("PASS" if ok else "FAIL", text), flush=True)

def run(co):
    return asyncio.get_event_loop().run_until_complete(co)


class Clock:
    """The time module for the code under test: one real time, each host's clock off by its own seconds."""
    def __init__(self):
        self.t, self.host = 1_800_000_000.0, None
    def time(self):
        return self.t + (self.host.off if self.host else 0)
    def monotonic(self):
        return self.t
    def __getattr__(self, k):
        return getattr(real_time, k)

CLOCK = Clock()
for m in (R, D, N, q):
    m.time = CLOCK


class Tx(R.tx):
    """R.tx, with something done just before one transaction begins (another process that writes at that moment)."""
    before = None
    def __enter__(self):
        f, Tx.before = Tx.before, None
        if f:
            f()
        return super().__enter__()
R.tx = Tx


class Host:
    def __init__(self, w, name, key, keys, active, off=0, mod=N):
        self.w, self.name, self.key, self.off, self.n = w, name, key, off, mod
        self.d = os.path.join(w.root, name)
        os.makedirs(self.d)
        q.write_json(os.path.join(self.d, "master.json"), {"public_key": key.pub, "dr": {"seat": name}})
        self._active, self.view, self.ready, self.st, self.nc, self.logs = active, 0, None, {}, None, []
        self.seq, self.sent, self.dr = q.SeqStore(), [], types.SimpleNamespace(confirmed=True)
        async def send(nc, subject, kind, data, **kw):
            data = json.loads(json.dumps(data))
            for x in ([data] + data.get("rows", []) + data.get("dels", [])) if w.older else ():
                for f in ("v", "was"):
                    x.pop(f, None)
            env = q.seal(key, kind, data, self.seq, cid="master" if name == "primary" else name)
            w.post(self, {"from": name, "env": env})
            return None, {"ok": True}
        self.m = types.SimpleNamespace(dir=self.d, dr=lambda: {"seat": name}, dr_state=lambda: {"term": w.term},
                                       masters=lambda: keys, follower=lambda: not self.active, send=send, audit=lambda *a: None)
        self.st["netdb"] = {"push_last": 0, "pull_last": 0, "out": {}}
        self.c, self.active = R.connect(self.d), active
    @property
    def active(self):
        return self._active
    @active.setter
    def active(self, x):
        self._active = x
        q.write_json(os.path.join(self.d, "dr-state.json"), {"you_active": x})
    def save(self):
        self.st = json.loads(json.dumps(self.st))
    def log(self, *a):
        self.logs.append(" ".join(str(x) for x in a))
    def on(self):
        CLOCK.host = self
        return self
    def sql(self, s, *a):
        self.on()
        with R.tx(self.c):
            self.c.execute(s, a)
    def one(self, s, *a):
        r = self.c.execute(s, a).fetchone()
        return r[0] if r else None
    def hash(self, t, k):
        r = self.c.execute("SELECT * FROM %s WHERE %s" % (t, " AND ".join("%s=?" % x for x in D.TABLES[t])), k).fetchone()
        return D.row_hash({x: v for x, v in zip(D.cols(self.c, t), r) if x not in D.LOCAL_COLS}) if r else ""
    def table(self):
        return {k: v[0] for k, v in D.current(self.c).items()}
    def push(self):
        self.on()
        return self.n.push(self.d, self.name, self.w.term)
    def pull(self, view=None):
        """Take the newest copy, or the one of that number (never one older than the last seen)."""
        self.on()
        self.view = max(self.view, len(self.w.commits) if view is None else view)
        return self.n.pull(self.d)
    def rows_out(self):
        self.on()
        self.netdb_scan = -1e9
        run(self.n.send_rows(self, self.st["netdb"]))
    def take(self, b):
        self.on()
        run(self.n.on_record(self, b))


class World:
    def __init__(self, root, off=(0, 0), mods=(N, N), older=False):
        """older: what an older version does not know is left out of every message and copy."""
        shutil.rmtree(root, ignore_errors=True)
        os.makedirs(root)
        self.root, self.term, self.commits, self.wire, self.during = root, 3, [], [], None
        self.older, self.post = older, lambda host, b: self.wire.append((host.name, b))
        ks = [q.Key(q.new_seed()[0]) for _ in range(2)]
        keys = {"primary": ks[0].pub, "standby": ks[1].pub}
        self.a = Host(self, "primary", ks[0], keys, True, off[0], mods[0])
        self.b = Host(self, "standby", ks[1], keys, False, off[1], mods[1])
        for mod in {id(m): m for m in mods}.values():
            self.repo(mod.D())
        self.a.push(), self.b.pull()
    def repo(self, d):
        def fetch(rd):
            h = CLOCK.host
            if h.active:
                h.view = len(self.commits)
            self.between()
        def commit(rd, files, gone, msg):
            meta = json.loads(files[N.SNAP_META])
            if self.older:
                meta.pop("taken", None)
                files[N.SNAP_FILE] = gzip.compress(json.dumps({k: v for k, v in json.loads(gzip.decompress(files[N.SNAP_FILE])).items()
                                                               if k != "_taken"}).encode())
            CLOCK.host.ready = dict(files, **{N.SNAP_META: json.dumps(meta)})
        def push(rd):
            h = CLOCK.host
            self.between()                       # written, not there yet
            self.commits.append(h.ready)
            h.view = len(self.commits)
        d.need_repo, d.fetch_rebase, d.commit_files, d.push_git = lambda d: "rd", fetch, commit, push
        d.show = lambda rd, rel, at=None: self.commits[CLOCK.host.view - 1][rel]
        d.show_json = lambda rd, rel, at=None: json.loads(self.commits[CLOCK.host.view - 1][rel]) if CLOCK.host.view else None
        d.git = lambda *a, **k: "0"
    def between(self):
        f, h, self.during = self.during, CLOCK.host, None
        if f:
            f()
            h.on()
    def wait(self, s):
        CLOCK.t += s
    def deliver(self, lose=(), to=("primary", "standby")):
        """Every message on its way arrives, but those from the masters in lose (and those not to `to` stay)."""
        now, self.wire = self.wire, []
        for frm, b in now:
            h = self.b if frm == "primary" else self.a
            if h.name not in to:
                self.wire.append((frm, b))
            elif frm not in lose:
                h.take(b)
    def settle(self, rounds=14):
        for _ in range(rounds):
            f, a = (self.b, self.a) if self.a.active else (self.a, self.b)
            f.rows_out(), self.deliver(), self.deliver()
            self.wait(70), a.push(), self.wait(80), f.pull(), self.wait(160)
    def same(self):
        f = self.b if self.a.active else self.a
        return self.a.table() == self.b.table() and f.n.unsent(f.c) == ([], []) and not f.st["netdb"]["out"]


S1, S2 = "s-aaaa0001", "s-aaaa0002"
CID = "AAAAAAAAAAA2"

def add_slice(h, s, state, t=None):
    t = int(CLOCK.t + h.off) if t is None else t
    h.sql("INSERT INTO slices (slice, app, task, slice_no, state, state_since, created) VALUES (?,'a','t',1,?,?,?)", s, state, t, t)

def set_slice(h, s, state):
    h.sql("UPDATE slices SET state=?, state_since=? WHERE slice=?", state, int(CLOCK.t + h.off), s)

def flow(h, item, stage, since=None, facts="{}"):
    h.sql("INSERT INTO flow (item, kind, stage, since, facts) VALUES (?,'slice',?,?,?) ON CONFLICT(item) DO UPDATE SET "
          "stage=excluded.stage, since=excluded.since, facts=excluded.facts", item, stage,
          int(CLOCK.t + h.off) if since is None else since, facts)

def stage(h, item):
    return h.one("SELECT stage FROM flow WHERE item=?", item)


def part_copies(root, older=False):
    w = World(root, older=older)
    with_ = " (an older master there)" if older else ""
    a, b = w.a, w.b
    for s in ("one", "two"):
        flow(b, s, "coding")
    b.sql("INSERT INTO bars VALUES (?,?,1)", S1, CID)
    w.settle()
    ok = w.same()
    a.sql("INSERT INTO meta VALUES ('x', '1')")
    flow(a, "other", "coding")
    def writes():                                              # a's copy was read; before it is there:
        w.wait(20)
        flow(b, "one", "review")
        flow(b, "new", "coding")
        b.sql("DELETE FROM bars")
        b.rows_out(), w.deliver(), w.deliver()                 # taken and confirmed
        w.wait(20)
    w.during = writes
    a.push()
    got = not b.st["netdb"]["out"]
    w.wait(20)
    r = b.pull()
    step(ok and got and r["taken"] and r["replaced"] == 1 and (stage(b, "one"), stage(b, "new"), stage(b, "other")) ==
         ("review", "coding", "coding") and not b.one("SELECT 1 FROM bars"),
         "a copy written before the receipt neither puts a confirmed row back, nor removes it, nor brings a deleted one back" + with_)
    w.wait(60), a.push(), w.wait(60)
    b.pull()
    step(w.same() and stage(b, "one") == "review" and hasattr(N, "SENT_SQL") and not b.one("SELECT 1 FROM sync_sent"),
         "the next copy shows them: nothing more is noted, nothing is sent again" + with_)

    flow(b, "one", "approved"), flow(b, "two", "approved")
    b.rows_out(), w.deliver(), w.deliver()
    w.wait(30)
    flow(a, "one", "merged"), a.sql("DELETE FROM flow WHERE item='two'")
    for _ in range(2):
        w.wait(60), flow(a, "other", "s%d" % CLOCK.t), a.push(), w.wait(60), b.pull()
    step(stage(b, "one") == "merged" and stage(b, "two") is None and w.same(),
         "what the active master changed or deleted after the receipt does arrive" + with_)
    flow(b, "one", "again")
    b.rows_out(), w.deliver(), w.deliver()
    w.wait(30), flow(a, "one", "end"), a.push(), w.wait(60)
    for _ in range(14 if older else 1):
        b.pull(), w.wait(300), a.push()
    step(stage(b, "one") == "end" and w.same(), "also when nothing else changes after that" + with_)

    flow(b, "one", "late")
    b.rows_out(), w.deliver(to=("primary",))                   # taken; the receipt is on its way for long
    got, w.wire = w.wire, []
    flow(a, "one", "last"), w.wait(5), a.push(), w.wait(60)
    b.pull()
    w.wire = got
    w.deliver()
    for _ in range(14 if older else 2):
        w.wait(300), a.push(), b.pull()
    step(stage(b, "one") == "last" and w.same(), "and when the receipt is later than the last change" + with_)


def part_older(root):
    part_copies(root, older=True)


def part_moment(root):
    w = World(root)
    a, b = w.a, w.b
    flow(b, "one", "coding"), flow(b, "two", "coding")
    w.settle()
    flow(a, "other", "coding")
    a.push()
    def now():
        flow(b, "one", "review"), flow(b, "new", "coding")
    Tx.before = now
    b.pull()
    here = (stage(b, "one"), stage(b, "new"))
    w.settle()
    step(here == ("review", "coding") and stage(a, "one") == "review" and stage(a, "new") == "coding" and w.same(),
         "rows written here just before a pull writes stay and are sent")


def part_newest(root):
    w = World(root)
    a, b = w.a, w.b
    flow(b, "one", "coding"), flow(b, "two", "coding")
    b.rows_out()
    late, w.wire = w.wire, []                                  # on its way for long
    w.wait(121)
    flow(b, "one", "review", facts='{"n":2}')
    b.rows_out()
    w.deliver()
    new = stage(a, "one"), stage(a, "two")
    a.sql("UPDATE flow SET facts='{\"n\":3}' WHERE item='two'")
    w.wire += late
    w.deliver(to=("primary",))
    step(new == ("review", "coding") and stage(a, "one") == "review" and a.one("SELECT facts FROM flow WHERE item='two'") ==
         '{"n":3}', "what is sent again is the newest state; the first message, arriving later, changes nothing")

    w = World(root)
    a, b = w.a, w.b
    flow(a, "one", "review", since=2000)
    a.on()
    a.n.apply_rows(a.c, [{"t": "flow", "row": dict(item="one", kind="slice", stage="coding", since=1000, facts="{}", round=0,
                                                   iter=1, step=1, seen=0, tries=0)}], [])
    step(stage(a, "one") == "review", "an older flow row does not win over a newer one at the active master")

    w = World(root, off=(200, 0))                              # the active master's clock is 200 s ahead
    a, b = w.a, w.b
    flow(a, "one", "coding"), add_slice(a, S1, "coding")
    a.push(), b.pull()
    w.wait(30)
    flow(b, "one", "review"), set_slice(b, S1, "review")
    w.settle()
    step(stage(a, "one") == stage(b, "one") == "review" and a.one("SELECT state FROM slices") == b.one(
         "SELECT state FROM slices") == "review" and w.same(), "a change made from the newest state counts, whatever the clocks say")


def part_delete(root):
    w = World(root)
    a, b = w.a, w.b
    b.sql("INSERT INTO bars VALUES (?,?,1)", S1, CID)
    b.rows_out()
    w.deliver(lose=("primary",))                               # taken there; its receipt is lost
    there = a.one("SELECT COUNT(*) FROM bars")
    b.sql("DELETE FROM bars")
    a.push(), w.wait(30), b.pull()                             # a copy that has the row
    back = b.one("SELECT COUNT(*) FROM bars")
    for _ in range(3):
        w.wait(121), b.rows_out(), w.deliver(lose=("primary",))
    gone = a.one("SELECT COUNT(*) FROM bars")
    w.settle()
    step(there == 1 and back == 0 and gone == 0 and w.same(),
         "a row deleted here while its receipt was lost is deleted at the active master too, with every receipt lost")

    big = 0
    for sql in ("INSERT INTO bars VALUES (?,?,1)", "DELETE FROM bars WHERE slice=? AND cid=?"):
        b.on()
        with R.tx(b.c):
            b.c.executemany(sql, [("s-%08d" % i, CID) for i in range(3000)])
        for _ in range(3):
            w.wait(121), b.rows_out()
            big = max([big] + [len(json.dumps(x)) for _, x in w.wire])
            w.deliver(), w.deliver()
    w.settle()
    step(0 < big < 128 * 1024 and w.same(), "3,000 rows and 3,000 deletes: every message fits the broker (the largest %d bytes)" % big)

    # A state from b is handled, but a's later independent state is not one b saw.
    w = World(root)
    a, b = w.a, w.b
    b.sql("INSERT INTO bars VALUES (?,?,1)", S1, CID)
    b.rows_out()
    first, w.wire = w.wire, []
    b.sql("DELETE FROM bars WHERE slice=? AND cid=?", S1, CID)
    a.sql("INSERT INTO bars VALUES (?,?,?)", S1, CID, 999)  # active node's later row
    w.wire = first
    w.deliver()
    b.rows_out(), w.deliver()
    w.settle()
    step(a.one("SELECT ts FROM bars WHERE slice=? AND cid=?", S1, CID) == 999 and w.same(),
         "a delete cannot remove a later row its sender never saw; the row reaches the sender")

    # The sender's bounded history has discarded the first delivered state.
    w = World(root)
    a, b = w.a, w.b
    b.sql("INSERT INTO bars VALUES (?,?,1)", S1, CID)
    b.rows_out(), w.deliver()
    for i in range(2, 12):
        b.sql("UPDATE bars SET ts=? WHERE slice=? AND cid=?", i, S1, CID)
        b.rows_out(), w.deliver(lose=("primary",))
    b.sql("DELETE FROM bars WHERE slice=? AND cid=?", S1, CID)
    b.rows_out(), w.deliver()
    w.settle()
    step(not a.one("SELECT 1 FROM bars WHERE slice=? AND cid=?", S1, CID) and w.same(),
         "a delete follows the last handled state even after more than eight lost states")

    w = World(root)
    a = w.a
    a.sql("INSERT INTO bars VALUES (?,?,1)", S1, CID)
    a.on()
    N.apply_rows(a.c, [], [{"t": "bars", "k": [S1, CID]}], "older", w.term)
    step(not a.one("SELECT 1 FROM bars WHERE slice=? AND cid=?", S1, CID),
         "a delete from an older sender without v or was is applied")

    # The pull's initial look is invalidated by a write immediately before its transaction.
    w = World(root)
    a, b = w.a, w.b
    b.sql("INSERT INTO bars VALUES (?,?,1)", S1, CID)
    w.settle()
    a.sql("UPDATE bars SET ts=2 WHERE slice=? AND cid=?", S1, CID)
    a.push()
    def during_pull():
        b.sql("UPDATE bars SET ts=3 WHERE slice=? AND cid=?", S1, CID)
    Tx.before = during_pull
    b.pull()
    step(b.one("SELECT ts FROM bars WHERE slice=? AND cid=?", S1, CID) == 3,
         "a write just before the pull transaction keeps the sender's row")


def part_takeover(root):
    w = World(root)
    a, b = w.a, w.b
    flow(b, "one", "coding"), flow(b, "two", "coding")
    w.settle()
    flow(b, "x", "x"), flow(a, "y", "y")
    a.push()                                                   # its last copy
    w.term += 1
    a.active, b.active = False, True
    flow(a, "one", "review")
    a.rows_out(), w.deliver(), w.deliver()                     # the new active master takes rows before it looks at that copy
    b.pull()
    here = stage(b, "one")
    b.push()
    w.settle()
    step(here == "review" and stage(a, "one") == stage(b, "one") == "review" and w.same() and stage(a, "x") == "x",
         "a takeover: rows taken before the last copy of the old active master is looked at stay")


class Random(World):
    """Both masters write; a row is changed only by one that has its newest state, so there is ONE right state of each row
    and neither master may ever go back to an earlier one."""
    def __init__(self, root, seed, mods=(N, N), skew=True, switch=True, older=False):
        r = self.r = random.Random(seed)
        super().__init__(root, off=(r.randint(-120, 120), r.randint(-120, 120)) if skew else (0, 0), mods=mods, older=older)
        # with an older master: no exact earlier state comes back, and one master changes a row of the other only when both
        # have it and nothing of it is on its way (what an older version cannot tell apart, before this change either)
        self.twins, self.by = mods == (N, N) and not older, {}
        self.loss, self.repeat, self.slow = r.choice((0, 0.1, 0.4, 0.8)), r.choice((0, 0.2)), r.choice((5, 60, 280))
        self.truth, self.at, self.v, self.back, self.mail = {}, {}, 0, {"active": [], "follower": []}, []
        self.switch, self.post = switch, self.drop
        self.keys = [("flow", ("i%d" % i,)) for i in range(4)] + [("slices", ("s-aaaa000%d" % i,)) for i in range(3)] + \
                    [("bars", (S1, "AAAAAAAAAAA%d" % i)) for i in range(2, 5)]
    def drop(self, host, b):
        for _ in range((self.r.random() >= self.loss) + (self.r.random() < self.repeat)):
            self.mail.append((CLOCK.t + self.r.uniform(0, self.slow), host.name, b))
    def arrive(self):
        due = [m for m in self.mail if m[0] <= CLOCK.t]
        self.mail = [m for m in self.mail if m[0] > CLOCK.t]
        self.r.shuffle(due)
        for _, frm, b in due:
            (self.b if frm == "primary" else self.a).take(b)
            self.look()
    def look(self):
        """Did a row of a master go back to a state before the one it had?"""
        for h in (self.a, self.b):
            for (t, k), vs in self.truth.items():
                was, now_ = self.at.get((h.name, t, k), 0), h.hash(t, k)
                if vs[was] != now_:
                    new = [i for i in range(len(vs)) if vs[i] == now_ and i > was]
                    if not new:
                        self.back["active" if h.active else "follower"].append((t, k, was, now_[:6]))
                        new = [i for i in range(len(vs)) if vs[i] == now_][-1:] or [was]
                    self.at[(h.name, t, k)] = new[0]
    def sent_of(self, h, t, k):
        """Is a state of this row on its way from h, or not confirmed yet?"""
        key = json.dumps(list(k), separators=(",", ":"))
        if h.one("SELECT 1 FROM sqlite_master WHERE name='sync_sent'") and h.one(
                "SELECT 1 FROM sync_sent WHERE tbl=? AND k=? AND id<>''", t, key):
            return True
        return any(r["t"] == t and ([r["row"][x] for x in D.TABLES[t]] if "row" in r else r["k"]) == list(k)
                   for _, _, b in self.mail for r in b["env"]["data"].get("rows", []) + b["env"]["data"].get("dels", []))
    def write(self, h=None):
        r = self.r
        h = h or r.choice((self.a, self.b))
        for t, k in r.sample(self.keys, r.randint(1, 3)):
            vs = self.truth.setdefault((t, k), [""])
            if h.hash(t, k) != vs[-1]:
                continue                                       # it does not have the newest state
            if not self.twins and self.by.get((t, k), h.name) != h.name and (
                    self.a.hash(t, k) != self.b.hash(t, k) or any(self.sent_of(x, t, k) for x in (self.a, self.b))):
                continue
            self.v += 1
            if t == "flow" and vs[-1] and r.random() < 0.4:    # the facts change, or change back: the time stays
                old = h.one("SELECT facts FROM flow WHERE item=?", k[0])
                new = '{"v":"%s"}' % h.name if self.twins and old == "{}" else '{"v":%d}' % self.v
                h.sql("UPDATE flow SET facts=? WHERE item=?", "{}" if self.twins and h.name in old else new, k[0])
            elif t == "flow":
                flow(h, k[0], "v%d" % self.v)
            elif t == "slices" and vs[-1]:
                set_slice(h, k[0], "v%d" % self.v)
            elif t == "slices":
                add_slice(h, k[0], "v%d" % self.v)
            elif vs[-1]:
                h.sql("DELETE FROM bars WHERE slice=? AND cid=?", *k)
            else:
                h.sql("INSERT INTO bars VALUES (?,?,?)", k[0], k[1], self.v)
            vs.append(h.hash(t, k))
            self.by[(t, k)] = h.name
            self.at[(h.name, t, k)] = len(vs) - 1
        if r.random() < 0.5:                                   # a row nobody changes again
            uid = "u%d" % self.v
            if ("flow_log", (uid,)) not in self.truth:
                h.sql("INSERT INTO flow_log (uid, ts, item, stage, ev) VALUES (?,?,'i','s','start')", uid, int(CLOCK.time()))
                self.truth[("flow_log", (uid,))] = ["", h.hash("flow_log", (uid,))]
                self.at[(h.name, "flow_log", (uid,))] = 1
    def busy(self):
        """Something meanwhile, on either host."""
        self.wait(self.r.uniform(0, 40))
        for _ in range(self.r.randint(0, 2)):
            self.write()
        self.arrive()
    def go(self, steps=60):
        r = self.r
        for _ in range(steps):
            self.wait(r.uniform(5, 90))
            f, a = (self.b, self.a) if self.a.active else (self.a, self.b)
            x = r.random()
            if x < 0.35:
                self.write()
            elif x < 0.6:
                f.rows_out()
            elif x < 0.75:
                def twice():                                   # after its rows were read, and again before it is there
                    self.busy()
                    self.during = self.busy if r.random() < 0.5 else None
                self.during = twice if r.random() < 0.6 else None
                a.push()
            elif x < 0.97 or not self.switch:
                if r.random() < 0.4:
                    Tx.before = lambda: (self.write(f), f.on())
                f.pull(r.randint(f.view, len(self.commits)))
                Tx.before = None
            else:                                              # the other one takes the seat
                self.term += 1
                a.active, f.active = False, True
                f.st["netdb"]["out"].clear()                   # (as its next round does)
                self.busy()
                f.pull(), self.look(), self.busy(), f.push()
            self.during = None
            self.arrive()
            self.look()
        self.loss = self.repeat = 0
        self.slow = 5
        for _ in range(20):                                    # two hours in which every message arrives
            f, a = (self.b, self.a) if self.a.active else (self.a, self.b)
            f.rows_out(), self.wait(10), self.arrive(), self.wait(10), self.arrive()
            self.wait(60), a.push(), self.wait(60), f.pull(), self.wait(190)
            self.look()
        want = {(t, json.dumps(list(k), separators=(",", ":"))): v[-1] for (t, k), v in self.truth.items() if v[-1]}
        self.wrong = [(h.name, k, h.table().get(k, "")[:6], want.get(k, "")[:6]) for h in (self.a, self.b)
                      for k in set(want) | set(h.table()) if h.table().get(k) != want.get(k)]
        self.left = f.n.unsent(f.c) != ([], []) or bool(f.st["netdb"]["out"]) or (
            f.n is N and hasattr(N, "SENT_SQL") and f.c.execute("SELECT COUNT(*) FROM sync_sent").fetchone()[0])
        return self


def part_random(root, first, seeds, **kw):
    back = {"active": 0, "follower": 0}
    wrong, left, rows = [], [], 0
    for s in range(first, first + seeds):
        w = Random(root, s, **kw).go()
        for k in back:
            back[k] += bool(w.back[k])
        rows += w.v
        if w.wrong:
            wrong.append(s)
        if w.left:
            left.append(s)
        if (w.wrong or w.left or any(w.back.values())) and os.environ.get("QNX_SELFTEST_TELL"):
            print("  seed", s, "back", w.back, "wrong", w.wrong[:4], "left", w.left, flush=True)
        w.a.c.close(), w.b.c.close()
    return back, wrong, left, rows


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dir", required=True)
    ap.add_argument("--seeds", type=int, default=0)
    ap.add_argument("--first", type=int, default=1)
    a = ap.parse_args()
    root = os.path.join(os.path.abspath(a.dir), "records")
    asyncio.set_event_loop(asyncio.new_event_loop())
    for f in () if a.seeds else (part_copies, part_older, part_moment, part_newest, part_delete, part_takeover):
        try:
            f(root)
        except Exception as e:
            step(False, "%s stopped: %s" % (f.__name__, repr(e)[:300]))
    for n, kw, text in ((a.seeds or 40, {}, "two masters"),
                        (a.seeds or 20, {"older": True, "skew": False, "switch": False}, "a master with an older one")):
        back, wrong, left, rows = part_random(root, a.first, n, **kw)
        step(not wrong and not left and not back["follower"] and (kw or not back["active"]),
             "%d random runs of %s (%d changes): no row lost, doubled, kept or put back (put back in %s; wrong at the end: "
             "%s; still waiting: %s)" % (n, text, rows, back, wrong[:9], left[:9]))
    shutil.rmtree(root, ignore_errors=True)
    print("RESULT: %s" % ("PASS" if all(RES) else "FAIL"))
    sys.exit(0 if all(RES) else 1)


if __name__ == "__main__":
    main()
