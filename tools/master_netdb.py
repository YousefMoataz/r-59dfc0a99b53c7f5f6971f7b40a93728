#!/usr/bin/env python3
"""master_netdb: (coder master 1.8.0, broker 1.6.0) ONE records database for the whole network of masters.

The master in the primary seat (the ACTIVE master) keeps the network's records: it alone writes them for good. Every
other master works from a copy:
  - what it writes itself (its stages, its events, its clients' records) goes to the active master through the
    broker (subject qnx.m.record: the changed rows), and is sent again every 2 minutes until that master's app
    confirms it (the receipt `got`) or a copy taken shows it (1.17.2: at most 8 messages at a time); it keeps them in its copy meanwhile, so its own work reads them at once;
  - every 5 minutes (QNX_NETDB_PULL; 10 before 1.9.0) it takes the active master's records from the private sync repo: rows it has
    not sent yet stay as they are, every other row becomes the active master's. A row that master confirmed is not in
    a copy it wrote before: table sync_sent keeps each state handed over until a copy shows it, or one surely written
    after the receipt shows something later;
  - the active master writes its records into the private sync repo (db/records.json.gz) every 4 minutes (8 before 1.9.0)
    (QNX_NETDB_PUSH), and at once when a master is admitted, elected or taken out, or takes the seat; then every
    other master takes them at once too (the exception to the regular sync).
So a master that takes the seat continues from what it holds: at most 5 minutes of the old active master's last
rows are missing, and every master's unsent rows reach it as soon as the broker passes them.

Nothing to set up: it is on whenever the master has a standby pair or a network (master.json "dr") and the sync repo
works (master_dbsync.configured); QNX_NETDB=0 turns it off (the 1.6 two-way sync then runs as before).

  status        what this master holds: its role for the records, the last copy taken or written, rows not sent yet
  push | pull   now (the service does both by itself)

Every command prints ONE line of JSON."""
import argparse, asyncio, gzip, json, os, secrets, sys, threading, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import master_records as R
from master_synclock import synclock
from qnx_common import Refused, now, read_json

SUBJECT = "qnx.m.record"
SNAP_FILE, SNAP_META = "db/records.json.gz", "db/meta.json"
CHUNK = 60000                                   # bytes of rows in one message (the broker takes 128 KiB)
RETRY = 120
OUT_MAX = 8                        # (1.17.2) messages waiting for a receipt at one time; the other rows wait in the records
GIVE_WAY = 5                       # (1.17.2) sends with no receipt after which a message lets the waiting rows go first
SCAN_EVERY = 30                    # (1.17.2) seconds between two looks for rows to send (it reads every table)
STILL = 3600                       # s after a receipt from which no copy that shows it is waited for any longer (pull)
TAKEN_KEEP = 2 * 86400             # s the copies tell which state of a row they hold
SENT_SQL = ("CREATE TABLE IF NOT EXISTS sync_sent (tbl TEXT NOT NULL, k TEXT NOT NULL, h TEXT NOT NULL, v INTEGER NOT NULL, "
            # h: "" = deleted; the receipt: got on the clock of who, seen on this one
            "id TEXT NOT NULL, got INTEGER, seen INTEGER, who TEXT, PRIMARY KEY (tbl, k, h))",
            "CREATE INDEX IF NOT EXISTS sync_sent_id ON sync_sent (id)",
            "CREATE TABLE IF NOT EXISTS sync_taken (tbl TEXT NOT NULL, k TEXT NOT NULL, who TEXT NOT NULL, v INTEGER NOT NULL, "
            "h TEXT NOT NULL, term INTEGER NOT NULL, ts INTEGER NOT NULL, PRIMARY KEY (tbl, k, who))")
BACKOFF = (120, 240, 480)          # (1.12.1) the pause after 1, 2, 3 or more sends in a row with no answer


def _t(name, default):
    try:
        return float(os.environ.get(name) or default)
    except ValueError:
        return float(default)

PUSH_EVERY = _t("QNX_NETDB_PUSH", 240)          # (1.9.0) the active master writes its records every 4 minutes
PULL_EVERY = _t("QNX_NETDB_PULL", 300)          # (1.9.0) the others take them every 5 minutes


def on(d):
    if os.environ.get("QNX_NETDB", "1") == "0":
        return False
    cfg = read_json(os.path.join(os.path.abspath(d), "master.json")) or {}
    if not isinstance(cfg.get("dr"), dict) or not cfg["dr"].get("seat"):
        return False
    try:
        import master_dbsync
        return master_dbsync.configured(d)
    except Exception:
        return False


def D():
    import master_dbsync
    return master_dbsync


# ---------- the rows this master has not handed to the active master yet ----------
def state(c):
    """(current, base, sent): the rows here, what the network held last, and {(table, key): [(hash, v, got, seen, who)]}: the
    states handed to the active master that no copy has shown yet, the newest last."""
    for x in SENT_SQL:
        c.execute(x)
    sent = {}
    for x in c.execute("SELECT tbl, k, h, v, got, seen, who FROM sync_sent ORDER BY rowid"):
        sent.setdefault(x[:2], []).append(x[2:])
    return D().current(c), D().base(c), sent


def waiting(st):
    """(ups, dels) of state(c): what the active master did not confirm as it is here now."""
    cur, base, sent = st

    def held(key, h):
        return (sent[key][-1][0] == h and sent[key][-1][2] is not None) if key in sent else base.get(key, "") == h
    return ([(t, k, row, h) for (t, k), (h, row) in cur.items() if not held((t, k), h)],
            [key for key in {**base, **sent} if key not in cur and not held(key, "")])


def unsent(c):
    """(ups, dels) of this master's copy that the active master does not hold yet."""
    return waiting(state(c))


def chunks(ups, dels):
    """The rows as messages of at most CHUNK bytes: [{rows: [{t, row}], dels: [{t, k}]}]."""
    out, size = [], CHUNK + 1
    for part, x in [("rows", {"t": t, "row": row}) for t, k, row, h in ups] + [("dels", {"t": t, "k": json.loads(k)}) for t, k in dels]:
        n = len(json.dumps(x, separators=(",", ":"))) + 100      # its number and the states it had before (note_sent)
        if size + n > CHUNK:
            out.append({"rows": [], "dels": []})
            size = 0
        out[-1][part].append(x)
        size += n
    return out


def here(c, t, key):
    """The hash of one row as it is here now, "" when there is none."""
    r = c.execute("SELECT * FROM %s WHERE %s" % (t, " AND ".join("%s=?" % y for y in D().TABLES[t])), key).fetchone()
    return D().row_hash({n: v for n, v in zip(D().cols(c, t), r) if n not in D().LOCAL_COLS}) if r else ""


def apply_rows(c, rows, dels, who="", term=0):
    """The active master takes the rows of another master (who). Each names its number `v` (a later state of the row has a
    higher one: what this master took already, or a later one, is not taken again) and in `was` the states its sender
    had before: it follows on those, whatever the clocks say. A state still held exactly as last handled from that sender
    also follows, even when its `was` has fallen out of the sender's bounded history. Else, and from an older master, the
    later copy of a row wins (as in the 1.6 sync)."""
    dbs = D()
    colsets = {t: set(dbs.cols(c, t)) for t in dbs.TABLES}
    stats = {"applied": 0, "kept_mine": 0, "bad": 0, "deleted": 0}
    for x in SENT_SQL + (dbs.BASE_SQL,):
        c.execute(x)

    def verdict(t, key, h, x):
        """False: taken before, or it says nothing new; True: it follows on what is here; None: not known."""
        k, v, was = json.dumps(key, separators=(",", ":")), x.get("v") or 0, x.get("was") or [None]
        last = c.execute("SELECT v, h FROM sync_taken WHERE tbl=? AND k=? AND who=?", (t, k, who)).fetchone()
        if v and last and v <= last[0]:
            return False
        current = here(c, t, key)
        follows = was[0] is not None and (current[:16] in was or last and current == last[1])
        c.execute("INSERT OR REPLACE INTO sync_taken (tbl, k, who, v, h, term, ts) VALUES (?,?,?,?,?,?,?)",
                  (t, k, who, v, h, term, now()))
        if follows:
            return True
        return False if h[:16] == was[0] else None         # changed there and changed back; changed here meanwhile
    with R.tx(c):
        for r in rows or []:
            t = r.get("t") if isinstance(r, dict) else None
            row = r.get("row") if t in dbs.TABLES else None
            if not isinstance(row, dict) or any(row.get(y) is None for y in dbs.TABLES[t]):
                stats["bad"] += 1
                continue
            v = verdict(t, [row[y] for y in dbs.TABLES[t]], dbs.row_hash(row), r)
            stats["kept_mine" if v is False else dbs.apply_row(c, t, row, colsets[t], v)] += 1
        for x in dels or []:
            t, k = (x.get("t"), x.get("k")) if isinstance(x, dict) else (None, None)
            if t not in dbs.TABLES or not isinstance(k, list) or len(k) != len(dbs.TABLES[t]):
                stats["bad"] += 1
                continue
            v = verdict(t, k, "", x)
            if v is False:
                stats["kept_mine"] += 1
                continue
            # Older senders have no `was`; retain their historical last-writer behavior.
            if not x.get("was") or v is True:
                c.execute("DELETE FROM %s WHERE %s" % (t, " AND ".join("%s=?" % y for y in dbs.TABLES[t])), k)
                c.execute("DELETE FROM sync_base WHERE tbl=? AND k=?", (t, json.dumps(k, separators=(",", ":"))))
                stats["deleted"] += 1          # (no delete of this master's own, should it lose the seat)
            else:
                stats["kept_mine"] += 1
    return stats


def note_sent(c, i, x, check=True):
    """Message i takes these rows to the active master, which may hold them from now on, receipt or not. Each gets its
    number and the states it had before (apply_rows). check: a row that changed here since it was read leaves the
    message (it goes with the next)."""
    dbs = D()
    for y in SENT_SQL + (dbs.BASE_SQL,):
        c.execute(y)
    with R.tx(c):
        if check:
            x["rows"] = [r for r in x["rows"] if here(c, r["t"], [r["row"][y] for y in dbs.TABLES[r["t"]]]) == dbs.row_hash(r["row"])]
            x["dels"] = [y for y in x["dels"] if here(c, y["t"], y["k"]) == ""]
        new = max(int(R.meta_get(c, "netdb_v", "0")) + 1, int(time.time() * 1000))     # grows, and never goes back
        R.meta_set(c, "netdb_v", new)
        for ((t, k), h), y in zip(_states(x).items(), x["rows"] + x["dels"]):
            base = c.execute("SELECT h FROM sync_base WHERE tbl=? AND k=?", (t, k)).fetchone() or ("",)
            was = c.execute("SELECT h, v FROM sync_sent WHERE tbl=? AND k=? ORDER BY rowid", (t, k)).fetchall()
            y["v"] = was[-1][1] if was and was[-1][0] == h else new
            y["was"] = [z[0][:16] for z in [base] + was[-8:]]
            c.execute("INSERT OR REPLACE INTO sync_sent (tbl, k, h, v, id) VALUES (?,?,?,?,?)", (t, k, h, y["v"], i))
    x["noted"] = 1


def mark_held(c, rows, dels, i=None, at=0, who=""):
    """The active master confirmed these rows: they are the network's now (sync_base). i: the message, when it was noted;
    at, who: when that master signed the receipt (its clock), and which one it is. What a copy settled meanwhile is left."""
    dbs = D()
    with R.tx(c):
        if i:
            live = {tuple(r) for r in c.execute("SELECT tbl, k FROM sync_sent WHERE id=?", (i,))}
            rows = [r for r in rows if (r["t"], dbs.key_of(r["t"], r["row"])) in live]
            dels = [x for x in dels if (x["t"], json.dumps(x["k"], separators=(",", ":"))) in live]
            c.execute("UPDATE sync_sent SET got=?, seen=?, who=? WHERE id=?", (at, now(), who, i))
        else:                                    # sent by an earlier version: nothing more is known of these rows
            c.execute(SENT_SQL[0])
            c.executemany("DELETE FROM sync_sent WHERE tbl=? AND k=?", list(_states({"rows": rows, "dels": dels})))
        for r in rows:
            t, row = r["t"], r["row"]
            c.execute("INSERT INTO sync_base (tbl, k, h) VALUES (?,?,?) ON CONFLICT(tbl, k) DO UPDATE SET h=excluded.h",
                      (t, dbs.key_of(t, row), dbs.row_hash(row)))
        for x in dels:
            c.execute("DELETE FROM sync_base WHERE tbl=? AND k=?", (x["t"], json.dumps(x["k"], separators=(",", ":"))))


# ---------- the active master's records in the sync repo ----------
def snapshot(c):
    """The rows of every table, and in _taken which state (number v) of a row of another master is in them, or was before a
    later change: what that master needs to know this copy from an earlier one."""
    dbs = D()
    for x in SENT_SQL:
        c.execute(x)
    c.execute("BEGIN")                           # every table as of one moment
    try:
        cur = sorted(dbs.current(c).items())
        taken = c.execute("SELECT tbl, k, who, v FROM sync_taken WHERE v>0 AND ts>? ORDER BY tbl, k, who",
                          (now() - TAKEN_KEEP,)).fetchall()
    finally:
        c.execute("COMMIT")
    return dict({t: [row for (tt, k), (h, row) in cur if tt == t] for t in dbs.TABLES}, _taken=taken)


def push(d, seat="", term=0):
    """The active master writes the network's records into the sync repo (only when they changed)."""
    dbs = D()
    c = R.connect(d)
    try:
        R.sync_audit(c, d)
    except Exception:
        pass
    snap = snapshot(c)
    body = json.dumps(snap, sort_keys=True, separators=(",", ":")).encode()
    h = __import__("hashlib").sha256(body).hexdigest()
    rd = dbs.need_repo(d)
    dbs.fetch_rebase(rd)
    meta = dbs.show_json(rd, SNAP_META) or {}
    if meta.get("sha256") == h and meta.get("by") == seat:
        # (1.15.4) a commit whose push failed or hung is still only here: it goes now
        if dbs.git(rd, "rev-list", "--count", "origin/%s..HEAD" % dbs.BRANCH, check=False).strip() in ("", "0"):
            return {"ok": True, "pushed": False, "why": "unchanged"}
        dbs.push_git(rd)
        return _pushed(c, dbs, snap, h, int(meta.get("n") or 0))
    n = int(meta.get("n") or 0) + 1
    meta = {"sha256": h, "by": seat, "term": term, "at": now(), "n": n, "taken": 1,
            "rows": sum(len(snap[t]) for t in dbs.TABLES)}
    dbs.commit_files(rd, {SNAP_FILE: gzip.compress(body), SNAP_META: json.dumps(meta).encode()}, [],
                     "records of the network %d (%s)" % (n, seat))      # both or none, and never through the work tree
    dbs.push_git(rd)
    return _pushed(c, dbs, snap, h, n)


def _pushed(c, dbs, snap, h, n):
    for x in SENT_SQL:
        c.execute(x)
    new = {(t, dbs.key_of(t, row)): dbs.row_hash(row) for t in dbs.TABLES for row in snap[t]}
    with R.tx(c):                                # everything here is the network's now (only what changed is written)
        old = dbs.base(c)
        c.executemany("DELETE FROM sync_base WHERE tbl=? AND k=?", [key for key in old if key not in new])
        c.executemany("INSERT OR REPLACE INTO sync_base (tbl, k, h) VALUES (?,?,?)",
                      [key + (x,) for key, x in new.items() if old.get(key) != x])
        c.execute("DELETE FROM sync_sent")
        c.execute("DELETE FROM sync_taken WHERE ts<=?", (now() - TAKEN_KEEP,))
        # what was taken from another master after the copy was read is no change of this one (should it lose the seat)
        told = {tuple(x[:3]): x[3] for x in snap["_taken"]}
        for t, k, who, v, x in c.execute("SELECT tbl, k, who, v, h FROM sync_taken WHERE v>0").fetchall():
            if v > told.get((t, k, who), 0):
                c.execute("DELETE FROM sync_base WHERE tbl=? AND k=?", (t, k))
                if x:
                    c.execute("INSERT INTO sync_base (tbl, k, h) VALUES (?,?,?)", (t, k, x))
    R.meta_set(c, "netdb_pushed", n)
    R.meta_set(c, "netdb_taken", str(n))                # its own copy: nothing to take back
    R.meta_set(c, "netdb_sha", h)
    return {"ok": True, "pushed": True, "n": n, "rows": sum(len(snap[t]) for t in dbs.TABLES)}


def pull(d):
    """A master that does not keep the records takes the active master's: its own rows not sent yet stay, and so does a
    confirmed row until a copy shows it, or shows something later. The copy says so itself: `_taken` names the state
    of this master's row that it holds or has moved on from. A row confirmed but in no copy for an hour, or confirmed by
    a master that lost the seat, is handed over again (with its old number: taken once only).
    A copy of an older master has no `_taken`, but its time and that of the receipt are of one clock: the time of a copy
    is noted after its rows were read, and one copy is read after the one before it was written; so the copy that follows
    one later than the receipt holds the row, or something later (or the newest, when no other came for an hour)."""
    dbs = D()
    rd = dbs.need_repo(d)
    dbs.fetch_rebase(rd)
    meta = dbs.show_json(rd, SNAP_META) or {}
    c = R.connect(d)
    if not meta.get("n"):
        return {"ok": True, "taken": False, "why": "no_records_yet"}
    by, term, at, tells = meta.get("by"), meta.get("term"), meta.get("at") or 0, bool(meta.get("taken"))
    p_by, p_at = json.loads(R.meta_get(c, "netdb_prev") or "[null, 0]")
    active = (read_json(os.path.join(os.path.abspath(d), "dr-state.json")) or {}).get("you_active") is True
    same = str(meta.get("n")) == R.meta_get(c, "netdb_taken", "") and meta.get("sha256") == R.meta_get(c, "netdb_sha", "")
    for x in SENT_SQL:
        c.execute(x)

    def again():
        c.execute("UPDATE sync_sent SET got=NULL WHERE got IS NOT NULL AND (who<>? OR seen<=?)", (by, now() - STILL))
    if same:
        if tells:
            again()
        if tells or not c.execute("SELECT 1 FROM sync_sent WHERE who=? AND seen<=? LIMIT 1", (by, now() - STILL)).fetchone():
            return {"ok": True, "taken": False, "why": "unchanged", "n": meta["n"]}
    snap = json.loads(gzip.decompress(dbs.show(rd, SNAP_FILE)))
    theirs = {(t, dbs.key_of(t, row)): (dbs.row_hash(row), row) for t in dbs.TABLES for row in snap.get(t) or []}
    colsets = {t: set(dbs.cols(c, t)) for t in dbs.TABLES}
    stats = {"replaced": 0, "kept_mine": 0, "removed": 0}
    def version():                               # it changes when another connection writes
        return c.execute("PRAGMA data_version").fetchone()[0]
    ver, st = version(), state(c)                # seconds on a slow disk: nobody waits for it
    with R.tx(c):                                # the look at this master's rows and the write are one transaction
        cur, base, sent = st if version() == ver else state(c)
        # a takeover: what this master took as the active one is later than the last copy of the one before it
        c.execute("DELETE FROM sync_taken WHERE term<=? OR ?", (term or 0, not active))
        taken = {tuple(r) for r in c.execute("SELECT DISTINCT tbl, k FROM sync_taken")}
        me, shown = R.seat_of(d), {}
        for t, k, who, v in snap.get("_taken") or []:
            if who == me:
                shown[(t, k)] = v
            else:                                # it holds for this master's records too, should it take the seat
                c.execute("INSERT OR IGNORE INTO sync_taken (tbl, k, who, v, h, term, ts) VALUES (?,?,?,?,'',?,?)",
                          (t, k, who, v, term or 0, now()))
        for key in set(cur) | set(theirs) | set(base) | set(sent):
            t, k = key
            if t not in snap or key in taken:    # not in snap: a table the active master's version does not know
                continue
            (new, row), here = theirs.get(key, ("", None)), cur.get(key, ("",))[0]
            hold, held = here != base.get(key, ""), new
            if key in sent:
                h, v, got, seen, who = sent[key][-1]
                older = [x[0] for x in sent[key][:-1]]
                if tells:
                    after, moved = shown.get(key, 0) >= v, False
                else:
                    moved = got is not None and by != who         # another master took the seat: it may not have it
                    after = got is not None and not moved and (now() - seen >= STILL or not same and p_by == who and p_at > got)
                if not (after or moved or (new == h and not older)):
                    stats["kept_mine"] += here != new             # not confirmed, or a copy from before it came there
                    continue
                c.execute("DELETE FROM sync_sent WHERE tbl=? AND k=?", key)
                # (an older master) not held there, or older than what was confirmed: this master's row is handed over again
                hold = here != h or new != h and (moved or not tells and new and new in older)
                if hold and here != new and new not in [h] + older:
                    held = "!" + new             # this master's row was not made from that one
            if hold and here != new:
                stats["kept_mine"] += 1
                if key not in sent:              # sync_base stays what this master's change was made from
                    continue
            elif here != new:
                where = " AND ".join("%s=?" % x for x in dbs.TABLES[t])
                kv = json.loads(k)
                # (1.17.6) a row held here keeps its local number: what was read up to a number stays read
                old = c.execute("SELECT rowid FROM %s WHERE %s" % (t, where), kv).fetchone()
                c.execute("DELETE FROM %s WHERE %s" % (t, where), kv)
                if new:
                    row2 = {x: v for x, v in row.items() if x in colsets[t]}
                    if old:
                        row2["rowid"] = old[0]
                    names = list(row2)
                    c.execute("INSERT INTO %s (%s) VALUES (%s)" % (t, ", ".join(names), ", ".join("?" * len(names))),
                              [row2[x] for x in names])
                stats["replaced" if new else "removed"] += 1
            if not held:
                c.execute("DELETE FROM sync_base WHERE tbl=? AND k=?", key)
            elif base.get(key) != held:
                c.execute("INSERT OR REPLACE INTO sync_base (tbl, k, h) VALUES (?,?,?)", key + (held,))
        for x, v in (("netdb_taken", meta["n"]), ("netdb_sha", meta.get("sha256") or ""), ("netdb_taken_at", now()),
                     ("netdb_prev", json.dumps([by, at]))):
            R.meta_set(c, x, v)
        if tells:
            again()
    return dict(stats, ok=True, taken=True, n=meta["n"], by=by)


# ---------- the service's part ----------
def _bg(svc, fn, what):
    """git is slow: in a thread, one at a time, under the sync repo's lock (the tools take it too).
    (1.15.4) While one still runs (a slow or hung git) no other is started: None, and the next round asks again."""
    job = getattr(svc, "netdb_job", None)
    if job and job.is_alive():
        return None
    def run():
        with synclock(svc.m.dir):
            try:
                out = fn()
                if out.get("pushed") or out.get("taken"):
                    svc.log("netdb %s:" % what, json.dumps(out, sort_keys=True)[:300])
            except Exception as e:
                svc.log("netdb %s failed: %s" % (what, getattr(e, "code", type(e).__name__)))
    t = svc.netdb_job = threading.Thread(target=run, daemon=True)
    t.start()
    return t


def active(svc):
    return not svc.dr or not svc.m.follower()


def _away(svc):
    """(1.17.2) The broker has not heard the active master for 2 minutes: the rows wait (all of them stay in the
    records), nothing is sent again and again to nobody."""
    import master_service
    ds = svc.m.dr_state()
    return bool(ds.get("active")) and master_service.away(svc, ds["active"])


async def tick(svc):
    """Every round of the service: the active master writes its records every PUSH_EVERY s; another master takes them
    every PULL_EVERY s and hands the active master the rows it wrote (and again every 2 minutes until confirmed)."""
    if not on(svc.m.dir) or not svc.dr or not svc.dr.confirmed:
        return
    st = svc.st.setdefault("netdb", {"push_last": 0, "pull_last": 0, "out": {}})
    t = time.time()
    seat, term = svc.m.dr().get("seat", ""), svc.m.dr_state().get("term") or 0
    if active(svc):
        if t - st.get("push_last", 0) >= PUSH_EVERY:
            if _bg(svc, lambda: push(svc.m.dir, seat, term), "push"):
                st["push_last"] = t
        if st.get("out"):                         # (1.17.2) its rows are in its own records, which are the network's now
            st["out"].clear()
            svc.save()
        return
    if t - st.get("pull_last", 0) >= PULL_EVERY:
        if _bg(svc, lambda: pull(svc.m.dir), "pull"):
            st["pull_last"] = t
    if time.monotonic() - getattr(svc, "netdb_scan", -1e9) >= SCAN_EVERY and not _away(svc):
        svc.netdb_scan = time.monotonic()
        await send_rows(svc, st)


def _states(x):
    """{(table, key): hash} of one message's rows, "" for its deletes."""
    out = {(r["t"], D().key_of(r["t"], r["row"])): D().row_hash(r["row"]) for r in x["rows"]}
    out.update({(y["t"], json.dumps(y["k"], separators=(",", ":"))): "" for y in x["dels"]})
    return out


def look(d, old):
    """(ups, dels) of the records now; its own connection: it runs in a thread. old: messages an earlier version sent,
    noted first."""
    c = R.connect(d)
    try:
        try:
            R.sync_audit(c, d)
        except Exception:
            pass
        for i, x in old:
            note_sent(c, i, x, check=False)
        for x in SENT_SQL + (D().BASE_SQL,):
            c.execute(x)
        c.execute("BEGIN")                       # all of it as of one moment
        return unsent(c)
    finally:
        c.close()


def _note(d, msgs):
    c = R.connect(d)
    try:
        for i, x in msgs.items():
            note_sent(c, i, x)
    finally:
        c.close()


async def send_rows(svc, st):
    """Hand the active master the rows this master wrote; each message waits for its receipt (got).
    (1.12.1) A broker that does not answer ends the batch at the first no_answer and nothing is sent for 2, then 4,
    then 8 minutes; the message keeps its place and goes first the next time.
    (1.17.2) At most OUT_MAX messages wait for a receipt; the other rows wait in the records (unsent) and follow as
    receipts come: nothing is dropped. A message whose rows a pull already brought leaves the queue. A message with no
    receipt after GIVE_WAY sends lets the waiting rows go first; its own rows stay unsent and come again.
    A row that changed leaves a message that is to be sent again: it goes as it is now with a new message (an id is taken
    once only); by the row's number the active master knows a late copy of the first one for older."""
    if time.time() < st.get("hold", 0):
        return
    out = st.setdefault("out", {})
    before, loop = dict(out), asyncio.get_event_loop()
    # every table is read and hashed: seconds on a slow disk, so in a thread; the service goes on (lease, events)
    ups, dels = await loop.run_in_executor(None, look, svc.m.dir, [(i, x) for i, x in out.items() if not x.get("noted")])
    t, changed = time.time(), False
    done = set().union(*[_states(before[i]) for i in before if i not in out])     # confirmed while we looked: next time
    ups, dels = [u for u in ups if (u[0], u[1]) not in done], [k for k in dels if tuple(k) not in done]
    want = {(u[0], u[1]): u[3] for u in ups}
    want.update({tuple(k): "" for k in dels})
    late = svc.netdb_late = {k: v for k, v in (getattr(svc, "netdb_late", None) or {}).items() if k in want}
    for i, x in list(out.items()):
        if t - x.get("sent", 0) >= RETRY:              # to be sent again: what changed or is held by now leaves it
            rows, gone = x["rows"], x["dels"]
            x["rows"] = [r for r in rows if want.get((r["t"], D().key_of(r["t"], r["row"]))) == D().row_hash(r["row"])]
            x["dels"] = [y for y in gone if want.get((y["t"], json.dumps(y["k"], separators=(",", ":")))) == ""]
            changed = changed or (rows, gone) != (x["rows"], x["dels"])
        if t - x["at"] > 7 * 86400 or not any(k in want for k in _states(x)):
            out.pop(i)
            changed = True
    for i in sorted(out, key=lambda i: out[i]["at"])[OUT_MAX:]:       # a queue from before the limit: back to the records
        out.pop(i)
        changed = True

    def fresh():                                       # the rows in no message yet, as messages
        waiting = set().union(*[_states(x) for x in out.values()])
        return chunks(sorted([u for u in ups if (u[0], u[1]) not in waiting], key=lambda u: late.get((u[0], u[1]), 0)),
                      [k for k in dels if tuple(k) not in waiting])
    new = fresh()
    if len(new) > OUT_MAX - len(out):
        for i in [i for i, x in out.items() if x.get("n", 0) >= GIVE_WAY and t - x.get("sent", 0) >= RETRY]:
            late.update({k: t for k in _states(out.pop(i))})
            changed = True
        new = fresh()
    room = max(0, OUT_MAX - len(out))
    svc.netdb_more = len(new) > room
    msgs = {"r-" + secrets.token_hex(6): {"rows": ch["rows"], "dels": ch["dels"], "at": t, "sent": 0} for ch in new[:room]}
    if msgs:
        await loop.run_in_executor(None, _note, svc.m.dir, msgs)
    for i, x in msgs.items():
        if x["rows"] or x["dels"]:
            out[i], changed = x, True
    for i, x in sorted(out.items(), key=lambda kv: kv[1]["at"]):
        if i not in out or t - x.get("sent", 0) < RETRY:      # its receipt came meanwhile, or sent a moment ago
            continue
        r = (await svc.m.send(svc.nc, SUBJECT, "record", {"type": "rows", "id": i, "rows": x["rows"], "dels": x["dels"]}))[1]
        changed = True
        if r.get("code") == "no_answer":            # not marked sent: it stays first in line
            st["fails"] = st.get("fails", 0) + 1
            wait = BACKOFF[min(st["fails"], len(BACKOFF)) - 1]
            st["hold"] = time.time() + wait
            svc.log("netdb rows %s: no answer from the broker (%s): the batch stops, sent again in %d minutes" % (
                i, r.get("detail") or "no_answer", wait // 60))
            break
        x["sent"], x["n"] = t, x.get("n", 0) + 1
        if r.get("ok"):
            st["fails"] = st["hold"] = 0
        else:
            svc.log("netdb rows %s not taken by the broker (%s): sent again in 2 minutes" % (i, r.get("code")))
    if changed:
        svc.save()


async def on_record(svc, b):
    """The event `record`: rows for the active master (it takes them and confirms), or a receipt for the master that
    sent them (its rows are the network's now)."""
    from qnx_common import open_env
    from master_lib import MASTER_IDS
    if not isinstance(b, dict) or b.get("from") not in MASTER_IDS or b["from"] == svc.m.dr().get("seat"):
        return
    pub = svc.m.masters().get(b["from"]) or (svc.m.dr() or {}).get("peer_public_key")
    try:
        d = open_env(b.get("env"), pub, kind="record", cid="master" if b["from"] == "primary" else b["from"])
    except Refused as r:
        return svc.log("netdb record refused", r.code)
    st = svc.st.setdefault("netdb", {"push_last": 0, "pull_last": 0, "out": {}})
    if d.get("type") == "got":
        x = st.setdefault("out", {}).pop(d.get("id"), None)
        if x:
            mark_held(R.connect(svc.m.dir), x["rows"], x["dels"], d["id"] if x.get("noted") else None, b["env"]["issued_at"],
                      b["from"])
            st["pull_last"] = min(st.get("pull_last", 0), time.time() - PULL_EVERY + 90)   # the rest of the network soon
            if not st["out"] and getattr(svc, "netdb_more", False):
                svc.netdb_scan = -1e9                    # (1.17.2) more rows wait: they go at the next round
            svc.save()
        return
    if d.get("type") != "rows" or not active(svc):
        return
    seen = st.setdefault("taken", {})
    if d["id"] not in seen:
        stats = apply_rows(R.connect(svc.m.dir), d.get("rows"), d.get("dels"), b["from"],
                           svc.m.dr_state().get("term") or 0)
        seen[d["id"]] = time.time()
        for k in [k for k, v in seen.items() if time.time() - v > 7 * 86400]:
            seen.pop(k, None)
        svc.m.audit("netdb.rows", {"id": d["id"], "from": b["from"], "stats": stats})
        st["push_last"] = min(st.get("push_last", 0), time.time() - PUSH_EVERY + 60)   # every master sees them soon
        svc.save()
    await svc.m.send(svc.nc, SUBJECT, "record", {"type": "got", "id": d["id"]},
                     via=getattr(svc, "evt_broker", None))     # (1.15.0) back through the broker the rows came by


def sync_now(svc):
    """An election, a master in or out, or a new active master: the records go over now, not at the next round."""
    st = svc.st.setdefault("netdb", {"push_last": 0, "pull_last": 0, "out": {}})
    st["push_last"] = st["pull_last"] = st["fails"] = st["hold"] = 0
    for x in st.setdefault("out", {}).values():
        x["sent"] = 0
    svc.netdb_scan = -1e9


def status(d):
    c = R.connect(d)
    ups, dels = unsent(c)
    st = (read_json(os.path.join(os.path.abspath(d), "service-state.json")) or {}).get("netdb") or {}
    return {"ok": True, "on": on(d), "rows_not_held_by_the_active_master": len(ups) + len(dels),
            "messages_waiting_for_receipt": len(st.get("out") or {}),
            "pushed": int(R.meta_get(c, "netdb_pushed", "0") or 0), "taken": R.meta_get(c, "netdb_taken", ""),
            "taken_at": R.meta_get(c, "netdb_taken_at", "")}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", choices=["status", "push", "pull"])
    ap.add_argument("--dir", default=os.environ.get("QNX_MASTER_DIR", ""))
    a = ap.parse_args()
    try:
        if not a.dir:
            raise Refused("no_master_dir", "--dir or QNX_MASTER_DIR")
        if a.cmd == "status":
            out = status(a.dir)
        else:
            with synclock(a.dir):
                cfg = read_json(os.path.join(os.path.abspath(a.dir), "master.json")) or {}
                st = read_json(os.path.join(os.path.abspath(a.dir), "dr-state.json")) or {}
                if a.cmd == "push":
                    if st.get("you_active") is not True:
                        raise Refused("not_active", "only the active master writes the network's records")
                    out = push(a.dir, (cfg.get("dr") or {}).get("seat", ""), st.get("term") or 0)
                else:
                    out = pull(a.dir)
        print(json.dumps(out, sort_keys=True))
    except Refused as r:
        print(json.dumps({"ok": False, "code": r.code, "detail": r.detail}))
        sys.exit(2)


if __name__ == "__main__":
    main()
