"""Stub: the records database, four of its tables (CONTRACT.md)."""
import json, os, sqlite3, time

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS slices (slice TEXT PRIMARY KEY, app TEXT NOT NULL, task TEXT NOT NULL, slice_no INTEGER NOT NULL,
  slicer_run TEXT, state TEXT NOT NULL, state_since INTEGER NOT NULL, round INTEGER, cid TEXT, created INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS bars (slice TEXT NOT NULL, cid TEXT NOT NULL, ts INTEGER NOT NULL, PRIMARY KEY (slice, cid));
CREATE TABLE IF NOT EXISTS flow (item TEXT PRIMARY KEY, kind TEXT NOT NULL, task TEXT, stage TEXT NOT NULL,
  round INTEGER NOT NULL DEFAULT 0, iter INTEGER NOT NULL DEFAULT 1, step INTEGER NOT NULL DEFAULT 1, model TEXT,
  effort TEXT, who TEXT, since INTEGER NOT NULL, seen INTEGER NOT NULL DEFAULT 0, wait TEXT, facts TEXT NOT NULL DEFAULT '{}',
  owner TEXT, tries INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS flow_log (uid TEXT PRIMARY KEY, ts INTEGER NOT NULL, item TEXT NOT NULL, stage TEXT NOT NULL,
  ev TEXT NOT NULL, outcome TEXT, round INTEGER, iter INTEGER, step INTEGER, model TEXT, effort TEXT, who TEXT, src TEXT);
"""


class Bad(Exception):
    """A refused input: printed as {"ok": false, "code", "detail"}, exit code 2."""
    def __init__(self, code, detail=""):
        super().__init__(code)
        self.code, self.detail = code, detail


def now():
    return int(time.time())


def connect(d):
    c = sqlite3.connect(os.path.join(d, "records.sqlite"), timeout=10, isolation_level=None)
    c.execute("PRAGMA journal_mode=WAL")
    c.executescript(SCHEMA)
    if "owner" not in [r[1] for r in c.execute("PRAGMA table_info(slices)")]:
        c.execute("ALTER TABLE slices ADD COLUMN owner TEXT")
    return c


def sync_audit(c, d):
    pass


class tx:
    """One write transaction, taken at once (BEGIN IMMEDIATE): two writers never interleave a read and its write."""
    def __init__(self, c):
        self.c = c
    def __enter__(self):
        self.c.execute("BEGIN IMMEDIATE")
        return self.c
    def __exit__(self, et, ev, tb):
        self.c.execute("COMMIT" if et is None else "ROLLBACK")


def meta_get(c, k, default=None):
    r = c.execute("SELECT v FROM meta WHERE k=?", (k,)).fetchone()
    return r[0] if r else default


def meta_set(c, k, v):
    c.execute("INSERT INTO meta (k, v) VALUES (?, ?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", (k, str(v)))


def seat_of(d):
    try:
        with open(os.path.join(os.path.abspath(d), "master.json")) as f:
            return (json.load(f).get("dr") or {}).get("seat", "")
    except Exception:
        return ""
