"""Stub: the rows of the synced tables (real code), and the shared repo, which the self-test replaces (CONTRACT.md)."""
import hashlib, json, time
import master_records as R

TABLES = {"slices": ("slice",), "bars": ("slice", "cid"), "flow": ("item",), "flow_log": ("uid",)}
LOCAL_COLS = ("id",)
TIME_COLS = ("ts", "state_since", "acked_ts", "decided_ts", "bts", "since")
BASE_SQL = "CREATE TABLE IF NOT EXISTS sync_base (tbl TEXT NOT NULL, k TEXT NOT NULL, h TEXT NOT NULL, PRIMARY KEY (tbl, k))"
BRANCH = "main"
Bad = R.Bad


def configured(d):
    return True


def cols(c, t):
    return [r[1] for r in c.execute("PRAGMA table_info(%s)" % t)]


def row_hash(row):
    return hashlib.sha256(json.dumps(row, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def key_of(t, row):
    return json.dumps([row.get(k) for k in TABLES[t]], separators=(",", ":"))


def current(c):
    out = {}
    for t in TABLES:
        cs = cols(c, t)
        for r in c.execute("SELECT * FROM %s" % t):
            row = {k: v for k, v in zip(cs, r) if k not in LOCAL_COLS}
            if any(row.get(k) is None for k in TABLES[t]):
                continue
            out[(t, key_of(t, row))] = (row_hash(row), row)
    return out


def base(c):
    c.execute(BASE_SQL)
    return {(t, k): h for t, k, h in c.execute("SELECT tbl, k, h FROM sync_base")}


def fresh(row):
    return max([row.get(x) for x in TIME_COLS if isinstance(row.get(x), int)] or [0])


def apply_row(c, t, row, colset, sure=False):
    """Another master's row: the later copy wins, by the rows' times; sure: it is known to be the later one."""
    keys = TABLES[t]
    row = {k: v for k, v in row.items() if k in colset and k not in LOCAL_COLS and
           (v is None or isinstance(v, (int, float, str)))}
    if any(row.get(k) is None for k in keys):
        return "bad"
    k = key_of(t, row)
    h = row_hash(row)
    where = " AND ".join("%s=?" % x for x in keys)
    cs = cols(c, t)
    have = c.execute("SELECT * FROM %s WHERE %s" % (t, where), [row[x] for x in keys]).fetchone()
    if have:
        mine = {x: v for x, v in zip(cs, have) if x not in LOCAL_COLS}
        if row_hash(mine) != h and not sure and fresh(mine) > fresh(row):
            c.execute("INSERT INTO sync_base (tbl, k, h) VALUES (?,?,?) ON CONFLICT(tbl, k) DO UPDATE SET h=excluded.h", (t, k, h))
            return "kept_mine"                     # changed here too, and later: it goes back with the next push
        sets = [x for x in row if x not in keys]
        if sets:
            c.execute("UPDATE %s SET %s WHERE %s" % (t, ", ".join("%s=?" % x for x in sets), where),
                      [row[x] for x in sets] + [row[x] for x in keys])
    else:
        names = list(row)
        c.execute("INSERT INTO %s (%s) VALUES (%s)" % (t, ", ".join(names), ", ".join("?" * len(names))),
                  [row[x] for x in names])
    c.execute("INSERT INTO sync_base (tbl, k, h) VALUES (?,?,?) ON CONFLICT(tbl, k) DO UPDATE SET h=excluded.h", (t, k, h))
    return "applied"
