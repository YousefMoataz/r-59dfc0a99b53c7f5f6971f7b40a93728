# Contract: what is around master_netdb.py

`tools/master_netdb.py` and `tools/master_selftest_records.py` are real. Every other file under `tools/` is a STUB: do
not change it; the real module has the same names and signatures.

## A message of rows (`send_rows` -> `on_record` -> `apply_rows` at the active node)
`{"type": "rows", "id": "r-<12 hex>", "rows": [{"t", "row", "v", "was"}], "dels": [{"t", "k", "v", "was"}]}`
- `t`: table, one of `master_dbsync.TABLES`; `row`: column -> value; `k`: the list of its key values.
- `v`: number of this state at its sender; a later state of the same row has a higher one.
- `was`: first 16 characters of the hashes of the states the sender had before: `[what the network held last, then up
  to 8 states sent]`, `""` = no row. A base of a row that the sender kept against the network's begins with `!`.
- An OLDER node sends neither `v` nor `was`, and must go on working in both directions.
The receipt is `{"type": "got", "id"}`: the message was handled. It may be lost, and the message then comes again, also in a
new message with a new id. Messages arrive late, twice, or in another order.

## Tables of the exchange (`SENT_SQL`, `BASE_SQL`)
- `sync_taken (tbl, k, who, v, h, term, ts)`, at the active node: the last state `h` (full hash, `""` = deleted), number `v`,
  handled from node `who`. A copy carries `(tbl, k, who, v)` as `_taken`: "this copy holds that state or has moved on".
  By that the sender knows that a copy tells the outcome of what it sent, and takes the copy's row.
- `sync_sent`, `sync_base`, at the sender: states handed over that no copy has shown yet; what the network held last.

## Helpers
| call | gives |
|---|---|
| `master_records.tx(c)` | one write transaction (BEGIN IMMEDIATE) |
| `here(c, t, key)` (master_netdb) | full hash of the row as it is now, `""` when there is none |
| `master_dbsync.row_hash(row)`, `key_of(t, row)` | full hash; the key as JSON text (`sync_*.k`) |
| `master_dbsync.apply_row(c, t, row, colset, sure)` | writes a row: `applied`, `kept_mine` or `bad` |

## The self-test's world
`World` holds node `a` (active) and node `b`. `h.sql(...)` writes, `b.rows_out()` sends, `w.deliver(lose=("primary",))`
delivers and loses the receipts, `a.push()` writes a copy, `b.pull()` takes it, `w.wait(s)` moves the clock,
`w.settle()` lets everything arrive, `w.same()` compares both. A message is sent again only after 120 s. `Tx.before = f`:
f runs just before the next write transaction begins, as another process that writes at that moment.
