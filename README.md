# Records exchange

Two nodes hold the same tables. One (the active node) keeps them for good; the other sends it the rows it wrote and
takes copies back. Read TASK.md (what to do) and CONTRACT.md (what is around). Python 3, standard library only.

Run the check: `python3 tools/master_selftest_records.py --dir /tmp/some-new-dir` (about a minute)
