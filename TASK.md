# Task: a delete never removes a row that its sender has not seen

## Fault
`tools/master_netdb.py`, `apply_rows`: for a row, the active node checks whether the incoming state follows on the row it
holds (`verdict`). For a delete it only asks whether the message was handled before; when the relation is not known
(`verdict` gives None) it deletes all the same. A row that the active node wrote meanwhile, and that the sender never
saw, is lost on both nodes without a word. One way to it:

1. node b writes row K and sends it (the message is slow); b deletes K again;
2. node a (active) writes its own row K; then b's first message arrives: a keeps its own, later row;
3. b sends its delete: a's row K is deleted, and the next copy removes it everywhere.

A second one, in `verdict`: a node that changed a row more than 8 times while all its messages but the first were lost, and
then deletes it, sends a `was` that no longer names the row the active node holds. The delete is refused (`h[:16] ==
was[0]`), the row stays at the active node for good, and comes back to the sender.

To see the first: `python3 tools/master_selftest_records.py --dir /tmp/x --seeds 10 --first 2480` (some random runs there also hand
the active role over; run 2485 loses a row with `Random(root, 2485, switch=False)`, no hand-over).

## Wanted
1. A delete is applied only when it follows on the row as the active node holds it now. That is so when
   - the row is one of the states named in the delete's `was`, or
   - the row is still exactly the last state the active node handled from that same sender (`sync_taken`), also when
     `was` no longer names it (it holds 8 states at most, and all messages between may have been lost). This second
     rule holds for an incoming row (not a delete) with a `was` too: it is applied, whatever the times say.
   Otherwise the active node's row stays and the delete counts in `stats["kept_mine"]`.
2. A delete with no `was` (an older node) is applied as today.
3. A refused delete is still noted as handled (`sync_taken`), so the same delete coming again changes nothing and the next
   copy tells the sender: its next `pull` brings the row back there. Nothing stays waiting on either side.
4. Unchanged: a delete whose receipts are all lost still arrives; a delete of a row that is not there is no error; the
   other rows and deletes of the same message are handled; how rows are decided but for the second rule of point 1; the
   message format; the tables. An older node on either side goes on working.

## Success
- New steps in `tools/master_selftest_records.py`, in its style, run by `main()` with the others:
  a. the way above: the active node's row stays, reaches b, and `w.same()` holds. It must fail without your change;
  b. a delete after more than 8 sent states whose messages were all lost, but the first, does arrive;
  c. a delete with no `v` and no `was` is applied;
  d. (no change of `master_netdb.py` is needed for this one, only the step is missing) the look and the write of `pull` are
     one transaction: a row that the active node changed, and that b changes too just before the pull's write
     (`Tx.before`), keeps b's state after that pull. The step must fail when `pull` uses its first look without checking
     that nothing was written since (`cur, base, sent = st`).
- The whole self-test ends with `RESULT: PASS`; its existing steps are not changed.
- Change only `tools/master_netdb.py` and `tools/master_selftest_records.py`. No version change. Standard library only.

## Hand back
The change, the output of the self-test, and one sentence on how you decide that a delete follows on the row.
