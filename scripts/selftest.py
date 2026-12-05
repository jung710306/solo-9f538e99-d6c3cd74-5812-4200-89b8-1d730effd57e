#!/usr/bin/env python3
"""End-to-end drill against a running disk-drill service (stdlib only).

Covers the required self-test flow plus the write-number undo path:
  A. submit one write, advance one round, submit another write to the SAME block;
     injected write failure -> block unchanged, requests stay pending, later
     rounds continue and flush them; reads only ever expose persisted data.
  B. idle round merges same-block writes; at most one block per round.
  C. undo under same-round overwrite: only the effective write of the round is
     undone; a same-LBA write merged-over in that round is skipped, while another
     sector merged in the same round keeps its value.
  D. undo acceptance guards (pending same-sector write, non-last write, unknown
     number, undo-of-an-undo) and that a pending write on another sector does
     not block.
  E. undo failure: failed attempt leaves disk image and target receipt untouched,
     undo waits; a same-sector write accepted while the undo is pending is
     deferred to a later round; an undo merges with another sector's pending
     write in one 4 KiB attempt.
  F. replaying the same undo returns the original undo number (idempotent).

Usage: BASE_URL=http://127.0.0.1:8000 python3 scripts/selftest.py
"""
import json
import os
import sys
import urllib.error
import urllib.request

BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8000")

checks = 0
failures = []


def req(method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    r = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(r, timeout=10) as resp:
            raw = resp.read()
            return resp.status, _maybe_json(raw)
    except urllib.error.HTTPError as e:
        return e.code, _maybe_json(e.read())


def _maybe_json(raw):
    if not raw:
        return None
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return raw[:200].decode(errors="replace")


def check(name, cond, detail=""):
    global checks
    checks += 1
    ok = bool(cond)
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + ("" if ok else f"  got: {detail}"))
    if not ok:
        failures.append(name)


def sector_hex(lba):
    status, body = req("GET", f"/sectors/{lba}")
    assert status == 200, f"read sector {lba} failed: {status} {body}"
    return body["data_hex"]


def write(lba, fill):
    return req("POST", "/writes", {"lba": lba, "fill": fill})[1]


def advance(body=None):
    return req("POST", "/rounds/advance", body or {})[1]


def undo(write_id):
    return req("POST", "/undos", {"write_id": write_id})


Z = "00" * 512  # zeroed sector


def scenario_ab():
    # docs are served (the manual self-test entry point)
    status, _ = req("GET", "/docs")
    check("GET /docs serves Swagger UI", status == 200, status)
    status, _ = req("GET", "/openapi.json")
    check("GET /openapi.json", status == 200, status)

    req("POST", "/reset")

    # --- scenario A: submit -> advance -> same-block submit -> fail -> retry
    check("fresh disk: sector 3 reads zeros", sector_hex(3) == Z)

    s, w1 = req("POST", "/writes", {"lba": 3, "fill": "aa"})
    check("write #1 accepted (lba 3, block 0, pending)",
          s == 201 and w1["id"] == 1 and w1["block_no"] == 0 and w1["status"] == "pending"
          and w1["kind"] == "write", (s, w1))

    check("pending write invisible to reads", sector_hex(3) == Z)

    s, r1 = req("POST", "/rounds/advance", {})
    check("round 1: 1 physical attempt on block 0, applied [1]",
          s == 201 and r1["round_no"] == 1 and r1["physical_write_attempts"] == 1
          and r1["block_no"] == 0 and r1["success"] is True and r1["applied_write_ids"] == [1], (s, r1))
    check("after round 1: sector 3 = 0xaa..", sector_hex(3) == "aa" * 512)

    s, w2 = req("POST", "/writes", {"lba": 5, "fill": "bb"})
    check("write #2 accepted, same block 0", s == 201 and w2["id"] == 2 and w2["block_no"] == 0, (s, w2))
    s, w3 = req("POST", "/writes", {"lba": 3, "fill": "cc"})
    check("write #3 accepted, same block 0 (same LBA as #1)", s == 201 and w3["id"] == 3, (s, w3))

    s, r2 = req("POST", "/rounds/advance", {"fail": True})
    check("round 2: injected failure -> attempt recorded, success false, nothing applied",
          s == 201 and r2["physical_write_attempts"] == 1 and r2["fail_injected"] is True
          and r2["success"] is False and r2["applied_write_ids"] == [], (s, r2))
    check("failed round: sector 3 still 0xaa.. (old image)", sector_hex(3) == "aa" * 512)
    check("failed round: sector 5 still zeros", sector_hex(5) == Z)
    s, w2q = req("GET", "/writes/2")
    check("write #2 still pending after failure, no completion round",
          s == 200 and w2q["status"] == "pending" and w2q["applied_round"] is None, (s, w2q))

    s, r3 = req("POST", "/rounds/advance", {})
    check("round 3: retry flushes [2,3] in acceptance order",
          s == 201 and r3["success"] is True and r3["applied_write_ids"] == [2, 3], (s, r3))
    check("sector 3 = 0xcc.. (later accepted write wins)", sector_hex(3) == "cc" * 512)
    check("sector 5 = 0xbb..", sector_hex(5) == "bb" * 512)
    check("sector 4 untouched (other bytes as before)", sector_hex(4) == Z)

    s, w3q = req("GET", "/writes/3")
    check("write #3 completed in round 3 (query by number)",
          s == 200 and w3q["status"] == "applied" and w3q["applied_round"] == 3, (s, w3q))
    check("same-round writes to different LBAs both stay effective",
          req("GET", "/writes/2")[1]["effective"] is True
          and req("GET", "/writes/3")[1]["effective"] is True)

    # --- scenario B: idle round to merge, one block per round
    w4 = write(1, "dd")
    s, r4 = req("POST", "/rounds/advance", {"idle": True})
    check("round 4: idle -> 0 physical attempts",
          s == 201 and r4["physical_write_attempts"] == 0 and r4["success"] is None, (s, r4))
    w5 = write(2, "ee")    # same block 0, arrives during idle
    w6 = write(100, "ff")  # different block 12

    s, r5 = req("POST", "/rounds/advance", {})
    check("round 5: single attempt flushes block 0 writes [4,5]; block 12 waits",
          s == 201 and r5["applied_write_ids"] == [4, 5] and r5["pending_writes_after"] == 1, (s, r5))
    check("sector 1 = 0xdd.., sector 2 = 0xee..",
          sector_hex(1) == "dd" * 512 and sector_hex(2) == "ee" * 512)
    check("sector 100 still zeros (other block not attempted this round)", sector_hex(100) == Z)

    s, r6 = req("POST", "/rounds/advance", {})
    check("round 6: block 12 flushed", s == 201 and r6["block_no"] == 12
          and r6["applied_write_ids"] == [6], (s, r6))
    check("sector 100 = 0xff..", sector_hex(100) == "ff" * 512)

    s, w6q = req("GET", "/writes/6")
    check("write #6 completed in round 6", s == 200 and w6q["applied_round"] == 6, (s, w6q))

    # --- journal: per-round physical write attempt counts
    s, rounds = req("GET", "/rounds")
    attempts = [r["physical_write_attempts"] for r in rounds]
    successes = [r["success"] for r in rounds]
    check("per-round attempts = [1,1,1,0,1,1]", attempts == [1, 1, 1, 0, 1, 1], attempts)
    check("per-round success = [T,F,T,null,T,T]",
          successes == [True, False, True, None, True, True], successes)

    # --- validation / edge cases (must not disturb state)
    s, _ = req("GET", "/writes/999")
    check("unknown write number -> 404", s == 404, s)
    s, _ = req("POST", "/writes", {"lba": 3})
    check("missing payload -> 422", s == 422, s)
    s, _ = req("POST", "/writes", {"lba": 3, "fill": "zz"})
    check("bad hex fill -> 422", s == 422, s)
    s, _ = req("POST", "/writes", {"lba": 3, "fill": "aa", "data_hex": "00" * 512})
    check("both fill and data_hex -> 422", s == 422, s)
    s, _ = req("POST", "/writes", {"lba": 10 ** 6, "fill": "aa"})
    check("lba out of range -> 400", s == 400, s)
    s, _ = req("POST", "/rounds/advance", {"idle": True, "fail": True})
    check("idle+fail combo -> 400", s == 400, s)
    s, _ = req("GET", "/sectors/511")
    check("last sector (511) readable", s == 200, s)
    s, _ = req("GET", "/sectors/512")
    check("sector 512 out of range -> 400", s == 400, s)

    s, st = req("GET", "/state")
    check("final state: round 6, no pending writes, no pending undos",
          s == 200 and st["current_round"] == 6 and st["pending_writes"] == 0
          and st["pending_undos"] == 0, (s, st))


def scenario_c_same_round_overwrite():
    req("POST", "/reset")
    write(3, "aa")
    advance()
    check("C setup: sector 3 = 0xaa..", sector_hex(3) == "aa" * 512)

    w2 = write(3, "cc")   # target: overwrites #1 in this round
    w3 = write(5, "bb")   # same block, other sector, same round
    advance()
    check("C round 2: sector 3 = 0xcc.., sector 5 = 0xbb..",
          sector_hex(3) == "cc" * 512 and sector_hex(5) == "bb" * 512)

    s, u = undo(w2["id"])
    check("C undo of the round's effective write accepted with its own number",
          s == 201 and u["kind"] == "undo" and u["id"] == 4 and u["status"] == "pending"
          and u["target_write_id"] == w2["id"], (s, u))
    check("C undo is not announced as a replay", u["replayed"] is False, u)

    # a same-round sibling (other sector) may be undone too, but later
    s, u2 = undo(w3["id"])
    check("C same-round write to another sector is also undoable", s == 201, (s, u2))

    s, r = req("POST", "/rounds/advance", {})
    check("C one 4 KiB attempt flushes both undos (block 0)",
          s == 201 and r["physical_write_attempts"] == 1 and r["applied_write_ids"] == [4, 5], (s, r))
    check("C sector 3 restored to its pre-round-2 value 0xaa.. (not the 0xaa of #1's own round)",
          sector_hex(3) == "aa" * 512)
    check("C sector 5 restored to its pre-round-2 value (zeros)", sector_hex(5) == Z)

    s, t = req("GET", f"/writes/{w2['id']}")
    check("C target receipt untouched: still applied, undone by #4 in round 3",
          s == 200 and t["status"] == "applied" and t["applied_round"] == 2
          and t["undone_by_undo_id"] == 4 and t["undone_round"] == 3
          and t["effective"] is False, (s, t))

    s, uq = req("GET", "/undos/4")
    check("C undo receipt: applied in round 3, targets #2",
          s == 200 and uq["status"] == "applied" and uq["applied_round"] == 3
          and uq["target_write_id"] == w2["id"], (s, uq))


def scenario_c2_skip_merged_over():
    """The write that was merged-over by a later same-LBA write in the same round
    must not be restorable: it is no longer effective."""
    req("POST", "/reset")
    w1, w2 = write(3, "aa"), write(3, "cc")
    advance()
    check("C2 same-round writes to one LBA: last accepted wins",
          sector_hex(3) == "cc" * 512)
    s, body = undo(w1["id"])
    check("C2 undoing the merged-over write is rejected 409", s == 409, (s, body))
    s, u = undo(w2["id"])
    check("C2 undoing the effective write is accepted", s == 201, (s, u))
    advance()
    check("C2 restore skips the merged-over value: sector 3 = pre-round zeros",
          sector_hex(3) == Z)


def scenario_d_guards():
    req("POST", "/reset")
    w1 = write(3, "aa")
    advance()

    s, body = undo(999)
    check("D unknown write number -> 404", s == 404, (s, body))

    s, body = undo(0)
    check("D write number 0 rejected by validation -> 422", s == 422, (s, body))

    pending = write(3, "dd")
    s, body = undo(w1["id"])
    check("D pending write on the same sector blocks acceptance -> 409", s == 409, (s, body))
    advance()  # flush 0xdd, making #3 the last effective write
    s, body = undo(w1["id"])
    check("D write that is no longer the sector's last effective one -> 409", s == 409, (s, body))
    check("D rejected undo left no request behind", len(req("GET", "/undos")[1]) == 0)

    # same block, different sector pending does NOT block
    req("POST", "/reset")
    a = write(3, "aa")
    advance()
    write(4, "cc")  # same block, different sector, left pending
    s, u = undo(a["id"])
    check("D pending write on another sector does not block the undo", s == 201, (s, u))

    s, body = undo(u["id"])
    check("D undoing an undo -> 400", s == 400, (s, body))

    s, body = req("POST", "/undos", {})
    check("D missing write_id -> 422", s == 422, (s, body))

    s, lst = req("GET", "/writes?kind=undo")
    check("D /writes?kind=undo lists only the undo", s == 200 and len(lst) == 1 and lst[0]["id"] == u["id"])
    s, lst = req("GET", "/writes?kind=write")
    check("D /writes?kind=write excludes the undo", s == 200 and len(lst) == 2)


def scenario_e_failure_and_deferral():
    req("POST", "/reset")
    w1 = write(9, "aa")
    advance()
    s, u = undo(w1["id"])
    check("E undo of sector 9 queued as #2", s == 201 and u["id"] == 2, (s, u))

    # ordinary write to the SAME sector while the undo is pending: accepted,
    # but deferred so the undo lands first
    w3 = write(9, "bb")
    check("E same-sector write accepted while undo pending", w3["status"] == "pending", w3)

    s, r = req("POST", "/rounds/advance", {"fail": True})
    check("E failed round: one attempt, nothing applied, same-sector write deferred",
          s == 201 and r["physical_write_attempts"] == 1 and r["success"] is False
          and r["applied_write_ids"] == [] and r["deferred_write_ids"] == [3], (s, r))
    check("E failed undo: sector 9 unchanged (0xaa..)", sector_hex(9) == "aa" * 512)
    s, uq = req("GET", "/undos/2")
    check("E failed undo stays pending, no completion round",
          s == 200 and uq["status"] == "pending" and uq["applied_round"] is None, (s, uq))
    s, t = req("GET", f"/writes/{w1['id']}")
    check("E target receipt untouched after failed undo (no undone_by)",
          s == 200 and t["undone_by_undo_id"] is None and t["effective"] is True, (s, t))

    s, r = req("POST", "/rounds/advance", {})
    check("E next round lands the undo alone; same-sector write still deferred",
          s == 201 and r["applied_write_ids"] == [2] and r["deferred_write_ids"] == [3], (s, r))
    check("E sector 9 restored to pre-round-1 zeros", sector_hex(9) == Z)

    s, r = req("POST", "/rounds/advance", {})
    check("E the deferred same-sector write lands in a later round",
          s == 201 and r["applied_write_ids"] == [3] and r["deferred_write_ids"] == [], (s, r))
    check("E sector 9 = 0xbb..", sector_hex(9) == "bb" * 512)

    # undo merges with a pending write on ANOTHER sector of its block in one attempt
    req("POST", "/reset")
    a = write(1, "11")
    advance()
    s, u = undo(a["id"])
    b = write(2, "22")  # same block 0, different sector
    s, r = req("POST", "/rounds/advance", {})
    check("E undo merges with another sector's pending write in one attempt",
          s == 201 and r["physical_write_attempts"] == 1
          and r["applied_write_ids"] == [u["id"], b["id"]], (s, r))
    check("E merged undo and write both landed", sector_hex(1) == Z and sector_hex(2) == "22" * 512)

    # explicit block_no pointing at a block whose only pending request is deferred
    req("POST", "/reset")
    a = write(1, "11")
    advance()
    undo(a["id"])
    write(1, "33")  # same sector, deferred behind the undo
    s, body = req("POST", "/rounds/advance", {"block_no": 0})
    check("E block containing only deferred requests still has the undo to flush",
          s == 201 and body["applied_write_ids"] == [2], (s, body))

    # journal: undo rounds still count as normal rounds
    s, rounds = req("GET", "/rounds")
    check("E rounds after reset are numbered from 1, undo counted in journal",
          s == 200 and [r["round_no"] for r in rounds] == [1, 2]
          and [r["physical_write_attempts"] for r in rounds] == [1, 1], (s, rounds))


def scenario_f_idempotent_replay():
    req("POST", "/reset")
    w1 = write(7, "aa")
    advance()
    s, u = undo(w1["id"])
    check("F undo accepted (201)", s == 201 and u["id"] == 2, (s, u))
    before = req("GET", "/state")[1]

    s, again = undo(w1["id"])
    check("F replaying the same undo returns 200 and the original undo number",
          s == 200 and again["id"] == u["id"] and again["replayed"] is True, (s, again))
    after = req("GET", "/state")[1]
    check("F replay created no second request",
          before["pending_writes"] == after["pending_writes"] and len(req("GET", "/undos")[1]) == 1,
          (before, after))

    # replay stays idempotent after the undo has landed
    advance()
    s, again = undo(w1["id"])
    check("F replay after landing still returns the original number",
          s == 200 and again["id"] == u["id"] and again["status"] == "applied"
          and again["replayed"] is True, (s, again))

    # once the undo has landed, undoing again (through a *new* target) works,
    # but replay of the old target never queues anything new
    s, u3 = undo(again["id"])
    check("F undo number itself cannot be a target -> 400", s == 400, (s, u3))


def main():
    scenario_ab()
    scenario_c_same_round_overwrite()
    scenario_c2_skip_merged_over()
    scenario_d_guards()
    scenario_e_failure_and_deferral()
    scenario_f_idempotent_replay()

    print(f"\n{checks - len(failures)}/{checks} checks passed")
    if failures:
        print("FAILED:", ", ".join(failures))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
