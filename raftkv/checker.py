"""
Per-key linearizable register history checker (Wing & Gong backtracking).

Outcome classification:
  - "ok"            : HTTP 200 on PUT/DELETE/GET (completed & linearized)
  - "not_found"     : HTTP 404 on GET (completed read of None)
  - "rejected"      : HTTP 409 (not_leader) or HTTP 503 on PUT/DELETE (node_down)
                      -> definitely NOT applied
  - "indeterminate" : HTTP 504 (commit_failed), HTTP 503 on GET (read_index_timeout),
                      client timeout, or connection error
                      -> writes MAY have committed at any point >= start_t (+inf end_t)
                         or not at all; reads returned no value and are ignored.
"""

import math
from dataclasses import dataclass
from typing import Any, Optional


@dataclass(frozen=True)
class OpEvent:
    op: str          # "put" | "delete" | "get"
    key: str
    val: Any         # written value, read value, or None
    start_t: float
    end_t: float
    outcome: str     # "ok" | "not_found" | "rejected" | "indeterminate"


def classify_outcome(op: str, status_code: Optional[int], body: Optional[dict] = None) -> str:
    """Map an HTTP response (or None on timeout/connection error) to a checker outcome."""
    if status_code == 200:
        return "ok"
    if status_code == 404 and op == "get":
        return "not_found"
    if status_code == 409:
        return "rejected"
    if status_code == 503 and op in ("put", "delete"):
        # node_down returns 503 before submit() is ever called.
        if body is None or body.get("error") == "node_down":
            return "rejected"
    # 504 commit_failed, 503 read_index_timeout, client timeout, or connection error.
    return "indeterminate"


def check_key_history(
    events: list[OpEvent],
    max_states: int = 200_000,
) -> tuple[str, Optional[str]]:
    """
    Check per-key linearizability of a finite history.

    Returns:
      ("PASS", None)
      ("FAIL", counterexample_description)
      ("INCONCLUSIVE", reason)  if state-space cap (max_states) is reached.
    """
    required = [e for e in events if e.outcome in ("ok", "not_found")]
    # Indeterminate writes have effective end_t = +inf (may take effect any time >= start_t).
    indet_writes = [
        OpEvent(e.op, e.key, e.val, e.start_t, math.inf, e.outcome)
        for e in events
        if e.outcome == "indeterminate" and e.op in ("put", "delete")
    ]

    all_ops = required + indet_writes
    n_req = len(required)
    n_all = len(all_ops)
    if n_req == 0:
        return "PASS", None

    val_pool: list[Any] = [None]

    def vid(v: Any) -> int:
        for i, existing in enumerate(val_pool):
            if existing == v and type(existing) is type(v):
                return i
        val_pool.append(v)
        return len(val_pool) - 1

    op_vids = [vid(e.val) for e in all_ops]
    full_req_mask = (1 << n_req) - 1
    full_indet_mask = ((1 << n_all) - 1) ^ full_req_mask
    memo: set[tuple[int, int, int]] = set()
    states_explored = 0
    best_depth = 0
    best_fail_info = ""

    def search(req_mask: int, indet_mask: int, cur_vid: int, depth: int) -> Optional[bool]:
        nonlocal states_explored, best_depth, best_fail_info
        if req_mask == 0:
            return True
        state = (req_mask, indet_mask, cur_vid)
        if state in memo:
            return False
        states_explored += 1
        if states_explored > max_states:
            return None  # signal inconclusive

        min_end = min(
            all_ops[i].end_t for i in range(n_req) if (req_mask >> i) & 1
        )

        # Try linearizing a remaining required operation.
        for i in range(n_req):
            if not ((req_mask >> i) & 1):
                continue
            e = all_ops[i]
            if e.start_t > min_end:
                continue
            if e.op == "get":
                if op_vids[i] == cur_vid:
                    res = search(req_mask ^ (1 << i), indet_mask, cur_vid, depth + 1)
                    if res is not False:
                        return res
                elif depth >= best_depth:
                    best_depth = depth
                    best_fail_info = (
                        f"key={e.key} get@{e.start_t:.3f}..{e.end_t:.3f} "
                        f"observed={e.val!r}, register={val_pool[cur_vid]!r}"
                    )
            elif e.op == "put":
                res = search(req_mask ^ (1 << i), indet_mask, op_vids[i], depth + 1)
                if res is not False:
                    return res
            elif e.op == "delete":
                res = search(req_mask ^ (1 << i), indet_mask, 0, depth + 1)
                if res is not False:
                    return res

        # Try linearizing an indeterminate write (effective end_t = +inf,
        # so it only needs start_t <= min_end to precede remaining required ops).
        for j in range(n_req, n_all):
            if not ((indet_mask >> j) & 1):
                continue
            e = all_ops[j]
            if e.start_t > min_end:
                continue
            new_vid = op_vids[j] if e.op == "put" else 0
            res = search(req_mask, indet_mask ^ (1 << j), new_vid, depth + 1)
            if res is not False:
                return res

        memo.add(state)
        return False

    result = search(full_req_mask, full_indet_mask, 0, 0)
    if result is True:
        return "PASS", None
    if result is None:
        return "INCONCLUSIVE", f"exceeded max_states={max_states}"
    return "FAIL", best_fail_info or f"key={events[0].key} non-linearizable history ({n_req} required ops)"
