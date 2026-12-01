# Linearizability Checker (`raftkv/checker.py` & `tools/checker.py`)

## Overview
`tools/checker.py` runs `N` concurrent clients against a live RaftKV cluster (issuing linearizable `PUT`, `DELETE`, and `GET` requests — never `?stale=1`) while a nemesis injects crashes, recoveries, network partitions, and latency. The recorded history is verified per-key by `check_key_history()` in `raftkv/checker.py` using a bounded Wing & Gong backtracking algorithm.

## Outcome Classification
- **`ok`** (`200`): Operation completed and linearized within `[start_t, end_t]`.
- **`not_found`** (`404` on `GET`): Completed read observing `None` within `[start_t, end_t]`.
- **`rejected`** (`409 not_leader`, `503 node_down` on `PUT`/`DELETE`): Definitely **not** applied.
- **`indeterminate`** (`504 commit_failed`, `503 read_index_timeout`, client timeout, connection error):
  - Indeterminate reads returned no value and are ignored.
  - Indeterminate writes have effective response time `+infinity` (`end_t = math.inf`): they may take effect at any time `>= start_t` or not at all, never partially.

## Search Bounds
`check_key_history(events, max_states=200_000)` bounds the backtracking state space. If `max_states` is exceeded, it returns `("INCONCLUSIVE", reason)` rather than hanging. `tools/checker.py` rotates key epochs every ~15s so individual key histories stay compact and exact.

## What This Proves
- **Per-key linearizable register consistency** over the observed finite execution:
  - Every acknowledged write (`200`) is durable and visible to subsequent reads until overwritten/deleted.
  - Every read sees a valid register state consistent with real-time ordering and at most one linearization point per indeterminate write.

## What This Does NOT Prove
- **No multi-key transactions / cross-key causality:** Keys are checked independently.
- **Not a formal proof of the implementation:** Only checks the finite recorded history under the injected faults, not all possible schedules (unlike an exhaustive model checker or full multi-key Jepsen/Knossos analysis).
