#!/usr/bin/env python3
"""fleet_gapcloser: scheduled coverage-gap closure for Fleetdex (Tier C).

Picks the most-recurring unanswered queries from the gaps table and runs
the index's own gap-closing pipeline (web search via the fleet aggregator ->
relevance gate -> harvest -> index -> gap row deleted on success).

Design notes:
- Imports the server module the same way corpus-watchdog.py does, reusing
  _close_gaps_job / _gap_search / _db so behavior stays identical to the
  manual /admin/gaps/close path.
- Runs gaps with hits >= --min-hits first (a query asked 3+ times is a real
  coverage hole, not a one-off typo).
- Commits happen inside the server's own _store/_close_one_gap logic; this
  script only orchestrates and logs.
- Cron: hourly, small limit so one run never hammers the aggregator.

Usage: fleet_gapcloser.py [--limit N] [--min-hits H]
"""

import argparse
import importlib.util
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

_spec = importlib.util.spec_from_file_location(
    "fi", os.path.join(HERE, "fleet-index.py"))
fi = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(fi)


def pick_gaps(con, limit, min_hits):
    """Most-recurring gaps first, then most recent. Returns query list."""
    rows = con.execute(
        "SELECT query FROM gaps WHERE hits >= ? "
        "ORDER BY hits DESC, last_ts DESC LIMIT ?",
        (min_hits, limit)).fetchall()
    if not rows:
        # fall back to any gaps if nothing meets the hit bar
        rows = con.execute(
            "SELECT query FROM gaps ORDER BY last_ts DESC LIMIT ?",
            (limit,)).fetchall()
    return [r[0] for r in rows]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=3,
                    help="max gaps to attempt per run (default 3)")
    ap.add_argument("--min-hits", type=int, default=2,
                    help="prefer gaps asked at least this many times")
    ap.add_argument("--mine-aliases", action="store_true",
                    help="also run the learned-alias miner (query-log feedback loop)")
    args = ap.parse_args()

    if args.mine_aliases:
        try:
            n = fi.mine_learned_aliases(min_group_hits=2)
            total = 0
            try:
                _c = fi._db()
                total = _c.execute("SELECT COUNT(*) FROM learned_aliases").fetchone()[0]
                _c.close()
            except Exception:
                pass
            print("%s miner: extracted=%d total_aliases=%d"
                  % (time.strftime("%H:%M:%S"), n, total))
        except Exception as e:
            print("%s miner ERROR: %s" % (time.strftime("%H:%M:%S"), str(e)[:120]))

    con = fi._db()
    queries = pick_gaps(con, args.limit, args.min_hits)
    con.close()
    if not queries:
        print("%s gapcloser: no gaps to close" % time.strftime("%H:%M:%S"))
        return

    total_stored, total_closed = 0, 0
    for gq in queries:
        try:
            stored, removed = fi._close_one_gap(gq)
            total_stored += len(stored)
            if removed:
                total_closed += 1
            print("%s gapcloser: %r -> stored=%d closed=%s"
                  % (time.strftime("%H:%M:%S"), gq[:70], len(stored), removed))
        except Exception as e:
            print("%s gapcloser ERROR %r: %s"
                  % (time.strftime("%H:%M:%S"), gq[:70], str(e)[:120]))

    # remaining gap health
    con = fi._db()
    try:
        n = con.execute("SELECT COUNT(*) FROM gaps").fetchone()[0]
    except Exception:
        n = -1
    con.close()
    print("%s gapcloser done: attempted=%d stored=%d closed=%d gaps_left=%d"
          % (time.strftime("%H:%M:%S"), len(queries), total_stored,
             total_closed, n))


if __name__ == "__main__":
    main()