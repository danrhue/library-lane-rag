#!/usr/bin/env python3
"""fleet_gap_revalidate: close gaps the index now answers on its own."""
import argparse, json, os, sqlite3, urllib.parse, urllib.request

DB = os.environ.get("FLEET_INDEX_DB", os.path.join(os.path.dirname(os.path.abspath(__file__)), "fleet-index.db"))
BASE = os.environ.get("FLEETDEX_BASE", "http://127.0.0.1:8895")

def count_hits(q, limit=5):
    try:
        with urllib.request.urlopen(BASE + "/q?query=" + urllib.parse.quote(q) + "&limit=%d" % limit, timeout=20) as r:
            return json.load(r).get("n", 0)
    except Exception:
        return -1

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--min-results", type=int, default=3)
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    con = sqlite3.connect(DB, timeout=30)
    sql = "SELECT query, hits FROM gaps ORDER BY hits DESC, last_ts DESC"
    if a.limit:
        rows = con.execute(sql + " LIMIT ?", (a.limit,)).fetchall()
    else:
        rows = con.execute(sql).fetchall()
    closed = kept = errs = 0
    for q, hits in rows:
        n = count_hits(q)
        if n < 0:
            errs += 1; continue
        if n >= a.min_results:
            if not a.dry_run:
                con.execute("DELETE FROM gaps WHERE query=?", (q,))
            closed += 1
            print("covered (%d hits, was %dx): %s" % (n, hits, q[:72]))
        else:
            kept += 1
    if not a.dry_run:
        con.commit()
    left = con.execute("SELECT COUNT(*) FROM gaps").fetchone()[0]
    con.close()
    print("---\nclosed=%d kept=%d errors=%d gaps_left=%d%s" % (closed, kept, errs, left, " (dry-run)" if a.dry_run else ""))

if __name__ == "__main__":
    main()
