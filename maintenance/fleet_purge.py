#!/usr/bin/env python3
"""fleet_purge: research-grade junk-page pipeline.

Three stages, in order (each page can exit early):
  1. AUDIT    - quality audit (structural + Gopher linguistic rules).
                Pages scoring below --threshold advance.
  2. RE-EXTRACT - flagged pages are re-fetched and re-extracted with
                trafilatura (benchmark-leading main-content extraction).
                If the fresh extraction passes the Gopher rules, the page
                was an EXTRACTION failure, not junk: the improved body is
                written back (chunks rebuilt) and the page is KEPT.
  3. PURGE    - pages still failing >= --min-gopher Gopher rules AFTER
                re-extraction (or unrecoverable) are deleted via the
                server's /admin/delete, then satellite rows (chunks,
                code_chunks, usage, lineage, vec embeddings) are cleaned.

Safety:
  - --apply required for any write/purge; default is dry-run.
  - Automatic DB backup before --apply purge runs.
  - Per-host politeness pause between fetches.

Usage:
  fleet_purge.py                     # dry-run, report only
  fleet_purge.py --apply             # re-extract + purge qualified pages
  fleet_purge.py --threshold 0.50 --min-gopher 2
"""

import argparse
import importlib.util
import json
import os
import shutil
import signal
import sqlite3
import sys
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(HERE, "fleet-index.db")
SERVER = "http://127.0.0.1:8895"
UA = ("Mozilla/5.0 (X11; Linux x86_64) rv:150.0 Gecko/20100101 Firefox/150.0")

spec = importlib.util.spec_from_file_location("qa", os.path.join(HERE, "fleet_quality_audit.py"))
qa = importlib.util.module_from_spec(spec)
spec.loader.exec_module(qa)

spec2 = importlib.util.spec_from_file_location("fi", os.path.join(HERE, "fleet-index.py"))
fi = importlib.util.module_from_spec(spec2)
spec2.loader.exec_module(fi)

try:
    import trafilatura
except ImportError:
    trafilatura = None


def fetch_html(url, timeout=20):
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    signal.alarm(timeout)
    try:
        return urllib.request.urlopen(req, timeout=timeout).read().decode("utf-8", "replace")
    finally:
        signal.alarm(0)


signal.signal(signal.SIGALRM, lambda s, f: (_ for _ in ()).throw(TimeoutError("fetch timeout")))


def audit_pass(con, threshold):
    pages = con.execute("SELECT url, title, source, body FROM pages "
                        "WHERE url LIKE 'http%'").fetchall()
    votes = dict(con.execute("SELECT url, COUNT(*) FROM usage GROUP BY url").fetchall())
    surfaced = dict(con.execute(
        "SELECT url, COUNT(*) FROM usage WHERE source='recall' GROUP BY url").fetchall())
    flagged = []
    for url, title, source, body in pages:
        s, reasons = qa.score_page(url, title, body, votes.get(url, 0), surfaced.get(url, 0))
        gf = len(qa.gopher_rules(body or ""))
        if s < threshold:
            flagged.append({"url": url, "title": (title or "")[:80], "source": source,
                            "score": round(s, 2), "gopher_fails": gf,
                            "len": len(body or ""), "reasons": reasons[:5]})
    flagged.sort(key=lambda r: r["score"])
    return flagged


def reextract_pass(flagged, apply, pause=1.0):
    """Trafilatura re-extraction. Returns (kept, still_junk, unrecoverable)."""
    kept, still_junk, unrecoverable = [], [], []
    for i, item in enumerate(flagged):
        url = item["url"]
        time.sleep(pause)
        try:
            html = fetch_html(url)
        except Exception as e:
            item["reextract"] = "unrecoverable(%s)" % type(e).__name__
            unrecoverable.append(item)
            continue
        if not html or len(html) < 500:
            item["reextract"] = "blocked-or-empty"
            unrecoverable.append(item)
            continue
        if trafilatura is None:
            item["reextract"] = "trafilatura-unavailable"
            still_junk.append(item)
            continue
        try:
            new_body = trafilatura.extract(html, include_comments=False,
                                           include_tables=True, no_fallback=False)
        except Exception as e:
            item["reextract"] = "extract-error(%s)" % type(e).__name__
            still_junk.append(item)
            continue
        gf = qa.gopher_rules(new_body or "")
        item["new_len"] = len(new_body or "")
        item["new_gopher_fails"] = len(gf)
        item["new_gopher"] = gf[:4]
        if len(new_body or "") >= 400 and len(gf) < 2:
            item["reextract"] = "recovered"
            item["_new_body"] = new_body
            kept.append(item)
        else:
            item["reextract"] = "still-junk(gopher=%d)" % len(gf)
            still_junk.append(item)
        print("  reextract %-50s score=%.2f -> %s (gopher %d->%d, len %d->%d)" % (
            url[:50], item["score"], item["reextract"], item["gopher_fails"],
            item.get("new_gopher_fails", -1), item["len"], item.get("new_len", 0)))
    return kept, still_junk, unrecoverable


def writeback(con, item):
    """Write recovered body back: pages + chunks + hash + lineage."""
    url = item["url"]
    new_body = item.pop("_new_body")
    title = item.get("title") or url
    fi._store(con, url, item.get("source", "reextract"), title, new_body, {}, "", "")
    print("  writeback OK: %s (%d chars)" % (url[:60], len(new_body)))


def purge_pass(urls):
    """Delete via server API, then clean satellite rows."""
    ok = fail = 0
    for u in urls:
        try:
            body = json.dumps({"url": u}).encode()
            r = urllib.request.urlopen(urllib.request.Request(
                SERVER + "/admin/delete", data=body,
                headers={"Content-Type": "application/json"}), timeout=20)
            d = json.loads(r.read())
            if d.get("ok"):
                ok += 1
            else:
                fail += 1
                print("  purge not-ok: %s %s" % (u[:60], d))
        except Exception as e:
            fail += 1
            print("  purge ERR: %s %s" % (u[:60], str(e)[:80]))
    # satellite cleanup (orphans by url)
    if urls:
        con = sqlite3.connect(DB, timeout=30)
        con.execute("PRAGMA busy_timeout=30000")
        ph = ",".join("?" * len(urls))
        for t in ("chunks", "code_chunks", "usage", "lineage"):
            try:
                con.execute("DELETE FROM %s WHERE url IN (%s)" % (t, ph), urls)
            except Exception:
                pass
        con.commit()
        # vec orphans via rowid alignment (needs sqlite-vec)
        try:
            import sqlite_vec
            con.enable_load_extension(True)
            con.load_extension(sqlite_vec.loadable_path())
            con.execute("DELETE FROM vec_chunks WHERE chunk_rowid NOT IN "
                        "(SELECT rowid FROM chunks)")
            con.execute("DELETE FROM vec_pages WHERE rowid NOT IN "
                        "(SELECT rowid FROM pages)")
            con.commit()
        except Exception as e:
            print("  vec cleanup skipped: %s" % str(e)[:60])
        con.close()
    return ok, fail


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--threshold", type=float, default=0.50)
    ap.add_argument("--min-gopher", type=int, default=2,
                    help="min Gopher rule failures (post re-extraction) to purge")
    ap.add_argument("--apply", action="store_true",
                    help="actually re-extract-writeback and purge (default dry-run)")
    ap.add_argument("--pause", type=float, default=1.0)
    args = ap.parse_args()

    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    flagged = audit_pass(con, args.threshold)
    con.close()
    print("audit: %d pages flagged below %.2f" % (len(flagged), args.threshold))
    for item in flagged[:25]:
        print("  %.2f gopher=%d %6d  %-50s %s" % (
            item["score"], item["gopher_fails"], item["len"],
            item["url"][:50], ",".join(r.split("(")[0] for r in item["reasons"][:3])))

    if not args.apply:
        print("\nDRY RUN: pass --apply to re-extract flagged pages and purge "
              "those still failing >=%d Gopher rules after re-extraction."
              % args.min_gopher)
        json.dump(flagged, open(os.path.join(HERE, "purge-candidates.json"), "w"), indent=1)
        return

    # backup before any writes
    bak = DB + ".bak-pre-purge2-" + time.strftime("%Y%m%d%H%M%S")
    shutil.copy2(DB, bak)
    print("backup: %s" % bak)

    kept, still_junk, unrecoverable = reextract_pass(flagged, args.apply, args.pause)

    # purge candidates: still-junk pages failing >= min-gopher rules
    # (original audit gopher fails OR post-reextract gopher fails)
    purge_urls = []
    for item in still_junk:
        eff = max(item["gopher_fails"], item.get("new_gopher_fails", 0))
        if eff >= args.min_gopher:
            purge_urls.append(item["url"])
    # unrecoverable short pages with high gopher fails also qualify
    for item in unrecoverable:
        if item["gopher_fails"] >= args.min_gopher:
            purge_urls.append(item["url"])

    print("\nstage summary: recovered=%d still-junk=%d unrecoverable=%d purge-qualified=%d"
          % (len(kept), len(still_junk), len(unrecoverable), len(purge_urls)))

    con = sqlite3.connect(DB, timeout=30)
    con.execute("PRAGMA busy_timeout=30000")
    for item in kept:
        try:
            writeback(con, item)
        except Exception as e:
            print("  writeback FAIL %s: %s" % (item["url"][:60], str(e)[:80]))
    con.commit()
    con.close()

    if purge_urls:
        ok, fail = purge_pass(purge_urls)
        print("purged: %d ok, %d failed" % (ok, fail))

    report = {"threshold": args.threshold, "min_gopher": args.min_gopher,
              "flagged": len(flagged),
              "recovered": [i["url"] for i in kept],
              "purged": purge_urls,
              "unrecoverable": [i["url"] for i in unrecoverable]}
    json.dump(report, open(os.path.join(HERE, "purge-report-last.json"), "w"), indent=1)
    print("report -> purge-report-last.json")


if __name__ == "__main__":
    main()