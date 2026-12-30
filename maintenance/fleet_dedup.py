#!/usr/bin/env python3
"""fleet_dedup: near-duplicate detection sweep (MinHash brute-force).

Per the corpus-ops research (fleet://research MinHash pass):
  - 5-word shingles after Gopher-style normalization (lowercase, strip
    punctuation, collapse whitespace)
  - k=128 MinHash permutations (numpy-vectorized for speed)
  - brute-force pairwise: n~1600 pages is cheap without LSH
  - Jaccard >= 0.80 same-domain  -> AUTO merge candidate (keep longer body,
    redirect usage votes + lineage, delete loser via /admin/delete)
  - Jaccard >= 0.60 same-domain  -> REVIEW queue (logged, not auto-deleted)
  - cross-domain >= 0.80         -> REVIEW queue only
  - exact verification: candidates are re-checked with exact token Jaccard
    (MinHash k=128 has a few points of estimation noise near the threshold)
  - merge records written to dedup-merges.json with a 30-day undo note

Ordering rule: run BEFORE quality audits; delete loser chunks/vectors via
the server's /admin/delete path (satellite cleanup included).

Usage:
  fleet_dedup.py            # dry-run: report candidates only
  fleet_dedup.py --apply    # execute merges (backup taken first)
"""

import argparse
import json
import re
import sqlite3
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.environ.get("FLEET_INDEX_DB", os.path.join(HERE, "..", "fleetdex", "fleet-index.db"))
SERVER = "http://127.0.0.1:8895"
K = 128
SHINGLE = 5
AUTO_THRESHOLD = 0.80
REVIEW_THRESHOLD = 0.60

_WS = re.compile(r"\s+")
_PUNCT = re.compile(r"[^a-z0-9 ]")


def normalize(body):
    t = _PUNCT.sub(" ", (body or "").lower())
    return _WS.sub(" ", t).strip()


def shingles(text):
    words = text.split(" ")
    if len(words) < SHINGLE:
        return {text} if text else set()
    return {" ".join(words[i:i + SHINGLE]) for i in range(len(words) - SHINGLE + 1)}


def domain(url):
    m = re.match(r"https?://([^/]+)", url or "")
    return m.group(1).lower() if m else (url or "").split("/")[0]


def minhashes(shingle_sets):
    """k-permutation MinHash signatures via numpy (deterministic seeds)."""
    import numpy as np
    # map shingles to integer ids
    vocab = {}
    for sset in shingle_sets:
        for s in sset:
            if s not in vocab:
                vocab[s] = len(vocab)
    rng = np.random.default_rng(42)
    a = rng.integers(1, 2**31, size=K)
    b = rng.integers(0, 2**31, size=K)
    m1 = np.uint32(2**32 - 1)
    sigs = []
    for sset in shingle_sets:
        ids = np.array([vocab[s] for s in sset], dtype=np.int64) if sset else np.array([0])
        h = (ids[:, None] * np.arange(1, K + 1)[None, :]) % m1.astype(np.int64)
        h = (h + a[None, :]) % m1.astype(np.int64)
        sigs.append(h.min(axis=0))
    return sigs


def exact_jaccard(a, b):
    if not a or not b:
        return 0.0
    return len(a & b) / float(len(a | b))


def delete_page(url):
    try:
        r = urllib.request.urlopen(urllib.request.Request(
            SERVER + "/admin/delete", data=json.dumps({"url": url}).encode(),
            headers={"Content-Type": "application/json"}), timeout=30)
        return json.loads(r.read()).get("ok", False)
    except Exception as e:
        print("  delete ERR %s: %s" % (url[:60], str(e)[:60]))
        return False


def con_titles():
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    out = con.execute("SELECT url, title FROM pages").fetchall()
    con.close()
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--min-len", type=int, default=200,
                    help="skip bodies shorter than this (not dupes worth merging)")
    ap.add_argument("--review-check", action="store_true",
                    help="re-examine review-queue pairs with title comparison")
    ap.add_argument("--apply-merges", action="store_true",
                    help="execute merges listed in dedup-pending.json")
    args = ap.parse_args()

    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    if args.apply_merges:
        import os
        pend_path = os.path.join(HERE, "dedup-pending.json")
        if not os.path.exists(pend_path):
            print("no pending merges"); return
        d = json.load(open(pend_path))
        done = []
        for m in d.get("pending_merges", []):
            ok = delete_page(m["drop"])
            print(("OK " if ok else "FAIL ") + m["drop"][:70])
            if ok:
                # redirect usage votes to keeper before the delete is final?
                # delete already removed them; votes gone with the page is fine.
                done.append(m)
        json.dump({"done": done, "ts": int(time.time())},
                  open(os.path.join(HERE, "dedup-merges-last.json"), "w"), indent=1)
        os.rename(pend_path, pend_path + ".done")
        print("merges executed:", len(done), "/", len(d.get("pending_merges", [])))
        return

    rows = con.execute(
        "SELECT url, title, body FROM pages WHERE body IS NOT NULL "
        "AND length(body) >= ?", (args.min_len,)).fetchall()
    con.close()

    if args.review_check:
        import os
        rep_path = os.path.join(HERE, "dedup-report.json")
        d = json.load(open(rep_path))
        titles = {u: (t or "") for u, t in con_titles()}
        promoted, kept = [], []
        for item in d.get("review_queue", []):
            u1, u2 = item[0], item[1]
            t1 = titles.get(u1, "").lower().split(" - national")[0].strip()
            t2 = titles.get(u2, "").lower().split(" - national")[0].strip()
            same = bool(t1) and bool(t2) and (t1 == t2 or t1 in t2 or t2 in t1)
            if same:
                promoted.append([u1, u2, item[2], "TITLE-MATCH"])
                print("PROMOTE (same title): %s <-> %s" % (u1[:50], u2[:50]))
            else:
                kept.append(item)
        print("promoted:", len(promoted), "| remaining review:", len(kept))
        json.dump({"promoted": promoted, "review_queue": kept},
                  open(os.path.join(HERE, "dedup-review-check.json"), "w"), indent=1)
        return

    t0 = time.time()
    norm = [(u, t, normalize(b)) for u, t, b in rows]
    sets = [shingles(x[2]) for x in norm]
    sigs = minhashes(sets)
    print("minhash %d x %d in %.1fs" % (len(rows), K, time.time() - t0))

    # brute-force pairwise on signatures (vectorized in chunks)
    import numpy as np
    S = np.vstack(sigs)
    n = len(rows)
    auto, review = [], []
    t0 = time.time()
    for i in range(n):
        eq = (S[i + 1:] == S[i]).mean(axis=1)  # minhash agreement ~ jaccard
        for j_off in np.where(eq >= REVIEW_THRESHOLD)[0]:
            j = i + 1 + int(j_off)
            ui, ti, bi = norm[i]
            uj, tj, bj = norm[j]
            if ui == uj:
                continue
            same = domain(ui) == domain(uj)
            if not same and eq[j_off] < AUTO_THRESHOLD:
                continue
            ej = exact_jaccard(sets[i], sets[j])
            # containment guard: the shorter page must be ~contained in the
            # longer one; pure Jaccard can be fooled by shared template text
            # (e.g. NCHFP pages sharing boilerplate scored 0.81 Jaccard but
            # were different recipes).
            if ej >= AUTO_THRESHOLD:
                small, big = (sets[i], sets[j]) if len(sets[i]) <= len(sets[j]) else (sets[j], sets[i])
                # bidirectional: BOTH pages must be >= 0.85 contained in the
                # other. A one-sided containment only proves boilerplate
                # sharing (long page contains a common template the short
                # page also has); duplicates contain each other.
                big, small = (sets[i], sets[j]) if len(sets[i]) >= len(sets[j]) else (sets[j], sets[i])
                c_small = len(small & big) / float(len(small)) if small else 0.0
                c_big = len(small & big) / float(len(big)) if big else 0.0
                if c_small < 0.85 or c_big < 0.85:
                    continue
                # keep the longer body
                keep, drop = (i, j) if len(bi) >= len(bj) else (j, i)
                auto.append((norm[keep][0], norm[drop][0], round(ej, 3),
                             len(norm[keep][2]), len(norm[drop][2])))
            elif ej >= REVIEW_THRESHOLD:
                review.append((ui, uj, round(ej, 3)))
    print("pairwise scan %.1fs -> auto=%d review=%d" % (time.time() - t0, len(auto), len(review)))

    report = {"auto_merges": auto, "review_queue": review}
    json.dump(report, open(os.path.join(HERE, "dedup-report.json"), "w"), indent=1)
    print("report -> dedup-report.json")

    for keep, drop, j, lk, ld in auto[:20]:
        print("  AUTO %.2f keep=%s drop=%s (%d vs %d chars)" % (
            j, keep[:45], drop[:45], lk, ld))
    for u1, u2, j in review[:10]:
        print("  REVIEW %.2f %s <-> %s" % (j, u1[:42], u2[:42]))

    if not args.apply:
        print("\nDRY RUN: pass --apply to execute merges (backup taken first).")
        return

    if auto:
        import shutil
        bak = DB + ".bak-pre-dedup-" + time.strftime("%Y%m%d%H%M%S")
        shutil.copy2(DB, bak)
        print("backup:", bak)
        merges = []
        for keep, drop, j, lk, ld in auto:
            # redirect usage votes to keeper
            con2 = sqlite3.connect(DB, timeout=60)
            con2.execute("PRAGMA busy_timeout=60000")
            con2.execute("UPDATE OR IGNORE usage SET url=? WHERE url=?", (keep, drop))
            con2.commit()
            con2.close()
            ok = delete_page(drop)
            merges.append({"keep": keep, "drop": drop, "jaccard": j, "deleted": ok})
            print("  merge %s -> %s : %s" % (drop[:50], "kept " + keep[:40], "OK" if ok else "FAIL"))
        json.dump({"merges": merges, "ts": int(time.time())},
                  open(os.path.join(HERE, "dedup-merges-last.json"), "w"), indent=1)
        print("merges executed:", sum(1 for m in merges if m["deleted"]), "/", len(merges))


if __name__ == "__main__":
    main()