#!/usr/bin/env python3
"""fleet_threshold_calib: re-derive vector gating thresholds for the live embed model.

The gating constants in fleet-index.py (_VEC_MIN_SIM hard gate, _VEC_SOFT_RANK
soft weight, _VEC_SOFT_FLOOR soft floor) were tuned for e5-small's cosine
distribution. bge-small-en-v1.5 produces a different (typically tighter,
higher) similarity distribution, so the same gates either over-gate good hits
or under-gate junk. This tool rebuilds a graded-pair histogram and recommends
thresholds WITHOUT touching the server:

  graded pairs:
    G3 (must recall):     query <-> chunk from a page with strong token overlap
    G2 (should recall):   query <-> chunk from a weakly-overlapping page
    G1 (should NOT recall): query <-> random unrelated chunks (negatives)

  recommendations:
    FLEETDEX_VEC_MIN_SIM    = max(G3 p5, G1 p95), capped at G3 median
    FLEETDEX_VEC_SOFT_FLOOR = G2 median (soft-rank band below hard hits)

Writes threshold-rec.json. Read-only against the DB; safe to run while the
server is up (opens a ro connection). Grading is weak-supervision (token
overlap), so treat recommendations as a starting point to verify with the
golden suite + recall probes.

Usage:
  fleet_threshold_calib.py [--model BAAI/bge-small-en-v1.5] [--queries N]
                           [--negatives 8]
"""
import argparse
import json
import random
import re
import sqlite3
import time

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.environ.get("FLEET_INDEX_DB", os.path.join(HERE, "..", "fleetdex", "fleet-index.db"))


def toks(q):
    return [t for t in re.findall(r"[a-z0-9]+", q.lower()) if len(t) >= 3]


def percentile(vals, p):
    if not vals:
        return 0.0
    s = sorted(vals)
    k = max(0, min(len(s) - 1, int(round(p / 100.0 * (len(s) - 1)))))
    return s[k]


def l2norm(v):
    import numpy as np
    if isinstance(v, (bytes, bytearray, memoryview)):
        a = np.frombuffer(v, dtype="<f4")
    else:
        a = np.asarray(v, dtype="float32")
    n = float(np.linalg.norm(a))
    return (a / n) if n > 0 else a


def find_vec_table(con):
    """Locate the stored-vectors vec0 table + its key column.

    vec_chunks is the live table (chunk_rowid INTEGER PRIMARY KEY, embedding
    float[384]). PRAGMA table_info does not report vec0 shadow columns, so we
    probe with a direct SELECT."""
    for cand, keycol in (("vec_chunks", "chunk_rowid"), ("vec_pages", "rowid")):
        try:
            n = con.execute("SELECT count(*) FROM %s" % cand).fetchone()[0]
            con.execute("SELECT %s, embedding FROM %s LIMIT 1" % (keycol, cand)).fetchall()
            return cand, n, [keycol, "embedding"]
        except Exception:
            continue
    return None, 0, []


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--model", default=None,
                    help="embedding model id (default: FLEETDEX_EMBED_MODEL or bge)")
    ap.add_argument("--queries", type=int, default=0,
                    help="max queries to grade (0 = all sweep queries)")
    ap.add_argument("--negatives", type=int, default=8,
                    help="random negative chunks per query")
    args = ap.parse_args()

    # --- queries ---
    try:
        qs = json.load(open(os.path.join(HERE, "sweep-queries.json")))
        if isinstance(qs, list) and qs and isinstance(qs[0], str):
            queries = qs
        else:
            queries = [q.get("q") or q.get("query") for q in qs]
    except Exception:
        queries = []
    if args.queries:
        queries = queries[:args.queries]
    print("queries:", len(queries))
    if not queries:
        print("no queries found; aborting")
        return

    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    # vec0 is an extension; the ro connection needs it loaded explicitly
    try:
        con.enable_load_extension(True)
        import sqlite_vec
        con.load_extension(sqlite_vec.loadable_path())
    except Exception as e:
        print("WARN: could not load vec0 extension: %s" % str(e)[:80])
    vec_table, nvec, cols = find_vec_table(con)
    if not vec_table:
        print("ERROR: no vector table found. Run after re-embed completes.")
        return
    print("vector table: %s (%d rows, cols=%s)" % (vec_table, nvec, cols))

    # chunks (rowid, url, body) for weak-supervision grading
    chunk_rows = con.execute(
        "SELECT rowid, url, body FROM chunks WHERE body IS NOT NULL").fetchall()
    # vec table rows: (key, embedding); keycol from find_vec_table
    keycol = cols[0] if cols else "chunk_rowid"
    try:
        vrows = con.execute("SELECT %s, embedding FROM %s" % (keycol, vec_table)).fetchall()
    except Exception as e:
        print("vector read failed: %s" % str(e)[:100])
        con.close()
        return
    con.close()

    import numpy as np
    vecs, keys = [], []
    for k, emb in vrows:
        try:
            vecs.append(l2norm(emb))
            keys.append(k)
        except Exception:
            continue
    if not vecs:
        print("no readable vectors; aborting")
        return
    V = np.vstack(vecs)
    print("loaded vectors: %d x %d" % V.shape)

    # --- embed model ---
    import os
    model_id = args.model or os.environ.get(
        "FLEETDEX_EMBED_MODEL", "BAAI/bge-small-en-v1.5")
    from sentence_transformers import SentenceTransformer
    t0 = time.time()
    model = SentenceTransformer(model_id)
    print("model loaded in %.1fs: %s" % (time.time() - t0, model_id))

    def embed(text):
        return l2norm(model.encode([text], normalize_embeddings=False,
                                   batch_size=1, show_progress_bar=False)[0])

    rng = random.Random(42)
    n_chunk = len(chunk_rows)
    g3, g2, g1 = [], [], []

    for q in queries:
        qt = toks(q)
        if not qt:
            continue
        qe = embed(q)
        sims = V @ qe  # cosine, both L2-normalized
        need = max(2, len(qt) // 2)
        # weak-supervision grading over the rowid-aligned chunk list.
        aligned = min(V.shape[0], n_chunk)
        for i in range(aligned):
            _, u, b = chunk_rows[i]
            bt = set(toks(b or ""))
            ov = sum(1 for t in qt if t in bt)
            s = float(sims[i])
            if ov >= need:
                g3.append(s)
            elif ov >= 1:
                g2.append(s)
        for _ in range(args.negatives):
            j = rng.randrange(V.shape[0])
            g1.append(float(sims[j]))

    def stats(name, vals):
        if not vals:
            print("  %-4s (empty)" % name)
            return
        print("  %-4s n=%-6d p5=%.3f p25=%.3f med=%.3f p75=%.3f p95=%.3f" % (
            name, len(vals), percentile(vals, 5), percentile(vals, 25),
            percentile(vals, 50), percentile(vals, 75), percentile(vals, 95)))

    print("\ncosine distributions by grade:")
    stats("G3", g3)  # must-recall
    stats("G2", g2)  # should-recall
    stats("G1", g1)  # should-not (negatives)

    if g3 and g1:
        rec_min = max(percentile(g3, 5), percentile(g1, 95))
        rec_min = min(rec_min, percentile(g3, 50))  # never gate out the median hit
        rec_floor = percentile(g2, 50) if g2 else rec_min
        print("\nRECOMMENDED (verify against golden suite before applying):")
        print("  FLEETDEX_VEC_MIN_SIM    = %.3f  (e5 default 0.93)" % rec_min)
        print("  FLEETDEX_VEC_SOFT_FLOOR = %.3f  (e5 default 0.80)" % rec_floor)
        print("  FLEETDEX_VEC_SOFT_RANK  = 0.600  (keep unless soft band collapses)")
        json.dump({"vec_min_sim": round(rec_min, 3),
                   "vec_soft_floor": round(rec_floor, 3),
                   "model": model_id,
                   "g3_p5": round(percentile(g3, 5), 3),
                   "g3_med": round(percentile(g3, 50), 3),
                   "g1_p95": round(percentile(g1, 95), 3),
                   "g2_med": round(percentile(g2, 50), 3) if g2 else None},
                  open(os.path.join(HERE, "threshold-rec.json"), "w"), indent=1)
        print("written ->", os.path.join(HERE, "threshold-rec.json"))
    else:
        print("\nnot enough graded pairs (G3=%d G1=%d). If the re-embed is "
              "still running, wait for it to finish so vectors are populated."
              % (len(g3), len(g1)))


if __name__ == "__main__":
    main()