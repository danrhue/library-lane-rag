#!/usr/bin/env python3
"""fleet_reembed: full-corpus re-embed with bge-small-en-v1.5.

A/B verdict (emb-ab-result.json): bge-small recall@5 0.922 vs e5-small 0.822.
Same 384 dims -> vec tables stay as-is; we REPLACE embeddings in place.

Conventions (match fleet-index._embed):
  pages  : "passage: " + (title + " " + body[:2000])
  chunks : passage text as stored (no prefix)  [bge v1.5: no passage
           instruction needed; plain encode is the documented default]
Queries at serve time will use plain text (no "query: " prefix) under bge.

Writes are row-by-row INSERT OR REPLACE under WAL; the live server keeps
reading. Progress logged every 500. Re-runnable (idempotent by rowid).

Usage:
  fleet_reembed.py [--pages-first]
"""
import argparse
import sqlite3
import time

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.environ.get("FLEET_INDEX_DB", os.path.join(HERE, "..", "fleetdex", "fleet-index.db"))
MODEL = "BAAI/bge-small-en-v1.5"
BATCH = 64


def load_vec_ext(con):
    con.enable_load_extension(True)
    try:
        import sqlite_vec
        con.load_extension(sqlite_vec.loadable_path())
    except Exception:
        con.load_extension("vec0")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pages-first", action="store_true", default=True)
    args = ap.parse_args()

    from sentence_transformers import SentenceTransformer
    t0 = time.time()
    m = SentenceTransformer(MODEL)
    print("model loaded %.1fs" % (time.time() - t0), flush=True)

    con = sqlite3.connect(DB, timeout=30)
    con.execute("PRAGMA busy_timeout=30000")
    load_vec_ext(con)

    # ---- pages ----
    rows = con.execute(
        "SELECT p.rowid, p.title, p.body FROM pages p "
        "WHERE p.url LIKE 'http%' OR p.url LIKE 'fleet://%'").fetchall()
    print("pages to re-embed:", len(rows), flush=True)
    texts = [((r[1] or "") + " " + (r[2] or "")[:2000]).strip()[:2000]
             for r in rows]
    t0 = time.time()
    n = 0
    for i in range(0, len(texts), BATCH):
        batch = texts[i:i + BATCH]
        vecs = m.encode(batch, normalize_embeddings=True,
                        show_progress_bar=False)
        for (rid, _t, _b), v in zip(rows[i:i + BATCH], vecs):
            con.execute("DELETE FROM vec_pages WHERE rowid=?", (rid,))
            con.execute("INSERT INTO vec_pages(rowid, embedding) "
                        "VALUES (?, ?)", (rid, np.asarray(v, dtype="float32").tobytes()))
        n += len(batch)
        if n % 500 < BATCH:
            print("pages %d/%d (%.0fs)" % (n, len(texts), time.time() - t0), flush=True)
    con.commit()
    print("pages done: %d in %.0fs" % (n, time.time() - t0), flush=True)

    # ---- chunks ----
    rows = con.execute("SELECT rowid, body FROM chunks").fetchall()
    print("chunks to re-embed:", len(rows), flush=True)
    texts = [r[1] or "" for r in rows]
    t0 = time.time()
    n = 0
    for i in range(0, len(texts), BATCH):
        batch = texts[i:i + BATCH]
        vecs = m.encode(batch, normalize_embeddings=True,
                        show_progress_bar=False)
        for (rid, _b), v in zip(rows[i:i + BATCH], vecs):
            con.execute("DELETE FROM vec_chunks WHERE chunk_rowid=?", (rid,))
            con.execute("INSERT INTO vec_chunks(chunk_rowid, embedding) "
                        "VALUES (?, ?)", (rid, np.asarray(v, dtype="float32").tobytes()))
        n += len(batch)
        if n % 1000 < BATCH:
            print("chunks %d/%d (%.0fs)" % (n, len(texts), time.time() - t0), flush=True)
    con.commit()
    con.close()
    print("REEMBED DONE: pages=%d chunks=%d total=%.0fs" % (
        len(texts), n, time.time() - t0), flush=True)


if __name__ == "__main__":
    main()