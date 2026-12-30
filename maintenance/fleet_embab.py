#!/usr/bin/env python3
"""fleet_embab: offline embedding-model A/B (e5-small vs bge-small-en-v1.5).

Embeds a sampled chunk subset with BOTH models (same 384 dims, so no schema
change), then measures retrieval quality on the sweep/golden queries:
for each query, embed it with each model, cosine-rank all sampled chunks,
and report recall@5 / MRR against chunk->url ground truth built from the
corpus's own title+body overlap (weak supervision: a chunk is a 'hit' for a
query if the query's distinctive tokens appear in the chunk).

This is a pre-migration A/B: if bge wins, the full re-embed is justified;
if not, we keep e5-small. Reads the DB read-only; never writes.

Usage:
  fleet_embab.py [--sample 4000]
"""
import argparse
import json
import re
import sqlite3
import time

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.environ.get("FLEET_INDEX_DB", os.path.join(HERE, "..", "fleetdex", "fleet-index.db"))


def toks(q):
    return [t for t in re.findall(r"[a-z0-9]+", q.lower()) if len(t) >= 3]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sample", type=int, default=4000)
    args = ap.parse_args()

    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    rows = con.execute(
        "SELECT rowid, url, body FROM chunks ORDER BY rowid").fetchall()
    # deterministic sample: even stride
    stride = max(1, len(rows) // args.sample)
    sample = rows[::stride][:args.sample]
    con.close()
    print("sampling %d chunks (of %d)" % (len(sample), len(rows)), flush=True)

    queries = json.load(open(os.path.join(HERE, "sweep-queries.json")))
    print("evaluating %d queries" % len(queries), flush=True)

    import numpy as np
    from sentence_transformers import SentenceTransformer

    bodies = [r[2] or "" for r in sample]
    results = {}
    for name, model_id, qprefix in (
            ("e5-small", "intfloat/multilingual-e5-small", "query: "),
            ("bge-small", "BAAI/bge-small-en-v1.5", "")):
        t0 = time.time()
        m = SentenceTransformer(model_id)
        # bge convention: no query prefix needed; passages plain
        chunk_vecs = np.asarray(m.encode(bodies, batch_size=64,
                                         normalize_embeddings=True,
                                         show_progress_bar=False))
        for q in queries:
            qp = (qprefix + q) if qprefix else q
            qv = m.encode([qp], normalize_embeddings=True,
                          show_progress_bar=False)[0]
            sims = chunk_vecs @ qv
            order = np.argsort(-sims)[:5]
            # weak-supervision relevance: query tokens present in chunk
            qt = set(toks(q))
            hits = 0
            mrr = 0.0
            for rank, idx in enumerate(order):
                low = bodies[idx].lower()
                present = sum(1 for t in qt if t in low)
                if present:
                    hits += 1
                    if mrr == 0.0:
                        mrr = 1.0 / (rank + 1)
            d = results.setdefault(q, {})
            d[name] = {"recall5": hits / 5.0, "mrr": mrr,
                       "top_sim": float(sims[order[0]])}
        print("%s embedded in %.1fs" % (name, time.time() - t0), flush=True)

    # aggregate
    agg = {}
    for q, d in results.items():
        for name in ("e5-small", "bge-small"):
            a = agg.setdefault(name, {"recall5": 0.0, "mrr": 0.0})
            a["recall5"] += d[name]["recall5"]
            a["mrr"] += d[name]["mrr"]
    n = len(results)
    print("\n=== A/B RESULTS (recall@5 / MRR, weak supervision) ===")
    for name in ("e5-small", "bge-small"):
        print("%-10s recall@5=%.4f  mrr=%.4f" % (
            name, agg[name]["recall5"] / n, agg[name]["mrr"] / n))
    json.dump({"per_query": results,
               "agg": {k: {kk: round(vv / n, 4) for kk, vv in v.items()}
                       for k, v in agg.items()}},
              open(os.path.join(HERE, "emb-ab-result.json"), "w"), indent=1)
    print("-> emb-ab-result.json")


if __name__ == "__main__":
    main()