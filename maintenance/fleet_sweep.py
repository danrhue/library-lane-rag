#!/usr/bin/env python3
"""fleet_sweep: golden-set sweep for retrieval ranking parameters.

Measures /q output quality across configurations WITHOUT re-embedding, using
three deterministic proxies per query:
  1. head coverage   - does the top result's snippet window contain query
                       terms (relevance of the head)?
  2. chunk fidelity  - fraction of results whose snippet came from a real
                       chunk window (vs empty/degenerate fallback)?
  3. diversity       - mean pairwise title distinctness in top-k (rewards
                       fused hybrid results over lexical clones).

Config is injected via env vars (FLEETDEX_RRF_K, FLEETDEX_BM25_TITLE_W) by
the driver; this script just queries the live server.

Usage:
  fleet_sweep.py --file sweep-queries.json [--k 5]
"""
import argparse
import json
import urllib.request
import urllib.parse

SERVER = "http://127.0.0.1:8895"


def get_q(query, k=5):
    u = SERVER + "/q?q=" + urllib.parse.quote(query) + "&k=%d" % k
    d = json.loads(urllib.request.urlopen(u, timeout=30).read())
    return d if isinstance(d, list) else d.get("results") or d.get("hits") or []


def toks_of(q):
    return [t for t in q.lower().replace("-", " ").split() if len(t) >= 3]


def score_run(q, results, k):
    toks = toks_of(q)
    top = results[:k]
    # 1. head coverage: top-1 snippet contains >=1 query token
    head = 0.0
    if top:
        sn = (top[0].get("snippet") or "").lower()
        head = 1.0 if any(t in sn for t in toks) else 0.0
    # 2. chunk fidelity: non-empty snippet windows
    fidelity = sum(1 for r in top if len(r.get("snippet") or "") >= 40) / float(max(1, len(top)))
    # 3. diversity: unique titles / n
    titles = [r.get("title") or "" for r in top]
    div = len({t.lower() for t in titles}) / float(max(1, len(titles)))
    return {"head": head, "fidelity": round(fidelity, 3), "diversity": round(div, 3)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--file", default="sweep-queries.json")
    ap.add_argument("--k", type=int, default=5)
    args = ap.parse_args()
    queries = json.load(open(args.file))
    agg = {"head": 0.0, "fidelity": 0.0, "diversity": 0.0}
    n = 0
    for q in queries:
        try:
            res = get_q(q, args.k)
        except Exception as e:
            print("ERR %s: %s" % (q[:50], str(e)[:60]))
            continue
        sc = score_run(q, res, args.k)
        for kk in agg:
            agg[kk] += sc[kk]
        n += 1
    if n:
        print(json.dumps({kk: round(vv / n, 4) for kk, vv in agg.items()},
                         sort_keys=True))
    else:
        print("{}")


if __name__ == "__main__":
    main()