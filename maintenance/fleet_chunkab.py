#!/usr/bin/env python3
"""fleet_chunkab: A/B harness for Phase-2 chunk recall (FLEETDEX_CHUNK_RECALL).

Compares /recall output quality with chunk-window sourcing OFF vs ON over a
probe query set. Metrics per mode, per query:
  - n hits returned
  - token coverage: fraction of meaningful query tokens found in snippets
  - snippet mean length (chunk windows should be tighter/more relevant)
  - top-1 url agreement between modes (stability check)

Usage: fleet_chunkab.py [--k 5] [--chars 1200]
Reads probe queries from research-eval-golden.json when present, plus a
built-in diverse set. Pure read-path: no writes to the index.
"""

import argparse
import json
import os
import re
import sys
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
BASE = "http://127.0.0.1:8895"
STOP = set("""the a an and or but if then than that this these those is are was
were be been being to of in on at for with by from as it its this what which
who whom how why when where do does did not no can could should would will
shall may might must i we you they he she them us my our your their""".split())


def probe_queries():
    qs = []
    gp = os.path.join(HERE, "research-eval-golden.json")
    if os.path.exists(gp):
        try:
            data = json.load(open(gp))
            for c in data.get("cases", []):
                qs.append(c["query"])
        except Exception:
            pass
    qs += [
        "sqlite wal single writer concurrency batching",
        "sentence-transformers cross encoder reranking production latency",
        "fermentation temperature control sourdough hydration",
        "prometheus recording rules alertmanager routing",
        "CAP theorem consensus paxos raft tradeoffs",
        "vector database index HNSW recall tuning",
    ]
    seen, out = set(), []
    for q in qs:
        q = q.strip()
        if q and q not in seen:
            seen.add(q)
            out.append(q)
    return out


def recall(q, k, chars):
    u = BASE + "/recall?q=" + urllib.parse.quote(q) + "&k=%d&chars=%d" % (k, chars)
    try:
        d = json.loads(urllib.request.urlopen(u, timeout=30).read())
        return d.get("hits", [])
    except Exception as e:
        return [{"error": str(e)[:100]}]


def coverage(q, hits):
    toks = [t for t in re.split(r"[^0-9A-Za-z]+", q.lower())
            if len(t) >= 3 and t not in STOP]
    if not toks:
        return 0.0
    snips = " ".join((h.get("chunk") or h.get("snippet") or "") + " "
                     + (h.get("title") or "") for h in hits).lower()
    return sum(1 for t in toks if t in snips) / float(len(toks))


def run_mode(qs, k, chars):
    out = []
    for q in qs:
        hits = recall(q, k, chars)
        if hits and "error" in hits[0]:
            out.append({"query": q, "error": hits[0]["error"]})
            continue
        out.append({
            "query": q,
            "n": len(hits),
            "coverage": round(coverage(q, hits), 3),
            "window_len_mean": int(sum(len(h.get("chunk") or h.get("snippet") or "")
                                       for h in hits) / max(1, len(hits))),
            "top1": hits[0]["url"] if hits else "",
        })
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--k", type=int, default=5)
    ap.add_argument("--chars", type=int, default=1200)
    ap.add_argument("--label", default="run",
                    help="label for this server mode (off/on); output file "
                         "chunk-ab-<label>.json")
    args = ap.parse_args()

    qs = probe_queries()
    print("probes: %d queries, k=%d chars=%d" % (len(qs), args.k, args.chars))
    # each run measures whatever mode the SERVER is currently in; the A/B
    # driver restarts the server with the flag flipped between runs
    rows = run_mode(qs, args.k, args.chars)
    cov = [r.get("coverage", 0) for r in rows]
    snips = [r.get("window_len_mean", 0) for r in rows]
    summary = {
        "label": args.label,
        "n_queries": len(qs),
        "coverage_mean": round(sum(cov) / len(cov), 4),
        "window_len_mean": int(sum(snips) / len(snips)),
        "errors": sum(1 for r in rows if "error" in r),
    }
    out = {"summary": summary, "rows": rows}
    print(json.dumps(summary, indent=1))
    json.dump(out, open(os.path.join(HERE, "chunk-ab-%s.json" % args.label), "w"),
              indent=1)


if __name__ == "__main__":
    main()