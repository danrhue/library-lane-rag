#!/usr/bin/env python3
"""P4: evaluation harness for the deep-research pipeline.

Measures whether the pipeline actually produces expert-level research,
using the metric families from the agent-evaluation literature (survey
2507.21504; confident-ai / NVIDIA / mlflow 2026 guides):

  1. query correctness   -- did each facet's retrieval return results that
                            are lexically relevant to the query? (the
                            "tool-call correctness" analogue: a search that
                            returns off-topic results is a failed call).
  2. step/facet success  -- did every facet end up with genuinely-sourced,
                            relevant evidence? (step-level success against
                            an acceptance criterion, here the relevance
                            floor reused from the pipeline).
  3. end-task rubric     -- coverage, citation completeness, source
                            diversity, gap count: the task-completion
                            rubric.

Deliberately LLM-free and deterministic: every score is computable from
the pipeline's own output plus the local relevance scorer, so evaluation
is reproducible and needs no inference endpoint (none exists on-fleet).

Modes:
  score   -- run the pipeline on a query and score the result.
  batch   -- score a list of queries, emit aggregate + per-query metrics.
  golden  -- run a fixed golden set and compare against recorded baselines
             (regression guard for pipeline changes).

Usage:
  research-eval.py score "how to set up sqlite-vec"
  research-eval.py batch --file queries.json
  research-eval.py golden [--update]
"""
import argparse
import importlib.util
import json
import os
import re
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
GOLDEN_PATH = os.path.join(HERE, "research-eval-golden.json")

# Load the pipeline + verifier as modules (they are scripts, not packages).
def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def _pipeline():
    return _load("rp", os.path.join(HERE, "research-pipeline.py"))


def _verifier():
    return _load("av", os.path.join(HERE, "artifact-verify.py"))


# --------------------------------------------------------------------------
# metric helpers (LLM-free)
# --------------------------------------------------------------------------
_CITE_RE = re.compile(r"\[(\d+)\]")
_GAP_RE = re.compile(r"GAP:")


def _coverage(evidence, gaps):
    """Fraction of facets that ended up sourced (not in gaps)."""
    n = len(evidence) or 1
    return round((n - len(gaps)) / float(n), 3)


def _citation_completeness(synthesis):
    """Fraction of bullet claims (lines starting '- ') that carry at least
    one inline [n] citation. A skeleton where claims lack citations fails
    the grounded-writing rubric (structured inline citation, 2606.07130).
    GAP lines are excluded (they are explicit non-claims)."""
    bullets = [l for l in synthesis.splitlines()
               if l.strip().startswith("- ") and not _GAP_RE.search(l)]
    if not bullets:
        return 1.0  # nothing to cite
    cited = sum(1 for l in bullets if _CITE_RE.search(l))
    return round(cited / float(len(bullets)), 3)


def _source_diversity(sources):
    """Distinct-domain ratio: unique netlocs / total sources. Low values
    mean the retrieval collapsed onto one domain (a diversity failure)."""
    if not sources:
        return 0.0
    domains = set()
    for u in sources:
        m = re.match(r"https?://([^/]+)", u)
        if m:
            domains.add(m.group(1).lower())
    return round(len(domains) / float(len(sources)), 3)


def _query_correctness(rp, query, facets, evidence):
    """Per-facet relevance of retrieved results, using the pipeline's own
    relevance scorer. Returns {facet: best_relevance} and an overall mean.
    A facet whose best result is off-topic (relevance 0) is a failed
    retrieval for that step."""
    qterms = rp._content_terms(query)
    per = {}
    for f in facets:
        rows = evidence.get(f, [])
        best = max((rp._relevance(qterms, r) for r in rows), default=0.0)
        per[f] = round(best, 3)
    mean = round(sum(per.values()) / len(per), 3) if per else 0.0
    return per, mean


def _artifact_health(artifacts):
    """From verified artifacts: fraction that passed (syntax/static/executed
    ok) vs rejected/needs-review. Empty set scores neutral (1.0)."""
    if not artifacts:
        return None
    ok = sum(1 for a in artifacts
             if a["verdict"] in ("syntax-ok", "static-ok", "executed-ok"))
    return round(ok / float(len(artifacts)), 3)


# --------------------------------------------------------------------------
# scoring
# --------------------------------------------------------------------------
def score_result(res, rp, av):
    """Score one pipeline result dict. Returns a metrics dict with the
    three metric families plus a composite 0..1 score."""
    query = res.get("query", "")
    synthesis = res.get("synthesis", "")
    sources = res.get("sources", [])
    evidence = res.get("_evidence", {})   # injected by run_scored if available
    facets = res.get("facets", [])
    gaps = res.get("gaps", [])

    # metric 1: query correctness (needs evidence; degrade gracefully)
    if evidence:
        per_rel, qc_mean = _query_correctness(rp, query, facets, evidence)
    else:
        per_rel, qc_mean = {}, None

    # metric 2: step/facet success = coverage (facets not in gaps)
    step_success = _coverage(evidence or {f: [] for f in facets}, gaps)

    # metric 3: end-task rubric
    cite = _citation_completeness(synthesis)
    diversity = _source_diversity(sources)
    gap_count = len(gaps)
    art = _artifact_health(res.get("artifacts", []))

    # composite: weight coverage and citation most (they are the core
    # expert-level criteria), then query correctness and diversity.
    parts = []
    weights = []
    if qc_mean is not None:
        parts.append(min(1.0, qc_mean / 0.5))  # 0.5 relevance ~ full credit
        weights.append(0.30)
    parts.append(step_success); weights.append(0.30)
    parts.append(cite); weights.append(0.25)
    parts.append(diversity); weights.append(0.15)
    if art is not None:
        # rebalance: fold artifact health into the coverage weight
        parts[-1] = (parts[-1] + art) / 2.0
    tw = sum(weights) or 1.0
    composite = round(sum(p * w for p, w in zip(parts, weights)) / tw, 3)

    return {
        "query": query,
        "intent": res.get("intent"),
        "rounds": res.get("rounds"),
        "gap_count": gap_count,
        "metrics": {
            "query_correctness_mean": qc_mean,
            "query_correctness_per_facet": per_rel,
            "step_success_coverage": step_success,
            "citation_completeness": cite,
            "source_diversity": diversity,
            "artifact_health": art,
        },
        "composite": composite,
    }


def run_scored(query, rp, av, **kw):
    """Run the pipeline and score it. Injects the raw evidence into the
    result so query-correctness can be computed without re-fetching."""
    # temporarily monkeypatch fanout to capture evidence
    captured = {}
    orig_fanout = rp.fanout

    def spy(facets, limit=6):
        ev = orig_fanout(facets, limit=limit)
        captured["evidence"] = {f["facet"]: ev.get(f["facet"], []) for f in facets}
        return ev

    rp.fanout = spy
    try:
        res = rp.run(query, store=False, **kw)
    finally:
        rp.fanout = orig_fanout
    res["_evidence"] = captured.get("evidence", {})
    return score_result(res, rp, av)


# --------------------------------------------------------------------------
# golden set / regression
# --------------------------------------------------------------------------
_DEFAULT_GOLDEN = [
    {"query": "how to set up sqlite-vec vector search in python",
     "intent": "procedural", "min_composite": 0.5},
    {"query": "should we use event sourcing or CRUD for a billing service",
     "intent": "mixed", "min_composite": 0.4},
    {"query": "what is the CAP theorem in distributed systems",
     "intent": "conceptual", "min_composite": 0.4},
]


def _load_golden():
    if os.path.exists(GOLDEN_PATH):
        try:
            return json.load(open(GOLDEN_PATH))
        except Exception:  # noqa: BLE001
            pass
    return {"baseline": {}, "cases": _DEFAULT_GOLDEN}


def golden_mode(update=False, rp=None, av=None):
    """Run the golden set; with --update, record current scores as the new
    baseline. Otherwise compare and report regressions."""
    rp = rp or _pipeline()
    av = av or _verifier()
    data = _load_golden()
    results = []
    regressions = []
    for case in data["cases"]:
        q = case["query"]
        m = run_scored(q, rp, av, max_rounds=2, limit=4)
        base = data["baseline"].get(q)
        status = "new"
        if base is not None:
            delta = round(m["composite"] - base, 3)
            status = "ok" if delta >= -0.05 else "REGRESSION"
            if status == "REGRESSION":
                regressions.append((q, base, m["composite"], delta))
        results.append({"query": q, "composite": m["composite"],
                        "baseline": base, "status": status,
                        "min_composite": case.get("min_composite")})
        if update:
            data["baseline"][q] = m["composite"]

    if update:
        json.dump(data, open(GOLDEN_PATH, "w"), indent=2)
        return {"updated": True, "baseline": data["baseline"]}

    passed = all(r["status"] != "REGRESSION" for r in results)
    return {"passed": passed, "results": results, "regressions": regressions}


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------
def main():
    ap = argparse.ArgumentParser(description="Deep-research pipeline eval harness")
    ap.add_argument("mode", choices=["score", "batch", "golden"])
    ap.add_argument("query", nargs="?", help="query for score mode")
    ap.add_argument("--file", help="json file: list of queries (batch mode)")
    ap.add_argument("--update", action="store_true", help="golden: record baseline")
    ap.add_argument("--max-rounds", type=int, default=2)
    ap.add_argument("--limit", type=int, default=4)
    ap.add_argument("--verify-artifacts", action="store_true")
    args = ap.parse_args()

    rp = _pipeline()
    av = _verifier()
    kw = {"max_rounds": args.max_rounds, "limit": args.limit,
          "verify_artifacts": args.verify_artifacts}

    if args.mode == "score":
        if not args.query:
            print("need a query"); sys.exit(1)
        out = run_scored(args.query, rp, av, **kw)
        print(json.dumps(out, indent=2, ensure_ascii=False))

    elif args.mode == "batch":
        queries = []
        if args.file:
            data = json.load(open(args.file))
            queries = data if isinstance(data, list) else data.get("queries", [])
        else:
            queries = [c["query"] for c in _DEFAULT_GOLDEN]
        scored = []
        for q in queries:
            scored.append(run_scored(q, rp, av, **kw))
        composites = [s["composite"] for s in scored if s["composite"] is not None]
        agg = {
            "n": len(scored),
            "mean_composite": round(sum(composites) / len(composites), 3) if composites else None,
            "mean_coverage": round(sum(s["metrics"]["step_success_coverage"] for s in scored) / len(scored), 3) if scored else None,
            "mean_citation": round(sum(s["metrics"]["citation_completeness"] for s in scored) / len(scored), 3) if scored else None,
            "mean_diversity": round(sum(s["metrics"]["source_diversity"] for s in scored) / len(scored), 3) if scored else None,
        }
        print(json.dumps({"aggregate": agg, "per_query": scored}, indent=2, ensure_ascii=False))

    elif args.mode == "golden":
        out = golden_mode(update=args.update, rp=rp, av=av)
        print(json.dumps(out, indent=2, ensure_ascii=False))
        sys.exit(0 if out.get("updated") or out.get("passed", True) else 1)


if __name__ == "__main__":
    main()