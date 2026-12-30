#!/usr/bin/env python3
"""Fleetdex deep-research pipeline: expert-level procedural mastery.

A deterministic orchestration pipeline (no LLM on-fleet; synthesis is
left to the connected agent, which consumes the emitted skeleton). It
implements the consolidated design derived from the 2026 practice review:

  1. Intent gate      -- classify procedural / conceptual / mixed.
  2. Facet planner    -- decompose into a checklist of required findings.
  3. Fan-out retrieval-- targeted search per facet via the aggregator.
  4. SEA gap audit    -- confirmed facts vs explicit gaps; gaps drive
                         targeted re-query (never more breadth).
  5. Skeleton assembly-- section schema with inline source citations,
                         conflict flagging, citation-completeness check.
  6. Verified storage -- POST the assembled skeleton to /ingest/research
                         (the proven idempotent, sanitizing endpoint).

Halt is driven by an enumerated gap list (FAIR-RAG / EviMem principle),
not a round counter. Every stage is defensive: network calls are
alarm-guarded and retried, storage never overwrites good data.

Usage:
  research-pipeline.py "how to tune postgres for read-heavy workloads"
  research-pipeline.py --json '{"query": "...", "max_rounds": 3}'
Reads no secrets; talks only to localhost aggregator and fleetdex ingest.
"""
import sys
import os
import re
import json
import time
import signal
import argparse
import urllib.parse
import urllib.request
import urllib.error

AGG = os.environ.get("FLEET_AGG", "http://127.0.0.1:8890")
INGEST = os.environ.get("FLEET_INGEST", "http://127.0.0.1:8895")
FETCH_TIMEOUT = 25          # per-search-request seconds
RETRY = 3                   # retries per network call
RETRY_WAIT = 2.0            # backoff base seconds
_REL_FLOOR = 0.25          # min query-term overlap for a result to count as relevant


# --------------------------------------------------------------------------
# robust networking
# --------------------------------------------------------------------------
class _Timeout(Exception):
    pass


def _alarm_handler(signum, frame):
    raise _Timeout()


def http_get_json(url, timeout=FETCH_TIMEOUT):
    """GET a JSON document with alarm-guard + retry/backoff.

    Uses a raw alarm so a hung socket can never wedge the process (the
    failure mode that froze earlier fleet passes). Returns parsed dict or
    raises on total failure.
    """
    last_err = None
    for attempt in range(RETRY):
        try:
            old = signal.signal(signal.SIGALRM, _alarm_handler)
            signal.alarm(timeout)
            try:
                req = urllib.request.Request(url, headers={
                    "User-Agent": "fleetdex-research-pipeline/1.0"})
                with urllib.request.urlopen(req, timeout=timeout) as r:
                    raw = r.read()
                return json.loads(raw.decode("utf-8", "replace"))
            finally:
                signal.alarm(0)
                try:
                    signal.signal(signal.SIGALRM, old)
                except Exception:
                    pass
        except (_Timeout, urllib.error.URLError, OSError, json.JSONDecodeError) as e:
            last_err = e
            time.sleep(RETRY_WAIT * (attempt + 1))
        except Exception as e:  # noqa: BLE001 - never let one call kill a run
            last_err = e
            time.sleep(RETRY_WAIT * (attempt + 1))
    raise RuntimeError("http_get_json failed after %d tries: %s" % (RETRY, last_err))


def post_json(url, payload, timeout=FETCH_TIMEOUT):
    """POST a JSON document with alarm-guard + retry/backoff.

    Returns (status_code, parsed_or_None). The ingest endpoint is known to
    occasionally drop the connection mid-write under load; retrying with a
    fresh connection is the correct recovery (idempotent by URL slug).
    """
    body = json.dumps(payload).encode("utf-8")
    last_err = None
    for attempt in range(RETRY):
        try:
            old = signal.signal(signal.SIGALRM, _alarm_handler)
            signal.alarm(timeout)
            try:
                req = urllib.request.Request(
                    url, data=body,
                    headers={"Content-Type": "application/json",
                             "User-Agent": "fleetdex-research-pipeline/1.0"},
                    method="POST")
                with urllib.request.urlopen(req, timeout=timeout) as r:
                    raw = r.read()
                try:
                    return r.status, json.loads(raw.decode("utf-8", "replace"))
                except json.JSONDecodeError:
                    return r.status, {"raw": raw[:200].decode("utf-8", "replace")}
            finally:
                signal.alarm(0)
                try:
                    signal.signal(signal.SIGALRM, old)
                except Exception:
                    pass
        except (_Timeout, urllib.error.URLError, OSError) as e:
            last_err = e
            time.sleep(RETRY_WAIT * (attempt + 1))
        except Exception as e:  # noqa: BLE001
            last_err = e
            time.sleep(RETRY_WAIT * (attempt + 1))
    raise RuntimeError("post_json failed after %d tries: %s" % (RETRY, last_err))


# --------------------------------------------------------------------------
# stage 1: intent gate
# --------------------------------------------------------------------------
_PROC_MARKERS = [
    "how to", "how do i", "step by step", "walkthrough", "tutorial",
    "guide to", "set up", "install", "configure", "deploy", "build",
    "implement", "recipe", "procedure", "checklist", "best practice",
    "commands", "cli", "api usage", "getting started",
]
_CONCEPT_MARKERS = [
    "what is", "why", "explain", "concept", "theory", "overview",
    "difference between", "history of", "how does x work", "principles of",
    "compare", "versus", "vs ", "define",
]


def classify_intent(query):
    """Return ('procedural'|'conceptual'|'mixed', score_dict).

    Heuristic, deterministic, and inspectable: count marker hits. Mixed
    when both families appear; procedural-dominant when procedural wins.
    The gate matters because procedural goals need executable steps and
    pitfalls captured, while conceptual goals need definitions and
    comparisons.
    """
    q = query.lower()
    p = sum(1 for m in _PROC_MARKERS if m in q)
    c = sum(1 for m in _CONCEPT_MARKERS if m in q)
    # interrogatives that imply procedure even without explicit markers
    if re.search(r"\bhow (can|should|do|does)\b", q):
        p += 1
    if p and c:
        intent = "mixed"
    elif p:
        intent = "procedural"
    elif c:
        intent = "conceptual"
    else:
        intent = "mixed"  # unknown -> treat as mixed to be safe
    return intent, {"procedural": p, "conceptual": c}


# --------------------------------------------------------------------------
# stage 2: facet planner
# --------------------------------------------------------------------------
# Facet templates keyed by intent. Each facet is a (label, query-builder)
# that turns the raw query into a targeted search string. This is the
# Decompose stage of "Decompose, Retrieve, Cite" and the SEA checklist.
_FACETS = {
    "procedural": [
        ("overview",   lambda q: q + " overview introduction"),
        ("prerequisites", lambda q: q + " prerequisites requirements versions"),
        ("steps",      lambda q: q + " step by step tutorial instructions"),
        ("pitfalls",   lambda q: q + " common mistakes pitfalls gotchas troubleshooting"),
        ("config",     lambda q: q + " configuration options reference settings"),
        ("alternatives", lambda q: q + " alternatives comparison tradeoffs"),
    ],
    "conceptual": [
        ("definition", lambda q: q + " definition what is explanation"),
        ("mechanism",  lambda q: q + " how it works underlying mechanism"),
        ("comparison", lambda q: q + " comparison alternatives differences"),
        ("examples",   lambda q: q + " examples use cases applications"),
        ("limits",     lambda q: q + " limitations tradeoffs criticism"),
    ],
    "mixed": [
        ("overview",   lambda q: q + " overview"),
        ("steps",      lambda q: q + " how to step by step"),
        ("pitfalls",   lambda q: q + " pitfalls mistakes"),
        ("comparison", lambda q: q + " comparison alternatives"),
        ("examples",   lambda q: q + " examples"),
    ],
}


def plan_facets(query, intent):
    """Build the facet checklist for an intent. Returns list of dicts:
    {facet, query}. Facet labels become the section schema; the per-facet
    queries are the targeted fan-out strings."""
    tmpl = _FACETS.get(intent, _FACETS["mixed"])
    return [{"facet": label, "query": build(query)} for (label, build) in tmpl]


# --------------------------------------------------------------------------
# stage 3: fan-out retrieval
# --------------------------------------------------------------------------
def search_aggregator(q, limit=6):
    """One aggregator search. Returns a list of normalized result dicts.
    Never raises: on failure returns [] so the pipeline degrades, not dies.
    """
    url = AGG + "/search?q=" + urllib.parse.quote(q) + "&limit=%d" % limit
    try:
        data = http_get_json(url)
    except RuntimeError:
        return []
    out = []
    for r in (data.get("results") or []):
        u = (r.get("url") or "").strip()
        if not u:
            continue
        out.append({
            "title": (r.get("title") or "").strip(),
            "url": u,
            "snippet": (r.get("snippet") or r.get("description") or "").strip(),
            "engine": r.get("engine", ""),
        })
    return out


def fanout(facets, limit=6):
    """Run a targeted search for every facet. Returns {facet: [results]}.
    Deduplicates URLs within a facet but keeps cross-facet repeats (a source
    relevant to two facets is evidence for both)."""
    evidence = {}
    for f in facets:
        seen = set()
        rows = []
        for r in search_aggregator(f["query"], limit=limit):
            if r["url"] in seen:
                continue
            seen.add(r["url"])
            rows.append(r)
        evidence[f["facet"]] = rows
    return evidence


# --------------------------------------------------------------------------
# stage 4: SEA gap audit
# --------------------------------------------------------------------------
# --------------------------------------------------------------------------
# relevance scoring (local, deterministic)
# --------------------------------------------------------------------------
# Common English stopwords: stripped before computing query-term overlap so
# that "should we use event sourcing" reduces to its content terms.
_STOPWORDS = frozenset("""
a an the and or but if then else of to in on for with without by from as at
is are was were be been being do does did will would can could should shall
may might must this that these those it its we our you your they their i me
my how what why when where which who whom whose versus vs per via into about
above below up down out over under again further once here there all any both
each few more most other some such no nor not only own same so than too very
""".split())


def _content_terms(text):
    """Lowercased content words of text, stopwords removed."""
    toks = re.findall(r"[a-z0-9]+", text.lower())
    return [t for t in toks if t not in _STOPWORDS and len(t) > 2]


def _relevance(query_terms, result):
    """Fraction of query content terms appearing in a result's title+snippet.

    0.0 = no overlap (off-topic), 1.0 = every term present. This is a cheap
    lexical proxy for semantic fit; it is deliberately conservative so we
    only flag clearly-off-topic results, never penalize a good match that
    happens to phrase things differently.
    """
    if not query_terms:
        return 1.0
    blob = ((result.get("title") or "") + " " + (result.get("snippet") or "")).lower()
    hay = set(re.findall(r"[a-z0-9]+", blob))
    hit = sum(1 for t in query_terms if t in hay)
    return hit / float(len(query_terms))


def _facet_satisfied(rows):
    """A facet is 'satisfied' when it has at least one result with a
    non-empty snippet (i.e. real evidence, not just a title)."""
    return len([r for r in rows if r.get("snippet")]) >= 1


def gap_audit(facets, evidence, query=""):
    """Structured Evidence Assessment. Returns (confirmed, gaps):
    confirmed = facets with genuinely relevant evidence; gaps = facet
    labels lacking it. A facet counts as satisfied only if it has at least
    one result that is BOTH non-empty AND lexically relevant to the query
    (>= _REL_FLOOR term overlap). Presence alone is not satisfaction: an
    aggregator can return off-topic results for an out-of-corpus query, and
    treating those as evidence would falsely close the gap (the failure
    mode this check exists to prevent). The gap list drives refinement."""
    qterms = _content_terms(query) if query else []
    confirmed, gaps = [], []
    for f in facets:
        rows = evidence.get(f["facet"], [])
        relevant = [r for r in rows
                    if r.get("snippet") and _relevance(qterms, r) >= _REL_FLOOR]
        if relevant:
            confirmed.append(f["facet"])
        else:
            gaps.append(f["facet"])
    return confirmed, gaps


def refine_query(base_query, facet_label, intent):
    """Generate a targeted re-query for a gap facet. This is the Adaptive
    Query Refinement step: narrow toward what is missing, not broader."""
    nudges = {
        "prerequisites": "required versions setup environment",
        "steps": "complete worked example walkthrough",
        "pitfalls": "known issues debugging solutions",
        "config": "default values flags reference documentation",
        "alternatives": "when to use tradeoffs recommendation",
        "definition": "precise definition terminology",
        "mechanism": "internals architecture detailed",
        "comparison": "feature matrix benchmark",
        "examples": "real world case study",
        "limits": "drawbacks edge cases",
        "overview": "summary key points",
    }
    nudge = nudges.get(facet_label, "details")
    return "%s %s" % (base_query, nudge)


def iterate(query, facets, evidence, max_rounds=3):
    """Gap-driven refinement loop. Re-queries only the gap facets each
    round, merging new evidence in. Halts when no gaps remain OR when
    max_rounds is reached (enumerated completeness, not a fixed count).
    Returns (evidence, rounds_used, final_gaps)."""
    rounds = 1
    while rounds < max_rounds:
        _confirmed, gaps = gap_audit(facets, evidence, query)
        if not gaps:
            break
        progressed = False
        for label in gaps:
            rq = refine_query(query, label, None)
            seen = {r["url"] for r in evidence.get(label, [])}
            added = 0
            for r in search_aggregator(rq, limit=5):
                if r["url"] in seen:
                    continue
                seen.add(r["url"])
                evidence.setdefault(label, []).append(r)
                added += 1
            if added:
                progressed = True
        rounds += 1
        if not progressed:
            break  # refinement stopped yielding: further rounds are wasted
    _confirmed, gaps = gap_audit(facets, evidence, query)
    return evidence, rounds, gaps


# --------------------------------------------------------------------------
# stage 5: skeleton assembly
# --------------------------------------------------------------------------
def _dedupe_across(evidence):
    """Map url -> first-seen result, preserving order, for the source list."""
    seen = {}
    order = []
    for facet, rows in evidence.items():
        for r in rows:
            if r["url"] not in seen:
                seen[r["url"]] = r
                order.append(r["url"])
    return order, seen


def assemble_skeleton(query, intent, evidence, rounds, gaps):
    """Build the research document: an outline-first (skeleton) synthesis
    scaffold. Each section is a facet; under it, the confirmed sources are
    listed with inline citation markers [n]. Sections that could not be
    filled carry an explicit GAP marker rather than silence. Conflicts are
    flagged, not merged (two sources disagreeing is itself a finding).

    Returns (topic, synthesis_body, sources_list, notes)."""
    order, urlmap = _dedupe_across(evidence)
    # citation index by url
    idx = {u: i + 1 for i, u in enumerate(order)}

    lines = []
    lines.append("# %s" % query.strip())
    lines.append("")
    lines.append("Intent: **%s**. Coverage: %d of %d facets sourced after %d "
                 "round(s)." % (intent, len(evidence) - len(gaps), len(evidence), rounds))
    lines.append("")

    cited = set()          # urls already placed in an earlier section
    conflicts = []         # (url, facet_a, facet_b) same source, two facets
    seen_in = {}           # url -> first facet that cited it
    for f in evidence:  # preserve facet order
        rows = evidence.get(f, [])
        filled = [r for r in rows if r.get("snippet")]
        lines.append("## %s" % f.replace("_", " ").capitalize())
        if not filled:
            lines.append("- GAP: no sourced evidence found for this facet; "
                         "needs targeted retrieval or manual review.")
            lines.append("")
            continue
        # prefer sources not yet cited elsewhere, so each section adds
        # distinct evidence (Decompose-Retrieve-Cite); fall back to overlap
        # only when a facet has no fresh material left.
        fresh = [r for r in filled if r["url"] not in cited]
        chosen = fresh[:6] if len(fresh) >= 2 else filled[:6]
        if not chosen:
            lines.append("- GAP: only previously-cited sources apply here.")
            lines.append("")
            continue
        for r in chosen:
            cite = idx[r["url"]]
            snippet = r["snippet"].strip()
            # track cross-facet reuse: same source under two facets is a
            # conflict signal worth surfacing, not silent repetition.
            if r["url"] in seen_in and seen_in[r["url"]] != f:
                conflicts.append((r["url"], seen_in[r["url"]], f))
            seen_in.setdefault(r["url"], f)
            cited.add(r["url"])
            # keep citation inline with the claim it supports
            lines.append("- %s [%d]" % (snippet, cite))
        lines.append("")

    # source list with numbered citations
    lines.append("## Sources")
    for u in order:
        r = urlmap[u]
        title = r["title"] or u
        lines.append("%d. %s -- %s" % (idx[u], title, u))
    lines.append("")

    body = "\n".join(lines)

    # notes: completeness + conflict surfacing
    note_bits = []
    if gaps:
        note_bits.append("Unsourced facets (gaps): " + ", ".join(gaps) + ".")
    else:
        note_bits.append("All facets sourced.")
    if conflicts:
        # dedupe to (facet_a, facet_b, url) with facets ordered for stability
        uniq = sorted({(min(a, b), max(a, b), u) for (u, a, b) in conflicts})
        note_bits.append("Cross-facet source overlap flagged for review: "
                         + "; ".join("%s<->%s (%s)" % (fa, fb, u[:40])
                                     for (fa, fb, u) in uniq[:5]) + ".")
    note_bits.append("This is a citation-grounded skeleton: each claim carries "
                     "a source index; a reviewer should expand sections into "
                     "prose and verify executable artifacts before relying on "
                     "them.")
    notes = " ".join(note_bits)

    topic = query.strip()[:180]
    return topic, body, order, notes


# --------------------------------------------------------------------------
# stage 6: verified storage
# --------------------------------------------------------------------------
def store_synthesis(topic, query, body, sources, notes):
    """POST the assembled skeleton to /ingest/research. Retries are handled
    inside post_json; the endpoint is idempotent by slug so a retry after a
    dropped connection cannot create duplicates. Returns the response dict.
    On total failure, stages the payload to /tmp and reports the path."""
    payload = {
        "topic": topic,
        "query": query,
        "synthesis": body,
        "sources": sources[:12],
        "notes": notes,
    }
    try:
        status, resp = post_json(INGEST + "/ingest/research", payload)
        if status in (200, 201, 202):
            return {"stored": True, "status": status, "resp": resp}
    except RuntimeError as e:
        # persistent failure: stage for manual retry, per protocol
        stage = "/tmp/research-pipeline-staged-%d.json" % int(time.time())
        try:
            with open(stage, "w") as fh:
                json.dump(payload, fh)
            return {"stored": False, "staged": stage, "error": str(e)}
        except Exception as e2:  # noqa: BLE001
            return {"stored": False, "error": "%s / stage-fail %s" % (e, e2)}
    return {"stored": False, "error": "unexpected status", "resp": resp}


# --------------------------------------------------------------------------
# orchestration
# --------------------------------------------------------------------------
def run(query, max_rounds=3, limit=6, store=True, verify_artifacts=False, execute_artifacts=False):
    """Full pipeline. Returns a result dict with every stage's output so
    the connected agent can consume the skeleton and, if desired, expand it.
    """
    query = (query or "").strip()
    if len(query) < 3:
        return {"error": "query too short"}

    intent, scores = classify_intent(query)
    facets = plan_facets(query, intent)
    evidence = fanout(facets, limit=limit)
    evidence, rounds, gaps = iterate(query, facets, evidence, max_rounds=max_rounds)
    topic, body, sources, notes = assemble_skeleton(query, intent, evidence, rounds, gaps)

    # P3: executable-artifact verification. Extract code/commands from the
    # gathered evidence snippets and verify them before they are trusted.
    # Static verification is cheap and always safe; sandboxed execution is
    # opt-in (execute_artifacts) and gated by a danger screen.
    artifacts = []
    if verify_artifacts:
        try:
            import importlib.util as _ilu
            _sp = _ilu.spec_from_file_location(
                "av", os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                   "artifact-verify.py"))
            _av = _ilu.module_from_spec(_sp)
            _sp.loader.exec_module(_av)
            # concatenate all evidence snippets into one document to scan
            blob = "\n".join(
                r.get("snippet", "")
                for rows in evidence.values() for r in rows)
            artifacts = _av.verify_text(blob, execute=execute_artifacts)
        except Exception as e:  # noqa: BLE001 - verification must not break a run
            artifacts = [{"lang": "?", "verdict": "needs-review",
                          "detail": "verifier-error:%s" % str(e)[:80],
                          "code_preview": ""}]

    result = {
        "query": query,
        "intent": intent,
        "intent_scores": scores,
        "facets": [f["facet"] for f in facets],
        "rounds": rounds,
        "gaps": gaps,
        "n_sources": len(sources),
        "topic": topic,
        "synthesis": body,
        "sources": sources,
        "notes": notes,
    }
    if verify_artifacts:
        result["artifacts"] = artifacts
        try:
            import importlib.util as _ilu2
            _sp2 = _ilu2.spec_from_file_location(
                "av2", os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                    "artifact-verify.py"))
            _av2 = _ilu2.module_from_spec(_sp2)
            _sp2.loader.exec_module(_av2)
            result["artifact_summary"] = _av2.summarize(artifacts)
        except Exception:  # noqa: BLE001
            pass
    if store:
        result["storage"] = store_synthesis(topic, query, body, sources, notes)
    return result


def main():
    ap = argparse.ArgumentParser(description="Fleetdex deep-research pipeline")
    ap.add_argument("query", nargs="?", help="research query")
    ap.add_argument("--json", help="JSON with {query, max_rounds?, limit?, store?}")
    ap.add_argument("--no-store", action="store_true", help="do not POST to ingest")
    ap.add_argument("--max-rounds", type=int, default=3)
    ap.add_argument("--limit", type=int, default=6)
    ap.add_argument("--verify-artifacts", action="store_true",
                    help="statically verify code/commands in evidence")
    ap.add_argument("--execute-artifacts", action="store_true",
                    help="also run safe artifacts in a no-network sandbox")
    args = ap.parse_args()

    if args.json:
        cfg = json.loads(args.json)
        query = cfg.get("query", "")
        max_rounds = int(cfg.get("max_rounds", args.max_rounds))
        limit = int(cfg.get("limit", args.limit))
        store = bool(cfg.get("store", not args.no_store))
        verify_artifacts = bool(cfg.get("verify_artifacts", args.verify_artifacts))
        execute_artifacts = bool(cfg.get("execute_artifacts", args.execute_artifacts))
    else:
        query = args.query or ""
        max_rounds = args.max_rounds
        limit = args.limit
        store = not args.no_store
        verify_artifacts = args.verify_artifacts
        execute_artifacts = args.execute_artifacts

    res = run(query, max_rounds=max_rounds, limit=limit, store=store,
              verify_artifacts=verify_artifacts, execute_artifacts=execute_artifacts)
    print(json.dumps(res, indent=2, ensure_ascii=False))
    # non-zero exit only on hard failure (no query), not on gaps
    sys.exit(1 if res.get("error") else 0)


if __name__ == "__main__":
    main()