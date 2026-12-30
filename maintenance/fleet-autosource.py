#!/usr/bin/env python3
"""fleet-autosource: Tier-3 auto-sourcing for Fleetdex.

Closes the loop: search gaps -> discovery -> candidate scoring -> ingestion.

Flow (each run):
  1. Pull gaps from fleet-index :8895/gaps (high-hit unanswered queries).
  2. For each gap term not yet sourced, query local meta-search (rustxng)
     for "<term> official documentation" candidates.
  3. Score candidates:
       - domain quality (official-docs TLDs/patterns >> random repos)
       - repo-name match (GitHub repo whose name contains the term = strong)
       - doc-density probe (fetch, count headings/code blocks/paragraphs)
       - dedup against already-indexed sources + previously proposed URLs
  4. Ingest top candidates via fleet-index /crawl-add endpoint (or direct
     sources.json merge when run in --apply mode).
  5. Log every decision to autosource-log.json (reversible audit trail).

Safety:
  - dry-run by default: proposals only, nothing is ingested
  - --apply: merges approved sources into fleet-index-sources.json
  - per-host rate limit + robots.txt (inherited politeness rules)
  - everything stays on this machine (discovery uses LOCAL rustxng)
"""
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
INDEX_URL = os.environ.get("AUTOSOURCE_INDEX", "http://127.0.0.1:8895")
DISCOVERY_URL = os.environ.get("AUTOSOURCE_DISCOVERY", "http://127.0.0.1:29483")
SOURCES_FILE = os.environ.get("AUTOSOURCE_SOURCES",
                              os.path.join(HERE, "fleet-index-sources.json"))
LOG_FILE = os.path.join(HERE, "autosource-log.json")
UA = "fleet-autosource/0.1 (personal index auto-sourcing; polite, rate-limited)"
FETCH_TIMEOUT = 15
PER_HOST_INTERVAL = 1.5
MAX_CANDIDATES_PER_TERM = 6
MAX_NEW_SOURCES_PER_RUN = 3
MIN_HITS_TO_ACT = 2          # a gap must be searched >= this many times
MAX_TERMS_PER_RUN = 5

_last_fetch = {}

# domains/patterns that strongly signal official documentation
DOC_DOMAIN_PATTERNS = [
    (r"\.readthedocs\.io$", 10),
    (r"^(docs|developer|dev)\.", 9),
    (r"\.dev$", 6),
    (r"kubernetes\.io$", 10),
    (r"helm\.sh$", 10),
    (r"\.org$", 4),
    (r"learn\.", 7),
]
BAD_DOMAIN_PATTERNS = [
    (r"docs\.google\.com$", -8),   # random slide decks: topical but not a source
    (r"stackoverflow\.com$", -5),
    (r"reddit\.com$", -6),
    (r"github\.com$", 0),      # neutral: repo-name match decides
    (r"medium\.com$", -3),
    (r"(dev|hashnode|twitter|x)\.com$", -4),
    (r"quora\.com$", -5),
]
# domains that are NEVER documentation sources regardless of score
EXCLUDED_DOMAINS = [
    r"wikimedia\.org$", r"phabricator\.", r"wikipedia\.org$",
    r"linkedin\.com$", r"facebook\.com$", r"youtube\.com$",
    r"archive\.org$", r"bugs\.", r"issues\.",
]


def _excluded(host):
    return any(re.search(p, host) for p in EXCLUDED_DOMAINS)


def _log(msg):
    print(time.strftime("%H:%M:%S"), msg, flush=True)


def _http_json(url, timeout=FETCH_TIMEOUT):
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8", "replace"))


def _fetch_text(url):
    host = urllib.parse.urlsplit(url).netloc
    now = time.time()
    last = _last_fetch.get(host, 0)
    wait = PER_HOST_INTERVAL - (now - last)
    if wait > 0:
        time.sleep(wait)
    _last_fetch[host] = time.time()
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    try:
        with urllib.request.urlopen(req, timeout=FETCH_TIMEOUT) as r:
            return r.read().decode("utf-8", "replace")
    except Exception as e:
        _log("  fetch fail %s: %s" % (url[:70], str(e)[:60]))
        return None


def _robots_ok(url):
    try:
        sp = urllib.parse.urlsplit(url)
        rp = urllib.request.robotparser.RobotFileParser()
        rp.set_url(sp.scheme + "://" + sp.netloc + "/robots.txt")
        rp.read()
        return rp.can_fetch(UA, url)
    except Exception:
        return True


def get_gaps():
    d = _http_json(INDEX_URL + "/gaps?limit=50")
    return [g for g in d.get("gaps", []) if g.get("hits", 0) >= MIN_HITS_TO_ACT]


def gap_terms(gaps, existing_sources):
    """Extract actionable search terms from gaps, skipping ones we already cover."""
    covered = set()
    for s in existing_sources:
        covered.add(s.get("name", "").lower().replace("-docs", ""))
    terms = []
    seen = set()
    for g in sorted(gaps, key=lambda x: -x.get("hits", 0)):
        q = g.get("query", "").lower()
        words = [w for w in re.split(r"[^a-z0-9]+", q) if len(w) >= 3]
        if not words:
            continue
        key = words[0]
        if key in seen:
            continue
        # skip if an existing source name already covers this topic
        if any(key in c or c in key for c in covered):
            continue
        seen.add(key)
        terms.append({"term": " ".join(words[:3]), "hits": g.get("hits", 0)})
        if len(terms) >= MAX_TERMS_PER_RUN:
            break
    return terms


def canonical_candidates(term):
    """Directly probe likely canonical domains for the term. Authoritative
    docs usually live at <term>.sh / <term>.io / <term>.dev or docs.<term>.com,
    NOT in whatever meta-search happened to rank. Returns existing doc URLs."""
    key = re.split(r"[^a-z0-9]+", term.lower().split()[0] if term else "")
    key = key[0] if key and key[0] else term.lower().split()[0]
    tld_guesses = [key + ".sh", key + ".io", key + ".dev", key + ".org",
                   "docs." + key + ".com", "www." + key + ".com"]
    found = []
    for dom in tld_guesses:
        for path in ["/docs", "/docs/", "/en/latest/", "/latest/", "/"]:
            url = "https://" + dom + path
            try:
                req = urllib.request.Request(url, headers={"User-Agent": UA}, method="HEAD")
                with urllib.request.urlopen(req, timeout=6) as r:
                    if r.status == 200:
                        found.append(url.rstrip("/") + ("/" if path == "/" else ""))
                        break
            except Exception:
                continue
        time.sleep(0.2)
    return found


def discover(term):
    """Query local rustxng for documentation candidates."""
    q = urllib.parse.quote(term + " official documentation")
    try:
        d = _http_json(DISCOVERY_URL + "/search?q=" + q + "&format=json&categories=general",
                       timeout=20)
    except Exception as e:
        _log("discovery fail for %r: %s" % (term, str(e)[:60]))
        return []
    urls = []
    for r in d.get("results", [])[:25]:
        u = r.get("url", "")
        if u.startswith("http") and u not in urls:
            urls.append(u)
    return urls[:MAX_CANDIDATES_PER_TERM * 3]


def score_domain(url, term):
    host = urllib.parse.urlsplit(url).netloc.lower()
    score = 0
    for pat, pts in DOC_DOMAIN_PATTERNS:
        if re.search(pat, host):
            score += pts
    for pat, pts in BAD_DOMAIN_PATTERNS:
        if re.search(pat, host):
            score += pts
    # GitHub: strong if the repo name contains the term's key word
    if "github.com" in host:
        key = re.split(r"[^a-z0-9]", term.lower())[0]
        path = urllib.parse.urlsplit(url).path.lower()
        if key and key in path:
            score += 6
        else:
            score -= 3   # random repo, not the project's own
    return score


def _probe(url, term):
    """Fetch a candidate ONCE; return (density, mentions). Density counts
    docs structure (headings/code/paragraphs), capped so huge non-docs pages
    cannot outscore real documentation. Mentions counts how many of the
    term's words actually appear in the page text (relevance gate)."""
    html = _fetch_text(url)
    if not html:
        return -99, 0
    heads = len(re.findall(r"<h[1-4][^>]*>", html, re.I))
    pres = len(re.findall(r"<pre[^>]*>", html, re.I))
    paras = len(re.findall(r"<p[^>]*>", html, re.I))
    density = min(heads * 2 + pres * 3 + min(paras, 30), 40)
    text = re.sub(r"<[^>]+>", " ", html).lower()
    # generic filler words match everything and prove nothing topical:
    # exclude them from the relevance count.
    generic = {"learn", "learning", "development", "documentation", "guide",
               "web", "site", "start", "started", "getting", "basics",
               "using", "use", "tools", "tool", "module", "modules",
               "overview", "introduction", "intro", "reference", "api",
               "example", "examples", "tutorial", "tutorials", "how", "why"}
    words = [w for w in re.split(r"[^a-z0-9]+", term.lower()) if len(w) >= 3]
    specific = [w for w in words if w not in generic]
    if not specific:
        specific = words  # term was all-generic; fall back to all words
    hits = [w for w in specific if w in text]
    mentions = len(hits)
    # relevance gate strength: require at least half the specific words
    # (min 2 when the term has 4+ specific words) -- one lucky generic-ish
    # hit no longer passes.
    need = 1
    if len(specific) >= 4:
        need = 2
    if len(specific) >= 6:
        need = 3
    if len(hits) < need:
        return density, -need  # negative marker: gate failed
    # title/heading gate: at least one specific term word must appear in the
    # <title> or an <h1>/<h2>. A page merely containing the word somewhere in
    # a huge body (MDN reference pages) is not about the term.
    title_m = re.search(r"<title[^>]*>(.*?)</title>", html, re.I | re.S)
    head_m = re.findall(r"<h[12][^>]*>(.*?)</h[12]>", html, re.I | re.S)
    headline = re.sub(r"<[^>]+>", " ", (title_m.group(1) if title_m else "") + " " + " ".join(head_m)).lower()
    frac = (sum(1 for w in specific if w in headline) / len(specific)) if specific else 0.0
    if frac < 0.6:
        return density, -need  # title/heading barely topical: not a page about the term
    return density, mentions


def load_state():
    if os.path.exists(LOG_FILE):
        with open(LOG_FILE) as fh:
            return json.load(fh)
    return {"proposed": [], "ingested": [], "rejected": []}


def save_state(state):
    with open(LOG_FILE, "w") as fh:
        json.dump(state, fh, indent=1)


def main():
    apply_mode = "--apply" in sys.argv
    _log("fleet-autosource starting (%s)" % ("APPLY" if apply_mode else "DRY-RUN"))

    state = load_state()
    # legacy entries (list-crawl records with a "urls" array) have no "url"
    # key -- skip them rather than crash the hourly run.
    proposed_urls = ({p["url"] for p in state["proposed"] if isinstance(p, dict) and "url" in p}
                     | {p["url"] for p in state["ingested"] if isinstance(p, dict) and "url" in p})

    with open(SOURCES_FILE) as fh:
        sources_doc = json.load(fh)
    existing = sources_doc.get("sources", [])

    gaps = get_gaps()
    if not gaps:
        _log("no qualifying gaps (min %d hits); nothing to do" % MIN_HITS_TO_ACT)
        return
    _log("gaps: %s" % [(g["query"], g["hits"]) for g in gaps])

    terms = gap_terms(gaps, existing)
    if not terms:
        _log("all gap topics already covered by existing sources")
        return

    new_sources = []
    for t in terms[:MAX_NEW_SOURCES_PER_RUN]:
        term = t["term"]
        _log("term %r (hits=%d): discovering..." % (term, t["hits"]))
        # canonical-domain probe first: authoritative docs beat meta-search luck
        canon = canonical_candidates(term)
        if canon:
            _log("  canonical hit(s): %s" % ", ".join(canon))
        cands = canon + discover(term)
        scored = []
        for u in cands:
            if u in proposed_urls:
                continue
            host = urllib.parse.urlsplit(u).netloc.lower()
            if _excluded(host):
                continue
            ds = score_domain(u, term)
            if ds < 0:
                continue
            if not _robots_ok(u):
                continue
            dd, mentions = _probe(u, term)
            # relevance gate: page must actually discuss the term.
            # _probe returns a negative marker when the gate failed with the
            # exact number of word-hits needed; skip and log it.
            if mentions < 1:
                _log("  skip (weak term coverage %d): %s" % (mentions, u[:70]))
                continue
            total = ds + dd + mentions * 2
            scored.append((total, ds, dd, u))
            time.sleep(0.3)
        scored.sort(key=lambda x: -x[0])
        if not scored:
            _log("  no viable candidates for %r" % term)
            continue
        total, ds, dd, best = scored[0]
        _log("  best: %s (domain=%d density=%d total=%d)" % (best[:70], ds, dd, total))
        # auto-ingest bar: must be relevant (mentioned) AND not a random repo.
        # We re-check mentions cheaply: canonical hits and domain>=4 pass;
        # anything relying purely on density from an unknown domain is rejected.
        host = urllib.parse.urlsplit(best).netloc.lower()
        is_canonical = any(best.startswith(c) for c in canon)
        if not is_canonical and ds < 4:
            _log("  rejected: %s not canonical and domain_score %d < 4" % (best[:60], ds))
            state["rejected"].append({"url": best, "term": term, "score": total,
                                      "ts": int(time.time())})
            continue
        if total < 8:
            _log("  rejected: score %d below threshold 8" % total)
            state["rejected"].append({"url": best, "term": term, "score": total,
                                      "ts": int(time.time())})
            continue
        name = re.sub(r"[^a-z0-9]+", "-", term.lower()).strip("-") + "-auto"
        new_sources.append({"name": name, "kind": "list", "urls": [best],
                            "max_pages": 5,
                            "_autosource": {"term": term, "score": total,
                                            "domain_score": ds, "density": dd,
                                            "ts": int(time.time())}})
        state["proposed"].append({"url": best, "term": term, "score": total,
                                  "ts": int(time.time())})
        proposed_urls.add(best)

    if not new_sources:
        _log("no new sources proposed this run")
        save_state(state)
        return

    if apply_mode:
        existing.extend(new_sources)
        sources_doc["sources"] = existing
        with open(SOURCES_FILE, "w") as fh:
            json.dump(sources_doc, fh, indent=1)
        for s in new_sources:
            state["ingested"].append(s | {"ts": int(time.time())})
        _log("APPLIED: %d new source(s) merged into %s" % (len(new_sources), SOURCES_FILE))
        # trigger recrawl so the new sources get indexed immediately
        try:
            urllib.request.urlopen(INDEX_URL + "/crawl", data=b"", timeout=5)
            _log("recrawl triggered")
        except Exception:
            pass
    else:
        _log("DRY-RUN: proposals (not ingested):")
        for s in new_sources:
            _log("  %s -> %s" % (s["name"], s["_autosource"]))
    save_state(state)
    _log("done")


if __name__ == "__main__":
    main()