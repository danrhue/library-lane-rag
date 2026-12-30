# SPEC: fleet-index — Private Curated-Source Search Tier (Path 2 PoC)

Status: DRAFT for approval · Author: agent · Date: 2026-12-22
Target node: a lightweight LAN host — no ufw, pure-LAN friendly
Goal: a self-hosted index of curated sources, exposed to the search-aggregator as a
new tier ("ownindex"), ranked by the existing EWMA/quality machinery. No cloud deps.

---

## 1. Architecture overview

```
sources.yaml ──► fleet-index-crawler ──► SQLite FTS5 index ──► fleet-index HTTP API
                  (firecrawl-local or        (BM25 scoring)       :8895 /q?query=...
                   pure-python fetcher)                            ▲
                                                                   │ new tier: "ownindex"
searxng/rustxng/vertical/... ──────────────────────────────────────┤
                                                                   ▼
                                                    search-aggregator (all nodes)
                                                    · ownindex = just another tier
                                                    · EWMA ranks it honestly
                                                    · /research RRF-fuses private + meta hits
```

Design rules (inherited from the fleet):
- stdlib-first; external deps only where they earn their place
- one systemd user service per node, port-documented, ufw-noted
- never blocks the aggregator's request path beyond its own timeout budget
- everything runnable on ONE node first; shardable later

---

## 2. Components

### 2.1 Index store — SQLite FTS5 (decision: confirmed)
- Zero new services (sqlite3 is in Python stdlib on all nodes).
- Schema:

```sql
CREATE VIRTUAL TABLE pages USING fts5(
  url UNINDEXED, title, body, source UNINDEXED,
  tokenize = 'porter unicode61'
);
CREATE TABLE meta (
  url TEXT PRIMARY KEY, source TEXT, fetched_at INTEGER,
  etag TEXT, last_modified TEXT, content_hash TEXT, status INTEGER DEFAULT 200
);
```

- `porter` stemmer gives us BM25 + morphological matching for free — aligns
  with the aggregator's own _stem() philosophy.
- Size budget: ~10k pages × ~5KB text ≈ 50-100MB. Trivial for the host.
- Embeddings column deferred (Phase 3, hybrid search) — schema leaves room.

### 2.2 Crawler/extractor — two-stage decision
Stage A (PoC): pure-python fetcher (urllib + a tiny readability extractor).
  Rationale: our curated docs sites are mostly server-rendered; no JS needed;
  keeps the PoC dependency-free and fast to stand up. trafilatura is the
  escape hatch if extraction quality is poor (pip install, pure-python deps).
Stage B (if/when needed): firecrawl-local binary for JS-heavy or stubborn sites.
  - FIRECRAWL_CLOUD=off guarantees nothing leaves the machine.
  - One binary, serves v2 API on localhost; we'd call it via http_get like
    our other tiers. Not needed for the initial source list (to be confirmed).

Crawler behavior (politeness is non-negotiable):
- Per-host rate limit: 1 request / 1.5s, single-threaded per host.
- Identify as: "fleet-index/0.1 (+personal AI research index; contact: operator)".
- Honor robots.txt (urllib.robotparser), honor 429 Retry-After, back off on 5xx.
- Conditional GET (ETag/Last-Modified) on re-crawl → near-free freshness checks.
- Max pages/source per run (default 200) and max depth (default 2) — curated
  means bounded, not a web crawl.

### 2.3 Source configuration — sources.yaml
```yaml
sources:
  - name: sqlite-docs
    kind: sitemap            # sitemap | rss | list | repo
    url: https://www.sqlite.org/docs.html
    match: "sqlite.org"      # only stay on this host
    depth: 2
    max_pages: 100
  - name: some-blog
    kind: rss
    url: https://example.com/feed.xml
  - name: my-repo-readme
    kind: list
    urls:
      - https://github.com/user/repo/blob/main/README.md
```
- kind=sitemap: parse sitemap.xml, filter by host, take newest N (Last-Modified).
- kind=rss: each entry's link becomes a page.
- kind=list: explicit URLs (docs homepages, changelogs, READMEs).
- kind=repo (Phase 3): GitHub API tree walk of a repo's docs/ folder.

### 2.4 HTTP API — fleet-index service (:8895)
Pure-python stdlib http.server (same pattern as search-aggregator):
- GET /q?query=<q>&limit=10
  → BM25-ranked rows from FTS5 (MATCH query, built-in bm25() ordering),
    snippet() highlights, results tagged source= + url + title + snippet.
  → Response shape mirrors our tiers so the aggregator can ingest it:
    {"results": [{"title","url","snippet","source":"ownindex","engine":"fts5"}],
     "n": N, "query": q}
- GET /healthz → {"status":"ok","pages":N,"last_crawl":ts,"sources":{...}}
- GET /stats → per-source page counts, last-fetched, index size.
- POST /crawl → trigger a crawl run now (auth: LAN-only + token header
  FLEET_INDEX_TOKEN, same as aggregator peer trust model).
- Crawl runs in a background thread; /crawl returns 202 immediately.

### 2.5 Aggregator integration — new tier "ownindex"
- Add to TIER_NAMES + TIER_FUNCS on ALL 4 nodes (small patch, same pattern as
  every tier we've added):

```python
# NOTE (2026-12-28): direct :8895 access now requires a bearer token on writes.
# Preferred base for aggregators/lanes: SB token-injecting proxy (no token needed):
OWNINDEX_URL = os.environ.get("AGGREGATOR_OWNINDEX", "http://127.0.0.1:8899/fleetdex")
def try_tier_ownindex(q):
    data = json.loads(http_get(OWNINDEX_URL + "/q?q=" + urllib.parse.quote(q), timeout=6))
    res = data.get("results", [])
    if len(res) < 1: return None
    return res  # already in tier shape; engine=fts5 feeds per-engine stats
```

- Placement: NOT forced first — it earns rank via the existing EWMA quality
  blend like everything else. Expectation: it will win on curated-domain
  queries ("sqlite fts5 tokenize"), lose on general queries; that's correct
  behavior and the dashboard will show it.
- ufw: the host has no ufw → no firewall work needed.
  LAN reachability to :8895 must be confirmed from SB before integration.
- /events, /engines, dashboard: zero changes needed — engine "fts5" will
  appear automatically in per-engine quality grids.

---

## 3. Phased plan

Phase 1 — PoC on the host (~1 day):
  1. Write fleet-index.py (API + FTS5 + pure-python crawler), sources.yaml
     with 5-10 operator-chosen sites, systemd user unit :8895.
  2. First crawl of the source list; report page counts + index size.
  3. Query tests: exact-phrase, partial, BM25 ordering sanity.
  4. Latency check: /q p50 < 100ms target on a 10k-page index.

Phase 2 — Aggregator integration (~half day):
  5. Patch ownindex tier into all 4 nodes' aggregators (backup-first workflow).
  6. Rotate real queries; watch ownindex earn/lose rank on the dashboard.
  7. /research with RRF: confirm private hits fuse with meta hits correctly.

Phase 3 — Freshness + depth (later, optional):
  8. Cron re-crawl (hourly) with conditional GETs; changedetection.io for
     stubborn pages that lack ETags.
  9. trafilatura upgrade if extraction quality disappoints.
 10. firecrawl-local for JS-heavy sources IF the list grows such sites.
 11. Embeddings column + hybrid BM25+vector rerank (the research we did).
 12. kind=repo GitHub tree ingestion.

---

## 4. Success criteria (PoC)

- [ ] index :8895 healthy, LAN-reachable from the aggregator node (curl /healthz 200)
- [ ] ≥ 5 sources indexed, ≥ 500 pages, index < 200MB
- [ ] /q returns BM25-ranked, snippet-highlighted results in < 100ms p50
- [ ] ownindex tier appears in aggregator /tiers on all 4 nodes
- [ ] Dashboard shows "fts5" in per-engine grid after real queries
- [ ] /research output visibly includes ownindex-sourced results when relevant
- [ ] Crawler obeys robots.txt + rate limits (verified in crawl log)

## 5. Open questions for the operator

1. SOURCE LIST — which sites/feeds/repos should the first index cover?
   (This is the only real blocker. Examples: SQLite docs, Python docs,
   specific blogs, your repos, arXiv categories, RFCs...)
2. firecrawl-local now or later? (PoC defaults to later/pure-python.)
3. Crawl cadence for PoC: one-shot manual, or daily cron from day one?
4. Should ownindex be allowed to SERVE first on exact-match queries, or
   strictly earn rank? (Spec defaults to: strictly earn rank.)