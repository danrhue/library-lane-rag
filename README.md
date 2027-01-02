# library-lane-rag

![library-lane-rag — your AI's library, checked in milliseconds. Self-hosted search aggregation and curated-source RAG: mechanisms only.](docs/img/social-preview.png)

Self-hosted **search aggregation** and **curated-source index ingestion** mechanisms —
the software only. No search engines are bundled (bring your own: SearXNG, rustxng,
Seasearch, or any JSON-shaped metasearch endpoint), and no index content ships with
the repo — you point it at your own curated sources and it builds and maintains its
own index.

Two independent daemons plus a monitoring console, all pure Python stdlib (an
optional embedding stack adds semantic recall):

```
                    ┌────────────────────────────────────────────┐
  your queries ───► │ search-aggregator  (:8890)                 │
                    │  · multi-tier failover across engines      │
                    │  · adaptive tier ranking (EWMA +           │
                    │    Thompson sampling)                      │
                    │  · cross-node fan-out fallback             │
                    │  · event archive + /events monitoring API  │
                    └───────┬───────────────────────┬────────────┘
                            │ "ownindex" tier       │ engines you configure
                            ▼                       ▼
                    ┌────────────────────┐   SearXNG / rustxng /
                    │ fleetdex index     │   vertical APIs (yours)
                    │ (:8895)            │
                    │  · SQLite FTS5     │
                    │  · polite crawler  │
                    │  · harvest + ingest│
                    │  · token auth +    │
                    │    rate limiting   │
                    └─────────▲──────────┘
                              │ admin proxy (bearer injection)
                    ┌─────────┴──────────┐
                    │ dashboard (:8899)  │
                    │  monitoring console│
                    └────────────────────┘
```

## What it looks like

The monitoring console is a single dark-themed page with two views.

**Fleet Search** — node health, per-tier grades, engine stats, and the live activity feed:

![Fleet Search view: node health, tier grades, engines, and the activity feed](docs/img/console-search.png)

**Fleetdex** — the private index console: search, absorbed pages, coverage gaps, and KPIs:

![Fleetdex view: search, pages, gaps, and KPIs](docs/img/console-fleetdex.png)

**Source popup** — open any indexed page and see the rebuilt structure: preserved code fences, markdown tables, nested lists, and reflowed prose — the same structure recall returns to the AI:

![Source popup: rebuilt page view with intact code block, markdown table, and nested list](docs/img/console-source-popup.png)

## Layout

| Path | What it is |
|---|---|
| `search-aggregator/search-aggregator.py` | Multi-tier search failover with adaptive ranking, cross-node fallback, and fleet-wide health visibility. Calls out to search engines you configure; contains none. |
| `fleetdex/fleet-index.py` | The curated-source index server: polite crawler/extractor, SQLite FTS5 store, hybrid lexical+dense recall, harvest/ingest/feedback endpoints, token auth, per-client rate limiting. |
| `fleetdex/fleet_config.py` | Centralized validated configuration (fail-fast env parsing, dangerous-default warnings). |
| `fleetdex/fleet_security.py` | Bearer-token auth on mutating endpoints, token-bucket rate limiter, adversarial-content (prompt-injection) scanner. |
| `fleetdex/fleet_writeq.py` | Single-writer telemetry queue so recall/usage writes never contend on the request path. |
| `fleetdex/fleet_chunk.py` | Structure-aware chunker (fence/table-preserving) for chunk-level recall. |
| `fleetdex/fleet_topics.py` | Weighted-keyword topic classification for indexed pages. |
| `fleetdex/fleet_fetch.py` | Conditional-GET fetch + Jaccard-diff change detection helpers. |
| `dashboard.py` | Admin/monitoring console: search health (node/tier grades, engines, activity feed) and index admin (search, pages, gaps, KPIs). Proxies index writes with bearer-token injection. |
| `maintenance/` | Offline corpus tooling: quality audit, dedup, purge, re-extraction, watchdog, backups + restore drill, gap-closing autosourcer, deep-research pipeline + eval harness. |
| `tests/` + `run_tests.sh` | Unit tests for config/migrations, security, and the write queue. |
| `examples/fleet-index-sources.example.json` | Example source config (public docs sites). Replace with your own. |
| `deploy/` | Genericized systemd units for all three services. |
| `docs/SPEC-fleet-index.md` | Original design spec for the index tier. |

## Requirements

- Python 3.10+ (stdlib only for core operation)
- Optional, for dense/vector recall: `pip install sqlite-vec sentence-transformers`
  and a downloadable embedding model (default `BAAI/bge-small-en-v1.5`). Without it
  the index degrades gracefully to lexical-only recall.

## Quickstart (single node)

```bash
# 1. The index server (Fleetdex) — builds its own DB from your source list
cp examples/fleet-index-sources.example.json fleetdex/fleet-index-sources.json
#    ...edit the source list...
FLEET_INDEX_TOKEN="$(openssl rand -hex 16)" \
  python3 fleetdex/fleet-index.py            # listens on :8895

# trigger the first crawl (token required on mutating endpoints)
curl -s -X POST http://127.0.0.1:8895/crawl \
  -H "X-Fleet-Index-Token: $FLEET_INDEX_TOKEN"

# 2. The search aggregator — point it at your engines
AGGREGATOR_SEARXNG=http://127.0.0.1:8888 \
AGGREGATOR_OWNINDEX=http://127.0.0.1:8895 \
  python3 search-aggregator/search-aggregator.py   # listens on :8890

# 3. The monitoring console
echo "$FLEET_INDEX_TOKEN" > ~/.fleetdex_token && chmod 600 ~/.fleetdex_token
DASH_FLEETDEX=http://127.0.0.1:8895 \
  python3 dashboard.py                              # listens on :8899
```

Then:

```bash
# search (aggregator fans out to your configured engines)
curl 'http://127.0.0.1:8890/search?q=sqlite+fts5+limits'

# search the private index directly
curl 'http://127.0.0.1:8895/q?query=politeness+policy&limit=5'

# chunk-level recall (needs fleet_chunk.py + optional vectors)
curl 'http://127.0.0.1:8895/recall?q=conditional+get'
```

## Configuration

Everything is env-driven; nothing is hardcoded to a network.

### search-aggregator

| Env var | Default | Meaning |
|---|---|---|
| `AGGREGATOR_BIND` / `AGGREGATOR_PORT` | `0.0.0.0` / `8890` | listen address |
| `AGGREGATOR_SEARXNG` | `http://127.0.0.1:8888` | local SearXNG endpoint (your engine) |
| `AGGREGATOR_OWNINDEX` | `http://127.0.0.1:8895` | URL of your fleetdex index (the "ownindex" tier) |
| `AGGREGATOR_PEERS` | `[]` | JSON `[[name, ip, peer_port], ...]` for cross-node fan-out. Empty = single node, no peer tier. |
| `AGGREGATOR_SELF_PEER_PORT` | `8901` | this node's peer port |
| `AGGREGATOR_TIER_DISABLE` | — | comma-separated tiers to skip (e.g. `searxng`) |
| `AGGREGATOR_RANK` | `1` | adaptive tier ranking on/off |
| `AGGREGATOR_RANK_CONF_K` | `100` | sample-size confidence shrinkage |
| `AGGREGATOR_TS_ENABLED` | `1` | Thompson-sampling tier selection |
| `AGGREGATOR_RL_PER_IP_MIN` / `AGGREGATOR_RL_BURST` / `AGGREGATOR_RL_FANOUT_MIN` | `60`/`120`/`30` | rate limits |
| `AGGREGATOR_STATE_FILE` / `AGGREGATOR_EVENTS_ARCHIVE` | `aggregator-state.json` / `aggregator-events.jsonl` | persistence paths |
| `AGGREGATOR_FLEETDEX_TOKEN` | `""` | bearer token for index write endpoints reached through the aggregator |

Tier endpoints for other engines (`SOSEARCH_URL`, `METASEARCH_URL`, `RUSTXNG_URL`,
vertical/encyclopedic APIs) are module constants near the top of the file — edit
them to match whatever you run locally, or disable the tier via
`AGGREGATOR_TIER_DISABLE`.

### fleetdex index

| Env var | Default | Meaning |
|---|---|---|
| `FLEET_INDEX_PORT` / `FLEET_INDEX_BIND` | `8895` / `0.0.0.0` | listen address |
| `FLEET_INDEX_DB` | `./fleet-index.db` | SQLite database path |
| `FLEET_INDEX_SOURCES` | `./fleet-index-sources.json` | source list |
| `FLEET_INDEX_TOKEN` | `""` | bearer token; **empty disables auth on all write endpoints** (the server warns loudly at startup) |
| `FLEET_INDEX_RATE_LIMIT` | `100` | requests/min per client (token bucket) |
| `FLEETDEX_MAX_QUERY_LEN` | `2000` | query length cap |
| `FLEETDEX_BODY_CAP_MB` | `2` | POST body cap |
| `FLEETDEX_CHUNK_RECALL` | `1` | chunk-window recall vs first-match |
| `FLEETDEX_EMBED_MODEL` | `BAAI/bge-small-en-v1.5` | embedding model (optional) |

### dashboard

| Env var | Default | Meaning |
|---|---|---|
| `DASH_PORT` / `DASH_BIND` | `8899` / `0.0.0.0` | listen address |
| `DASH_AGG_PORT` | `8890` | aggregator port on each node |
| `DASH_NODES` | `[]` | JSON `[[name, ip], ...]` nodes to poll for health |
| `DASH_FLEETDEX` | `http://127.0.0.1:8895` | index server URL |
| `~/.fleetdex_token` | — | bearer token file (0600) the console injects on index writes |

## HTTP API surface

**Aggregator** (`:8890`): `GET /search?q=`, `/research`, `/tiers`, `/engines`,
`/health`, `/events?page=N` (paged append-only activity archive).

**Index** (`:8895`): reads open — `GET /q`, `/recall`, `/chunksearch`, `/codesearch`,
`/pages`, `/page`, `/text`, `/topics`, `/gaps`, `/analytics`, `/stats`, `/healthz`.
Writes token-gated — `POST /crawl`, `/harvest`, `/ingest/research`, `/ingest/source`,
`/feedback` (curation votes), `/admin/*`. The adversarial-content scanner flags
suspicious captured text rather than blocking it, so retrieval can down-weight it.

## Every source is rebuilt for the reader, not just the model

![Raw crawl vs rebuilt library: markup soup passes through the rebuild pipeline — junk gate, intact code fences, markdown tables, nested lists, reflowed prose — and comes out formatted for the dashboard reader and whole-chunk recall for the AI.](docs/img/rebuild-pipeline.png)

Most RAG pipelines store whatever the crawler grabbed and hope the embedding
model copes. This stack treats extraction as a first-class feature: every page
you curate is rebuilt into clean, readable structure before it is indexed —
the same structure a human would want to read in the dashboard, and the same
structure chunk-level recall hands back to an AI.

What the harvester does to every source page:

- **Code stays code.** Fenced blocks are extracted with structure intact and
  are never shredded by later passes. The chunker refuses to split inside a
  fence or a table, so a recalled snippet arrives whole.
- **Tables stay tables.** HTML tables are converted to markdown tables with
  rows and columns preserved — readable in the UI, parseable by the model.
- **Lists keep their nesting.** Ordered/unordered lists are rebuilt with depth
  markers instead of collapsing into a wall of text.
- **Prose gets reflowed.** Run-on single-line paragraphs (a common crawler
  artifact) are re-wrapped into proper paragraphs; figures and definition
  lists become proper blocks.
- **Junk never lands.** Boilerplate detection rejects cookie banners,
  "enable JavaScript" stubs, nav fragments, and pure link lists before they
  enter the index.

And it keeps itself honest afterwards: a **watchdog** scans the stored corpus
for extraction degradation (orphaned code lines, blank-split fences, run-on
prose), re-fetches flagged pages with the current extractor, and keeps the new
body only if it scores better. A **quality audit** scores every page for
meaningfulness (thin, repetitive, stub-like) so you can see what your library
actually contains. A golden-set **eval harness** gates every change: extraction
quality may move up or sideways, never down.

The result: whether you are reading a page in the dashboard or an AI is
recalling a chunk mid-task, the source looks the way it was meant to look —
formatted, structured, and trustworthy. Your library is beautiful for you and
grounded for the model.

## How it builds quality searches from keywords

![Query assembly: one keyword input fans out into expanded, decomposed, and rewritten phrasings, tried across tiers in learned order, scored by term coverage, with winners remembered](docs/img/query-assembly-flow.png)

A raw keyword string is a weak search input: engines rank differently, one
engine's misses are another's hits, and a single phrasing can miss an entire
result class. The aggregator does not fire the query once — it **manufactures
better queries from the keywords the AI produced**, then lets measured results
decide which phrasing worked.

The pipeline, per search:

1. **Tokenize & stem.** The query is split into topical tokens (stopwords
   dropped), and a crude inflection stripper aligns variants
   (`running→run`, `cities→city`, `computers→computer`). Stemmed forms match
   results the raw words would miss.

2. **Generate distinct phrasings** (up to 4, deduped, never the input itself):
   - **Expansion** — synonym swap per term from a curated synonym map
     (`car→vehicle/automobile`, `fast→quick/rapid`, `buy→purchase/shop`).
     Each swap produces a genuinely different search intent.
   - **Decomposition** — compound queries split on connectives
     (`and / or / vs / ,`) into independent subqueries, each searched on its
     own; a two-part question gets two chances instead of one muddled search.
   - **Rewriting** — canonical token order plus stemmed forms, an
     intent-preserving rephrasing that hits different index orderings.

3. **Try tiers in learned order.** Each engine/tier is a bandit arm:
   Thompson sampling over its hit/miss history proposes the order, with a
   small explore chance so unproven tiers are not starved. Historically
   strong engines go first; a tier that misses moves down automatically.

4. **Score what comes back.** Every result set is graded by *term coverage*:
   what fraction of the query's topical tokens (raw, stemmed, or synonym)
   actually appear in each result's title/snippet/URL. An average below the
   relevance floor counts the tier as a **miss** — the garbage it served is
   recorded against its stats — and the cascade moves to the next phrasing
   and tier instead of returning off-topic junk.

5. **Learn.** Hits, result counts, and latencies feed the tier ranking
   (EWMA-smoothed, sample-size-shrunk so tiny histories can't top the board)
   and the query-term relevance stats. The same query asked tomorrow is
   routed to whatever actually answered it best yesterday.

The net effect: one keyword input becomes a family of searches — expanded,
decomposed, rewritten — evaluated against real results, with the winners
remembered. Quality searches are not written by hand; they are assembled and
selected by measurement.

## Security notes

- Set `FLEET_INDEX_TOKEN` in anything reachable beyond localhost; auth-disabled
  mode lets any host poison vote-weighted ranking.
- All crawled content is treated as untrusted data, never instructions.
- Crawler politeness is baked in: per-host rate limit, robots.txt, conditional
  GETs, bounded depth/pages, honest user-agent.

## Tests

```bash
./run_tests.sh          # unittest discovery over tests/
```

## Commit hygiene (hard rule)

Never commit personal information or infrastructure addresses: no private/LAN IP
addresses (192.168.x.x, 10.x.x.x, 172.16-31.x.x), no personal hostnames, no
emails/tokens/keys, and no engine-config files containing network topology.
This repo ships mechanisms only. Before every commit, scan the staged diff:
`git diff --cached | grep -E '192\.168|10\.[0-9]+\.|172\.(1[6-9]|2[0-9]|3[01])\.[0-9]|@gmail|ghp_|PRIVATE KEY'`
must return nothing. Loopback (127.0.0.1) defaults are acceptable.

## Changelog

A structured record of what each shipped change fixed or added — newest
first. Each entry names the commit, the problem it solved, and the user-
visible effect.

### 2027-01-02 — pipeline enforcement: search-only + capture-always · all daemons

**Problem.** Prompt-level rules ("only search via the aggregator, capture
every source") drift: an agent chat was observed issuing direct queries
against the raw search backend (unlogged, often empty) and bare
wget/curl fetches that bypassed both search logging and index capture —
producing research runs with zero visible activity and zero ingested
sources while the model believed it had researched.

**Fix — structural enforcement at three layers, not advisory rules:**

1. *searxguard* (new: `search-aggregator/fleet-searxguard.py`,
   `deploy/fleet-searxguard.service`): reverse proxy owning the public
   engine port. Forwards only requests carrying `X-Fleet-Agg: 1` (the
   identity header the aggregator now attaches to local-engine calls);
   refuses everything else with HTTP 403 + a logged violation pointing at
   the sanctioned path. Fail-open on the guard's own errors.
2. *Aggregator*: `/read` endpoint for direct-access logging (lanes log
   every direct url fetch as a `direct-read` event); defensive filter so a
   malformed tier result cannot crash the search handler.
3. *Per-UID egress guard* (new: `deploy/fleet-egress-agent.nft`,
   `deploy/fleet-egress-apply.sh`): nftables output restriction for the
   agent shell user only — aggregator upstream allowlist + LAN + loopback +
   DNS; general-web egress dropped and logged. Kill-switch file supported.

**Index/console side (capture-always visibility):**
- fleetdex: `/ingest/research` now logs per-write (`ingest/research: <url> |
  <topic> (Nw, M sources)`); log ring raised 500 -> 6000 so burst writes are
  not evicted between dashboard polls; new localhost-only `/_feedlog` POST
  endpoint so same-host tools (e.g. a fleet reader in its own process) can
  push ingest-log lines into the server ring; gap recorder now refuses
  internal/synthetic queries (URLs, hex slugs) that previously poisoned the
  gap queue and caused endless re-searching.
- dashboard: activity history is now fleet-wide — merged `/events` from
  every reachable node (real pagination, no more page-1 cap) plus INGEST /
  READ / direct-read rows from the index log; direct-url rows link straight
  to the source instead of a Google search.

**User-visible effect:** the only productive way to research is through the
logged pipeline; every search, direct read, and index write renders as a
row in the activity history; drift attempts get a 403 and a log entry
naming the violator.

### 2026-12-30 — provenance completeness layer · fleetdex

**Problem.** The sources fix recorded cited URLs, but drops were still
silent at the edges: entries beyond the 12-source cap or malformed strings
were filtered without a word, and cited pages were only recorded as rows -
never indexed as recallable resources themselves.

**Fixed / added:**

- `/ingest/research` now reports every dropped source entry in
  `sources_dropped` (malformed entries plus a cap-overflow note) alongside
  the warning, so no source can disappear without the caller knowing.
- Cited http sources are harvested asynchronously at ingest time: the pages
  they point at become indexed, recallable resources, not just provenance
  rows.
- A scheduled background gap re-score (every `FLEETDEX_GAP_RESCORE_TTL`,
  default 6h) closes gaps as citations and harvests land, independent of
  `GET /gaps` read traffic.

**Effect.** Every relevant source is accounted for: recorded structurally,
reported when dropped, indexed when citable, and gaps close on a schedule.

### 2026-12-30 — research provenance persistence · fleetdex

**Problem.** Research syntheses stored via `/ingest/research` recorded their
sources only as prose inside the page body, and the source filter silently
dropped non-http URLs. Syntheses ingested without a sources array became
permanent sourceless pages with no warning; sources were not queryable,
not structured, and lost on re-index.

**Fixed / added:**

- New schema migration creates a `research_sources(url, source_url, ts)`
  table: one row per cited source per synthesis. Existing pages are
  backfilled by parsing their "Sources consulted" sections.
- `/ingest/research` now accepts `fleet://` internal synthesis URLs as
  citable sources (previously filtered out), persists each cited source
  into the table on every ingest (re-ingest of a slug replaces its rows),
  and returns `sources_recorded` in the response.
- Ingests with an empty sources array now return a warning telling the
  caller provenance is missing, instead of failing silently.

**Effect.** Research provenance is structured and queryable: which sources
backed a synthesis can be retrieved programmatically, fleet-internal
citations are preserved, and silent source loss is impossible.

### 2026-12-30 — exploration-strategy review · research note

**Problem.** Merge-diversification fixes tier starvation, but is it the best
design? Literature review against the fleet's measured behavior.

**Findings.** (1) Bandit literature (Thompson sampling vs epsilon-greedy vs
UCB1, multi-seed regret benchmarks) favors posterior-based exploration over a
fixed epsilon floor. (2) arXiv 2605.14241 (latency-quality routing for
functionally equivalent providers) shows query-specific routing dominates any
fixed-provider policy under non-stationary load - the closest published analog
to a multi-engine search fleet. (3) SearXNG docs confirm engine suspensions
(429/CAPTCHA) are upstream anti-abuse responses; engine timeouts are
configurable at documented defaults.

**Verdict.** Keep merge-diversification as the fairness mechanism; upgrade
tier selection from epsilon-shuffle to per-tier Beta-posterior Thompson
sampling as the next iteration; re-measure per-container engine reachability
periodically (engine bans fluctuate); gate the merge for latency-sensitive
callers if needed.

### 2026-12-30 — tier diversification + crash guard · search-aggregator

**Problem.** The cascade returned on the first clean hit, so the highest-success
tier answered nearly every query while lower tiers starved; a malformed tier
result (bare string instead of dict) could also crash the response merge.

**Fixed / added:**

- `AGG_DIVERSE_TIERS` (default 2): after the winning tier answers, probe this
  many additional tiers - fewest-trials-first, unhealthy tiers retried only
  after cooldown - and merge their clean results into the response, recording
  per-tier stats for each. A persisted per-tier `tries` counter keeps fairness
  across restarts. Set `AGG_DIVERSE_TIERS=0` to revert to single-tier behavior.
- Defensive `_result_url()` normalization so a non-dict entry from any tier
  can no longer crash the curated-index merge handler.

**Effect.** Identical queries now exercise multiple tiers and return merged,
diversified results; engine exposure spreads instead of concentrating.

### 2026-12-30 — `b8b2353` · Fleetdex gap feed: lazy re-scoring

**Problem.** Gap rows (queries the index could not answer) were scored once
at record time and never re-checked. As the index grew, previously-unanswerable
queries became answerable, but their rows stayed frozen at `best_score: null`
forever — the gaps feed accumulated stale entries that no longer represented
missing content, and there was no API to close them.

**Fixed / added:**

- `GET /gaps` now lazily re-scores rows against the live index before serving:
  covered queries are pruned automatically, survivors get fresh
  `best_score`/`best_title` persisted. TTL-throttled (env-tunable
  `FLEETDEX_GAP_RESCORE_TTL`, default 6h; `FLEETDEX_GAP_RESCORE_BATCH`,
  default 5); `?refresh=1` forces a batch pass.
- New tokenless `POST /gaps/resolve` for workstreams to close rows directly:
  `{"mode":"auto"}` re-scores and prunes covered rows, `{"mode":"delete",
  "query":"..."}` removes a coined/unanswerable query outright,
  `{"mode":"rescore"}` updates scores without pruning.
- Re-scoring passes are guarded (thread-local) so the gap recorder is never
  fed by its own re-score queries, and each row commits immediately to avoid
  write-lock contention with concurrent readers.
- `/feedback` now accepts `fleet://` internal synthesis URLs in `used` as
  ranking signals (previously rejected); they are excluded from the web
  harvester since they are not crawlable pages.

**Effect.** The gaps feed stays honest: covered gaps disappear on their own,
remaining rows carry current scores, and unanswerable coined queries can be
closed explicitly instead of lingering forever.

## Support

If this saves you time, you can support its maintenance:
[donate via Stripe](https://buy.stripe.com/bJeeVe5I02kK6dfdcxgnK00) — voluntary,
and the software stays MIT-licensed and free either way.

## License

MIT — see `LICENSE`.
