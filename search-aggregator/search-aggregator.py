#!/usr/bin/env python3
"""search-aggregator: multi-tier search failover with adaptive ranking,
cross-node fallback, and fleet-wide health visibility.

Tiers are tried in a dynamic order maintained by a lightweight scoring model:
each tier accumulates success stats (hit rate, average result count, latency)
and the list is re-sorted so the historically best performers are tried first,
while the up/down health logic (and the deadlock-free retry window) still gates
which tiers are eligible. A final cross-node tier queries peer nodes'
aggregators so a whole local stack failing does not empty the results.
"""
import http.client, json, os, re, sys, time, urllib.parse, urllib.request, socket, random, threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

LISTEN_HOST = os.environ.get("AGGREGATOR_BIND", "0.0.0.0")
LISTEN_PORT = int(os.environ.get("AGGREGATOR_PORT", "8890"))
LOCAL_SEARXNG = os.environ.get("AGGREGATOR_SEARXNG", "http://127.0.0.1:8888")
RUSTXNG_URL = "http://127.0.0.1:29483"
SOSEARCH_URL = "http://127.0.0.1:10080"
METASEARCH_URL = "http://127.0.0.1:10081"
OWNINDEX_URL = os.environ.get("AGGREGATOR_OWNINDEX", "http://127.0.0.1:8895")
HARVEST_INTERVAL = int(os.environ.get("AGG_HARVEST_INTERVAL", "300"))
AUTO_HARVEST = os.environ.get("AGG_AUTO_HARVEST", "1") != "0"  # set 0 to rely on LLM-feedback curation only
HARVEST_MAX_URLS = int(os.environ.get("AGG_HARVEST_MAX_URLS", "3"))
SO_API = "https://api.stackexchange.com/2.3/search/advanced"
GH_API = "https://api.github.com/search/repositories"
OPENALEX_API = "https://api.openalex.org/works"
IA_API = "https://archive.org/advancedsearch.php"
HN_API = "https://hn.algolia.com/api/v1/search"
NPM_API = "https://registry.npmjs.org/-/v1/search"
DDG_IA_API = "https://api.duckduckgo.com"
WIKI_REST = "https://en.wikipedia.org/api/rest_v1/page/summary"

# --- cross-node fallback ---------------------------------------------------
SELF_IP = os.environ.get("AGGREGATOR_SELF_IP", "")
_SELF_HOST = socket.gethostname()
# Each node has a distinct "peer port" for inter-node traffic so that a single
# LAN-blocked port cannot sever every cross-node link. A node keeps its primary
# listener on :8890 (for local consumers/MCP) AND listens on its own peer port
# so other nodes can reach it. The map is (name, ip, peer_port); this node is
# detected by hostname/IP and excluded from its own peer calls.
# Configure via AGGREGATOR_PEERS as JSON: [["name", "ip", peer_port], ...].
# Empty by default: a single-node deployment simply has no cross-node tier.
try:
    _peers_raw = json.loads(os.environ.get("AGGREGATOR_PEERS", "[]"))
    PEER_NODES = [(str(n), str(ip), int(pp)) for (n, ip, pp) in _peers_raw]
except Exception:
    PEER_NODES = []
# this node's own peer port (the port other nodes will use to reach us)
SELF_PEER_PORT = int(os.environ.get("AGGREGATOR_SELF_PEER_PORT", "8901"))
# legacy single-port fallback (still honoured for the primary local listener)
PEER_AGG_PORT = int(os.environ.get("AGGREGATOR_PEER_PORT", "8890"))
CROSSNODE_TIMEOUT = int(os.environ.get("AGGREGATOR_CROSSNODE_TIMEOUT", "8"))

def _peer_port_for(name, ip):
    """Return the port to reach a given peer on (its distinct peer port)."""
    for n, i, p in PEER_NODES:
        if n == name or i == ip:
            return p
    return PEER_AGG_PORT

# --- adaptive ranking ------------------------------------------------------
RANK_ENABLED = os.environ.get("AGGREGATOR_RANK", "1") != "0"
# engines below this many lifetime attempts are not ranked (too little data)
RANK_MIN_ATTEMPTS = int(os.environ.get("AGGREGATOR_RANK_MIN_ATTEMPTS", "5"))
# sample-size confidence: a score with n attempts is trusted with weight
# n/(n+RANK_CONF_K). mdn with 100k tries is trusted almost fully; an engine
# with 8 tries is shrunk toward 0 so tiny samples can't top the board.
RANK_CONF_K = float(os.environ.get("AGGREGATOR_RANK_CONF_K", "100"))
RANK_BASIS = ("rank = (0.6*result_quality + 0.4*success_rate) * attempts/(attempts+%g)"
              "  — #1 best; tiny samples are shrunk toward the bottom" % 100.0)
RANK_EWMA = float(os.environ.get("AGGREGATOR_RANK_EWMA", "0.3"))
RANK_RESORT_EVERY = int(os.environ.get("AGGREGATOR_RANK_RESORT", "10"))
# --- persistence ---------------------------------------------------------
STATE_FILE = os.environ.get("AGGREGATOR_STATE_FILE", os.path.join(os.path.dirname(os.path.abspath(__file__)), "aggregator-state.json"))
# Permanent, append-only activity archive (JSON Lines). Unlike the in-memory
# EVENT_LOG rolling window (EVENT_LOG_MAX, used for the dashboard's "recent"
# view), this file is never truncated: every search/failure/research event is
# appended forever, so history is never lost. Paged by /events?page=N.
EVENTS_ARCHIVE = os.environ.get("AGGREGATOR_EVENTS_ARCHIVE",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "aggregator-events.jsonl"))
EVENTS_PAGE_SIZE = int(os.environ.get("AGGREGATOR_EVENTS_PAGE_SIZE", "100"))

# --- rate limiting (added after the cross-node fan-out storm incident) ---
# Per-client-IP limits on search-ish endpoints, plus a global cross-node
# fan-out guard. Limits are env-tunable.
RL_PER_IP_PER_MIN = int(os.environ.get("AGGREGATOR_RL_PER_IP_MIN", "60"))
RL_BURST = int(os.environ.get("AGGREGATOR_RL_BURST", "120"))
RL_FANOUT_PER_MIN = int(os.environ.get("AGGREGATOR_RL_FANOUT_MIN", "30"))
RL_WINDOW = 60.0
_rl_lock = threading.Lock() if "threading" in dir() else __import__("threading").Lock()
_rl_ip = {}      # ip -> [timestamps]
_rl_fanout = []  # peer-fanout request timestamps (global)

def _rl_allow(ip, key):
    """Sliding-window limiter. key='search' per-IP, or 'fanout' global."""
    import threading
    now = time.time()
    with _rl_lock:
        if key == "fanout":
            _rl_fanout[:] = [t for t in _rl_fanout if now - t < RL_WINDOW]
            if len(_rl_fanout) >= RL_FANOUT_PER_MIN:
                return False
            _rl_fanout.append(now)
            return True
        lim = RL_PER_IP_PER_MIN
        burst = RL_BURST
        lst = _rl_ip.setdefault(ip, [])
        lst[:] = [t for t in lst if now - t < RL_WINDOW]
        # burst: last 5 seconds must not exceed burst/5 per sec
        if len(lst) >= lim:
            return False
        lst.append(now)
        return True
SAVE_THROTTLE_S = float(os.environ.get("AGGREGATOR_SAVE_THROTTLE", "5"))
_last_save = 0.0
_dirty = False

TIER_NAMES = ["searxng", "rustxng", "sosearch", "metasearch", "vertical", "encyclopedic", "crossnode", "ownindex", "recall"]
PASS_TO_HEALTHY = 3
FAIL_TO_UNHEALTHY = 2
RETRY_AFTER_UNHEALTHY = int(os.environ.get("AGGREGATOR_RETRY_AFTER", "120"))
# --- quality-aware fall-over + event log ---------------------------------
# A tier can be "healthy" yet return thin/degraded results (e.g. searxng whose
# upstream engines are suspended). MIN_GOOD results below that, we treat the
# tier as degraded and keep trying other tiers instead of returning weak hits.
SEARXNG_MIN_GOOD = int(os.environ.get("AGGREGATOR_SEARXNG_MIN_GOOD", "5"))
# --- per-result quality scoring ------------------------------------------
# Each result set is scored 0..1 on real quality signals (source diversity,
# snippet richness, unique-URL ratio, title specificity, count). The score is
# EWMA-smoothed per tier and blended into the ranking score so the organizer
# learns WHICH tier/source actually returns the best material, not just the
# most of it.
QUALITY_WEIGHTS = {
    # relevance is the most important signal: do results actually contain the
    # search terms? (structural diversity alone doesn't prove the results
    # answer the query). The near-noise 'title' term was dropped and 'count'
    # trimmed to make room.
    "relevance":  float(os.environ.get("AGG_Q_W_RELEVANCE", "0.30")),
    "diversity":  float(os.environ.get("AGG_Q_W_DIVERSITY", "0.25")),
    "snippet":    float(os.environ.get("AGG_Q_W_SNIPPET",  "0.20")),
    "unique":     float(os.environ.get("AGG_Q_W_UNIQUE",   "0.15")),
    "count":      float(os.environ.get("AGG_Q_W_COUNT",    "0.10")),
}
# query terms shorter than this are treated as too generic to matter
RELEVANCE_MIN_TERM_LEN = int(os.environ.get("AGG_Q_REL_MINLEN", "3"))

# --- lightweight semantic layer for relevance (no external deps) ---
# Common English stopwords that carry no topical signal: dropping them stops
# "the", "what", "how", "best way to" from inflating term-overlap.
SEMANTIC_STOPWORDS = set((os.environ.get("AGG_Q_STOPWORDS",
    "the a an and or but if then than that this these those of to in on for by with "
    "from as at is are was were be been being do does did doing have has had having "
    "what which who whom whose when where why how all any some no nor not it its "
    "you your your i me my we our they them he she his her can could should would "
    "will just very too so about into over under more most much many best good "
    "way get got make made use used using want need like").split()))

# Small curated synonym groups. Terms in the same group are treated as
# equivalent for relevance. A result about "car" satisfies a query for
# "vehicle". Keep broad; false positives are low-cost here.
SYNONYM_GROUPS = [
    set("car vehicle automobile auto".split()),
    set("computer pc laptop machine desktop".split()),
    set("phone smartphone mobile cellphone device".split()),
    set("food meal dish recipe cuisine eat".split()),
    set("movie film cinema picture show".split()),
    set("music song tune track album".split()),
    set("book novel publication reading".split()),
    set("price cost amount fee charge value".split()),
    set("buy purchase order shop store".split()),
    set("fast quick rapid speedy".split()),
    set("big large huge great".split()),
    set("small little tiny".split()),
    set("good great excellent fine".split()),
    set("bad poor terrible awful".split()),
    set("help support assist".split()),
    set("problem issue trouble bug difficulty".split()),
    set("start begin commence launch".split()),
    set("stop end finish halt terminate".split()),
    set("run execute operate perform".split()),
    set("build create make construct develop".split()),
    set("home house residence dwelling".split()),
    set("water liquid fluid".split()),
    set("health wellness medical".split()),
    set("work job employment labor".split()),
    set("learn study education training".split()),
]
# map word -> set of synonyms (excluding itself)
_SYNONYM_MAP = {}
for _grp in SYNONYM_GROUPS:
    for _w in _grp:
        _SYNONYM_MAP.setdefault(_w, set()).update(_grp - {_w})

# crude suffix stripper: enough to align "running/runs/running" or
# "computers/computer/computed". Not linguistic, but catches common inflections.
def _stem(tok):
    """Crude inflection stripper. Handles -ies/-ied (cities->city, tried->try),
    doubled-final-consonant -ing/-ed (running->run, stopped->stop), and plain
    -s/-es. Returns the input unchanged for short words."""
    if len(tok) <= 3:
        return tok
    # -ies -> y (cities->city), -ied -> y (tried->try)
    if tok.endswith("ies") and len(tok) > 4:
        return tok[:-3] + "y"
    if tok.endswith("ied") and len(tok) > 4:
        return tok[:-3] + "y"
    # -ing / -ed: undo a doubled final consonant (running->runn->run, stopped->stopp->stop)
    if tok.endswith("ing") and len(tok) - 3 >= 4:
        stem = tok[:-3]
        if len(stem) >= 2 and stem[-1] == stem[-2]:
            stem = stem[:-1]
        return stem
    if tok.endswith("ed") and len(tok) - 2 >= 4:
        stem = tok[:-2]
        if len(stem) >= 2 and stem[-1] == stem[-2]:
            stem = stem[:-1]
        return stem
    # plain plural/verb -s (not -ss)
    if tok.endswith("s") and not tok.endswith("ss") and len(tok) - 1 >= 3:
        return tok[:-1]
    return tok
# quality is blended into the tier score with this weight (the rest is the
# existing hit-rate + volume + speed composite).
QUALITY_IN_SCORE = float(os.environ.get("AGG_QUALITY_IN_SCORE", "0.4"))
# --- deep-research pathway ------------------------------------------------
# /research fans a query out to every node's full tier cascade, merges and
# dedupes across nodes, scores the merged set, and logs a research event.
RESEARCH_TIMEOUT = float(os.environ.get("AGG_RESEARCH_TIMEOUT", "12"))
RESEARCH_MAX_PER_NODE = int(os.environ.get("AGG_RESEARCH_MAX_PER_NODE", "10"))
# Reciprocal Rank Fusion: merge per-node ranked lists without a shared score
# scale. score(doc) = sum over lists containing doc of 1/(RRF_K + rank), rank
# starts at 1. k=60 is the SIGIR-2009 near-optimal default (Cormack et al.).
RRF_K = int(os.environ.get("AGG_RRF_K", "60"))
# a result whose title+snippet share NO topical query term (after stopwords)
# is treated as off-topic and heavily demoted in the fusion, so literal-word
# junk (e.g. MDN "search.search()" for a "search engine" query) sinks.
RRF_OFFTOPIC_PENALTY = float(os.environ.get("AGG_RRF_OFFTOPIC", "0.35"))
# --- relevance floor (anti off-topic gate) --------------------------------
# A result set whose AVERAGE topical-term coverage falls below this is
# treated as off-topic junk: the tier is counted as a miss (so its health
# stats reflect the garbage it served) and the cascade moves on to the next
# tier instead of returning irrelevant hits. 0 disables the floor.
RELEVANCE_FLOOR = float(os.environ.get("AGG_Q_RELEVANCE_FLOOR", "0.25"))
# --- exploration -> exploitation ordering --------------------------------
# For the first EXPLORE_QUERIES queries we RANDOMIZE the tier trial order so
# every tier (and the engines it surfaces) gets fair exposure and we collect
# honest per-engine quality data. After that we sort tiers by quality, but keep
# an EPSILON chance of still shuffling so no engine can permanently lock itself
# out if conditions change.
EXPLORE_QUERIES = int(os.environ.get("AGG_EXPLORE_QUERIES", "30"))
EXPLORE_EPSILON = float(os.environ.get("AGG_EXPLORE_EPSILON", "0.15"))
# sampling: with prob SAMPLE_RATE, force uniform exploration order even
# past the initial explore phase -- keeps tier ranking data pooled and
# unbiased (otherwise the learned TIER_ORDER starves lower tiers,
# since the cascade returns on the first clean hit).
SAMPLE_RATE = float(os.environ.get("AGG_SAMPLE_RATE", "0.5"))
# diversification: after the winning tier answers, also probe this many
# additional tiers (fewest-trials first) and MERGE their results, so
# identical queries exercise several engines and tier stats stay spread.
_DIVERSE_TIERS = int(os.environ.get("AGG_DIVERSE_TIERS", "2"))
# --- Thompson sampling tier selection ------------------------------------
# Each tier is a Beta(alpha=1+hits, beta=1+misses) arm. Per query we sample
# each arm's posterior and order tiers by the sample: balances explore
# (uncertain tiers get wide posteriors) and exploit (proven tiers
# concentrate near their true rate) without hand-tuned epsilon.
# Gaussian approximation of the Beta posterior (cheap, no scipy).
TS_ENABLED = int(os.environ.get("AGG_TS_ENABLED", "1"))
TS_PRIOR = float(os.environ.get("AGG_TS_PRIOR", "1.0"))
# probability that a rotational search uses a rewritten keyword variant
QREWRITE_PROB = float(os.environ.get("AGG_QREWRITE_PROB", "0.35"))
# --- per-engine quality/success store ------------------------------------
# Keyed by engine name (google cse, duckduckgo, brave, wikipedia, mwmbl,
# wiby, ...). Fed by the engine/engines field on every result across the
# fleet. Tracks attempts, hits (returned>=1), success rate, EWMA quality,
# avg latency. Persisted with state.
ENGINE_QUALITY = {}          # name -> dict(attempts,hits,quality,avg_ms,ts)
ENGINE_QUALITY_MAX = int(os.environ.get("AGG_ENGINE_QUALITY_MAX", "60"))
# --- rotational sampling --------------------------------------------------
# Each search picks ONE random PC and ONE random tier/engine as the primary
# probe (no fan-out, to avoid hammering the internet). Results compile into
# per-node x per-engine stats over time. NODE_STATS tracks per-node query
# counts so rotation stays fair.
NODE_ROTATION = {n: {"queries": 0, "last": 0} for (n, _i, _p) in PEER_NODES}
ROTATE_WEIGHTED = os.environ.get("AGG_ROTATE_WEIGHTED", "1") != "0"  # favor less-used nodes
# rolling event log (also persisted) for the dashboard: last N query outcomes
EVENT_LOG_MAX = int(os.environ.get("AGGREGATOR_EVENT_LOG_MAX", "200"))
EVENT_LOG = []          # list of dicts, newest last
ENGINE_STATE = {}       # tier -> {"unresponsive": [...], "ts": int}
_TIER_META = {}           # per-call meta set by the active tier func (degraded/n/unresponsive)

TIER_HEALTH = {t: {"healthy": True, "pass_streak": 0, "fail_streak": 0,
                   "last_ok": 0, "last_fail": 0, "detail": "init",
                   "attempts": 0, "hits": 0, "avg_n": 0.0, "avg_ms": 0.0,
                   "score": 0.0, "quality": 0.0} for t in TIER_NAMES}

UA = "Mozilla/5.0 (X11; Linux x86_64; rv:120.0) Gecko/20100101 Firefox/120.0"

TIER_ORDER = list(TIER_NAMES)
_queries_since_resort = 0

def _load_node_rotation():
    global NODE_ROTATION
    try:
        if os.path.exists(STATE_FILE):
            data = json.loads(open(STATE_FILE).read())
            nr = data.get("node_rotation", {})
            if isinstance(nr, dict):
                for k, v in nr.items():
                    if isinstance(v, dict):
                        NODE_ROTATION[k] = v
    except Exception:
        pass

def _load_engine_quality():
    global ENGINE_QUALITY
    try:
        if os.path.exists(STATE_FILE):
            data = json.loads(open(STATE_FILE).read())
            eq = data.get("engine_quality", {})
            if isinstance(eq, dict):
                ENGINE_QUALITY = {k: v for k, v in eq.items() if isinstance(v, dict)}
    except Exception:
        ENGINE_QUALITY = {}

def _load_state():
    global TIER_ORDER
    try:
        with open(STATE_FILE) as fh:
            st = json.load(fh)
    except Exception:
        return
    for t, v in (st.get("health") or {}).items():
        if t in TIER_HEALTH:
            for k in ("attempts", "hits", "avg_n", "avg_ms", "score", "quality"):
                if k in v: TIER_HEALTH[t][k] = v[k]
    order = st.get("order")
    if isinstance(order, list):
        valid = [t for t in order if t in TIER_NAMES]
        valid += [t for t in TIER_NAMES if t not in valid]
        TIER_ORDER = valid
    ev = st.get("events")
    if isinstance(ev, list):
        global EVENT_LOG
        EVENT_LOG = ev[-EVENT_LOG_MAX:]

def _save_state(force=False):
    global _last_save, _dirty
    now = time.time()
    if not force and (now - _last_save < SAVE_THROTTLE_S):
        _dirty = True
        return
    try:
        data = {"order": TIER_ORDER, "engine_quality": ENGINE_QUALITY, "node_rotation": NODE_ROTATION,
                "health": {t: {k: TIER_HEALTH[t].get(k) for k in ("attempts","hits","avg_n","avg_ms","score","quality")}
                           for t in TIER_NAMES},
                "events": EVENT_LOG[-EVENT_LOG_MAX:],
                "saved": int(now)}
        tmp = STATE_FILE + ".tmp"
        with open(tmp, "w") as fh:
            json.dump(data, fh)
        os.replace(tmp, STATE_FILE)
        _last_save = now; _dirty = False
    except Exception:
        pass

_load_state()
_load_engine_quality()
_load_node_rotation()

def http_get(url, timeout=15, headers=None):
    h = {"User-Agent": UA, "Accept": "application/json"}
    if headers: h.update(headers)
    # Identify our own internal calls to the local SearXNG so a fleet
    # searxguard proxy in front of the engine forwards them; direct hits
    # without this header can be refused as lane drift (see searxguard).
    if url.startswith(LOCAL_SEARXNG):
        h["X-Fleet-Agg"] = "1"
    return urllib.request.urlopen(urllib.request.Request(url, headers=h), timeout=timeout).read()

def try_tier_searxng(q):
    url = LOCAL_SEARXNG + "/search?q=" + urllib.parse.quote(q) + "&format=json"
    data = json.loads(http_get(url, timeout=20))
    results = data.get("results", [])
    # surface per-engine health: searxng reports suspended/blocked upstream engines
    unresp = data.get("unresponsive_engines", []) or []
    names = [ (e[0] if isinstance(e,(list,tuple)) else e) for e in unresp ]
    ENGINE_STATE["searxng"] = {"unresponsive": names, "ts": int(time.time())}
    if len(results) < 3: return None
    out = [{"title": r.get("title",""), "url": r.get("url",""), "snippet": (r.get("content","") or "")[:200], "source": "searxng", "engine": r.get("engine","")} for r in results[:15]]
    # quality signal: thin results OR many suspended engines => degraded
    degraded = (len(results) < SEARXNG_MIN_GOOD) or (len(names) >= 2)
    _TIER_META["degraded"] = degraded
    _TIER_META["n"] = len(results)
    _TIER_META["unresponsive"] = names
    return out

def try_tier_rustxng(q):
    url = RUSTXNG_URL + "/search?q=" + urllib.parse.quote(q) + "&format=json&max_results=10"
    data = json.loads(http_get(url, timeout=25))
    results = data.get("results", data) if isinstance(data, dict) else data
    if not isinstance(results, list) or len(results) < 2: return None
    return [{"title": r.get("title",""), "url": r.get("url",""), "snippet": (r.get("content","") or r.get("snippet","") or "")[:200], "source": "xng", "engines": r.get("engines",[])} for r in results[:15]]

def try_tier_sosearch(q):
    url = SOSEARCH_URL + "/search?q=" + urllib.parse.quote(q)
    data = json.loads(http_get(url, timeout=25))
    results = data.get("results", data.get("data", []))
    if not isinstance(results, list) or len(results) < 2: return None
    return [{"title": r.get("title",""), "url": r.get("url",""), "snippet": (r.get("content","") or r.get("snippet","") or "")[:200], "source": "xng", "engines": r.get("engines",[])} for r in results[:15]]

def try_tier_metasearch(q):
    url = METASEARCH_URL + "/search?q=" + urllib.parse.quote(q)
    data = json.loads(http_get(url, timeout=25))
    results = data.get("results", data.get("data", []))
    if not isinstance(results, list) or len(results) < 2: return None
    return [{"title": r.get("title",""), "url": r.get("url",""), "snippet": (r.get("content","") or r.get("snippet","") or "")[:200], "source": "xng", "engines": r.get("engines",[])} for r in results[:15]]

def try_tier_vertical(q):
    merged = []
    try:
        d = json.loads(http_get(SO_API + "?order=desc&sort=relevance&q=" + urllib.parse.quote(q) + "&site=stackoverflow&pagesize=5", timeout=12))
        for item in d.get("items", []): merged.append({"title": item.get("title",""), "url": item.get("link",""), "snippet": "", "source": "stackoverflow"})
    except: pass
    try:
        d = json.loads(http_get(GH_API + "?q=" + urllib.parse.quote(q) + "&per_page=5", timeout=12))
        for item in d.get("items", []): merged.append({"title": item.get("full_name",""), "url": item.get("html_url",""), "snippet": (item.get("description") or "")[:120], "source": "github"})
    except: pass
    try:
        d = json.loads(http_get(OPENALEX_API + "?search=" + urllib.parse.quote(q) + "&per-page=3", timeout=12))
        for item in d.get("results", []): merged.append({"title": item.get("title",""), "url": item.get("doi","") or item.get("id",""), "snippet": "", "source": "openalex"})
    except: pass
    try:
        d = json.loads(http_get(IA_API + "?q=" + urllib.parse.quote(q) + "&fl%5B%5D=identifier&fl%5B%5D=title&rows=3&output=json", timeout=12))
        for item in d.get("response",{}).get("docs",[]): merged.append({"title": item.get("title",""), "url": "https://archive.org/details/"+item.get("identifier",""), "snippet": "", "source": "archive.org"})
    except: pass
    try:
        d = json.loads(http_get(HN_API + "?query=" + urllib.parse.quote(q) + "&hitsPerPage=3", timeout=12))
        for item in d.get("hits",[]): merged.append({"title": item.get("title",""), "url": item.get("url","") or "https://news.ycombinator.com/item?id="+item.get("objectID",""), "snippet": "", "source": "hackernews"})
    except: pass
    try:
        d = json.loads(http_get(NPM_API + "?text=" + urllib.parse.quote(q) + "&size=3", timeout=12))
        for item in d.get("objects",[]):
            pkg = item.get("package",{})
            merged.append({"title": pkg.get("name",""), "url": pkg.get("links",{}).get("npm",""), "snippet": (pkg.get("description") or "")[:120], "source": "npm"})
    except: pass
    if len(merged) < 2: return None
    return merged

def try_tier_encyclopedic(q):
    merged = []
    try:
        d = json.loads(http_get(DDG_IA_API + "/?q=" + urllib.parse.quote(q) + "&format=json&no_html=1", timeout=12))
        if d.get("AbstractText"): merged.append({"title": d.get("Heading",q), "url": d.get("AbstractURL",""), "snippet": d["AbstractText"][:300], "source": "ddg-instant-answer"})
        for topic in d.get("RelatedTopics",[])[:5]:
            if isinstance(topic,dict) and topic.get("Text"): merged.append({"title": topic.get("Text","")[:60], "url": topic.get("FirstURL",""), "snippet": topic.get("Text","")[:200], "source": "ddg-related"})
    except: pass
    try:
        title = q.split()[0] if q else q
        wdata = json.loads(http_get(WIKI_REST + "/" + urllib.parse.quote(title), timeout=12))
        if wdata.get("extract"): merged.append({"title": wdata.get("title",q), "url": wdata.get("content_urls",{}).get("desktop",{}).get("page",""), "snippet": wdata["extract"][:300], "source": "wikipedia"})
    except: pass
    if not merged: return None
    return merged

_CTX_LOCAL = threading.local()

def try_tier_crossnode(q):
    """Peer fan-out, SINGLE-HOP enforced: skip when serving a peer-local
    cascade (rotate=0) -- fanning out again creates the A->B->A echo loop
    (observed: ~500 duplicate events in 2s). Each peer we ask runs its
    own cascade locally (rotate=0); we never fan out twice."""
    if getattr(_CTX_LOCAL, "no_rotate", False):
        return None
    merged = []
    for name, ip, pport in PEER_NODES:
        if not ip or ip == SELF_IP or name == _SELF_HOST: continue
        url = "http://%s:%d/search?q=%s&rotate=0" % (ip, pport, urllib.parse.quote(q))
        try:
            data = json.loads(http_get(url, timeout=CROSSNODE_TIMEOUT))
            res = data.get("results", [])
            if res:
                for r in res[:8]:
                    r = dict(r); r["source"] = r.get("source","") + "@peer:" + name
                    merged.append(r)
        except Exception:
            continue
    if not merged: return None
    return merged

def try_tier_ownindex(q):
    """Private curated-source index (fleetdex index on :8895).
    BM25/FTS5 over docs sites, RFCs, and feeds we trust. Results arrive
    already in tier shape (engine=fts5) so per-engine stats just work."""
    try:
        data = json.loads(http_get(OWNINDEX_URL + "/q?query=" + urllib.parse.quote(q) + "&limit=10", timeout=6))
    except Exception as e:
        _TIER_META["error"] = str(e)[:60]
        return None
    res = data.get("results", [])
    if not res:
        return None
    _TIER_META["n"] = len(res)
    return res


def try_tier_recall(q):
    """Fleetdex memory bank: grounded content chunks from the private index."""
    try:
        data = json.loads(http_get(OWNINDEX_URL + "/recall?q=" + urllib.parse.quote(q) + "&k=5&chars=900", timeout=15))
    except Exception as e:
        _TIER_META["error"] = str(e)[:60]
        return None
    hits = data.get("hits", [])
    if not hits:
        return None
    res = []
    for h in hits:
        res.append({"title": h.get("title", ""), "url": h.get("url", ""), "snippet": (h.get("chunk", "") or "")[:400], "description": h.get("description", ""), "published": h.get("published", ""), "source": "fleetdex-memory", "engine": "recall"})
    _TIER_META["n"] = len(res)
    return res

TIER_FUNCS = {
    "searxng": try_tier_searxng,
    "rustxng": try_tier_rustxng,
    "sosearch": try_tier_sosearch,
    "metasearch": try_tier_metasearch,
    "vertical": try_tier_vertical,
    "encyclopedic": try_tier_encyclopedic,
    "crossnode": try_tier_crossnode,
    "ownindex": try_tier_ownindex,
    "recall": try_tier_recall,
}

def pick_node():
    """Pick ONE random PC. Weighted: prefer nodes with fewer queries so
    rotation stays fair over time. Returns (name, ip, peer_port)."""
    candidates = [(n, i, p) for (n, i, p) in PEER_NODES if i]
    if not candidates:
        return None
    if ROTATE_WEIGHTED:
        # weight inversely by query count (least-used first), with randomness
        maxq = max(NODE_ROTATION.get(n, {}).get("queries", 0) for (n, _i, _p) in candidates) or 1
        weighted = []
        for (n, i, p) in candidates:
            q = NODE_ROTATION.get(n, {}).get("queries", 0)
            # fewer queries -> higher weight; add jitter so it's not deterministic
            w = (maxq - q) + 1 + random.random() * 2
            weighted.append((w, (n, i, p)))
        weighted.sort(key=lambda x: -x[0])
        # pick from the top half weighted-randomly
        top = weighted[:max(1, len(weighted)//2 + 1)]
        return random.choice([x[1] for x in top])
    return random.choice(candidates)

def record_node_query(name):
    e = NODE_ROTATION.setdefault(name, {"queries": 0, "last": 0})
    e["queries"] += 1
    e["last"] = int(time.time())

def _ts_sample_tier(t):
    """One Gaussian-approximated sample from Beta(1+hits, 1+misses) for a tier."""
    h = TIER_HEALTH.get(t, {})
    alpha = TS_PRIOR + float(h.get("hits", 0))
    beta = TS_PRIOR + float(max(0, h.get("attempts", 0) - h.get("hits", 0)))
    mean = alpha / (alpha + beta)
    var = (alpha * beta) / ((alpha + beta) ** 2 * (alpha + beta + 1.0))
    sd = var ** 0.5
    import math
    u1 = max(random.random(), 1e-12); u2 = random.random()
    z = (-2.0 * math.log(u1)) ** 0.5 * math.cos(2 * math.pi * u2)
    return min(1.0, max(0.0, mean + z * sd))


def ts_order(names):
    """Tiers ordered by Thompson-sampled hit-rate estimate (descending)."""
    scored = [(_ts_sample_tier(t), t) for t in names]
    scored.sort(key=lambda x: -x[0])
    return [t for _s, t in scored]


def pick_engine(tier_names=None):
    """Pick ONE random tier/engine to probe first. During exploration, uniform
    random; during exploitation, bias toward higher-quality tiers but keep an
    epsilon chance of pure random so weak tiers can recover."""
    names = tier_names or TIER_NAMES
    if not names:
        return None
    if TS_ENABLED:
        # Thompson sampling: top of the sampled order, small chance of the
        # 2nd pick so weaker arms are not starved into silence.
        order = ts_order(names)
        if len(order) > 1 and random.random() < 0.10:
            return order[1]
        return order[0]
    if random.random() < max(EXPLORE_EPSILON, SAMPLE_RATE) or _total_queries <= EXPLORE_QUERIES:
        return random.choice(names)
    # exploitation: weight by current tier quality (higher quality more likely)
    weights = []
    for t in names:
        q = TIER_HEALTH.get(t, {}).get("quality", 0.0)
        weights.append((0.1 + q, t))  # floor so nothing is never tried
    total = sum(w for w, _ in weights)
    r = random.random() * total
    acc = 0.0
    for w, t in weights:
        acc += w
        if r <= acc:
            return t
    return names[-1]

def _record_engine(name, hit, quality, ms):
    """Update per-engine stats. EWMA quality + running success rate."""
    if not name or name == "?":
        return
    e = ENGINE_QUALITY.setdefault(name, {"attempts": 0, "hits": 0, "quality": 0.0,
                                          "avg_ms": 0.0, "ts": 0})
    e["attempts"] += 1
    e["ts"] = int(time.time())
    if hit:
        e["hits"] += 1
        e["quality"] = e["quality"] * (1 - RANK_EWMA) + quality * RANK_EWMA if e.get("quality") else float(quality)
        e["avg_ms"] = e["avg_ms"] * (1 - RANK_EWMA) + ms * RANK_EWMA if e.get("avg_ms") else float(ms)

def _letter_grade(score):
    """Map a 0..1 quality score to a school-style letter grade."""
    if score >= 0.95: return "A+"
    if score >= 0.90: return "A"
    if score >= 0.85: return "A-"
    if score >= 0.80: return "B+"
    if score >= 0.75: return "B"
    if score >= 0.70: return "B-"
    if score >= 0.65: return "C+"
    if score >= 0.60: return "C"
    if score >= 0.55: return "C-"
    if score >= 0.50: return "D"
    return "F"

def _success_rate(name):
    e = ENGINE_QUALITY.get(name, {})
    att = e.get("attempts", 0)
    return (e.get("hits", 0) / att) if att else 0.0

def _query_terms(q):
    """Extract significant query terms (lowercased, stopwords removed). Keeps
    alphabetic tokens of length >= RELEVANCE_MIN_TERM_LEN and numeric tokens of
    length >= 2. Stopwords (the/what/how/best...) are dropped so only topical
    words count toward relevance."""
    if not q:
        return []
    terms = []
    for tok in re.split(r"[^0-9A-Za-z]+", q.lower()):
        if not tok:
            continue
        if tok.isdigit():
            if len(tok) >= 2:
                terms.append(tok)
        elif len(tok) >= RELEVANCE_MIN_TERM_LEN and tok not in SEMANTIC_STOPWORDS:
            terms.append(tok)
    return terms

def _term_matches(term, blob_stems, blob_words):
    """Does a query term appear in the result? Matches on the raw word, a
    stemmed form, or any synonym (raw or stemmed) — so 'vehicle' matches a
    result about 'car', and 'running' matches 'run'."""
    if term in blob_words:
        return True
    stem = _stem(term)
    if stem in blob_stems:
        return True
    for syn in _SYNONYM_MAP.get(term, ()):
        if syn in blob_words or _stem(syn) in blob_stems:
            return True
    return False

def _relevance(results, q):
    """Fraction of (topical) query terms covered by each result, averaged.
    Uses a lightweight semantic match: raw word, stemmed form, or a synonym of
    the query term all count as a hit. Stopwords are already excluded from the
    query terms. A result with no topical overlap scores 0. With no query to
    compare (internal probe) returns neutral 0.5."""
    terms = _query_terms(q)
    if not terms:
        return 0.5
    if not results:
        return 0.0
    n = len(terms)
    total = 0.0
    for r in results:
        blob = ((r.get("title") or "") + " " + (r.get("snippet") or "") + " " + (r.get("url") or "")).lower()
        blob_words = set(re.split(r"[^0-9A-Za-z]+", blob))
        blob_stems = {_stem(w) for w in blob_words if w}
        hits = sum(1 for t in terms if _term_matches(t, blob_stems, blob_words))
        total += hits / n
    return total / len(results)

# tracking/query params that never change page identity
_URL_STRIP_PARAMS = ("utm_source", "utm_medium", "utm_campaign", "utm_term",
                     "utm_content", "fbclid", "gclid", "mc_cid", "mc_eid",
                     "ref", "ref_src", "spm", "igshid", "si")


def _norm_url(u):
    """Canonical key for dedupe: lowercase scheme/host, no fragment, no
    tracking params, no trailing slash. 'www.' kept (content may differ)."""
    if not u:
        return ""
    try:
        p = urllib.parse.urlsplit(u.strip())
    except Exception:
        return u.strip().lower()
    host = (p.netloc or "").lower()
    query = []
    for k, v in urllib.parse.parse_qsl(p.query, keep_blank_values=True):
        if k.lower() in _URL_STRIP_PARAMS:
            continue
        query.append((k, v))
    query.sort()
    path = p.path or ""
    if len(path) > 1 and path.endswith("/"):
        path = path.rstrip("/")
    return urllib.parse.urlunsplit((p.scheme.lower(), host, path,
                                    urllib.parse.urlencode(query), ""))


def _split_topical(results, q):
    """Split a result set into (topical, off_topic) by per-result topical
    coverage: a result sharing NO query term (after stopwords/stemming/
    synonyms) with title+snippet+url is off-topic junk. With no topical
    query terms (internal probes), everything stays topical."""
    terms = _query_terms(q)
    if not terms:
        return list(results), []
    top, off = [], []
    for r in results:
        blob = ((r.get("title") or "") + " " + (r.get("snippet") or "") + " " + (r.get("url") or "")).lower()
        bw = set(re.split(r"[^0-9A-Za-z]+", blob))
        bs = {_stem(w) for w in bw if w}
        hits = sum(1 for t in terms if _term_matches(t, bs, bw))
        (top if hits else off).append(r)
    return top, off


def _score_results(results, q=None):
    """Score a result list 0..1 on quality signals:
       relevance (do results contain the query terms), diversity (distinct
       sources), snippet richness, unique-URL ratio, and a capped count term.
       Returns (score, breakdown)."""
    if not results:
        return 0.0, {}
    n = len(results)
    # relevance: do titles/snippets actually contain the search terms?
    relevance = _relevance(results, q)
    # diversity: distinct source/engine tags relative to a healthy ceiling
    srcs = set()
    for r in results:
        srcs.add(r.get("source", "") or r.get("engine", "") or "?")
    diversity = min(len(srcs), 6) / 6.0
    # snippet richness: average non-empty snippet length (cap at ~200 chars)
    snips = [len((r.get("snippet") or "").strip()) for r in results]
    nonempty = [x for x in snips if x > 0]
    avg_snip = (sum(nonempty) / len(nonempty)) if nonempty else 0.0
    snippet = min(avg_snip, 200.0) / 200.0
    # also reward having SOME snippets at all (coverage)
    coverage = (len(nonempty) / n) if n else 0.0
    snippet = 0.7 * snippet + 0.3 * coverage
    # unique-URL ratio (penalize duplicates)
    urls = [_norm_url(r.get("url", "")) for r in results if r.get("url")]
    unique = (len(set(urls)) / len(urls)) if urls else 0.0
    # count term: capped at 12 (more than that is diminishing)
    count = min(n, 12) / 12.0
    w = QUALITY_WEIGHTS
    score = (w["relevance"] * relevance + w["diversity"] * diversity +
             w["snippet"] * snippet + w["unique"] * unique + w["count"] * count)
    score = max(0.0, min(1.0, score))
    return round(score, 3), {"relevance": round(relevance,2), "diversity": round(diversity,2),
                             "snippet": round(snippet,2), "unique": round(unique,2), "count": round(count,2)}

def _resort():
    global TIER_ORDER
    TIER_ORDER.sort(key=lambda t: (
        0 if TIER_HEALTH[t]["healthy"] else 1,
        -TIER_HEALTH[t]["score"],
    ))
    _save_state()

def _record(tier_name, hit, n, ms, quality=None):
    h = TIER_HEALTH[tier_name]
    h["attempts"] += 1
    if hit:
        h["hits"] += 1
        h["avg_n"] = h["avg_n"] * (1 - RANK_EWMA) + n * RANK_EWMA if h["avg_n"] else float(n)
        h["avg_ms"] = h["avg_ms"] * (1 - RANK_EWMA) + ms * RANK_EWMA if h["avg_ms"] else float(ms)
        if quality is not None:
            h["quality"] = h["quality"] * (1 - RANK_EWMA) + quality * RANK_EWMA if h.get("quality") else float(quality)
        hit_rate = h["hits"] / max(1, h["attempts"])
        vol = min(n, 15) / 15.0
        speed = 1.0 / (1.0 + h["avg_ms"] / 1000.0)
        # composite: blend result-quality in with the hit-rate/volume/speed base.
        # quality (0..1) gets QUALITY_IN_SCORE of the weight; the base gets the rest.
        base = 0.5 * hit_rate + 0.3 * vol + 0.2 * speed
        q = h.get("quality", 0.0)
        w = QUALITY_IN_SCORE
        h["score"] = (1 - w) * base + w * q
    else:
        hit_rate = h["hits"] / max(1, h["attempts"])
        h["score"] = 0.5 * hit_rate * (1 - QUALITY_IN_SCORE)  # a miss drags quality too
    _save_state()

def _append_event_archive(ev):
    """Append one event as a JSON line to the permanent archive (never truncated).
    Best-effort: a write failure here must not break the search path."""
    try:
        with open(EVENTS_ARCHIVE, "a") as fh:
            fh.write(json.dumps(ev, ensure_ascii=False) + "\n")
    except Exception:
        pass

def _load_event_archive_count():
    """Count lines in the archive so /events can report pagination totals
    without loading the whole file into memory. Called lazily."""
    try:
        if not os.path.exists(EVENTS_ARCHIVE):
            return 0
        n = 0
        with open(EVENTS_ARCHIVE, "rb") as fh:
            for _ in fh:
                n += 1
        return n
    except Exception:
        return 0

def _read_events_page(page=1, page_size=None):
    """Return (events, total) for a 1-based page from the archive, newest first.
    Page 1 = the most recent EVENTS_PAGE_SIZE events. Reads the file, slices,
    and returns newest-first. Falls back to the in-memory rolling log if the
    archive is empty/missing (e.g. freshly reset state)."""
    page_size = page_size or EVENTS_PAGE_SIZE
    try:
        if page < 1:
            page = 1
    except Exception:
        page = 1
    lines = []
    try:
        if os.path.exists(EVENTS_ARCHIVE):
            with open(EVENTS_ARCHIVE, "r") as fh:
                for ln in fh:
                    ln = ln.strip()
                    if ln:
                        lines.append(ln)
    except Exception:
        lines = []
    # if no archive yet, serve the in-memory window so the dashboard isn't empty
    if not lines:
        evs = EVENT_LOG[-page_size:]
        return list(reversed(evs)), len(EVENT_LOG)
    total = len(lines)
    # newest-first ordering: page 1 holds the last page_size lines
    pages = max(1, (total + page_size - 1) // page_size)
    if page > pages:
        page = pages
    # number of lines to skip from the front to reach this page (counting from the end)
    end = total - (page - 1) * page_size
    start = max(0, end - page_size)
    chunk = lines[start:end]
    evs = []
    for ln in reversed(chunk):   # newest first within the page
        try:
            evs.append(json.loads(ln))
        except Exception:
            continue
    return evs, total

def _results_preview(results, cap=25, snippet_cap=160):
    """Compact preview of received results for the activity feed: title+url+
    short snippet, so a past search can be inspected without re-running it."""
    out = []
    try:
        for r in (results or [])[:cap]:
            sn = (r.get("snippet") or r.get("description") or "")
            sn = re.sub(r"<[^>]+>", " ", str(sn))
            sn = re.sub(r"\\s+", " ", sn).strip()[:snippet_cap]
            out.append({"title": (r.get("title") or "")[:120],
                        "url": (r.get("url") or "")[:200],
                        "snippet": sn})
    except Exception:
        pass
    return out


def _log_event(ev):
    ev["q_family"] = _q_family(ev.get("q", ""))
    """Append a query-outcome event to the rolling log (capped) for the
    dashboard's recent view, AND to the permanent archive (never lost)."""
    EVENT_LOG.append(ev)
    _append_event_archive(ev)
    if len(EVENT_LOG) > EVENT_LOG_MAX:
        del EVENT_LOG[0]
    _save_state()

_total_queries = 0

# ---- query memo: coalesce identical in-flight queries, short-TTL reuse ----
_QUERY_MEMO = {}
_QUERY_MEMO_LOCK = threading.Lock()
_QUERY_MEMO_TTL = float(os.environ.get("AGG_QUERY_MEMO_TTL", "90"))
_QUERY_MEMO_MAX = 200

def _q_family(q):
    """Stable family key for a query: sorted stemmed terms. Used to tag
    events so the Activity feed can group paraphrase variants."""
    return _memo_key(q)

def _memo_key(q):
    return " ".join(sorted(_stem(t) for t in re.split(r"[^0-9A-Za-z]+", q.lower()) if len(t) >= 2))

# ---- query rewriting / expansion ----------------------------------------
# Three deterministic techniques (no LLM dependency), per query-rewriting
# literature (Elastic/Meilisearch/LangChain): (1) EXPANSION via the synonym
# map, (2) DECOMPOSITION of compound queries on connectives, (3) REWRITING
# to a canonical token order. Used to generate genuinely distinct keyword
# phrasings so repeated searches are not identical strings.

_QREWRITE_ON = os.environ.get("AGG_QREWRITE", "1") != "0"
_QREWRITE_CONNECTIVES = set("and or vs versus plus & ,".split())

def _q_tokens(q):
    """Lowercased alphanumeric tokens (len>=2), order preserved."""
    return [t for t in re.split(r"[^0-9A-Za-z]+", q.lower()) if len(t) >= 2]

def _q_expand(q, max_new=3):
    """Expansion: swap in synonyms for terms that have them. Returns up to
    max_new NEW phrasings (never the input itself)."""
    toks = _q_tokens(q)
    out = []
    for idx, tok in enumerate(toks):
        syns = _SYNONYM_MAP.get(tok)
        if not syns:
            continue
        for syn in sorted(syns):
            new = list(toks)
            new[idx] = syn
            cand = " ".join(new)
            if cand != q.lower() and cand not in out:
                out.append(cand)
            if len(out) >= max_new:
                return out
    return out

def _q_decompose(q):
    """Decomposition: split a compound query on connectives into subqueries.
    Returns the parts (only if there are >=2 meaningful parts)."""
    parts = [pt.strip() for pt in re.split(r"[,]|\\b(?:and|or|vs\\.?)\\b", q.lower()) if pt.strip()]
    parts = [pt for pt in parts if len(_q_tokens(pt)) >= 2]
    return parts if len(parts) >= 2 else []

def _q_rewrite(q):
    """Rewriting: canonical token order + stemmed forms, a distinct but
    intent-preserving phrasing."""
    toks = _q_tokens(q)
    if len(toks) < 2:
        return ""
    canon = " ".join(sorted(toks))
    stemmed = " ".join(sorted(_stem(t) for t in toks))
    for cand in (stemmed, canon):
        if cand and cand != q.lower():
            return cand
    return ""

def q_variants(q, limit=4):
    """Return a list of genuinely distinct alternative phrasings of q
    (expansion + decomposition + rewriting), deduped, capped at limit.
    Empty list if rewriting is disabled or q is too short to vary."""
    if not _QREWRITE_ON or len(_q_tokens(q)) < 2:
        return []
    seen = {q.lower()}
    out = []
    for cand in (_q_expand(q) + _q_decompose(q) + [_q_rewrite(q)]):
        if not cand:
            continue
        key = _memo_key(cand)
        if key in seen or not key:
            continue
        seen.add(key)
        out.append(cand)
        if len(out) >= limit:
            break
    return out


def _query_memo(func):
    """Identical (normalized) queries within TTL reuse the last result
    without re-hitting tiers; concurrent identical queries coalesce.
    Cuts duplicate traffic AND duplicate event-log entries."""
    def inner(q, *a, **kw):
        key = _memo_key(q)
        now = time.time()
        with _QUERY_MEMO_LOCK:
            hit = _QUERY_MEMO.get(key)
            if hit and now - hit[0] < _QUERY_MEMO_TTL:
                return dict(hit[1], memo=True)
        result = func(q, *a, **kw)
        with _QUERY_MEMO_LOCK:
            if len(_QUERY_MEMO) > _QUERY_MEMO_MAX:
                oldest = min(_QUERY_MEMO, key=lambda k: _QUERY_MEMO[k][0])
                del _QUERY_MEMO[oldest]
            _QUERY_MEMO[key] = (time.time(), result)
        return result
    inner.__name__ = getattr(func, "__name__", "wrapped")
    return inner


@_query_memo
def search(q):
    global _queries_since_resort, _total_queries
    _total_queries += 1
    if RANK_ENABLED:
        # exploration phase: randomize tier order so every tier gets fair trials
        if _total_queries <= EXPLORE_QUERIES:
            order = list(TIER_NAMES)
            random.shuffle(order)
        # exploitation: learned order, but keep an epsilon chance of shuffling
        elif random.random() < max(EXPLORE_EPSILON, SAMPLE_RATE):
            order = list(TIER_ORDER)
            random.shuffle(order)
        else:
            order = list(TIER_ORDER)
    else:
        order = list(TIER_NAMES)
    if TS_ENABLED:
        # Thompson-sampled ordering: undertried tiers get explored
        # proportionally to their posterior variance.
        order = ts_order(order)
    any_healthy = any(TIER_HEALTH[t]["healthy"] for t in TIER_NAMES)
    best = None          # best (non-degraded or least-degraded) result seen this query
    tried = []           # audit trail of what each tier did
    for tier_name in order:
        health = TIER_HEALTH[tier_name]
        func = TIER_FUNCS[tier_name]
        if not health["healthy"] and any_healthy:
            if time.time() - health.get("last_fail", 0) < RETRY_AFTER_UNHEALTHY:
                tried.append({"tier": tier_name, "skipped": "unhealthy (retry window)"}); continue
        _TIER_META.clear()
        t0 = time.time()
        try:
            results = func(q)
            ms = (time.time() - t0) * 1000.0
            if results and len(results) >= 2:
                degraded = bool(_TIER_META.get("degraded"))
                n = _TIER_META.get("n", len(results))
                unresp = _TIER_META.get("unresponsive", [])
                qscore, qbreak = _score_results(results, q)
                # relevance floor: whole set off-topic => count as a miss,
                # keep scanning other tiers instead of serving junk.
                rel = (qbreak or {}).get("relevance", 1.0)
                off_topic_set = RELEVANCE_FLOOR > 0 and bool(_query_terms(q)) and rel < RELEVANCE_FLOOR
                top_results, off_results = _split_topical(results, q)
                if off_results and top_results:
                    results = top_results
                    _TIER_META["n"] = len(results)
                # feed per-engine stats: each result's engine(s) get a credit
                # (off-topic sets are recorded as engine misses)
                _eng_hit = (not degraded) and not off_topic_set
                for _r in results:
                    _engs = _r.get("engines") or ([_r.get("engine")] if _r.get("engine") else [])
                    for _en in _engs:
                        _record_engine(_en, _eng_hit, qscore, ms)
                health["pass_streak"] = health.get("pass_streak",0)+1; health["fail_streak"] = 0
                health["last_ok"] = int(time.time())
                if off_topic_set:
                    health["pass_streak"] = 0
                    health["fail_streak"] = health.get("fail_streak", 0) + 1
                    health["last_fail"] = int(time.time())
                    health["detail"] = ("OFF-TOPIC n=%d rel=%.2f<%.2f" % (len(results), rel, RELEVANCE_FLOOR))
                    if health["healthy"] and health["fail_streak"] >= FAIL_TO_UNHEALTHY:
                        health["healthy"] = False
                    if RANK_ENABLED: _record(tier_name, False, 0, ms)
                    tried.append({"tier": tier_name, "off_topic": True, "rel": rel,
                                  "n": len(results), "ms": int(ms)})
                    _save_state()
                    continue
                health["detail"] = ("n=%d q=%.2f%s"%(len(results), qscore, " DEGRADED" if degraded else ""))
                if not health["healthy"] and health["pass_streak"] >= PASS_TO_HEALTHY: health["healthy"] = True
                if RANK_ENABLED: _record(tier_name, not degraded, len(results), ms, quality=qscore)
                tried.append({"tier": tier_name, "n": len(results), "degraded": degraded,
                              "unresponsive": unresp, "ms": int(ms)})
                # keep the best clean (non-degraded) result; remember a degraded one as fallback
                if not degraded:
                    results = _diverse_merge(q, {"tier": tier_name, "results": results,
                                                 "query": q, "quality": qscore},
                                             tried)["results"]
                    _log_event({"ts": int(time.time()), "q": q, "tier": tier_name, "n": len(results),
                                "degraded": False, "quality": qscore, "qbreak": qbreak, "tried": tried,
                                "results_preview": _results_preview(results)})
                    return {"tier": tier_name, "results": results, "query": q, "quality": qscore}
                if best is None or len(results) > len(best["results"]):
                    best = {"tier": tier_name, "results": results, "query": q, "degraded": True,
                            "unresponsive": unresp}
                # a degraded hit is not a dead end; keep scanning for a clean tier
                continue
            else:
                tried.append({"tier": tier_name, "error": "insufficient"})
                raise ValueError("insufficient")
        except Exception as e:
            ms = (time.time() - t0) * 1000.0
            health["fail_streak"] = health.get("fail_streak",0)+1; health["pass_streak"] = 0
            health["last_fail"] = int(time.time()); health["detail"] = str(e)[:60]
            if health["healthy"] and health["fail_streak"] >= FAIL_TO_UNHEALTHY: health["healthy"] = False
            if RANK_ENABLED: _record(tier_name, False, 0, ms)
            tried.append({"tier": tier_name, "error": str(e)[:60]})
    # no clean tier found; fall back to the best degraded hit if we have one
    if best is not None:
        _log_event({"ts": int(time.time()), "q": q, "tier": best["tier"], "n": len(best["results"]),
                    "degraded": True, "tried": tried})
        best["warning"] = "degraded (upstream engines suspended): %s" % ",".join(best.get("unresponsive",[]))
        return best
    _log_event({"ts": int(time.time()), "q": q, "tier": None, "n": 0, "degraded": False,
                "error": "all tiers failed", "tried": tried})
    if RANK_ENABLED:
        _queries_since_resort += 1
        if _queries_since_resort >= RANK_RESORT_EVERY:
            _resort(); _queries_since_resort = 0
    return {"tier": None, "results": [], "query": q, "error": "all tiers failed"}

class _OffTopic(Exception):
    """Raised internally when a tier/preferred path serves off-topic junk."""


def search_prefer(q, prefer):
    """Try the preferred tier/engine FIRST; if it yields a clean result, return
    it. Otherwise fall through to the normal cascade. Used by rotational
    sampling so the chosen engine gets a fair primary trial."""
    if prefer in TIER_FUNCS:
        health = TIER_HEALTH.get(prefer)
        if health:
            _TIER_META.clear()
            t0 = time.time()
            try:
                results = TIER_FUNCS[prefer](q)
                ms = (time.time() - t0) * 1000.0
                if results and len(results) >= 2:
                    degraded = bool(_TIER_META.get("degraded"))
                    qscore, qbreak = _score_results(results, q)
                    _rel = (qbreak or {}).get("relevance", 1.0)
                    _otf = RELEVANCE_FLOOR > 0 and bool(_query_terms(q)) and _rel < RELEVANCE_FLOOR
                    if _otf:
                        # preferred tier served off-topic junk: miss, fall through
                        health["fail_streak"] = health.get("fail_streak", 0) + 1
                        health["last_fail"] = int(time.time())
                        health["detail"] = ("OFF-TOPIC rel=%.2f<%.2f" % (_rel, RELEVANCE_FLOOR))
                        if health["healthy"] and health["fail_streak"] >= FAIL_TO_UNHEALTHY:
                            health["healthy"] = False
                        if RANK_ENABLED: _record(prefer, False, 0, ms)
                        _log_event({"ts": int(time.time()), "q": q, "tier": prefer, "n": len(results),
                                    "degraded": degraded, "quality": qscore, "preferred": True,
                                    "tried": [], "offtopic": True,
                                    "results_preview": _results_preview(results)})
                        _save_state()
                        raise _OffTopic()
                    top_results, off_results = _split_topical(results, q)
                    if off_results and top_results:
                        results = top_results
                    _eng_hit = (not degraded)
                    for _r in results:
                        _engs = _r.get("engines") or ([_r.get("engine")] if _r.get("engine") else [])
                        for _en in _engs:
                            _record_engine(_en, _eng_hit, qscore, ms)
                    health["pass_streak"] = health.get("pass_streak",0)+1; health["fail_streak"] = 0
                    health["last_ok"] = int(time.time())
                    health["detail"] = ("n=%d q=%.2f%s"%(len(results), qscore, " DEGRADED" if degraded else ""))
                    if not health["healthy"] and health["pass_streak"] >= PASS_TO_HEALTHY: health["healthy"] = True
                    if RANK_ENABLED: _record(prefer, not degraded, len(results), ms, quality=qscore)
                    _log_event({"ts": int(time.time()), "q": q, "tier": prefer, "n": len(results),
                                "degraded": degraded, "quality": qscore, "preferred": True, "tried": [],
                                "results_preview": _results_preview(results)})
                    if not degraded:
                        return {"tier": prefer, "results": results, "query": q, "quality": qscore}
            except _OffTopic:
                pass
            except Exception:
                pass
    # preferred tier didn't give a clean hit: normal cascade
    return search(q)

def _result_url(r):
    """Defensive URL extraction: a malformed tier can leak a bare string
    into the results list; normalize so merges never crash."""
    if isinstance(r, dict):
        return (r.get("url") or "").rstrip("/")
    if isinstance(r, str):
        return r.rstrip("/")
    return ""


def _diverse_merge(q, base, tried):
    """Probe extra tiers and merge their results into base so the response
    is diversified across engines. Fewest-trials-first keeps exposure fair;
    unhealthy tiers are retried only after a cooldown."""
    if _DIVERSE_TIERS <= 0:
        return base
    have = {base.get("tier")}
    now = time.time()
    retry_after = float(os.environ.get("AGG_RETRY_AFTER_UNHEALTHY", "300"))
    cands = []
    for t in TIER_NAMES:
        if t in have:
            continue
        h = TIER_HEALTH[t]
        if not h["healthy"] and now - h.get("last_fail", 0) < retry_after:
            continue
        cands.append(t)
    cands.sort(key=lambda t: TIER_HEALTH[t].get("tries", 0))
    out = list(base.get("results", []))
    seen_urls = {_result_url(r) for r in out}
    for t in cands[:_DIVERSE_TIERS]:
        _TIER_META.clear()
        try:
            res = TIER_FUNCS[t](q)
        except Exception:
            res = None
        if not res or len(res) < 2 or _TIER_META.get("degraded"):
            continue
        qscore, _qb = _score_results(res, q)
        for r in res:
            _engs = r.get("engines") or ([r.get("engine")] if r.get("engine") else [])
            for _en in _engs:
                _record_engine(_en, True, qscore, 0)
        if RANK_ENABLED:
            _record(t, True, len(res), 0, quality=qscore)
        for r in res[:8]:
            if not isinstance(r, dict):
                continue
            u = _result_url(r)
            if u and u in seen_urls:
                continue
            if u:
                seen_urls.add(u)
            r = dict(r)
            r["source"] = (r.get("source") or "") + "+" + t
            out.append(r)
        tried.append({"tier": t, "diverse": True, "n": len(res)})
    base["results"] = out
    base["diversified"] = len(tried) > 1
    return base


def search_rotational(q, prefer=None):
    """Rotational sampling: pick ONE random PC, pick ONE random tier/engine as
    the primary probe, try it; if weak, fall back to the rest of that PC's
    cascade. Returns results tagged with the node + engine used. This is the
    light-touch sampling mode: one PC, one primary engine per search.

    prefer: if given (and a valid tier), it OVERRIDES the random engine pick —
    rotation still chooses the NODE randomly, the caller chooses the tier.
    hop=0 makes the peer run its cascade locally instead of re-rotating
    (single-hop: prevents A->B->C chains that multiply cross-node load)."""
    global _total_queries
    _total_queries += 1
    node = pick_node()
    if not node:
        return search(q)  # no peers configured; fall back to plain local search
    # query rewriting: sometimes search a genuinely distinct phrasing so
    # repeated/paraphrased requests are not identical query strings.
    q_used = q
    if _QREWRITE_ON and random.random() < QREWRITE_PROB:
        _vs = q_variants(q, limit=4)
        if _vs:
            q_used = random.choice(_vs)
    name, ip, pport = node
    record_node_query(name)
    is_self = (ip == SELF_IP or name == _SELF_HOST)
    # caller's tier preference wins; otherwise random engine pick
    primary = prefer if (prefer and prefer in TIER_FUNCS) else pick_engine()
    tried = []
    # ask the chosen node to run its cascade locally (rotate=0), preferring
    # the chosen engine. Single hop: the peer must NOT re-rotate.
    url = "http://%s:%d/search?q=%s&prefer=%s&rotate=0" % (ip, pport, urllib.parse.quote(q_used), urllib.parse.quote(primary or ""))
    try:
        data = json.loads(http_get(url, timeout=CROSSNODE_TIMEOUT))
        results = data.get("results", [])
        served = data.get("tier_used") or data.get("tier")
        if not served and results:
            # derive serving tier from result source tag
            served = (results[0].get("source","").split("@")[0] or "unknown")
        quality = data.get("quality")
    except Exception as e:
        tried.append({"node": name, "error": str(e)[:60]})
        # node unreachable: fall back to local search
        res = search(q)
        res["node"] = _SELF_HOST
        return res
    if results:
        for r in results:
            r = dict(r)
            r["source"] = (r.get("source","") or "?") + ("@self" if is_self else "@node:" + name)
        _log_event({"ts": int(time.time()), "q": q, "tier": served, "n": len(results),
                    "degraded": False, "quality": quality, "node": name,
                    "preferred_engine": primary, "tried": tried,
                    "q_used": q_used if q_used != q else "",
                    "results_preview": _results_preview(results)})
        return {"tier": served, "results": results, "query": q, "quality": quality,
                "node": name, "preferred_engine": primary,
                "order": TIER_ORDER if RANK_ENABLED else TIER_NAMES}
    # empty from chosen node: fall back to local
    res = search(q)
    res["node"] = _SELF_HOST
    return res

def research(q, nodes=None, max_per_node=None):
    """Deep-research pathway: fan the query out to EVERY node's full tier
    cascade (each node runs its own local engines), merge + dedupe across
    nodes, score the merged set, and log a research event. Returns a richer,
    quality-ranked result set than a single-node /search.

    nodes: optional list of (name, ip, peer_port); defaults to all peers
    incl. self via the peer-port map.
    """
    if nodes is None:
        nodes = [(n, i, p) for (n, i, p) in PEER_NODES]
    if max_per_node is None:
        max_per_node = RESEARCH_MAX_PER_NODE
    self_host = _SELF_HOST
    self_ip = SELF_IP
    per_node = {}
    node_lists = []   # list of (name, [ranked results]) — each kept in order for RRF
    for name, ip, pport in nodes:
        if not ip:
            continue
        url = "http://%s:%d/research?q=%s&max=%d&fanout=0" % (ip, pport, urllib.parse.quote(q), max_per_node)
        try:
            data = json.loads(http_get(url, timeout=RESEARCH_TIMEOUT))
            res = data.get("results", [])
        except Exception as e:
            per_node[name] = {"reachable": False, "error": str(e)[:80]}
            continue
        per_node[name] = {"reachable": True, "n": len(res), "tier": data.get("tier"),
                          "quality": data.get("quality")}
        is_self = (ip == self_ip or name == self_host)
        tagged = []
        for r in res:
            r = dict(r)
            r["source"] = (r.get("source","") or "?") + ("@self" if is_self else "@node:" + name)
            tagged.append(r)
        node_lists.append((name, tagged))
    # --- Reciprocal Rank Fusion across the per-node ranked lists ---
    # Key each unique doc by URL (fallback title) -> accumulated RRF score +
    # the best-seen representative record + which nodes surfaced it + its rank.
    q_terms = _query_terms(q)
    fused = {}   # key -> dict(rec, score, nodes:set, best_rank)
    for name, lst in node_lists:
        for rank, r in enumerate(lst, start=1):
            u = _norm_url(r.get("url", ""))
            key = u if u else ("t:" + (r.get("title","") or "").lower())
            if not key:
                continue
            entry = fused.get(key)
            if entry is None:
                entry = {"rec": r, "score": 0.0, "nodes": set(), "best_rank": rank}
                fused[key] = entry
            entry["score"] += 1.0 / (RRF_K + rank)
            entry["nodes"].add(name)
            entry["best_rank"] = min(entry["best_rank"], rank)
            # prefer a representative that has a snippet / longer title
            cur = entry["rec"]
            if (len((r.get("snippet") or "").strip()) > len((cur.get("snippet") or "").strip())):
                entry["rec"] = r
    merged = []
    for key, e in fused.items():
        r = e["rec"]
        r = dict(r)
        r["rrf"] = round(e["score"], 5)
        r["rrf_nodes"] = sorted(e["nodes"])
        r["rrf_rank"] = e["best_rank"]
        merged.append((e["score"], r))
    # off-topic demotion: if the query has topical terms but this result shares
    # none of them (literal word-overlap junk), multiply its RRF score down.
    def _off_topic(r):
        if not q_terms:
            return False
        blob = ((r.get("title","") or "") + " " + (r.get("snippet","") or "")).lower()
        bw = set(re.split(r"[^0-9A-Za-z]+", blob))
        bs = {_stem(w) for w in bw if w}
        return not any(_term_matches(t, bs, bw) for t in q_terms)
    demoted = []
    for score, r in merged:
        if _off_topic(r):
            score *= RRF_OFFTOPIC_PENALTY
        demoted.append((score, r))
    # final RRF sort: descending fused score; tiebreak by more nodes, then snippet
    demoted.sort(key=lambda sr: (sr[0], len(sr[1].get("rrf_nodes", [])),
                                 len((sr[1].get("snippet") or "").strip())), reverse=True)
    merged = [r for _s, r in demoted]
    qscore, qbreak = _score_results(merged, q)
    _log_event({"ts": int(time.time()), "q": q, "tier": "research", "n": len(merged),
                "degraded": False, "quality": qscore, "qbreak": qbreak,
                "research": {"per_node": per_node,
                             "nodes_queried": len([p for p in per_node.values() if p.get("reachable")]),
                             "fusion": "rrf", "rrf_k": RRF_K},
                "tried": []})
    return {"tier": "research", "results": merged[:30], "query": q, "quality": qscore,
            "per_node": per_node, "fusion": "rrf", "rrf_k": RRF_K,
            "order": TIER_ORDER if RANK_ENABLED else TIER_NAMES, "memo": result.get("memo")}

def _fleetdex_hits(q):
    """Our own curated index (Fleetdex index) first. Fast + silent."""
    try:
        data = json.loads(http_get(OWNINDEX_URL + "/q?query="
                                   + urllib.parse.quote(q) + "&limit=5", timeout=4))
        out = []
        for r in data.get("results", []) or []:
            r = dict(r)
            r["source"] = "fleetdex"
            r["engine"] = "fleetdex"
            out.append(r)
        return out
    except Exception:
        return []

_HARVEST_LAST = [0.0]
_HARVEST_LOCK = threading.Lock()

def _harvest_push(q, results):
    """Feed web-search result URLs back into fleetdex. Capped: one push
    per HARVEST_INTERVAL seconds per node, HARVEST_MAX_URLS per push."""
    try:
        with _HARVEST_LOCK:
            now = time.time()
            if now - _HARVEST_LAST[0] < HARVEST_INTERVAL:
                return
            _HARVEST_LAST[0] = now
        urls = []
        for r in (results or [])[:10]:
            if "fleetdex" in (r.get("source") or ""):
                continue
            u = r.get("url") or ""
            if u.startswith("http"):
                urls.append(u)
            if len(urls) >= HARVEST_MAX_URLS:
                break
        if not urls:
            return
        body = json.dumps({"query": q, "urls": urls}).encode("utf-8")
        req = urllib.request.Request(OWNINDEX_URL + "/harvest", data=body,
                                     headers={"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=10).read()
    except Exception:
        pass


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def _client_ip(self):
        return (self.client_address[0] if self.client_address else "?") or "?"
    def _rate_limited(self, key="search"):
        if not _rl_allow(self._client_ip(), key):
            self._json(429, {"error": "rate limited",
                             "detail": "max %d/min per client; cross-node fan-out capped at %d/min"
                                       % (RL_PER_IP_PER_MIN, RL_FANOUT_PER_MIN)})
            return True
        return False
    def do_GET(self):
        parsed = urllib.parse.urlsplit(self.path)
        params = urllib.parse.parse_qs(parsed.query)
        if parsed.path == "/healthz": self._json(200, {"status":"ok","tiers":TIER_HEALTH}); return
        if parsed.path == "/tiers":
            # enrich each tier with a letter grade + success rate for the dashboard
            health_out = {}
            # rank tiers by composite score, best = #1 (fleet-relative, replaces
            # the absolute A-F scale that gave everything an F)
            # tier composite score already blends success(hit) rate, result
            # volume and speed with result quality; rank = score desc
            ranked = sorted(TIER_HEALTH.items(),
                            key=lambda kv: (-kv[1].get("score", 0.0), kv[0]))
            rank_of = {t: i + 1 for i, (t, _) in enumerate(ranked)}
            for t, h in TIER_HEALTH.items():
                hh = dict(h)
                hh["rank"] = rank_of.get(t)
                hh["grade"] = "#%d" % rank_of[t] if rank_of.get(t) else "-"
                att = h.get("attempts", 0); hit = h.get("hits", 0)
                hh["success_rate"] = round((hit/att), 3) if att else 0.0
                health_out[t] = hh
            self._json(200, {"health": health_out, "order": TIER_ORDER, "rank_enabled": RANK_ENABLED, "rank_basis": "tier score = 0.5*success_rate + 0.3*volume + 0.2*speed, blended with result quality (weight %s); #1 = highest score" % QUALITY_IN_SCORE, "engines": ENGINE_STATE, "recent_events": EVENT_LOG[-20:]}); return
        if parsed.path == "/order": self._json(200, {"order": TIER_ORDER}); return
        if parsed.path == "/engines":
            # per-engine quality/success; rank #1 = best quality among engines
            # with enough lifetime attempts (RANK_MIN_ATTEMPTS) to be meaningful
            eng_out = {}
            def _eng_rank_score(e):
                att = e.get("attempts", 0)
                sr = (e.get("hits", 0) / att) if att else 0.0
                q = e.get("quality", 0.0)
                conf = att / (att + RANK_CONF_K)
                return (0.6 * q + 0.4 * sr) * conf
            ranked_eng = [(name, e) for name, e in ENGINE_QUALITY.items()
                          if e.get("attempts", 0) >= RANK_MIN_ATTEMPTS]
            ranked_eng.sort(key=lambda ne: (-_eng_rank_score(ne[1]), ne[0]))
            erank = {name: i + 1 for i, (name, _) in enumerate(ranked_eng)}
            for name, e in sorted(ENGINE_QUALITY.items(), key=lambda kv: -kv[1].get("quality",0)):
                att = e.get("attempts",0); hit = e.get("hits",0)
                sr = (hit/att) if att else 0.0
                q = e.get("quality",0.0)
                rk = erank.get(name)
                eng_out[name] = {"attempts": att, "hits": hit, "success_rate": round(sr,3),
                                 "quality": round(q,3), "rank": rk,
                                 "rank_score": round(_eng_rank_score(e), 4),
                                 "grade": ("#%d" % rk) if rk else "-",
                                 "avg_ms": round(e.get("avg_ms",0),1)}
            self._json(200, {"engines": ENGINE_STATE, "engine_quality": eng_out, "order": TIER_ORDER,
                             "rank_basis": RANK_BASIS,
                             "node_rotation": NODE_ROTATION}); return
        if parsed.path == "/events":
            # pagination: ?page=N (1-based, newest first) returns EVENTS_PAGE_SIZE
            # events per page from the permanent archive; ?limit=N still works
            # for a quick tail (limit<=page_size returns the most recent N).
            page = int(params.get("page",["0"])[0] or 0)
            limit = int(params.get("limit",["0"])[0] or 0)
            if page >= 1:
                evs, total = _read_events_page(page)
                pages = max(1, (total + EVENTS_PAGE_SIZE - 1) // EVENTS_PAGE_SIZE)
                self._json(200, {"events": evs, "total": total, "page": page,
                                 "pages": pages, "page_size": EVENTS_PAGE_SIZE,
                                 "source": "archive"}); return
            if limit >= 1:
                n = min(limit, EVENTS_PAGE_SIZE)
                self._json(200, {"events": EVENT_LOG[-n:], "total": len(EVENT_LOG),
                                 "page": None, "pages": None, "page_size": EVENTS_PAGE_SIZE,
                                 "source": "rolling"}); return
            # default: first page of the archive
            evs, total = _read_events_page(1)
            pages = max(1, (total + EVENTS_PAGE_SIZE - 1) // EVENTS_PAGE_SIZE)
            self._json(200, {"events": evs, "total": total, "page": 1,
                             "pages": pages, "page_size": EVENTS_PAGE_SIZE,
                             "source": "archive"}); return
        if parsed.path == "/sample":
            if self._rate_limited(): return
            q = params.get("q",[""])[0]
            if not q: self._json(400, {"error":"missing q"}); return
            prefer = params.get("prefer",[""])[0]
            result = search_rotational(q, prefer=prefer or None)
            self._json(200, result); return
        if parsed.path == "/research":
            if self._rate_limited(): return
            q = params.get("q",[""])[0]
            if not q: self._json(400, {"error":"missing q"}); return
            maxn = int(params.get("max",["0"])[0] or 0)
            fanout = params.get("fanout",["1"])[0] != "0"
            if fanout and not _rl_allow(self._client_ip(), "fanout"):
                self._json(429, {"error": "rate limited",
                                 "detail": "cross-node fan-out capped at %d/min" % RL_FANOUT_PER_MIN})
                return
            if fanout:
                result = research(q, max_per_node=(maxn or None))
            else:
                # peer-local mode: run our own cascade once, no peer fan-out
                _CTX_LOCAL.no_rotate = True
                result = search(q)
                result["quality"], _ = _score_results(result.get("results", []), q)
            self._json(200, result); return
        if parsed.path in ("/gaps", "/gaps/propose"):
            # mirror fleet-index gap detection (index :8895) so the
            # dashboard/CLI can read it from any node's aggregator
            target = OWNINDEX_URL + parsed.path + (
                ("?" + parsed.query) if parsed.query else "")
            try:
                body = http_get(target, timeout=6)
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(body if isinstance(body, bytes) else body.encode())
            except Exception as e:
                self._json(502, {"error": "fleet-index unreachable", "detail": str(e)[:120]})
            return
        if parsed.path == "/fleet":
            self._json(200, self._fleet()); return
        if parsed.path == "/read":
            # Direct-access logging: lanes that fetch a SPECIFIC url to read
            # its content (the sanctioned "direct fetch of a chosen url" path)
            # log the access here so the fleet activity feed shows every source
            # the fleet touched. This endpoint does NOT fetch or proxy anything
            # -- it only records.
            if self._rate_limited(): return
            u = (params.get("url", [""])[0] or "").strip()
            node = params.get("node", [""])[0] or None
            note = (params.get("note", [""])[0] or "")[:200]
            if not u.startswith("http"):
                self._json(400, {"error": "need url starting with http"}); return
            _log_event({"ts": int(time.time()), "q": u, "tier": "direct-read",
                        "n": 0, "degraded": False, "quality": None,
                        "node": node, "preferred_engine": None,
                        "tried": [], "read_note": note})
            self._json(200, {"logged": True, "url": u}); return
        if parsed.path == "/search":
            if self._rate_limited(): return
            q = params.get("q",[""])[0]
            if not q: self._json(400, {"error":"missing q"}); return
            prefer = params.get("prefer",[""])[0]
            rotate = params.get("rotate",["1"])[0] != "0"
            _CTX_LOCAL.no_rotate = not rotate
            if rotate:
                # prefer composes with rotation: random NODE, caller's tier
                result = search_rotational(q, prefer=prefer or None)
            elif prefer and prefer in TIER_FUNCS:
                # probe the preferred tier first, then fall back to cascade
                result = search_prefer(q, prefer)
            else:
                result = search(q)
            # --- fleetdex: our own curated index first, merged in front ---
            fdx_hits = _fleetdex_hits(q)
            res_list = result.get("results", []) or []
            if fdx_hits:
                seen = set()
                for r in res_list:
                    u = _result_url(r)
                    if u:
                        seen.add(u)
                fdx_new = [r for r in fdx_hits
                           if _result_url(r) not in seen]
                result["results"] = fdx_new + res_list
                res_list = result["results"]
            # --- harvest: feed web results back into fleetdex (async, capped) ---
            # AUTO_HARVEST=0 disables volume ingestion; curation then flows
            # only through LLM feedback (/feedback on fleetdex).
            if AUTO_HARVEST:
                try:
                    threading.Thread(target=_harvest_push, args=(q, res_list),
                                     daemon=True).start()
                except Exception:
                    pass

            response = {"query": q, "results": result.get("results",[]), "tier_used": result.get("tier"), "quality": result.get("quality"), "node": result.get("node"), "preferred_engine": result.get("preferred_engine"), "order": TIER_ORDER if RANK_ENABLED else TIER_NAMES, "memo": result.get("memo")}
            if result.get("error"): response["warning"] = result["error"]
            self._json(200, response); return
        self._json(404, {"error":"not found"})

    def _fleet(self):
        out = {}
        for name, ip, pport in PEER_NODES:
            if not ip: continue
            is_self = (ip == SELF_IP or name == _SELF_HOST)
            label = name + (" (self)" if is_self else "")
            url = "http://%s:%d/tiers" % (ip, pport)
            try:
                data = json.loads(http_get(url, timeout=4))
                out[label] = {"reachable": True, "tiers": data}
            except Exception as e:
                out[label] = {"reachable": False, "error": str(e)[:80]}
        return {"peers": out, "self": {"order": TIER_ORDER, "health": TIER_HEALTH}}

    def _json(self, code, data):
        body = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(code); self.send_header("Content-Type","application/json"); self.send_header("Content-Length",str(len(body))); self.end_headers(); self.wfile.write(body)

def main():
    import atexit, threading
    atexit.register(lambda: _save_state(force=True))
    srv = ThreadingHTTPServer((LISTEN_HOST, LISTEN_PORT), Handler)
    sys.stderr.write("search-aggregator v2 listening on %s:%d (rank=%s)\n" % (LISTEN_HOST, LISTEN_PORT, RANK_ENABLED))
    # secondary listener on this node's distinct peer port for inter-node traffic,
    # so no single LAN port is shared by every cross-node link.
    if SELF_PEER_PORT and SELF_PEER_PORT != LISTEN_PORT:
        try:
            peer_srv = ThreadingHTTPServer((LISTEN_HOST, SELF_PEER_PORT), Handler)
            threading.Thread(target=peer_srv.serve_forever, daemon=True).start()
            sys.stderr.write("peer listener on %s:%d\n" % (LISTEN_HOST, SELF_PEER_PORT))
        except OSError as e:
            sys.stderr.write("peer listener on :%d failed (%s); peers unreachable via peer port\n" % (SELF_PEER_PORT, e))
    srv.serve_forever()

if __name__ == "__main__": main()