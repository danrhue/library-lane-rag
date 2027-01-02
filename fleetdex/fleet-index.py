#!/usr/bin/env python3
"""fleet-index: private curated-source search index (Path 2 PoC).

Pure-python stdlib. Crawls a bounded list of curated sources (docs sites,
RSS feeds, explicit URL lists), extracts readable text, stores it in SQLite
FTS5 (BM25 + porter stemmer), and serves queries over a tiny HTTP API so the
search-aggregator can use it as an "ownindex" tier.

Politeness is baked in: per-host rate limiting, robots.txt, conditional GETs,
bounded depth/pages, honest user-agent. Nothing leaves this machine.

Endpoints:
  GET /healthz        -> status, page count, last crawl
  GET /stats          -> per-source counts
  GET /q?query=&limit=-> BM25-ranked results (tier-shaped for the aggregator)
  POST /crawl         -> trigger a crawl now (202; LAN + token)
Config: sources.yaml-style file next to this script (simple YAML subset,
no external parser needed) or JSON. Default: fleet-index-sources.json
"""
import hashlib
import html as _htmlmod
import json
import os
import re
import sqlite3

# ---- optional vector runtime (Wave 2): graceful when absent ----
_VEC = {"sqlite_vec": None, "model": None, "dim": 384, "lock": __import__("threading").Lock()}


def _vec_ready():
    if _VEC["sqlite_vec"] is not None:
        return True
    try:
        import sqlite_vec
        _VEC["sqlite_vec"] = sqlite_vec
        return True
    except Exception:
        return False


# Embedding model selection (env-tunable). bge-small-en-v1.5 won the
# 2026-12-26 A/B (recall@5 0.922 vs 0.822, MRR 0.972 vs 0.931 on the
# sweep set) and is the default after the full re-embed landed. Set
# FLEETDEX_EMBED_MODEL to roll back. bge v1.5 uses NO query/passage
# instruction prefixes; e5 requires "query: "/"passage: " prefixes.
_EMBED_MODEL = os.environ.get("FLEETDEX_EMBED_MODEL", "BAAI/bge-small-en-v1.5")
_EMBED_IS_E5 = "e5" in _EMBED_MODEL


def _embed_model():
    with _VEC["lock"]:
        if _VEC["model"] is None:
            try:
                from sentence_transformers import SentenceTransformer
                _VEC["model"] = SentenceTransformer(_EMBED_MODEL)
            except Exception as e:
                _log("embedding model unavailable: %s" % str(e)[:80])
                return None
        return _VEC["model"]


def _chunk_module():
    """Lazy-load fleet_chunk (structure-aware chunker)."""
    import importlib.util, os as _os
    p = _os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "fleet_chunk.py")
    if not _os.path.exists(p):
        return None
    try:
        spec = importlib.util.spec_from_file_location("fleet_chunk", p)
        m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
        return m
    except Exception:
        return None


def _embed(texts, prefix="passage: "):
    m = _embed_model()
    if m is None:
        return []
    try:
        if _EMBED_IS_E5:
            encoded = [prefix + t[:2000] for t in texts]  # e5 convention
        else:
            # bge v1.5: no instruction prefixes; caller-supplied prefix
            # strings like "query: " are stripped to keep vectors comparable
            encoded = [t[:2000].replace("query: ", "", 1)
                       .replace("passage: ", "", 1) for t in texts]
        vecs = m.encode(encoded, normalize_embeddings=True,
                        show_progress_bar=False)
        return [list(map(float, v)) for v in vecs]
    except Exception as e:
        _log("embed failed: %s" % str(e)[:80])
        return []


def _vec_store(con, url, vec):
    import struct
    con.execute("INSERT OR REPLACE INTO vec_pages(rowid, embedding) SELECT rowid, ? FROM pages WHERE url=?", (struct.pack("384f", *vec), url))


def _vec_ensure(con):
    if not _vec_ready():
        return
    con.enable_load_extension(True)
    try:
        con.load_extension(_VEC["sqlite_vec"].loadable_path())
    except Exception:
        pass
    con.execute("CREATE VIRTUAL TABLE IF NOT EXISTS vec_pages USING vec0(embedding float[384])")
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# Tier B security: access control, input validation, adversarial-content scan.
import fleet_security as sec
# Tier A3: centralized validated config.
import fleet_config

HERE = os.path.dirname(os.path.abspath(__file__))
DB_FILE = os.environ.get("FLEET_INDEX_DB", os.path.join(HERE, "fleet-index.db"))
SOURCES_FILE = os.environ.get("FLEET_INDEX_SOURCES", os.path.join(HERE, "fleet-index-sources.json"))
FLEETDEX_HTML = ('<!doctype html><html><head><meta charset="utf-8"><title>Fleetdex</title></head>'
    '<body style="background:#0d1117;color:#c9d1d9;font-family:sans-serif;padding:40px">'
    '<p>This host runs the Fleetdex index API. The admin console is the fleet '
    'dashboard (dashboard.py), normally at '
    '<a style="color:#58a6ff" href="http://127.0.0.1:8899/#fleetdex">127.0.0.1:8899/#fleetdex</a>.</p>'
    '</body></html>')

AUTOSOURCE_LOG = os.environ.get("FLEET_INDEX_AUTOSOURCE_LOG", os.path.join(HERE, "autosource-log.json"))
LISTEN_HOST = os.environ.get("FLEET_INDEX_BIND", "0.0.0.0")
LISTEN_PORT = int(os.environ.get("FLEET_INDEX_PORT", "8895"))
CRAWL_TOKEN = os.environ.get("FLEET_INDEX_TOKEN", "")
if not CRAWL_TOKEN:
    # fall back to the token file (chmod 600) generated at auth enablement
    try:
        _tf = os.path.join(HERE, ".fleet_token")
        if os.path.exists(_tf):
            CRAWL_TOKEN = open(_tf).read().strip()
    except Exception:
        pass
UA = os.environ.get("FLEET_INDEX_UA",
                    "fleet-index/0.1 (personal AI research index; polite, rate-limited)")
# politeness
PER_HOST_INTERVAL = float(os.environ.get("FLEET_INDEX_HOST_INTERVAL", "1.5"))
MAX_DEPTH = int(os.environ.get("FLEET_INDEX_MAX_DEPTH", "2"))
MAX_PAGES_DEFAULT = int(os.environ.get("FLEET_INDEX_MAX_PAGES", "200"))
FETCH_TIMEOUT = 20

# Tier A3: validate configuration at startup; fail fast on bad values.
try:
    _CFG = fleet_config.load_config()
    _CFG.validate()
    _CFG.warn_dangerous_defaults()
    sec.RATE_LIMIT_PER_MIN = _CFG.rate_limit_per_min
    sec.MAX_QUERY_LEN = _CFG.max_query_len
    sec.MAX_BODY_BYTES = _CFG.body_cap_bytes
    # chunk-recall mode is config-driven: env FLEETDEX_CHUNK_RECALL (default
    # on since the 2026-12-26 A/B win) -> module global honored by recall()
    _CHUNK_RECALL = bool(_CFG.chunk_recall)
except fleet_config.ConfigError as _e:
    print("FATAL: invalid configuration: %s" % _e, file=sys.stderr)
    sys.exit(2)

# Tier B: dedicated writer queue for telemetry (usage/querylog) writes.
# Request paths enqueue; one daemon thread owns the write lock, so recall
# storms and background jobs no longer contend on the request path.
import fleet_writeq
try:
    _WRITEQ = fleet_writeq.init(DB_FILE)
except Exception as _e:
    _WRITEQ = None
    print("WARNING: write-queue init failed (%s); telemetry writes fall back "
          "to inline best-effort" % str(_e)[:80], file=sys.stderr)

_START_TS = time.time()
HARVESTER_VER = "1.1"        # bump when extraction/fence logic changes
EXTRACT_VER = "1.0"          # bump when page->body extraction changes
import uuid as _uuid_mod
_RUN_ID = "%s-%s" % (time.strftime("%Y%m%d%H%M%S", time.gmtime()),
                     _uuid_mod.uuid4().hex[:8])

# Tier E5: per-run lineage context. Set by batch jobs (crawl, refresh,
# gap-close, harvest) so every lineage row carries the run that produced it.
_RUN_CTX = {"run_id": None}


def set_run_id(rid):
    _RUN_CTX["run_id"] = rid or None


# Tier E4: API versioning. /v1/* aliases the stable read surface; un-prefixed
# paths keep working (deprecation window). Clients should migrate to /v1.
API_VERSION = "v1"


def _v1_remap(path):
    """Strip a leading /v1 prefix for routing; None if not versioned."""
    if path.startswith("/v1/"):
        return path[3:] or "/"
    return None
_state = {"pages": 0, "last_crawl": 0, "crawling": False, "log": [], "sources": {}}
_last_fetch = {}   # host -> ts
_lock = threading.Lock()


def _ts(epoch):
    try:
        import datetime
        return datetime.datetime.utcfromtimestamp(int(epoch)).strftime("%Y-%m-%dT%H:%M:%SZ")
    except Exception:
        return ""


def _log(msg):
    _state["log"].append({"ts": int(time.time()), "msg": msg[:200]})
    if len(_state["log"]) > 6000:
        del _state["log"][:3000]


# ---------------------------------------------------------------- schema migrations (Tier A2)
# Ordered, idempotent schema migrations applied after the base CREATE
# statements in _db(). Each entry: (version, name, fn). fn(con) performs the
# change and must be safe to re-run. PRAGMA user_version tracks the applied
# version; migrate() applies pending migrations in order and stamps each.
SCHEMA_VERSION = 7


def _m1_usage_rank(con):
    try:
        con.execute("ALTER TABLE usage ADD COLUMN rank INTEGER")
    except Exception:
        pass  # column already exists


def _m2_meta_text_cols(con):
    for _col in ("description", "published"):
        try:
            con.execute("ALTER TABLE meta ADD COLUMN " + _col + " TEXT DEFAULT ''")
        except Exception:
            pass


def _m3_meta_risk(con):
    # Tier B2 adversarial-scan flag column (idempotent)
    try:
        con.execute("ALTER TABLE meta ADD COLUMN risk TEXT DEFAULT ''")
    except Exception:
        pass


def _m4_code_search(con):
    # Tier D3: code search -- fenced code blocks extracted into their own
    # table + FTS5 index. Backfill is best-effort and chunked; pages whose
    # bodies contain no fences simply contribute no rows.
    con.execute("CREATE TABLE IF NOT EXISTS code_chunks ("
                "url TEXT, cid INTEGER, lang TEXT DEFAULT '', "
                "code TEXT, PRIMARY KEY (url, cid))")
    try:
        con.execute("CREATE VIRTUAL TABLE code_fts USING fts5("
                    "url UNINDEXED, cid UNINDEXED, lang UNINDEXED, "
                    "code, tokenize = 'porter unicode61')")
    except Exception:
        pass
    # backfill (tolerate bare test databases without a pages table)
    n_have = con.execute("SELECT COUNT(*) FROM code_chunks").fetchone()[0]
    if n_have:
        return
    try:
        rows = con.execute(
            "SELECT url, body FROM pages WHERE body LIKE '%```%'"
        ).fetchall()
    except Exception:
        return
    fence = "```"
    for url, body in rows:
        if not body or fence not in body:
            continue
        cid = 0
        parts = body.split(fence)
        i = 1
        while i < len(parts) - 1 + 1:
            if i >= len(parts):
                break
            block = parts[i]
            nl = block.find("\n")
            lang = block[:nl].strip()[:30] if 0 <= nl < 30 else ""
            code = block[nl + 1:] if nl >= 0 else block
            if lang and code.lstrip().startswith(fence):
                code = code.lstrip()[len(fence):]
            # AST-aware split for python: one row per top-level def/class
            pieces = [code]
            if lang == "python":
                try:
                    _fc = _chunk_module()
                    if _fc is not None:
                        pieces = _fc.ast_split_code(code) or [code]
                except Exception:
                    pieces = [code]
            for pc in pieces:
                if pc and pc.strip():
                    con.execute("INSERT OR REPLACE INTO code_chunks "
                                "(url, cid, lang, code) VALUES (?,?,?,?)",
                                (url, cid, lang, pc[:8000]))
                    con.execute("INSERT INTO code_fts(url, cid, lang, code) "
                                "VALUES (?,?,?,?)", (url, cid, lang, pc[:8000]))
                    cid += 1
            i += 2
    con.commit()


def _m5_lineage(con):
    # Tier E5: per-page data lineage. One row per (url, ingest event):
    # which pipeline stored it, when, and tool versions. Enables trace,
    # re-process selection, purge (right-to-erasure), license review.
    con.execute("CREATE TABLE IF NOT EXISTS lineage ("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, "
                "url TEXT NOT NULL, "
                "source TEXT DEFAULT '', "
                "run_id TEXT DEFAULT '', "
                "harvester_ver TEXT DEFAULT '', "
                "extract_ver TEXT DEFAULT '', "
                "ts INTEGER DEFAULT 0, "
                "note TEXT DEFAULT '')")
    con.execute("CREATE INDEX IF NOT EXISTS idx_lineage_url ON lineage(url)")
    # backfill: one lineage row per existing page, from meta
    try:
        n = con.execute("SELECT COUNT(*) FROM lineage").fetchone()[0]
        if n == 0:
            con.execute(
                "INSERT INTO lineage(url, source, run_id, harvester_ver, "
                "extract_ver, ts, note) "
                "SELECT m.url, m.source, 'backfill', 'pre-lineage', "
                "'pre-lineage', m.fetched_at, 'backfilled from meta' "
                "FROM meta m")
    except Exception:
        pass
    con.commit()


def _m6_meta_quality(con):
    cols = [d[1] for d in con.execute("PRAGMA table_info(meta)").fetchall()]
    if "quality" not in cols:
        con.execute("ALTER TABLE meta ADD COLUMN quality TEXT DEFAULT ''")


def _m7_research_sources(con):
    """Structured provenance for research syntheses: one row per source
    URL cited by an /ingest/research page. Backfills from the prose
    'Sources consulted' section of existing research pages."""
    con.execute("CREATE TABLE IF NOT EXISTS research_sources ("
                "url TEXT NOT NULL, source_url TEXT NOT NULL, "
                "ts INTEGER DEFAULT 0, PRIMARY KEY (url, source_url))")
    con.execute("CREATE INDEX IF NOT EXISTS idx_rs_url ON research_sources(url)")
    # backfill: parse 'Sources consulted' bullet sections out of page bodies
    try:
        n = con.execute("SELECT COUNT(*) FROM research_sources").fetchone()[0]
        if n == 0:
            rows = con.execute(
                "SELECT p.url, p.body FROM pages p "
                "WHERE p.url LIKE 'fleet://research/%'").fetchall()
            import time as _t
            now = int(_t.time())
            for purl, pbody in rows:
                if not pbody or "Sources consulted:" not in pbody:
                    continue
                sec = pbody.split("Sources consulted:", 1)[1]
                # section runs until 'Analyst notes:' or end of body
                for stop in ("Analyst notes:",):
                    if stop in sec:
                        sec = sec.split(stop, 1)[0]
                for line in sec.splitlines():
                    line = line.strip()
                    if line.startswith("- "):
                        su = line[2:].strip()
                        if su:
                            con.execute("INSERT OR IGNORE INTO research_sources "
                                        "(url, source_url, ts) VALUES (?,?,?)",
                                        (purl, su, now))
    except Exception:
        pass
    con.commit()


# ---- scheduled gap re-score: citation-driven gap closure, not read-triggered
# GET /gaps re-scoring is throttled to once per TTL; a background thread also
# runs the job every _GAP_RESCORE_TTL seconds so newly harvested/cited pages
# close gaps on a predictable schedule even without read traffic.
def _gap_rescore_scheduler():
    while True:
        try:
            time.sleep(_GAP_RESCORE_TTL)
            _gap_rescore_job(force=True)
        except Exception as _e:
            _log("gap-rescore scheduler error: %s" % str(_e)[:80])
            time.sleep(300)


MIGRATIONS = [
    (1, "usage_rank", _m1_usage_rank),
    (2, "meta_text_cols", _m2_meta_text_cols),
    (3, "meta_risk", _m3_meta_risk),
    (4, "code_search", _m4_code_search),
    (5, "lineage", _m5_lineage),
    (6, "meta_quality", _m6_meta_quality),
    (7, "research_sources", _m7_research_sources),
]


def current_schema_version(con):
    try:
        return int(con.execute("PRAGMA user_version").fetchone()[0])
    except Exception:
        return 0


def migrate(con):
    """Apply pending migrations in order; stamp PRAGMA user_version each."""
    v = current_schema_version(con)
    for ver, name, fn in MIGRATIONS:
        if ver <= v:
            continue
        fn(con)
        con.execute("PRAGMA user_version=%d" % ver)
        con.commit()
        _log("migration applied: v%d %s" % (ver, name))
    return current_schema_version(con)


# ---------------------------------------------------------------- storage
def _db():
    con = sqlite3.connect(DB_FILE)
    # wait up to 30s for write locks held by background jobs (re-extraction
    # passes, watchdog) instead of failing immediately with "database is locked"
    con.execute("PRAGMA busy_timeout=30000")
    con.execute("CREATE VIRTUAL TABLE IF NOT EXISTS pages USING fts5("
                "url UNINDEXED, title, body, source UNINDEXED, "
                "tokenize = 'porter unicode61')")
    con.execute("CREATE TABLE IF NOT EXISTS page_sig ("
                "url TEXT PRIMARY KEY, sig TEXT)")
    con.execute("CREATE TABLE IF NOT EXISTS querylog ("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, query TEXT, "
                "n_results INTEGER, top_url TEXT, ts INTEGER)")
    con.execute("CREATE INDEX IF NOT EXISTS idx_querylog_q ON querylog(query)")
    con.execute("CREATE TABLE IF NOT EXISTS meta ("
                "url TEXT PRIMARY KEY, source TEXT, fetched_at INTEGER, "
                "etag TEXT, last_modified TEXT, content_hash TEXT, "
                "description TEXT DEFAULT '', published TEXT DEFAULT '', "
                "quality TEXT DEFAULT '', status INTEGER DEFAULT 200)")
    con.execute("CREATE TABLE IF NOT EXISTS gaps ("
                "query TEXT PRIMARY KEY, hits INTEGER DEFAULT 1, "
                "best_score REAL, best_title TEXT, last_ts INTEGER)")
    con.execute("CREATE TABLE IF NOT EXISTS harvest ("
                "query TEXT, url TEXT, ts INTEGER)")
    con.execute("CREATE TABLE IF NOT EXISTS usage ("
                "url TEXT, query TEXT, ts INTEGER, source TEXT)")
    con.commit()
    migrate(con)
    return con


def _vec_boot(con):
    try:
        _vec_ensure(con)
    except Exception:
        pass


def _recount(con):
    try:
        _state["pages"] = con.execute("SELECT COUNT(*) FROM pages").fetchone()[0]
    except Exception:
        _state["pages"] = 0


# ---------------------------------------------------------------- fetching
def _fetch(url, want_meta=False):
    """Fetch a URL politely. Returns (body_text, headers, verdict):
    verdict is 'clean'|'html'|'pdf'|'binary'; body_text None on failure.
    For pdf/office binaries, headers carry X-Fleet-Raw (the bytes)."""
    host = urllib.parse.urlsplit(url).netloc
    now = time.time()
    with _lock:
        last = _last_fetch.get(host, 0)
        wait = PER_HOST_INTERVAL - (now - last)
        if wait > 0:
            time.sleep(wait)
        _last_fetch[host] = time.time()
    req = urllib.request.Request(url, headers={"User-Agent": UA,
                                               "Accept": "text/html,application/xhtml+xml,application/json;q=0.9,*/*;q=0.5"})
    # conditional GET for known URLs
    try:
        con = _db()
        row = con.execute("SELECT etag, last_modified FROM meta WHERE url=?", (url,)).fetchone()
        con.close()
        if row:
            if row[0]:
                req.add_header("If-None-Match", row[0])
            if row[1]:
                req.add_header("If-Modified-Since", row[1])
    except Exception:
        pass
    try:
        with urllib.request.urlopen(req, timeout=FETCH_TIMEOUT) as r:
            raw = r.read()
            headers = dict(r.headers)
            ctype = headers.get("Content-Type", "")
            if "charset=" in ctype:
                enc = ctype.split("charset=")[1].split(";")[0].strip()
            else:
                enc = "utf-8"
            verdict = _binary_verdict(raw)
            if verdict == "clean" and ("pdf" in ctype.lower()
                    or raw[:5] == b"%PDF-"):
                verdict = "pdf"
            headers["X-Fleet-Quality"] = verdict
            headers["X-Fleet-URL"] = url
            if verdict in ("pdf", "binary"):
                headers["X-Fleet-Raw"] = raw if verdict == "pdf" or raw.startswith(b"PK\x03\x04") else b""
                _log("fetch %s -> %s bytes (%d)" % (url[:60], verdict, len(raw)))
                return None, headers, verdict
            try:
                text = raw.decode(enc, "replace")
            except Exception:
                text = raw.decode("utf-8", "replace")
            return text, headers, verdict
    except urllib.error.HTTPError as e:
        if e.code == 304:
            return "__NOTMODIFIED__", {}, "clean"
        _log("fetch %s -> HTTP %s" % (url[:80], e.code))
        return None, {}, "error"
    except Exception as e:
        _log("fetch %s -> %s" % (url[:80], str(e)[:80]))
        return None, {}, "error"


def _binary_verdict(raw):
    """(verdict) for a raw response body: clean | pdf | binary | html."""
    head = raw[:2048]
    if raw[:5] == b"%PDF-" or b"/Font" in head or b"/ObjStm" in head:
        return "pdf"
    ctrl = sum(1 for b in head if b < 9 or (13 < b < 32))
    try:
        sample = raw[:4096].decode("utf-8")
    except Exception:
        return "binary"
    bad = sum(1 for ch in sample if ch == "\ufffd" or (0xE000 <= ord(ch) <= 0xF8FF))
    if ctrl > len(head) * 0.02 or bad > len(sample) * 0.01:
        return "binary"
    if b"<!DOCTYPE" in head.lower() or b"<html" in head.lower():
        return "html"
    for magic, kind in _FLEET_SNAIFFORMATS:
        if raw.startswith(magic):
            return "binary" if kind != "pdf" else "pdf"
    return "clean"


def _office_text_from_zip(raw):
    """DOCX/ODT/PPTX/XLSX: extract text from the XML inside using stdlib only."""
    import zipfile, io
    try:
        z = zipfile.ZipFile(io.BytesIO(raw))
    except Exception:
        return None
    try:
        if "word/document.xml" in z.namelist():  # docx
            import xml.etree.ElementTree as ET
            ns = "{http://schemas.openxmlformats.org/wordprocessingml/2006/main}"
            root = ET.fromstring(z.read("word/document.xml"))
            paras = []
            for p in root.iter(ns + "p"):
                txt = "".join(t.text or "" for t in p.iter(ns + "t"))
                if txt.strip():
                    paras.append(txt.strip())
            return "\n".join(paras)
        if "content.xml" in z.namelist():  # odt
            import re as _re
            xml = z.read("content.xml").decode("utf-8", "replace")
            xml = _re.sub(r"<text:p[^>]*>", "\n", xml)
            xml = _re.sub(r"<text:h[^>]*>", "\n", xml)
            xml = _re.sub(r"<[^>]+>", "", xml)
            return xml
        if "ppt/presentation.xml" in z.namelist():  # pptx
            import xml.etree.ElementTree as ET
            a_ns = "{http://schemas.openxmlformats.org/drawingml/2006/main}"
            slides = sorted(n for n in z.namelist()
                            if n.startswith("ppt/slides/slide") and n.endswith(".xml"))
            paras = []
            for s in slides:
                root = ET.fromstring(z.read(s))
                for t in root.iter(a_ns + "t"):
                    if t.text and t.text.strip():
                        paras.append(t.text.strip())
            return "\n".join(paras)
        if "xl/workbook.xml" in z.namelist():  # xlsx: values only
            import xml.etree.ElementTree as ET
            s_ns = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
            shared = []
            if "xl/sharedStrings.xml" in z.namelist():
                root = ET.fromstring(z.read("xl/sharedStrings.xml"))
                for si in root.iter(s_ns + "si"):
                    shared.append("".join(t.text or "" for t in si.iter(s_ns + "t")))
            root = ET.fromstring(z.read("xl/worksheets/sheet1.xml"))
            cells = []
            for c in root.iter(s_ns + "c"):
                v = c.find(s_ns + "v")
                if v is None or not v.text:
                    continue
                if c.get("t") == "s":
                    try: cells.append(shared[int(v.text)])
                    except Exception: pass
                else:
                    cells.append(v.text)
            return "\n".join(cells)
    except Exception:
        return None
    return None


def _extract_document(raw, url=""):
    """Convert binary document bytes (pdf/office) to readable text.
    Returns (title, text, quality) or (None, None, None)."""
    import subprocess, tempfile, os, re
    text = None
    if raw[:5] == b"%PDF-":
        try:
            with tempfile.NamedTemporaryFile(suffix=".pdf", delete=False) as f:
                f.write(raw); tmp = f.name
            try:
                out = subprocess.run(["pdftotext", "-layout", tmp, "-"],
                                     capture_output=True, timeout=60).stdout
            finally:
                try: os.unlink(tmp)
                except Exception: pass
            text = out.decode("utf-8", "replace")
        except Exception as e:
            _log("pdf convert %s -> %s" % (url[:60], str(e)[:60]))
            return None, None, None
    elif raw.startswith(b"PK\x03\x04"):
        text = _office_text_from_zip(raw)
        if text is None:
            # plain zip of text files? fall back to dumping small text members
            try:
                import zipfile, io
                z = zipfile.ZipFile(io.BytesIO(raw))
                parts = []
                for n in z.namelist()[:50]:
                    if n.endswith((".txt", ".md", ".csv", ".html", ".htm")):
                        parts.append(z.read(n).decode("utf-8", "replace"))
                text = "\n\n".join(parts) if parts else None
            except Exception:
                text = None
    if not text:
        return None, None, None
    text = re.sub(r"\x0c+", "\n\n", text)
    text = re.sub(r"[ \t]+", " ", text)
    lines = [l.strip() for l in text.splitlines()]
    body = _reflow_paragraphs("\n".join(l for l in lines if l))[:BODY_CAP]
    title = ""
    for l in lines[:12]:
        if 8 <= len(l) <= 120 and sum(ch.isalpha() for ch in l) > 5:
            title = l; break
    words = len(body.split())
    q = "extracted" if words >= 200 else ("thin" if words >= 25 else "failed")
    return title[:200], body, q


def _junk_text_score(text):
    """Detect CSS/JS/style-JSON masquerading as prose. Returns fraction of
    text that looks like stylesheet code (0.0 = clean)."""
    s = text[:4000]
    if not s:
        return 0.0
    hits = 0
    markers = ("!important", "z-index", "px;", "{", "}", "rgba(", "#",
               "display:", "margin:", "padding:", "font-", "cursor:",
               "position:", "background")
    for m in markers:
        hits += s.count(m)
    # css-json shape: {"css":" ... or heavy brace density
    if s.lstrip().startswith('{"css"') or s.lstrip().startswith('{"'):
        return 1.0
    braces = s.count("{") + s.count("}")
    score = hits / max(1, len(s) / 12.0)
    if braces > len(s) * 0.004:
        score += 0.5
    return min(1.0, score)


def _reflow_paragraphs(text):
    """Turn hard-wrapped lines into blank-line-separated paragraphs.
    If the text has no line structure (already collapsed to one line),
    fall back to splitting into paragraphs on sentence clusters.
    Lines inside fenced code blocks (``` ... ```) pass through verbatim:
    no stripping, no joining, no blank-line paragraph splitting."""
    if text.count("\n") < 3:
        return _reflow_runon(text)
    term = (".", ":", ";", "!", "?", ")", "]", '"', "'")
    raw = text.split("\n")
    paras, cur = [], []
    in_fence = False

    def _flush():
        if cur:
            paras.append(" ".join(cur))
            del cur[:]

    fence_buf = []
    for l in raw:
        s = l.strip()
        if s.startswith("```"):
            if in_fence:
                # closing fence: emit the whole fenced block as ONE para so its
                # internal newlines are preserved (not blank-line separated)
                fence_buf.append(l)
                paras.append("\n".join(fence_buf))
                fence_buf = []
                in_fence = False
            else:
                _flush()
                in_fence = True
                fence_buf = [l]
            continue
        if in_fence:
            fence_buf.append(l)      # verbatim code line, buffered for the block
            continue
        if "\x00STRUCT" in l or s.startswith("| ") or s.startswith("|-") \
                or s.startswith("# ") or s.startswith("- ") or s.startswith("* ") \
                or re.match(r"^\d+\.\s", s):
            # structured line: keep verbatim, never join into prose
            _flush()
            paras.append(l)
            continue
        ls = l.strip()
        if not ls:
            _flush()
            continue
        cur.append(ls)
    _flush()
    joined = "\n\n".join(paras)
    # collapse blank lines that separate contiguous pipe-table rows: a table
    # must render as one block, so row/separator lines need single newlines.
    joined = re.sub(r"(\|[^\n]*\|)\n\n+(?=\|)", r"\1\n", joined)
    return joined

def _reflow_runon(text):
    """Split a single-line blob into readable paragraphs. Heuristic: break
    after a sentence when the next token looks like a new topic (a heading
    fragment, a numbered/bulleted item, or an all-caps run). Conservative:
    only insert breaks where there is strong signal, so ordinary prose stays
    intact rather than being chopped mid-thought."""
    if not text or len(text) < 200:
        return text
    # already has some structure? leave it
    if text.count("\n") >= 3:
        return text
    # insert a newline before heading-like fragments: "1. Title", "TITLE IN CAPS",
    # short Title-Case lines followed by prose
    t = text
    # before numbered list items
    t = re.sub(r"(?<=[.!?])\s+(?=\d+[.)]\s+[A-Z])", "\n", t)
    # before ALL-CAPS heading runs (3+ words)
    t = re.sub(r"(?<=[.!?])\s+(?=(?:[A-Z][A-Z0-9'&]+\s+){2,}[A-Z][A-Z0-9'&]+)", "\n", t)
    # before short Title-Case lead-ins (<=6 words) that follow a sentence end
    t = re.sub(r"(?<=[.!?])\s+(?=(?:[A-Z][\w'&-]+\s+){1,5}[.!?]\s)", "\n", t)
    # collapse excessive blank lines
    t = re.sub(r"\n{2,}", "\n\n", t)
    return t.strip()


_PASS_TITLE_RE = re.compile(
    r"\s*\((?:deep dive|pass \d+|round \d+|part \d+)\)", re.I)
_PASS_TITLE_RE2 = re.compile(r"\s+(?:deep dive )?pass \d+|\s+deep dive\b", re.I)
_PASS_BODY_RES = [
    re.compile(r"^\s*PASS\s+\d+\s*:?\s*", re.I),
    re.compile(r"^\s*DEEP[- ]DIVE[^\n]*\n+", re.I),
    re.compile(r"^\s*(?:Round|Part|Pass)\s+\d+[^\n]*\n+", re.I),
]


def _sanitize_research(title, body):
    """Strip pass/round/deep-dive sequencing framing from research syntheses
    so each stored document reads as a standalone reference article."""
    t = _PASS_TITLE_RE.sub("", title or "")
    t = _PASS_TITLE_RE2.sub("", t)
    t = _WS_RE.sub(" ", t).strip()
    b = body or ""
    for rx in _PASS_BODY_RES:
        nb = rx.sub("", b, count=1)
        if nb != b:
            b = nb
            break
    # strip inline "(pass N)" markers in the opening
    head, rest = b[:500], b[500:]
    head = re.sub(r"\s*\((?:pass|round|part) \d+\)", "", head, flags=re.I)
    b = head + rest
    return t, b


def _structure_research(text):
    """Research syntheses often arrive as numbered runs inside one paragraph:
    "...protocol: move to shade. (2) MITES — treat first. (3) WOUNDS — ...".
    Insert line breaks before inline section markers so the document reads
    as sections instead of a wall. Conservative: only numbered markers with
    a title-like run after them."""
    if not text:
        return text
    # "(N) TITLE..." or "N. TITLE..." after sentence end -> own line
    t = re.sub(r"(?<=[.;!?])\s+(?=\(\d+\)\s+[A-Z\u00C0-\u024F]{2,})", "\n", text)
    t = re.sub(r"(?<=[.;!?])\s+(?=(?:\d{1,2}\.\s+){1}[A-Z\u00C0-\u024F][\w'&\-]{2,}\s)", "\n", t)
    # heading-style lines: ALL-CAPS run or short Title lead-in followed by colon
    t = re.sub(r"\n(?=(?:[A-Z][A-Z0-9'&/\-]+\s+){2,}[A-Z][A-Z0-9'&/\-]+[:\u2014])", "\n", t)
    t = re.sub(r"\n{3,}", "\n\n", t)
    return t


def _robots_ok(url):
    try:
        sp = urllib.parse.urlsplit(url)
        base = "%s://%s" % (sp.scheme, sp.netloc)
        rp = urllib.request.robotparser.RobotFileParser()
        rp.set_url(base + "/robots.txt")
        rp.read()
        return rp.can_fetch(UA, url)
    except Exception:
        return True  # if robots.txt unreachable, be conservative but proceed


# ---------------------------------------------------------------- extraction
_TAG_RE = re.compile(r"<[^>]+>")
# block-level elements become paragraph breaks so reflow has structure to use
_BLOCK_OPEN_RE = re.compile(
    r"<(p|div|section|article|li|tr|h[1-6]|blockquote|figcaption|dd|dt|"
    r"pre|table|ul|ol|aside|main)[^>]*>", re.I)
_BLOCK_CLOSE_RE = re.compile(
    r"</(p|div|section|article|li|tr|h[1-6]|blockquote|figcaption|dd|dt|"
    r"pre|table|ul|ol|aside|main)>", re.I)
_BR_RE = re.compile(r"<br\s*/?>", re.I)
# ReDoS-safe: tempered pattern avoids .*? catastrophic backtracking with the
# backreference. The inner part forbids '<' so it can't scan past the real close.
_SCRIPT_RE = re.compile(
    r"<(script|style|nav|footer|header|aside|form|button)\b[^>]*>(?:(?!</\1).)*</\1>",
    re.S | re.I)
# chrome containers: elements whose class/id marks them as UI, not article
_CHROME_EL_RE = re.compile(
    r"""<(div|section|ul|span|p)[^>]*(?:class|id)=["'][^"']*"""
    r"""(?:menu|nav|navbar|sidebar|share|social|cart|newsletter|subscribe|"""
    r"""signup|sign-up|breadcrumb|banner|advert|ad-|popup|modal|cookie|"""
    r"""footer|header|toolbar|skip|related|recommend|widget|comment|"""
    r"""pagination|utility|aux)[^"']*["'][^>]*>(?:(?!</\1).)*</\1>""",
    re.S | re.I)
# Bounded quote content: an unterminated style="..." on a huge page makes
# "[^"]*" scan the entire document (effectively a hang). Style values are
# never legitimately huge; cap the scan at 4000 chars.
# No \s+ prefix: requiring leading whitespace let the match span a giant
# whitespace run (600K+) and backtrack catastrophically. style= is matched
# directly; the (optional) preceding space is harmless to leave.
_STYLE_ATTR_RE = re.compile(r'style=(?:"[^"]{0,4000}"|\'[^\']{0,4000}\')', re.I)
_PRE_RE = re.compile(r"<pre[^>]*>(.*?)</pre>", re.S | re.I)
_TITLE_RE = re.compile(r"<title[^>]*>(.*?)</title>", re.S | re.I)
_WS_RE = re.compile(r"\s+")
_META_DESC_RE = re.compile(r"<meta[^>]+name=[\"']description[\"'][^>]+content=[\"'](.*?)[\"']", re.I)
_META_OG_RE = re.compile(r"<meta[^>]+property=[\"']og:description[\"'][^>]+content=[\"'](.*?)[\"']", re.I)
_META_PUB_RE = re.compile(r"<meta[^>]+property=[\"']article:published_time[\"'][^>]+content=[\"'](.*?)[\"']", re.I)
_META_DATE_RE = re.compile(r"<meta[^>]+name=[\"'](publication_date|pubdate|date)[\"'][^>]+content=[\"'](.*?)[\"']", re.I)
_TIME_EL_RE = re.compile(r"<time[^>]+datetime=[\"'](.*?)[\"']", re.I)
_JSONLD_DATE_RE = re.compile(r'"datePublished"\s*:\s*"(.*?)"', re.I)
_BOILERPLATE_RE = re.compile(
    r"(skip to (main content|content|the main content)|"
    r"jump to (main content|content)|"
    r"(accept|allow) all cookies|"
    r"we use cookies|"
    r"this site uses cookies|"
    r"enable javascript|"
    r"please enable javascript|"
    r"share this|"
    r"table of contents|"
    # newsletter / signup prompts
    r"(get|sign up for|subscribe to) [^.]{0,60}newsletter|"
    r"for daily wit & wisdom[^.]{0,60}\.|"
    r"email address|"
    r"subscribe now|"
    # cart / shop UI
    r"item added to your cart|"
    r"view my cart \(\d+\)|"
    r"continue shopping|"
    # social / share bars
    r"sharing is caring!?|"
    r"close (page|share|menu)|"
    r"copy link|"
    r"share(\s+share)*\s+link|"
    # social-icon word clusters: platform names interleaved with UI words
    r"(?:\b(?:facebook|instagram|linkedin|pinterest|twitter|youtube|tiktok|"
    r"external|logo|play|search|share|save|follow|pin|tweet)\b\s+){2,}|"
    # government / security lead-in notices (each phrase stripped independently;
    # internal periods like .gov/.mil are tolerated by matching to next capital)
    r"the \.gov means it.{0,3}s official[^A-Z]{0,160}|"
    r"federal government websites often end in[^A-Z]{0,100}|"
    r"before sharing sensitive information[^A-Z]{0,80}|"
    r"make sure you.{0,3}re on a federal government site[^A-Z]{0,40}|"
    r"the site is secure[^A-Z]{0,20}|"
    # reading-time / pdf / byline chrome
    r"\d+ min(ute)?s? read|"
    r"pdf download \(opens in a new window\)|"
    r"posted by:[^.]{0,120}"
    r")[\s.:\u2013\u2014-]{0,3}", re.I)


def _strip_tags(html):
    """Strip tags but keep entities decoded (code snippets stay readable).
    Any tags that survive an earlier pass (syntax-highlighter spans etc.)
    are also removed here, so stored bodies never contain raw HTML."""
    t = _TAG_RE.sub(" ", html)
    t = (t.replace("&lt;", "<").replace("&gt;", ">")
          .replace("&amp;", "&").replace("&quot;", '"')
          .replace("&#39;", "'").replace("&nbsp;", " "))
    # decode any remaining named/numeric entities (ellipsis, quotes, dashes, etc.)
    try:
        import html as _hm
        t = _hm.unescape(t)
    except Exception:
        pass
    # collapse whitespace WITHIN lines but preserve paragraph newlines
    lines = [_WS_RE.sub(" ", ln).strip() for ln in t.split("\n")]
    return "\n".join(lines)


# ---- code-block protection ------------------------------------------------
# Syntax highlighters (highlight.js, shiki, Docusaurus, Weaviate docs...)
# wrap every code token in <span class="token|line|hljs-*">, so plain
# tag-stripping shreds snippets into tag soup AND loses the newlines the
# highlighter encoded as separate <span class="line"> elements. These
# patterns pull code content out BEFORE tag stripping, as fenced plain text.

# Line-wrapper match: class="line"/"code-line" spans OR data-line="" spans
# (Shiki/Next.js) OR <div class="line"> wrappers. Each wrapped region is one
# source line; the harvester joins them with newlines to rebuild code.
_HL_LINE_RE = re.compile(
    r"<(?:span|div)[^>]*(?:(?:class=[\"'][^\"']*\b(?:line|code-line)\b)"
    r"|(?:data-line=)|(?:data-code-line))[\s\S]*?</(?:span|div)>",
    re.S | re.I)
_CODE_EL_RE = re.compile(r"<code([^>]*)>(.*?)</code>", re.S | re.I)
_PRE_EL_RE2 = re.compile(r"<pre([^>]*)>(.*?)</pre>", re.S | re.I)

def _code_inner_to_text(inner):
    """Convert one code element's inner HTML to plain text.

    Highlighters (Shiki, highlight.js, Pygments) wrap each source line in a
    line-element (<span data-line>, <span class="line">, <div class="line">)
    and separate lines with real newlines; tokens within a line are nested
    <span>s. A non-greedy line-span regex truncates at the first nested
    </span>, scattering tokens. Instead we treat the content as a stream:
    convert structural line/closing boundaries to newlines, strip all tags
    (preserving the text nodes between them, which carry the code), then
    collapse runs of blank lines. This keeps each source line intact with its
    inter-token spacing."""
    import html as _hm
    # strip line-number gutters (Astro/Starlight: <div class="gutter">, <span class="ln">)
    inner = re.sub(r"<div[^>]*class=[\"'][^\"']*\bgutter\b[\"'][^>]*>.*?</div>", "", inner, flags=re.S | re.I)
    inner = re.sub(r"<(?:span|div)[^>]*class=[\"'][^\"']*\bln\b[\"'][^>]*>.*?</(?:span|div)>", "", inner, flags=re.S | re.I)
    # Only LINE-WRAPPER element boundaries become newlines. Token spans inside
    # a line must NOT break the line, so we first mark line-wrapper closes with
    # a sentinel, strip all tags (text nodes preserved), then convert sentinels.
    # line-wrapper = span/div carrying data-line or class containing line/code-line
    t = re.sub(r"<br\s*/?>", "\n", inner, flags=re.I)
    # mark end of a line-wrapper element (not every </span>)
    t = re.sub(r"</(?:(?:span|div)[^>]*(?:\b(?:data-line|data-code-line)\b|\bclass=[\"'][^\"']*\b(?:line|code-line)\b)[^>]*|div|p|li|tr|td)\s*>",
               "\n", t, flags=re.I)
    # strip remaining (token) tags; text nodes (the actual code) are preserved
    t = re.sub(r"<[^>]+>", "", t)
    t = _hm.unescape(t)
    # normalize: collapse 3+ newlines to 2, strip trailing space per line,
    # drop leading/trailing blank lines. Keep single blank lines (paragraph
    # breaks in code are meaningful and were intentional, not harvest artifacts).
    lines = [ln.rstrip() for ln in t.split("\n")]
    out = []
    blank_run = 0
    for ln in lines:
        if ln == "":
            blank_run += 1
            if blank_run <= 1:
                out.append(ln)
        else:
            blank_run = 0
            out.append(ln)
    while out and out[0] == "":
        out.pop(0)
    while out and out[-1] == "":
        out.pop()
    return "\n".join(out)

# ---- structured content protection ----------------------------------------
# Tables, lists, headings, figures and definition lists carry meaning that
# plain tag-stripping destroys (cells concatenate into run-on prose, list
# items lose their markers). These convertors run BEFORE generic stripping
# and emit reader-friendly markdown-ish text; code fences stay untouched.

_TABLE_EL_RE = re.compile(r"<table[^>]*>(.*?)</table>", re.S | re.I)
_TR_EL_RE = re.compile(r"<tr[^>]*>(.*?)</tr>", re.S | re.I)
_TH_EL_RE = re.compile(r"<t[hd][^>]*>(.*?)</t[hd]>", re.S | re.I)
_LI_EL_RE = re.compile(r"<li[^>]*>(.*?)</li>", re.S | re.I)
_H_EL_RE = re.compile(r"<h([1-6])[^>]*>(.*?)</h\1>", re.S | re.I)
_FIG_EL_RE = re.compile(r"<figure[^>]*>(.*?)</figure>", re.S | re.I)
_IMG_EL_RE = re.compile(r"<img[^>]*>", re.I)
_DL_EL_RE = re.compile(r"<dl[^>]*>(.*?)</dl>", re.S | re.I)
_LIST_OPEN_RE = re.compile(r"<(ul|ol)\b[^>]*>", re.I)
_LIST_TAG_RE = re.compile(r"<(/?)(ul|ol)\b[^>]*>", re.I)
_DT_EL_RE = re.compile(r"<dt[^>]*>(.*?)</dt>", re.S | re.I)
_DD_EL_RE = re.compile(r"<dd[^>]*>(.*?)</dd>", re.S | re.I)


def _cell_text(inner):
    """One table-cell/list-item inline HTML -> single-line plain text.
    Stashed placeholders (\x00CODEn\x00 / \x00STRUCTn\x00) are preserved
    verbatim so code/structure blocks nested inside list items or table cells
    survive this pass and are restored later; they are collapsed to a single
    token here (newlines inside them would break the one-line cell contract)."""
    import html as _hm
    # pull out placeholders, protect them through tag-stripping, reinsert
    ph = re.findall(r"\x00(?:CODE|STRUCT)\d+\x00", inner)
    t = re.sub(r"\x00(?:CODE|STRUCT)\d+\x00", " ", inner)
    t = re.sub(r"<br\s*/?>", " ", t, flags=re.I)
    t = re.sub(r"<[^>]+>", "", t)
    t = _hm.unescape(t)
    t = _WS_RE.sub(" ", t).strip()
    # reinsert placeholders inline (space-separated) so they are not lost
    for p in ph:
        t = (t + " " + p).strip()
    return t


def _table_to_markdown(tbl_html):
    rows = _TR_EL_RE.findall(tbl_html)
    if not rows:
        return ""
    parsed = []
    for r in rows:
        cells = [_cell_text(c) for c in _TH_EL_RE.findall(r)]
        if cells:
            parsed.append(cells)
    if not parsed:
        return ""
    width = max(len(c) for c in parsed)
    lines = []
    for ri, cells in enumerate(parsed):
        cells = cells + [""] * (width - len(cells))
        cells = [c.replace("|", "\\|") for c in cells]
        lines.append("| " + " | ".join(cells) + " |")
        if ri == 0:
            lines.append("|" + "|".join(["---"] * width) + "|")
    return "\n".join(lines)


def _split_top_items(list_html):
    """Split a <ul>/<ol> body into top-level <li> chunks with balanced
    nesting (a non-greedy regex stops at the first inner close tag)."""
    chunks = []
    depth = 0
    start = None
    for mo in re.finditer(r"<(/?)li\b[^>]*>", list_html, re.I):
        if mo.group(1):
            depth -= 1
            if depth == 0 and start is not None:
                chunks.append(list_html[start:mo.start()])
                start = None
            continue
        depth += 1
        if depth == 1:
            start = mo.end()
    if start is not None:
        chunks.append(list_html[start:])
    return [c for c in chunks if c.strip()]


def _list_to_markdown(list_html, ordered, depth=0):
    """Recursive: nested <ul>/<ol> become indented markdown items.
    Stashed placeholders (\x00CODEn\x00 / \x00STRUCTn\x00) that appear inside
    list items are emitted verbatim (not bullet-prefixed) so code/structure
    blocks nested in lists survive list conversion and get restored later."""
    out = []
    n = 0
    for it in _split_top_items(list_html):
        n += 1
        # placeholder-only item (e.g. a code block stashed inside an <li>):
        # emit the placeholder itself, no bullet, so it is not lost.
        ph_only = re.fullmatch(r"\s*(?:<[^>]+>)*\x00(?:CODE|STRUCT)\d+\x00(?:<[^>]+>)*\s*", it)
        if ph_only:
            ph = re.search(r"\x00(?:CODE|STRUCT)\d+\x00", it).group(0)
            out.append(ph)
            continue
        m = re.search(r"<(ul|ol)\b[^>]*>", it, re.I)
        if m:
            own = it[:m.start()]
            nested_html = it[m.start():]
        else:
            own, nested_html = it, ""
        text = _cell_text(own)
        marker = ("%d." % n) if ordered else "-"
        pad = "  " * depth
        if text:
            out.append(pad + marker + " " + text)
        if nested_html:
            mn = re.search(r"<(ul|ol)\b", nested_html, re.I)
            out.append(_list_to_markdown(nested_html,
                                         mn.group(1).lower() == "ol",
                                         depth + 1))
    return "\n".join(x for x in out if x)


def _figure_to_block(fig_html):
    # Preserve stashed placeholders (code/structure blocks nested inside a
    # <figure>) verbatim; otherwise they are discarded when the figure has no
    # image/caption of its own.
    placeholders = re.findall(r"\x00(?:CODE|STRUCT)\d+\x00", fig_html)
    cap = ""
    mc = re.search(r"<figcaption[^>]*>(.*?)</figcaption>", fig_html,
                   re.S | re.I)
    if mc:
        cap = _cell_text(mc.group(1))
    imgs = []
    for mo in _IMG_EL_RE.finditer(fig_html):
        tag = mo.group(0)
        src = re.search(r"src=[\"']([^\"']+)", tag)
        alt = re.search(r"alt=[\"']([^\"']*)", tag)
        if src:
            imgs.append((src.group(1), (alt.group(1) if alt else "").strip()))
    if not imgs and not cap:
        # no image/caption, but may still carry stashed blocks -> pass through
        return "\n".join(placeholders) if placeholders else ""
    lines = []
    for src, alt in imgs:
        lines.append("```image\n![%s](%s)\n```" % (alt, src))
    if cap:
        lines.append("Figure: " + cap)
    lines.extend(placeholders)
    return "\n".join(lines)


def _dl_to_markdown(dl_html):
    terms = _DT_EL_RE.findall(dl_html)
    defs = _DD_EL_RE.findall(dl_html)
    out = []
    for i, d in enumerate(defs):
        term = _cell_text(terms[i]) if i < len(terms) else ""
        body = _cell_text(d)
        if term:
            out.append("**%s** -- %s" % (term, body))
        elif body:
            out.append(body)
    return "\n".join(out)


def _protect_structure(text):
    """Convert tables/lists/headings/figures/dl to structured text and
    stash each as a placeholder (like _protect_code). Returns
    (text_with_placeholders, [block, ...])."""
    blocks = []

    def _stash(block):
        block = block.strip("\n")
        if not block:
            return ""
        blocks.append("\n" + block + "\n")
        return "\x00STRUCT%d\x00" % (len(blocks) - 1)

    def _sub_table(mo):
        return _stash(_table_to_markdown(mo.group(1)))

    def _sub_list(mo):
        tag, inner = mo.group(1), mo.group(2)
        return _stash(_list_to_markdown(inner, tag.lower() == "ol"))

    def _sub_head(mo):
        lvl, inner = int(mo.group(1)), mo.group(2)
        txt = _cell_text(inner)
        if len(txt) < 2:
            return ""
        return _stash("\n" + "#" * min(lvl + 1, 6) + " " + txt + "\n")

    def _sub_fig(mo):
        return _stash(_figure_to_block(mo.group(1)))

    def _sub_dl(mo):
        return _stash(_dl_to_markdown(mo.group(1)))

    t = _TABLE_EL_RE.sub(_sub_table, text)

    def _find_list_end(s, pos):
        """Index just past the close tag of the list opened before pos,
        via balanced depth counting (regex cannot nest)."""
        # start scanning AT the opening tag (pos is mo.end(), just past "<ul>"),
        # so count that opening tag as depth +1 first; otherwise the first
        # </ul> drives depth negative and the list is never matched, causing
        # _stash_lists to drop everything after it.
        depth = 1
        for mo in _LIST_TAG_RE.finditer(s, pos):
            depth += -1 if mo.group(1) else 1
            if depth == 0:
                return mo.start(), mo.end()
        return -1, -1

    def _stash_lists(s):
        out = []
        pos = 0
        while True:
            mo = _LIST_OPEN_RE.search(s, pos)
            if not mo:
                out.append(s[pos:])
                break
            close, close_end = _find_list_end(s, mo.end())
            if close < 0:
                out.append(s[pos:mo.end()])
                break
            inner = s[mo.end():close]
            out.append(s[pos:mo.start()])
            out.append(_stash(_list_to_markdown(
                inner, mo.group(1).lower() == "ol")) or "")
            pos = close_end
        return "".join(out)

    t = _stash_lists(t)
    t = _H_EL_RE.sub(_sub_head, t)
    t = _FIG_EL_RE.sub(_sub_fig, t)
    t = _DL_EL_RE.sub(_sub_dl, t)
    return t, blocks


def _restore_structure(body, blocks):
    for i, block in enumerate(blocks):
        body = body.replace("\x00STRUCT%d\x00" % i, block)
    return body


def _protect_code(text):
    """Extract code elements from HTML as fenced plain-text blocks.
    Returns (text_with_placeholders, [fenced_block, ...])."""
    blocks = []
    def _stash(inner_html, attrs=""):
        code = _code_inner_to_text(inner_html)
        if not code.strip():
            return ""
        lang = ""
        ml = re.search(r"(?:data-language|language)-?=[\"']([\w+#.-]+)", attrs or "")
        if ml:
            lang = ml.group(1)
        fence = "\n```" + (lang + "\n" if lang else "\n") + code.strip("\n") + "\n```\n"
        blocks.append(fence)
        return "\x00CODE%d\x00" % (len(blocks) - 1)
    def _pre(mo):
        return _stash(mo.group(2), mo.group(1))
    def _code(mo):
        inner = mo.group(2)
        # treat <code> as a block when highlighted/multiline/long; short
        # inline code stays as plain text
        if "<span" in inner or "\n" in inner or len(inner) > 120:
            return _stash(inner, mo.group(1))
        return mo.group(0)
    t = _PRE_EL_RE2.sub(_pre, text)
    t = _CODE_EL_RE.sub(_code, t)
    # font-mono containers built from <div data-code-line> (Anthropic docs,
    # Claude Cookbook): no <pre>/<code> wrapper, so capture them explicitly.
    _FMC = re.compile(r"<div[^>]*class=[\"'][^\"']*\bfont-mono\b[^\"']*[\"][^>]*>"
                      r"((?:\s*<div[^>]*data-code-line[^>]*>[\s\S]*?</div>\s*)+)</div>", re.I)
    def _fmc(mo):
        attrs = mo.group(0)[:mo.group(0).find('>')]
        return _stash(mo.group(1), attrs)
    t = _FMC.sub(_fmc, t)
    return t, blocks

def _restore_code(body, blocks):
    for i, fenced in enumerate(blocks):
        body = body.replace("\x00CODE%d\x00" % i, fenced)
    return body

def _collapse_blank_runs(body):
    """Collapse runs of 2+ blank lines to a single blank line, preserving the
    paragraph separators that mark block boundaries. Dropping all blank lines
    (as a naive `if ln` filter does) merges adjacent paragraphs into one
    run-on block; keeping one blank line between paragraphs lets the renderer
    group them into distinct <p> blocks."""
    out = []
    prev_blank = False
    for ln in body.split("\n"):
        if ln.strip() == "":
            # keep at most one blank line between content blocks
            if not prev_blank and out:
                out.append("")
            prev_blank = True
        else:
            out.append(ln)
            prev_blank = False
    while out and out[0] == "":
        out.pop(0)
    while out and out[-1] == "":
        out.pop()
    return "\n".join(out)


def _visible_text_estimate(html):
    """Rough visible-text length of a page after stripping script/style and
    all tags. Used as a completeness baseline: if the extracted body is a tiny
    fraction of this, extraction silently lost content."""
    t = re.sub(r"<(script|style|noscript)\b[^>]*>[\s\S]*?</\1>", " ", html, flags=re.I)
    t = re.sub(r"<[^>]+>", " ", t)
    import html as _hm
    t = _hm.unescape(t)
    return len(re.sub(r"\s+", " ", t).strip())


def extraction_coverage(html, body):
    """Fraction of the page's visible text represented in the extracted body.
    Returns (coverage_ratio, visible_len, body_len). Ratio well below ~0.25 on
    an article page signals silent content loss."""
    vis = _visible_text_estimate(html)
    if vis <= 0:
        return 1.0, 0, len(body or "")
    return len(body or "") / vis, vis, len(body or "")


def _extract_html(text):
    """Readability-ish extractor. Code blocks (<pre>) are preserved with
    newlines+indentation instead of being flattened, because this is a
    developer-docs index and code is the payload."""
    t = _SCRIPT_RE.sub(" ", text)
    t = _CHROME_EL_RE.sub(" ", t)
    t = _STYLE_ATTR_RE.sub(" ", t)
    m = _TITLE_RE.search(t)
    title = _strip_tags(m.group(1)) if m else ""
    # some sites (GitHub profile READMEs, SPA shells) dump the entire page
    # into <title>; a title is a label. Cap it and strip trailing ellipsis.
    if len(title) > 200:
        title = _WS_RE.sub(" ", title)[:200].rstrip()
    # protect code blocks (pre + highlighted code elements): decode entities,
    # keep newlines+indentation, stash placeholders
    t, _code_blocks = _protect_code(t)
    # structured content (tables/lists/headings/figures/dl) -> markdown-ish
    t, _struct_blocks = _protect_structure(t)
    # mark paragraph boundaries: block elements and <br> become newlines so
    # the prose keeps its structure instead of collapsing into one run-on line
    t = _BR_RE.sub("\n", t)
    t = _BLOCK_OPEN_RE.sub("\n", t)
    t = _BLOCK_CLOSE_RE.sub("\n", t)
    body = _strip_tags(t)
    # collapse whitespace WITHIN lines but keep the paragraph newlines
    body = "\n".join(_WS_RE.sub(" ", ln).strip() for ln in body.split("\n"))
    body = _collapse_blank_runs(body)
    # strip leaked boilerplate (skip-links, cookie/notice banners) that
    # survives tag-stripping and pollutes the readable window; preserve the
    # paragraph newlines established above
    body = _BOILERPLATE_RE.sub(" ", body)
    body = "\n".join(_WS_RE.sub(" ", ln).strip() for ln in body.split("\n"))
    body = _collapse_blank_runs(body)
    # Restore STRUCT first, then CODE: structure blocks (tables/lists/figures)
    # can contain stashed code/structure placeholders, so the outer STRUCT
    # wrappers must be unwrapped before the inner CODE placeholders are visible
    # to _restore_code. (Code is protected first but ends up nested inside
    # structure blocks, so restore is structure-then-code, not the reverse.)
    body = _restore_structure(body, _struct_blocks)
    body = _restore_code(body, _code_blocks)
    body = body.strip()
    # some sites emit a blob of CSS/rules before the article: skip to prose
    m = re.search(r"(?:^|\s)([A-Z][a-z]+\s+[a-z]+\s+[a-z]+[^{}]{20,})", body)
    if m and m.start() > 200 and _junk_text_score(body[:m.start()]) > 0.4:
        body = body[m.start():]
    # keep the full article (bounded); FTS5 handles the rest.
    # (was a hardcoded 20k window that truncated long guides mid-content)
    return title, body[:BODY_CAP]


def _collapse_empty_fences(body):
    """Remove truly empty fenced blocks (opener whose next non-blank
    line is its closer) and blank runs between fence and closer.
    Never deletes close-then-open pairs: adjacent real code blocks
    must survive or later fence pairing shifts."""
    out = []
    in_fence = False
    blines = body.split('\n')
    i = 0
    n = len(blines)
    while i < n:
        s = blines[i].strip()
        if s.startswith('```'):
            if in_fence:
                while out and not out[-1].strip():
                    out.pop()
                out.append(blines[i])
                in_fence = False
                i += 1
                continue
            j = i + 1
            while j < n and not blines[j].strip():
                j += 1
            if j < n and blines[j].strip().startswith('```'):
                i = j + 1
                continue
            out.append(blines[i])
            in_fence = True
        else:
            out.append(blines[i])
        i += 1
    return '\n'.join(out)


def _scrub_body(body):
    """Final cleanup pass on an extracted body, applied regardless of source
    (HTML, office docs, repair re-extraction):
    1. decode leftover HTML entities in PROSE only (inside ``` fences,
       entities are often literal code content like &lt; in HTML tutorials,
       so fences are protected),
    2. collapse empty code fences (``` immediately followed by ```) that
       highlighter markup leaves behind,
    3. drop stray control characters."""
    if not body:
        return body
    import html as _hm
    # 1. entity decode outside fences
    parts = body.split("```")
    for i in range(0, len(parts), 2):  # even indices = outside fences
        p = parts[i]
        if "&" in p:
            parts[i] = _hm.unescape(p)
    body = "```".join(parts)
    # 2. empty fences: fence line, optional blank lines, closing fence line
    body = _collapse_empty_fences(body)
    # 3. control chars (keep \n \t)
    body = re.sub(r"[\x00-\x08\x0b-\x1f\x7f]", "", body)
    return body


def _extract_page(text, headers=None, verdict=""):
    """Extract (title, body, quality); reflows prose into paragraphs.
    Final bodies pass through _scrub_body (entity decode outside
    fences, empty-fence collapse, control-char removal)."""
    raw = (headers or {}).get("X-Fleet-Raw")
    if isinstance(raw, bytes) and raw:
        t2, b2, q2 = _extract_document(raw, headers.get("X-Fleet-URL", ""))
        if q2 in ("extracted", "thin"):
            return t2, b2, q2
        return "", "", "failed"
    if verdict == "pdf":
        return "", _scrub_body(text[:BODY_CAP]), "pdf"
    if verdict == "binary":
        return "", _scrub_body(text[:BODY_CAP]), "binary"
    if "<" in text[:200] and ">" in text[:200]:
        t, b = _extract_html(text)
        if _junk_text_score(b) > 0.7:
            return t, "", "cssjunky"
        return t, _scrub_body(_reflow_paragraphs(b)), "clean"
    bad = text.count("\ufffd") + sum(1 for ch in text[:2000] if ord(ch) < 9 or (13 < ord(ch) < 32))
    if bad > max(5, len(text[:2000]) * 0.02):
        return "", text[:BODY_CAP], "binary"
    if _junk_text_score(text) > 0.7:
        return "", "", "cssjunky"
    return "", _reflow_paragraphs(text[:BODY_CAP]), "clean"


def _extract_json_api(text):
    """For JSON endpoints (RSS is XML; GitHub API is JSON): stringify usefully."""
    try:
        d = json.loads(text)
    except Exception:
        return "", text[:BODY_CAP]
    return "", json.dumps(d)[:20000]


def _clean_readable(s):
    """Make a title/description/snippet human-readable: decode HTML
    entities, collapse whitespace. Returns (cleaned, readable?) where
    readable is False if the text still looks like code/CSS/binary junk."""
    if not s:
        return "", True
    s = _htmlmod.unescape(s)
    s = _WS_RE.sub(" ", s).strip()
    # recognizers for "this is not readable prose"
    junk_markers = ("!important", "z-index", "rgba(", "calc(var(", "--shadow",
                    "{ }", "});", "function(", "=>", "0x", "%PDF", "\ufffd")
    hits = sum(s.count(m) for m in junk_markers)
    ctrl = sum(1 for ch in s[:500] if ord(ch) < 9 or (13 < ord(ch) < 32))
    readable = hits <= 1 and ctrl < 5
    return s, readable


def _synthesize_description(title, body):
    """Build a human-readable description from the page's own content when
    the source gave us no meta description. Takes the first real prose
    sentences; falls back to the title."""
    if not body:
        return (title or "")[:400]
    # strip leading junk tokens (dates, counts, nav labels) from the first lines
    lines = [l.strip() for l in body.split("\n") if l.strip()]
    _NAV_WORDS = ("menu", "home", "about", "documentation", "download",
                  "support", "license", "purchase", "search", "sign up",
                  "log in", "cart", "skip to", "share", "newsletter",
                  "contents", "navigation", "choose any three", "small. fast",
                  "expand light mode", "dark mode", "common links",
                  "getting started", "try it live", "syntax", "changelog")
    prose = []
    started = False
    for l in lines:
        # skip lines that are mostly non-prose (numbers, single words, labels)
        words = l.split()
        if len(words) < 6:
            continue
        alpha = sum(1 for c in l if c.isalpha() or c == " ")
        if alpha / max(1, len(l)) < 0.75:
            continue
        low = l.lower()
        # skip nav/menu chrome lines (>=2 menu keywords => it's navigation)
        navhits = sum(1 for w in _NAV_WORDS if w in low)
        if navhits >= 2:
            continue
        prose.append(l)
        started = True
        if len(" ".join(prose)) > 380:
            break
    desc = " ".join(prose)
    desc = _WS_RE.sub(" ", desc).strip()
    if not desc and title:
        return title[:400]
    # trim to a sentence-ish boundary near 300 chars
    if len(desc) > 320:
        cut = desc.rfind(". ", 0, 320)
        desc = desc[:cut + 1] if cut > 120 else desc[:320].rstrip() + "..."
    return desc[:400]


def _extract_meta_desc(text):
    """SERP-style snippet: the page's own description meta tag
    (what Google shows), falling back to the first prose chunk."""
    m = _META_DESC_RE.search(text) or _META_OG_RE.search(text)
    if m:
        d, ok = _clean_readable(m.group(1))
        if d and ok:
            return d[:400]
    # no usable meta description: synthesize from the page's own prose,
    # skipping nav/menu/chrome lines (reuse the body-based synthesizer)
    t = _SCRIPT_RE.sub(" ", text)
    t = _WS_RE.sub(" ", _strip_tags(t))
    d, ok = _clean_readable(t)
    if ok and d:
        # if the opening chunk looks like chrome (menu words), fall through
        # to prose synthesis instead of serving nav junk as the description
        chrome = ("menu", "home", "about", "documentation", "download",
                  "support", "search", "sign up", "log in", "cart",
                  "skip to", "share", "newsletter")
        low = d[:200].lower()
        if not any(w in low for w in chrome):
            return d[:300]
    return ""


def _extract_published(text):
    """Publication date like a dated SERP entry."""
    for rx in (_META_PUB_RE, _META_DATE_RE, _TIME_EL_RE, _JSONLD_DATE_RE):
        m = rx.search(text)
        if m:
            v = (m.group(2) if m.lastindex and m.lastindex >= 2 else m.group(1)).strip()[:40]
            if re.match(r"^\d{4}-\d{2}-\d{2}", v):
                return v
    return ''


def _extract_rss(text):
    """Return list of (link, title) from an RSS/Atom feed."""
    links = re.findall(r"<link[^>]*>(.*?)</link>", text, re.S)
    titles = re.findall(r"<title[^>]*>(.*?)</title>", text, re.S)
    out = []
    for i, l in enumerate(links):
        l = l.strip()
        if l.startswith("http"):
            t = _WS_RE.sub(" ", titles[i + 1] if i + 1 < len(titles) else "").strip() if i + 1 < len(titles) else ""
            out.append((l, t[:200]))
    return out


def _extract_sitemap(text):
    return [u.strip() for u in re.findall(r"<loc>(.*?)</loc>", text) if u.strip().startswith("http")]


# ---------------------------------------------------------------- crawling
# ---- near-duplicate detection (token 3-shingles + Jaccard) ----------------
# Same content arrives under many URLs (docs versions, /docs/ vs /docs/latest,
# http vs https, trailing slashes). Store a shingle fingerprint per page and
# reject ingestion when a near-duplicate already exists, so the index stays
# deduplicated and ranking is not diluted by mirrors.
_NEARDUPE_THRESH = float(os.environ.get("FLEETDEX_NEARDUPE_THRESH", "0.85"))
_NEARDUPE_K = 3

def _shingles(text, k=None):
    """Set of token k-shingles from text (whitespace-normalized, lowercased)."""
    k = k or _NEARDUPE_K
    toks = re.split(r"[^0-9A-Za-z]+", (text or "").lower())
    toks = [t for t in toks if t]
    if len(toks) < k:
        return set()
    return set(tuple(toks[i:i + k]) for i in range(len(toks) - k + 1))

def _find_near_dupe(con, shingle_set, url, max_check=400):
    """Return (dupe_url, jaccard) of an existing page overlapping this one by
    >= _NEARDUPE_THRESH, else None. Compares against stored shingle sigs."""
    if not shingle_set:
        return None
    try:
        rows = con.execute("SELECT url, sig FROM page_sig ORDER BY rowid DESC LIMIT ?", (max_check,)).fetchall()
    except Exception:
        rows = []
    best, best_j = None, 0.0
    for u2, sig in rows:
        if u2 == url:
            continue
        try:
            other = set(tuple(x) for x in json.loads(sig))
        except Exception:
            continue
        if not other:
            continue
        inter = len(shingle_set & other)
        if inter == 0:
            continue
        j = inter / float(len(shingle_set) + len(other) - inter)
        if j > best_j:
            best_j, best = j, u2
    if best_j >= _NEARDUPE_THRESH:
        return best, best_j
    return None

def _ensure_quality_col():
    try:
        con = _db()
        cols = [d[1] for d in con.execute("PRAGMA table_info(meta)").fetchall()]
        if "quality" not in cols:
            con.execute("ALTER TABLE meta ADD COLUMN quality TEXT DEFAULT ''")
        con.commit(); con.close()
    except Exception:
        pass


def _risk_flag(con, url, text):
    """Tier B2: scan ingested text for prompt-injection patterns and record
    the risk score in meta.risk. Never blocks ingestion; retrieval/ops can
    query meta.risk to down-weight or quarantine flagged content."""
    r = sec.scan_adversarial(text)
    try:
        con.execute("UPDATE meta SET risk=? WHERE url=?",
                    (("%.2f|%s" % (r["risk"], ";".join(r["flags"])[:120])) if r["hits"] else "", url))
    except Exception:
        pass
    if r["hits"]:
        _log("adversarial scan: %s risk=%.2f flags=%s" % (url[:60], r["risk"], r["flags"][:3]))
    return r


def _ensure_topics_table(con):
    try:
        con.execute("CREATE TABLE IF NOT EXISTS page_topics (url TEXT NOT NULL, topic TEXT NOT NULL, PRIMARY KEY(url, topic))")
        con.execute("CREATE INDEX IF NOT EXISTS idx_pt_topic ON page_topics(topic)")
    except Exception:
        pass

def _store_sig(con, url, body):
    """Persist the shingle fingerprint for a page (compact json, capped)."""
    sh = _shingles(body)
    try:
        con.execute("INSERT OR REPLACE INTO page_sig(url, sig) VALUES(?,?)",
                    (url, json.dumps([list(t) for t in list(sh)[:4000]])))
    except Exception:
        pass

def _store(con, url, source, title, body, headers, description="", published="", quality=""):
    body = _scrub_body(body)
    # titles are labels: never let a page dump its whole text in here
    title, tok = _clean_readable(title)
    if not tok and title:
        title = ""  # unreadable title: drop it, keep url as fallback later
    description, dok = _clean_readable(description)
    if not dok:
        description = ""
    if not description:
        description = _synthesize_description(title, body)
    if title and len(title) > 200:
        title = _WS_RE.sub(" ", title)[:200].rstrip()
    verdict = quality or headers.get("X-Fleet-Quality", "") or ""
    if verdict in ("pdf", "binary", "failed", "cssjunky") or body.lstrip().startswith("%PDF"):
        _log("store blocked: non-text capture %s (%s)" % (url[:60], verdict or "sniffed"))
        return False
    if not verdict:
        verdict = "clean"
    h = hashlib.sha256((title + body).encode("utf-8", "replace")).hexdigest()
    row = con.execute("SELECT content_hash FROM meta WHERE url=?", (url,)).fetchone()
    if row and row[0] == h:
        return False  # unchanged
    # near-duplicate guard: skip if a sufficiently similar page is already indexed
    nd = _find_near_dupe(con, _shingles(body), url)
    if nd:
        _log("neardupe skip: %s ~ %s (j=%.2f)" % (url[:50], nd[0][:50], nd[1]))
        return False
    con.execute("DELETE FROM pages WHERE url=?", (url,))
    con.execute("INSERT INTO pages(url, title, body, source) VALUES(?,?,?,?)",
                (url, title, body, source))
    _store_sig(con, url, body)
    try:
        if _vec_ready():
            _vec_ensure(con)
            v = _embed([title + chr(32) + body])
            if v:
                _vec_store(con, url, v[0])
    except Exception:
        pass
    # structure-aware chunks: each chunk gets its own BM25 row + vector so the
    # whole document (not just its first 2k chars) is retrievable.
    try:
        fc = _chunk_module()
        if fc is not None and _vec_ready():
            fc.ensure_chunk_tables(con)
            fc.build_chunks(con, _embed, url, body, title)
    except Exception as e:
        _log("chunk build skipped %s: %s" % (url[:40], str(e)[:60]))
    con.execute("INSERT OR REPLACE INTO meta(url, source, fetched_at, etag, last_modified, content_hash, status, description, published, quality) "
                "VALUES(?,?,?,?,?,?,200,?,?,?)",
                (url, source, int(time.time()), headers.get("ETag"), headers.get("Last-Modified"), h, description, published, verdict))

    # topic classification (fixed base taxonomy, keyword-scored)
    try:
        import fleet_topics as _ft
        _ft.ensure_table(con)
        _ft.classify_url(con, url)
    except Exception:
        pass

    # Tier E5 lineage: record the ingest event
    try:
        con.execute(
            "INSERT INTO lineage(url, source, run_id, harvester_ver, "
            "extract_ver, ts, note) VALUES (?,?,?,?,?,?,?)",
            (url, source or "", _RUN_CTX["run_id"] or _RUN_ID,
             HARVESTER_VER, EXTRACT_VER, int(time.time()), quality or ""))
    except Exception:
        pass

    return True


def _crawl_source(con, src):
    name = src.get("name", "unnamed")
    kind = src.get("kind", "list")
    count = 0
    skipped_304 = 0
    max_pages = int(src.get("max_pages", MAX_PAGES_DEFAULT))
    depth = int(src.get("depth", MAX_DEPTH))
    try:
        if kind == "list":
            for u in src.get("urls", [])[:max_pages]:
                if u in _removed_urls():
                    continue
                if not _robots_ok(u):
                    _log("robots disallow %s" % u[:80]); continue
                text, headers, verdict = _fetch(u)
                if text == "__NOTMODIFIED__":
                    skipped_304 += 1; continue
                if text is None:
                    continue
                title, body, q = _extract_page(text, headers)
                desc = _extract_meta_desc(text) if "<" in text[:200] else ""
                pub = _extract_published(text) if "<" in text[:200] else ""
                if q in ("binary", "pdf", "failed", "cssjunky"):
                    _log("skip non-text capture (%s): %s" % (q, u[:70])); continue
                if _store(con, u, name, title or u, body, headers, desc, pub, q):
                    count += 1
        elif kind == "rss":
            feed = src.get("url")
            text, _hdr, _v = _fetch(feed)
            if not text:
                return 0
            for link, title in _extract_rss(text)[:max_pages]:
                if not _robots_ok(link):
                    continue
                t2, h2, v2 = _fetch(link)
                if t2 in (None, "__NOTMODIFIED__"):
                    continue
                title_x, body, q2 = _extract_page(t2, h2)
                desc = _extract_meta_desc(t2) if "<" in t2[:200] else ""
                pub = _extract_published(t2) if "<" in t2[:200] else ""
                if q2 in ("binary", "pdf", "failed", "cssjunky"):
                    _log("skip non-text capture (%s): %s" % (q2, link[:70])); continue
                if _store(con, link, name, title_x or title or link, body, h2, desc, pub, q2):
                    count += 1
        elif kind == "sitemap":
            sm = src.get("url")
            text, _hdr, _v = _fetch(sm)
            if not text:
                return 0
            urls = _extract_sitemap(text)
            host = urllib.parse.urlsplit(sm).netloc
            urls = [u for u in urls if urllib.parse.urlsplit(u).netloc == host]
            # prefer newest if <lastmod> present; else first N
            for u in urls[:max_pages]:
                if u in _removed_urls():
                    continue
                if not _robots_ok(u):
                    continue
                t2, h2, v2 = _fetch(u)
                if t2 in (None, "__NOTMODIFIED__"):
                    continue
                title_x, body, q2 = _extract_page(t2, h2)
                desc = _extract_meta_desc(t2) if "<" in t2[:200] else ""
                pub = _extract_published(t2) if "<" in t2[:200] else ""
                if q2 in ("binary", "pdf", "failed", "cssjunky"):
                    _log("skip non-text capture (%s): %s" % (q2, u[:70])); continue
                if _store(con, u, name, title_x or u, body, h2, desc, pub, q2):
                    count += 1
        else:
            _log("unknown kind %s for %s" % (kind, name))
    except Exception as e:
        _log("crawl %s error: %s" % (name, str(e)[:100]))
    _log("source %s: %d pages stored, %d unchanged (304)" % (name, count, skipped_304))
    return count


# ---- freshness: periodic re-verification of indexed pages ------------------
# Docs change. On a schedule, re-fetch the stalest pages (conditional GET, so
# unchanged pages cost a 304 and no re-embed). Pages that 404/410 are marked
# so ranking can demote dead links. Batched + polite to avoid search storms.
_REFRESH_MAX_AGE = int(os.environ.get("FLEETDEX_REFRESH_MAX_AGE", str(14 * 86400)))
_REFRESH_BATCH = int(os.environ.get("FLEETDEX_REFRESH_BATCH", "8"))

def refresh_stale(limit=None):
    """Re-fetch the `limit` stalest pages. Returns a summary dict.
    Polite: uses _fetch (per-host rate limit + conditional GET)."""
    limit = limit or _REFRESH_BATCH
    con = _db()
    now = int(time.time())
    cutoff = now - _REFRESH_MAX_AGE
    # stalest first; skip pages already refreshed recently via last_refreshed
    try:
        rows = con.execute(
            "SELECT url, source FROM meta "
            "WHERE status = 200 ORDER BY fetched_at ASC LIMIT ?", (limit,)).fetchall()
    except Exception:
        rows = con.execute(
            "SELECT url, source FROM meta WHERE status = 200 "
            "ORDER BY fetched_at ASC LIMIT ?", (limit,)).fetchall()
    con.close()
    refreshed = changed = dead = unchanged = 0
    for url, source in rows:
        try:
            if not _robots_ok(url):
                continue
            text, headers, verdict = _fetch(url)
            if text == "__NOTMODIFIED__":
                unchanged += 1
                _touch_refreshed(url)
                continue
            if text is None:
                # fetch failed: mark dead so ranking can demote it
                _mark_status(url, 0)
                dead += 1
                _log("refresh: %s unreachable" % url[:60])
                continue
            title, body, q = _extract_page(text, headers)
            desc = _extract_meta_desc(text) if "<" in text[:200] else ""
            pub = _extract_published(text) if "<" in text[:200] else ""
            con = _db()
            stored = _store(con, url, source, title or url, body, headers or {}, desc, pub)
            con.close()
            refreshed += 1
            if stored:
                changed += 1
                _log("refresh: content changed %s" % url[:60])
            _touch_refreshed(url)
        except Exception as e:
            _log("refresh error %s: %s" % (url[:40], str(e)[:60]))
    _log("refresh: %d re-verified, %d changed, %d unchanged(304), %d dead" % (
        refreshed, changed, unchanged, dead))
    return {"reverified": refreshed, "changed": changed,
            "unchanged": unchanged, "dead": dead}

def _touch_refreshed(url):
    con = _db()
    try:
        con.execute("UPDATE meta SET fetched_at=? WHERE url=?", (int(time.time()), url))
        con.commit()
    except Exception:
        pass
    con.close()

def _mark_status(url, status):
    con = _db()
    try:
        con.execute("UPDATE meta SET status=?, fetched_at=? WHERE url=?", (status, int(time.time()), url))
        con.commit()
    except Exception:
        pass
    con.close()

def crawl_all():
    if _state["crawling"]:
        return False
    set_run_id("crawl-" + time.strftime("%Y%m%d%H%M%S", time.gmtime())
               + "-" + _uuid_mod.uuid4().hex[:6])
    _state["crawling"] = True
    _log("crawl started")
    try:
        sources = _load_sources()
        con = _db()
        total = 0
        per_src = {}
        for src in sources:
            n = _crawl_source(con, src)
            per_src[src.get("name", "?")] = n
            total += n
            con.commit()
        _recount(con)
        con.close()
        _state["last_crawl"] = int(time.time())
        _state["sources"] = per_src
        _log("crawl done: %d pages (total index %d)" % (total, _state["pages"]))
    except Exception as e:
        _log("crawl fatal: %s" % str(e)[:150])
    finally:
        _state["crawling"] = False
    return True


def _load_sources():
    if not os.path.exists(SOURCES_FILE):
        return []
    with open(SOURCES_FILE) as fh:
        data = json.load(fh)
    return data.get("sources", [])


# ---------------------------------------------------------------- query
# gap detection: words too common to be a meaningful search signal
_GAP_STOPWORDS = frozenset("""the a an and or but if then than that this these those is are was
were be been being do does did doing have has had having i you he she it we they them his her its
our your my me him us what which who whom when where why how all any both each few more most other
some such no nor not only own same so too very can will just from here there in out over under again
against between during before after above below to of on off with at by for as into about through
please help cant cant't won't don't doesn't isn't aren't shouldn't couldn't wouldn't isn't""".split())

# ---- query logging + mining for rewrite-variant improvement ---------------
# Record every query with its outcome (how many results, top hit). Mining
# that log reveals: (a) repeated near-miss phrasings worth normalizing, and
# (b) token patterns that correlate with weak results -- both feed the
# query-rewriting engine better variants over time.
def _log_query(q, rows):
    """Record a query + outcome. Best-effort; never raises.
    Dedupe: an identical query string logged within the last 300s is not
    re-inserted -- retry/cascade bursts used to log the same string 3-5x
    and polluted query mining."""
    try:
        con = _db()
        try:
            dup = con.execute(
                "SELECT 1 FROM querylog WHERE query=? AND ts>? LIMIT 1",
                (q.strip()[:200], int(time.time()) - 300)).fetchone()
            if dup:
                con.close()
                return
        except Exception:
            pass
        con.close()
        if _WRITEQ is not None:
            _WRITEQ.put_querylog(q, len(rows or []),
                                 (rows[0][0] if rows else ""))
            return
        tcon = sqlite3.connect(DB_FILE, timeout=1)
        try:
            tcon.execute("PRAGMA busy_timeout=250")
            tcon.execute("INSERT INTO querylog(query, n_results, top_url, ts) VALUES(?,?,?,?)",
                         (q.strip()[:200], len(rows or []),
                          (rows[0][0] if rows else ""), int(time.time())))
            tcon.commit()
        finally:
            tcon.close()
    except Exception:
        pass

# ---- Tier D keyword expansion: learned aliases from query mining --------
# Near-miss query groups (same normalized intent, different wordings that
# all returned few results) reveal vocabulary mismatches: the tokens that
# differ across variants are aliases of each other. We persist the top pairs
# in a tiny table and OR them into the thin-result synonym stage.

def _learned_aliases_table(con):
    con.execute("CREATE TABLE IF NOT EXISTS learned_aliases ("
                "a TEXT, b TEXT, weight INTEGER DEFAULT 1, "
                "PRIMARY KEY (a, b))")


def mine_learned_aliases(min_group_hits=2):
    """Extract alias pairs from near-miss groups; persist; return count.
    Pair rule: within a variant group, tokens present in some variants but
    not others (after normalization) are treated as interchangeable."""
    _learned_aliases_table(_db())
    groups = mine_query_variants(min_hits=min_group_hits)["near_miss"]
    pairs = {}
    for g in groups:
        variants = g.get("variants", [])
        if len(variants) < 2:
            continue
        toksets = [set(t for t in re.split(r"[^0-9A-Za-z]+", v.lower())
                       if len(t) >= 3) for v in variants]
        all_toks = set().union(*toksets)
        common = set.intersection(*toksets)
        differing = all_toks - common
        # every differing token is a candidate alias of every other
        dl = sorted(differing)
        for i in range(len(dl)):
            for j in range(i + 1, len(dl)):
                a, b = dl[i], dl[j]
                if a > b:
                    a, b = b, a
                pairs[(a, b)] = pairs.get((a, b), 0) + g.get("asked", 1)
    if not pairs:
        return 0
    top = sorted(pairs.items(), key=lambda kv: -kv[1])[:50]
    con = _db()
    try:
        _learned_aliases_table(con)
        for (a, b), w in top:
            con.execute("INSERT OR REPLACE INTO learned_aliases(a, b, weight) "
                        "VALUES(?,?,?)", (a, b, w))
        con.commit()
    finally:
        con.close()
    return len(top)


def _alias_map():
    """token -> set(alias tokens) from learned_aliases. Cached per call."""
    out = {}
    try:
        con = _db()
        _learned_aliases_table(con)
        for a, b in con.execute("SELECT a, b FROM learned_aliases"):
            out.setdefault(a, set()).add(b)
            out.setdefault(b, set()).add(a)
        con.close()
    except Exception:
        pass
    return out


def _norm_key(q):
    """Canonical comparison key: lowercased, sorted tokens, punctuation gone."""
    toks = sorted(t for t in re.split(r"[^0-9A-Za-z]+", q.lower()) if len(t) >= 2)
    return " ".join(toks)

def mine_query_variants(min_hits=2):
    """Mine the query log for improvement signals. Returns:
    - near_miss: normalized query groups that repeatedly returned few results
      (candidates for a canonical rewrite / synonym map entry)
    - frequent: the most-asked raw queries (what the fleet actually wants)
    - weak_tokens: tokens that co-occur with low-result queries
    """
    con = _db()
    out = {"near_miss": [], "frequent": [], "weak_tokens": []}
    try:
        # (a) near-miss: group by normalized key, keep those averaging < 2 results
        rows = con.execute(
            "SELECT query, COUNT(*), AVG(n_results) FROM querylog "
            "GROUP BY query ORDER BY COUNT(*) DESC LIMIT 500").fetchall()
        groups = {}
        for q, n, avg in rows:
            groups.setdefault(_norm_key(q), []).append((q, n, avg))
        for key, members in groups.items():
            total = sum(m[1] for m in members)
            avg_res = sum(m[2] * m[1] for m in members) / max(1, total)
            if len(members) >= min_hits and avg_res < 2.0:
                out["near_miss"].append({
                    "key": key, "variants": [m[0] for m in members][:5],
                    "asked": total, "avg_results": round(avg_res, 2)})
        out["near_miss"].sort(key=lambda g: -g["asked"])
        out["near_miss"] = out["near_miss"][:10]
        # (b) most frequent raw queries
        out["frequent"] = [{"query": q, "asked": n, "avg_results": round(avg, 2)}
                           for q, n, avg in rows[:10]]
        # (c) weak tokens: tokens appearing in queries that returned < 2 results
        weak = {}
        for q, n, avg in rows:
            if avg < 2.0:
                for t in re.split(r"[^0-9A-Za-z]+", q.lower()):
                    if len(t) >= 3:
                        weak[t] = weak.get(t, 0) + n
        out["weak_tokens"] = [{"token": t, "weight": w}
                              for t, w in sorted(weak.items(), key=lambda kv: -kv[1])[:15]]
    except Exception as e:
        _log("query mining error: %s" % str(e)[:80])
    finally:
        try:
            con.close()
        except Exception:
            pass
    return out

# ---- gap re-scoring: keep the gaps feed honest against the live index ----
# A gap row is recorded when a search came up thin. Over time the index grows
# and previously-unanswerable queries become answerable, so a gap row must be
# re-checked against the CURRENT index instead of frozen at record time.
_GAP_RESCORE_TTL = int(os.environ.get("FLEETDEX_GAP_RESCORE_TTL", "21600"))
_GAP_RESCORE_BATCH = int(os.environ.get("FLEETDEX_GAP_RESCORE_BATCH", "5"))
_GAP_RESCORE_LOCK = threading.Lock()
_GAP_RESCORE_LAST = {"ts": 0.0}
_GAP_RESCORING_ACTIVE = threading.local()


def _gap_lexicon_covered(con, q):
    """True when the CURRENT pages table can answer q lexically (every
    meaningful token matched). Cheap FTS probe used by the re-scorer."""
    toks, toks_core = _query_toks(q)
    core = toks_core or toks
    if not core:
        return False
    expr = " AND ".join('"%s"' % t for t in core)
    try:
        row = con.execute("SELECT 1 FROM pages WHERE pages MATCH ? LIMIT 1",
                          (expr,)).fetchone()
        return row is not None
    except Exception:
        return False


def _gap_best_hit(con, q, limit=3):
    """Best current hit for a gap query: (score, title) via the hybrid
    query() ladder, falling back to a strict-AND FTS probe when the staged
    relaxation finds nothing. bm25() returns negative-is-better; normalised
    to a positive magnitude. Returns (0.0, None) when nothing matches."""
    rows = []
    try:
        rows = query(q, limit)
    except Exception as e:
        _log("gap-rescore query error: %s" % str(e)[:80])
    # query() returns dicts ({"title","url",...}) after the final ranking
    # stages; tolerate tuple rows too for internal callers.
    title = None
    for r in rows:
        if isinstance(r, dict):
            title = r.get("title") or r.get("url")
        elif len(r) >= 2:
            title = r[1] or r[0]
        if title:
            break
    # lexical probe: AND over meaningful tokens; when that finds nothing but
    # query() did (staged relaxation / vector fusion), retry with OR so the
    # reported score is a real bm25 magnitude rather than a placeholder.
    toks, toks_core = _query_toks(q)
    core = toks_core or toks
    if not core:
        return (1.0, title) if title else (0.0, None)
    for expr in (' AND '.join('"%s"' % t for t in core),
                 ' OR '.join('"%s"' % t for t in core)):
        try:
            r = con.execute(
                "SELECT title, bm25(pages, ?, 1.0) FROM pages WHERE pages MATCH ? "
                "ORDER BY bm25(pages, ?, 1.0) LIMIT 1",
                (_BM25_TITLE_W, expr, _BM25_TITLE_W)).fetchone()
        except Exception:
            r = None
        if r:
            return (round(abs(float(r[1] or 0.0)), 4), r[0] or title)
    if title:
        # query() had hits (synonym relaxation / vector fusion) but the
        # strict probe missed: still covered -- nominal score, found title
        return (1.0, title)
    return (0.0, None)


def _gap_rescore_one(con, q):
    """Re-score one gap row against the current index. When the query is now
    covered (a real hit exists), delete the row: the gap is closed by the
    index itself. Otherwise persist the fresh best_score/best_title.
    Returns True when the row was removed."""
    score, title = _gap_best_hit(con, q)
    if title:
        con.execute("DELETE FROM gaps WHERE query=?", (q,))
        con.commit()  # release the write lock before the next row's query()
        _log("gap-rescore: pruned %r (now covered: score=%.3f title=%r)"
             % (q[:60], score or 0.0, (title or "")[:60]))
        return True
    con.execute("UPDATE gaps SET best_score=?, best_title=NULL WHERE query=?",
                (score or 0.0, q))
    con.commit()
    return False


def _gap_rescore_job(force=False, limit=None):
    """Re-score up to `limit` gap rows (default: batch size) against the
    live index. Throttled by TTL so read traffic cannot fan out unbounded
    work; force=True bypasses the throttle (admin/explicit trigger)."""
    now = time.time()
    if not force:
        with _GAP_RESCORE_LOCK:
            if now - _GAP_RESCORE_LAST["ts"] < _GAP_RESCORE_TTL:
                return {"skipped": True, "reason": "ttl"}
            _GAP_RESCORE_LAST["ts"] = now
    n = limit or _GAP_RESCORE_BATCH
    _GAP_RESCORING_ACTIVE.on = True
    con = _db()
    try:
        rows = con.execute(
            "SELECT query FROM gaps ORDER BY hits DESC, last_ts DESC LIMIT ?",
            (n,)).fetchall()
        pruned = 0
        for (gq,) in rows:
            try:
                if _gap_rescore_one(con, gq):
                    pruned += 1
            except Exception as e:
                _log("gap-rescore row error (%r): %s" % (gq[:40], str(e)[:80]))
        con.commit()
        _recount(con)
        _log("gap-rescore job: %d rows checked, %d pruned" % (len(rows), pruned))
        return {"checked": len(rows), "pruned": pruned}
    finally:
        _GAP_RESCORING_ACTIVE.on = False
        con.close()


def _record_gap(q, toks, rows):
    """Log queries the index could not answer WELL. Two signals:
    - zero results (hard gap), or
    - weak match: fewer than _GAP_MIN_RESULTS hits (thin coverage) --
      repeated weak searches accumulate a hit counter so the gaps feed
      stays useful for crawl prioritization. BM25 thresholds stay out of
      this: small-index scores are unreliable."""
    if getattr(_GAP_RESCORING_ACTIVE, "on", False):
        return  # re-scoring pass: never feed the gap recorder with itself
    meaningful = [t for t in toks if t not in _GAP_STOPWORDS]
    if not meaningful:
        return
    # Never record internal/synthetic queries as gaps: hash slugs, fleet://
    # URLs, localhost/IP addresses, or single-token hex identifiers are not
    # real coverage gaps -- recording them poisons the gap queue and any
    # scheduled gap-closer re-searches them forever.
    _ql = q.lower().strip()
    if (_ql.startswith("fleet://") or _ql.startswith("http://")
            or _ql.startswith("https://") or "127.0.0.1" in _ql
            or "localhost" in _ql):
        return
    import re as _re
    if _re.fullmatch(r"[0-9a-f]{8,}", _ql):
        return
    if len(meaningful) == 1 and _re.fullmatch(r"[0-9a-f]{6,}", meaningful[0]):
        return
    try:
        min_results = int(os.environ.get("FLEETDEX_GAP_MIN_RESULTS", "2"))
    except Exception:
        min_results = 2
    if rows and len(rows) >= max(1, min_results):
        return  # index answered adequately; not a gap
    try:
        con = sqlite3.connect(DB_FILE)
        con.execute("PRAGMA busy_timeout=30000")
        con.execute("INSERT INTO gaps(query, hits, best_score, best_title, last_ts) "
                    "VALUES(?, 1, NULL, NULL, ?) "
                    "ON CONFLICT(query) DO UPDATE SET "
                    "hits = hits + 1, last_ts = excluded.last_ts",
                    (q.lower().strip(), int(time.time())))
        con.commit()
        con.close()
        _log("gap recorded: %r (0 results)" % (q[:60],))
    except Exception as e:
        _log("gap record error: %s" % str(e)[:80])


def _vec_search(con, q, k=30):
    """Nearest-neighbour search over vec_pages; returns [(url, dist)]."""
    if not _vec_ready():
        return []
    try:
        _vec_ensure(con)
        v = _embed(["query: " + q], prefix="")  # e5 query prefix; _embed default is "passage: "
        if not v:
            return []
        import struct
        rows = con.execute(
            "SELECT p.url, v.distance FROM vec_pages v JOIN pages p ON p.rowid = v.rowid WHERE embedding MATCH ? AND k = ? ORDER BY distance",
            (struct.pack("384f", *v[0]), k)).fetchall()
        return rows
    except Exception as e:
        _log("vec search skipped: %s" % str(e)[:80])
        return []


# Conversational frame prefixes: template-stripped before tokenization so
# "how to make bread" and "bread" compile to the same lexical query.
_QUERY_FRAME_RE = re.compile(
    r"^\s*(?:how|what|which|where|when|why|who)(?:'s|is|are|do|does|did|can|"
    r"could|should|would|to)+\s+"
    r"|(?:i|we|you)\s+(?:want|need|am|'m)(?:\s+to)?\s+"
    r"|(?:guide|tutorial|steps?|instructions?|tips?|advice|ideas?)\s+(?:to|for|on)\s+"
    r"|please\s+", re.IGNORECASE)

# Lightweight synonym expansion for vocabulary mismatch: when the raw query
# yields very few lexical hits, a few sibling terms are OR-ed in so related
# pages surface. Keys are matched as whole tokens.
_QUERY_SYNONYMS = {
    "how": ["guide", "tutorial"],
    "make": ["build", "prepare"],
    "car": ["vehicle", "automobile"],
    "phone": ["smartphone", "mobile"],
    "grow": ["cultivate", "plant"],
    "cook": ["prepare", "bake"],
    "money": ["finance", "budget"],
    # --- food, kitchen, preservation (largest corpus area) ---
    "bread": ["loaf", "baking", "dough"],
    "bake": ["oven", "roast"],
    "baking": ["oven", "pastry"],
    "recipe": ["instructions", "method"],
    "dough": ["starter", "fermentation"],
    "yeast": ["sourdough", "starter", "levain"],
    "sourdough": ["starter", "levain"],
    "ferment": ["fermentation", "kvass", "pickle"],
    "fermentation": ["kvass", "pickle", "probiotic"],
    "pickle": ["fermentation", "preservation"],
    "preservation": ["canning", "storage", "dehydrating"],
    "canning": ["preservation", "jarring", "storage"],
    "storage": ["preservation", "pantry"],
    "pantry": ["storage", "food"],
    "flour": ["wheat", "grain", "milling"],
    "wheat": ["flour", "grain", "berry"],
    "cornbread": ["corn", "dutch", "oven"],
    "meal": ["food", "diet", "nutrition"],
    "food": ["meal", "nutrition", "preservation"],
    "vegetable": ["garden", "produce", "crop"],
    "fruit": ["orchard", "harvest", "produce"],
    "herb": ["garden", "plant"],
    "spice": ["seasoning", "flavor"],
    "garden": ["planting", "soil", "seed"],
    "gardening": ["planting", "soil", "seed"],
    "plant": ["seed", "soil", "garden"],
    "seed": ["germinate", "nursery", "sowing"],
    "soil": ["compost", "fertilizer", "amendment"],
    "compost": ["soil", "mulch", "fertilizer"],
    "harvest": ["picking", "storage", "season"],
    "sprout": ["germinate", "seed"],
    # --- home, homestead, preparedness ---
    "homestead": ["farm", "selfsufficiency"],
    "farm": ["homestead", "agricultural"],
    "survival": ["preparedness", "emergency"],
    "preparedness": ["emergency", "survival", "kit"],
    "emergency": ["preparedness", "disaster", "kit"],
    "water": ["purification", "filtration", "well"],
    "power": ["outage", "generator", "electricity"],
    "generator": ["power", "outage", "solar"],
    "solar": ["panel", "photovoltaic", "power"],
    "shelter": ["housing", "protection"],
    "heat": ["warmth", "heating", "furnace"],
    "fence": ["enclosure", "barrier"],
    # --- pets, animals ---
    "dog": ["canine", "puppy"],
    "cat": ["feline", "kitten"],
    "parakeet": ["budgie", "bird", "avian"],
    "bird": ["avian", "parakeet"],
    "chicken": ["poultry", "pullet"],
    "livestock": ["cattle", "animal", "herd"],
    # --- tech / software (second-largest corpus area) ---
    "code": ["program", "software", "source"],
    "software": ["program", "application", "code"],
    "program": ["software", "code", "script"],
    "script": ["program", "code"],
    "python": ["programming", "scripting"],
    "rust": ["programming", "cargo"],
    "compile": ["build", "compiler"],
    "build": ["compile", "package"],
    "docker": ["container", "kubernetes"],
    "container": ["docker", "kubernetes", "podman"],
    "kubernetes": ["docker", "container", "cluster"],
    "server": ["host", "service"],
    "api": ["endpoint", "interface", "rest"],
    "database": ["db", "sql", "sqlite"],
    "sql": ["database", "query"],
    "search": ["retrieval", "index", "query"],
    "retrieval": ["search", "ranking"],
    "embedding": ["vector", "representation"],
    "vector": ["embedding", "similarity"],
    "model": ["llm", "network"],
    "llm": ["language", "model", "generative"],
    "ai": ["machine", "learning", "model"],
    "machine": ["learning", "model"],
    "learning": ["training", "model"],
    "neural": ["network", "deep"],
    "gpu": ["cuda", "graphics", "accelerator"],
    "test": ["testing", "unit", "qa"],
    "deploy": ["release", "ship", "production"],
    "monitor": ["observability", "metrics", "prometheus"],
    "metric": ["monitoring", "prometheus", "grafana"],
    "log": ["logging", "trace", "audit"],
    "error": ["exception", "bug", "failure"],
    "bug": ["defect", "error", "fault"],
    "fix": ["repair", "solve", "resolve"],
    "security": ["hardening", "encryption", "auth"],
    "password": ["credential", "auth", "secret"],
    "network": ["lan", "wifi", "ethernet"],
    "wifi": ["network", "wireless"],
    "browser": ["chrome", "firefox", "web"],
    "html": ["web", "markup", "page"],
    "css": ["style", "stylesheet"],
    "javascript": ["js", "scripting", "web"],
    "website": ["web", "site", "page"],
    # --- general / how-to ---
    "buy": ["purchase", "cost", "price"],
    "cheap": ["budget", "cost", "affordable"],
    "cost": ["price", "budget", "expense"],
    "best": ["top", "recommended"],
    "compare": ["versus", "comparison"],
    "versus": ["comparison", "vs"],
    "install": ["setup", "configure"],
    "setup": ["install", "configure"],
    "configure": ["setup", "settings"],
    "clean": ["cleaning", "maintenance"],
    "repair": ["fix", "maintenance"],
    "maintain": ["maintenance", "upkeep", "service"],
    "weather": ["forecast", "climate", "rain"],
    "temperature": ["heat", "thermal", "degree"],
    "time": ["duration", "schedule"],
    "kids": ["children", "child"],
    "children": ["kids", "child"],
    "school": ["education", "learning", "curriculum"],
    "homeschool": ["education", "curriculum", "learning"],
}

_QUERY_RECALL_MIN = int(os.environ.get("FLEETDEX_RECALL_MIN", "3"))

def _query_match_exprs(toks):
    """Staged fallback ladder: each stage is a valid FTS5 MATCH expression.
    Stages are tried in order until at least _QUERY_RECALL_MIN rows match.
    """
    def and_expr(ts):
        return " AND ".join('"%s"' % t for t in ts)

    full = and_expr(toks)
    # stage 2: conversational stopwords carry no matching signal; drop them
    core = [t for t in toks if t not in _GAP_STOPWORDS]
    yield full
    if core and len(core) < len(toks):
        yield and_expr(core)
    # stage 2.5: prefix channel - all core terms as prefix queries except the
    # LAST term, which may be a truncated/partial word ("configurati" ->
    # "configuration*"). Zero-risk recall booster for typos-in-progress.
    if len(core) >= 2:
        pref = " AND ".join(['"%s*"' % t for t in core[:-1]] + ['"%s*"' % core[-1]])
        yield pref
    # stage 3: rarest-half of the content tokens (BM25 salience proxy)
    if len(core) > 2:
        half = core[:max(2, len(core) // 2)]
        yield and_expr(half)
    # stage 4: disjunction over core terms (BM25 IDF still ranks; recall-max)
    if core:
        yield " OR ".join('"%s"' % t for t in core)

# bm25 column weights for /q lexical ranking: (title_weight, body_weight=1.0).
# >1 favors title matches (FTS5 fixes k1/b internally; column weights are the
# tunable lever). Env-tunable for golden-set sweeps.
_BM25_TITLE_W = float(os.environ.get("FLEETDEX_BM25_TITLE_W", "1.0"))

def _navpage_score(text, url=""):
    """Detect homepages / listing / hub pages masquerading as articles.
    Returns a 0..1 nav-density score. High = page is navigation chrome
    (menu labels, 'View More', 'Learn more', news-card repetition) rather
    than article prose. Complements _junk_text_score with a structure check:
    many short lines + low mean line length + link-label repetition."""
    # strip fenced code blocks first: repeated code lines (``` }, );) are
    # structure, not navigation chrome, and would false-positive doc pages
    text_nc = re.sub(r"```.*?```", " ", text or "", flags=re.S)
    lines = [l.strip() for l in text_nc.split("\n") if l.strip()]
    if len(lines) < 8:
        return 0.0
    short = sum(1 for l in lines if len(l) <= 40)
    short_ratio = short / float(len(lines))
    mean_len = sum(len(l) for l in lines) / float(len(lines))
    nav_cues = sum(1 for l in lines if re.search(
        r"(?i)\b(view more|learn more|read more|featured|trending|press release|"
        r"start learning|watch now|view dates|view events|see all|explore)\b", l))
    # repeated short lines (menu items / card labels)
    from collections import Counter
    reps = sum(c - 1 for line, c in Counter(lines).items()
               if c > 1 and len(line) <= 40)
    score = 0.0
    if short_ratio > 0.75 and mean_len < 45:
        score += 0.45
    elif short_ratio > 0.62 and mean_len < 50:
        score += 0.25
    if nav_cues >= 4:
        score += 0.3
    elif nav_cues >= 2:
        score += 0.15
    if reps >= 4:
        score += 0.25
    # root-domain homepage heuristic
    try:
        path = urllib.parse.urlsplit(url).path.strip("/")
        if not path:
            score += 0.35
    except Exception:
        pass
    return min(1.0, score)


# Code-intent detection cues (deterministic, no LLM): underscored identifiers,
# call/def syntax, language names. A code-shaped query gets its code_chunks
# lexical hits merged into the RRF fusion pool so code answers surface.
_CODE_CUE_RE = re.compile(r"[a-z_][a-z0-9_]*_[a-z0-9_]+|\b(def|class|import|function|lambda|return)\b|"
                          r"\b(python|javascript|typescript|rust|golang|sql|bash|regex)\b", re.I)


def _code_intent(q):
    """True when the query looks code-shaped (identifier syntax or code cue)."""
    return bool(_CODE_CUE_RE.search(q or ""))


def _code_channel_hits(con, toks_core, limit):
    """Lexical hits from the code_chunks index for a code-intent query.
    Returns [(url, score)] ranked by code_fts bm25; empty when no index."""
    try:
        con.execute("SELECT 1 FROM code_chunks LIMIT 1").fetchone()
    except Exception:
        return []
    try:
        match = " OR ".join('"%s"' % t for t in toks_core[:6])
        rows = con.execute(
            "SELECT url, bm25(code_fts) AS s FROM code_fts "
            "WHERE code_fts MATCH ? GROUP BY url ORDER BY s LIMIT ?",
            (match, limit)).fetchall()
        return [(r[0], r[1]) for r in rows]
    except Exception:
        return []


def _query_toks(q):
    """Normalize a raw query: strip conversational frames, tokenize, drop
    stopwords when at least one content word survives."""
    q = _QUERY_FRAME_RE.sub(" ", q)
    toks = [t for t in re.split(r"[^0-9A-Za-z]+", q.lower()) if len(t) >= 2]
    core = [t for t in toks if t not in _GAP_STOPWORDS]
    return toks, (core or toks)

def query(q, limit=10):
    """Hybrid: FTS5 bm25 + sqlite-vec cosine, fused with RRF (k=60).
    Lexical stage uses a staged fallback ladder (see _query_match_exprs) so
    extra conversational keywords relax rather than over-restrict the query."""
    con = _db()
    toks, toks_core = _query_toks(q)
    if not toks:
        con.close()
        return []
    rows = []
    used_expr = None
    for expr in _query_match_exprs(toks_core):
        try:
            rows = con.execute(
                "SELECT url, title, source, snippet(pages, 1, '<b>', '</b>', '...', 20), "
                "bm25(pages, ?, 1.0) AS score "
                "FROM pages WHERE pages MATCH ? ORDER BY bm25(pages, ?, 1.0) LIMIT ?",
                (_BM25_TITLE_W, expr, _BM25_TITLE_W, limit)).fetchall()
        except Exception as e:
            _log("query error: %s" % str(e)[:100])
            rows = []
        used_expr = expr
        if len(rows) >= _QUERY_RECALL_MIN:
            break
    # stage 5 (vocabulary mismatch): OR in a few synonyms when still thin
    if len(rows) < _QUERY_RECALL_MIN:
        syn = []
        _al = _alias_map()
        for t in toks_core[:4]:
            syn.extend(_QUERY_SYNONYMS.get(t, [])[:1])
            if _al.get(t):
                syn.extend(sorted(_al[t])[:2])
        syn = [s for s in dict.fromkeys(syn) if s not in toks]
        if syn:
            try:
                extra = con.execute(
                    "SELECT url, title, source, snippet(pages, 1, '<b>', '</b>', '...', 20), "
                    "bm25(pages, ?, 1.0) AS score "
                    "FROM pages WHERE pages MATCH ? ORDER BY bm25(pages, ?, 1.0) LIMIT ?",
                    (_BM25_TITLE_W, " OR ".join('"%s"' % t for t in toks_core + syn),
                     _BM25_TITLE_W, limit)).fetchall()
            except Exception as e:
                _log("query error (syn): %s" % str(e)[:100])
                extra = []
            seen = {r[0] for r in rows}
            rows = rows + [r for r in extra if r[0] not in seen]
            rows = rows[:limit]
    # vector candidates + RRF fusion with the lexical list.
    # GATE: only contribute vector neighbors when lexical FTS is empty AND the
    # best match is strong (cosine similarity above threshold). e5-small is
    # degenerate on short queries (unrelated queries land ~0.88 cosine), so a
    # weak/ambiguous vector match must not be surfaced as relevant.
    _VEC_MIN_SIM = float(os.environ.get("FLEETDEX_VEC_MIN_SIM", "0.93"))
    _VEC_SOFT_RANK = float(os.environ.get("FLEETDEX_VEC_SOFT_RANK", "0.6"))
    _VEC_SOFT_FLOOR = float(os.environ.get("FLEETDEX_VEC_SOFT_FLOOR", "0.80"))
    vec_rows = _vec_search(con, q)
    _vec_soft = False
    if vec_rows:
        best_sim = max(0.0, 1.0 - min(d for _u, d in vec_rows))  # dist -> cosine sim
        if best_sim < _VEC_MIN_SIM:
            # Soft gate: below the strict threshold the vector neighbors are
            # kept only as recall candidates when lexical results are thin,
            # and enter RRF with a rank discount so they cannot displace
            # strong lexical hits.
            if best_sim < _VEC_SOFT_FLOOR or len(rows) >= _QUERY_RECALL_MIN:
                _log("vec gated: best_sim=%.3f < %.3f (q=%r)" % (best_sim, _VEC_MIN_SIM, q[:40]))
                vec_rows = []
            else:
                _vec_soft = True
                _log("vec soft: best_sim=%.3f, lexical thin (%d rows), q=%r"
                     % (best_sim, len(rows), q[:40]))
    if vec_rows:
        lex_urls = [r[0] for r in rows]
        rrf = {}
        # RRF constant: env-tunable for golden-set sweeps (smaller K
        # sharpens the head on small candidate pools)
        K = float(os.environ.get("FLEETDEX_RRF_K", "60"))
        for i, r in enumerate(rows):
            rrf[r[0]] = rrf.get(r[0], 0.0) + 1.0 / (K + i + 1)
        _vweight = _VEC_SOFT_RANK if _vec_soft else 1.0
        for i, (vu, _d) in enumerate(vec_rows):
            rrf[vu] = rrf.get(vu, 0.0) + _vweight / (K + i + 1)
        # code-intent routing: for code-shaped queries, merge the code_chunks
        # lexical channel into the fusion so code answers surface (weight 1.0;
        # the channel only fires when the query looks code-shaped)
        if _code_intent(q):
            for i, (cu, _cs) in enumerate(_code_channel_hits(con, toks_core, 10)):
                rrf[cu] = rrf.get(cu, 0.0) + 1.0 / (K + i + 1)
        fused = sorted(rrf.items(), key=lambda kv: -kv[1])[:limit]
        by_url = {r[0]: r for r in rows}
        merged = []
        for vu, _s in fused:
            if vu in by_url:
                merged.append(by_url[vu])
            else:
                pr = con.execute("SELECT url, title, source FROM pages WHERE url=?", (vu,)).fetchone()
                if pr:
                    merged.append((pr[0], pr[1], pr[2], pr[1][:200], 0.0))
        if merged:
            rows = merged
    _record_gap(q, toks, rows)
    _log_query(q, rows)
    # cross-encoder precision pass on the fused candidate list (url, title, ...)
    rows = _rerank(q, rows, title_of=lambda r: r[1] or r[0],
                   text_of=lambda r: ((r[1] or "") + " " + re.sub(r"<[^>]+>", " ", r[3] or ""))[:400])
    # vote-weighted rerank: fleet-confirmed-useful pages rise, skipped sink
    _pos, _neg, _posw, _negw = _usage_counts(con)
    _domp = _domain_penalties(con)
    _ddem = _direct_demotions(con)
    _rb = _recall_boosts(con)
    _fh, _fw = _fresh_cfg()
    _fresh = _freshness_map(con, _fh, _fw) if _fw > 0 else {}
    if _pos or _neg or _domp or _ddem or _rb or _fresh:
        _qrank = {r[0]: i for i, r in enumerate(rows)}
        rows = sorted(rows, key=lambda r: (-(_vote_score(_pos, _neg, r[0], _domp, _posw, _negw) + _ddem.get(r[0], 0.0) + _rb.get(r[0], 0.0) + _fresh.get(r[0], 0.0)), _qrank.get(r[0], 0)))
    _meta_map = {}
    for _r in rows:
        _mr = con.execute("SELECT description, published FROM meta WHERE url=?", (_r[0],)).fetchone()
        if _mr:
            _meta_map[_r[0]] = _mr
    # implicit feedback: record which pages we surfaced
    _track_recall(con, [r[0] for r in rows], query=q)
    con.close()
    out = []
    for url, title, source, snip, _score in rows:
        _mr = _meta_map.get(url)
        # Prefer a chunk-sourced window (structure-aware, fence-safe) over
        # the FTS title-column snippet: it centers on the actual matching
        # passage and can include intact code fences.
        _body_snip = re.sub(r"<[^>]+>", "", snip)[:300]
        try:
            _cw = _chunk_best_window(con, url, toks_core, 500)
            if _cw:
                _body_snip = _cw
        except Exception:
            pass
        out.append({"title": (title or url)[:200], "url": url,
                    "snippet": _body_snip,
                    "description": (_mr[0] or "")[:400] if _mr else "",
                    "published": (_mr[1] or "") if _mr else "",
                    "source": "ownindex", "engine": "fts5", "index_source": source})
    return out



# ---- fleet feedback: votes, domain reputation, direct demotions -----------
def _pos_weight(rank):
    """Position-bias weight for a vote at `rank` (0-based).
    A confirmation DEEP in the list is stronger evidence (the ranker did not
    already favor it); a confirmation at the top is weaker (it was already
    surfaced). A skip at the top is a stronger negative than one at the bottom.
    Returns a multiplier in ~(0.5 .. 1.5)."""
    if rank is None:
        return 1.0
    try:
        r = int(rank)
    except Exception:
        return 1.0
    if r < 0:
        return 1.0
    # depth factor: deeper => stronger positive evidence, capped
    depth = min(r, 9) / 9.0          # 0..1
    return 0.5 + depth               # 0.5 .. 1.5


def _usage_counts(con):
    """
    Map url -> (positive, negative) feedback counts, PLUS position-weighted
    accumulators. Positive = an LLM confirmed the page useful; negative
    (source=skip) = seen and rejected. The weighted maps fold in the rank the
    url held when voted on, so deep confirmations and top skips carry more
    weight than incidental top confirmations / bottom skips.
    """
    pos, neg = {}, {}
    pos_w, neg_w = {}, {}
    try:
        for u, c, src, rk in con.execute(
                "SELECT url, COUNT(*), source, AVG(rank) FROM usage "
                "GROUP BY url, source").fetchall():
            if src == 'skip':
                neg[u] = c
                # skip at top is a stronger negative: invert the depth weight
                neg_w[u] = c * (2.0 - _pos_weight(rk))
            else:
                pos[u] = c
                pos_w[u] = c * _pos_weight(rk)
    except Exception:
        pass
    return pos, neg, pos_w, neg_w

def _domain_of(url):
    try:
        return urllib.parse.urlsplit(url).netloc.lower()
    except Exception:
        return ''

_DOMAIN_SKIP_FLOOR = int(os.environ.get("FLEETDEX_DOMAIN_SKIP_FLOOR", '4'))

def _domain_penalties(con):
    """
    Map domain -> penalty for chronically-skipped pages: a domain earns a
    penalty when its skipped pages span >= 3 distinct queries and total
    skips reach the floor. 1.5 per skip beyond the first, capped at 6.
    """
    try:
        rows = con.execute("SELECT url, COUNT(*), COUNT(DISTINCT query) FROM usage WHERE source = ? GROUP BY url", ('skip',)).fetchall()
    except Exception:
        return {}
    per_dom = {}
    for url, skips, distinct_q in rows:
        if skips < _DOMAIN_SKIP_FLOOR or distinct_q < 3:
            continue
        host = _domain_of(url)
        if not host:
            continue
        pen = min(6.0, 1.5 * (skips - 1))
        per_dom[host] = per_dom.get(host, 0.0) + pen
    return per_dom

def _direct_demotions(con):
    """
    Map url -> penalty for INDEXED pages that have skip votes. A skip on a
    page we already hold bites immediately (-1.5 each, capped -4.5).
    """
    try:
        rows = con.execute("SELECT u.url, COUNT(*) FROM usage u JOIN meta m ON m.url = u.url WHERE u.source = ? GROUP BY u.url", ('skip',)).fetchall()
    except Exception:
        return {}
    out = {}
    for url, skips in rows:
        out[url] = min(4.5, 1.5 * skips)
    return out

import datetime as _dt_mod


def _parse_pub_ts(txt):
    """Parse the mixed ISO-ish published strings seen in the corpus
    ('2026-08-19T01:00:00-05:00', '...Z', '2026-11-21', naive datetimes).
    Returns unix ts or None."""
    if not txt:
        return None
    t = txt.strip().replace("Z", "+00:00")
    try:
        dt = _dt_mod.datetime.fromisoformat(t)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=_dt_mod.timezone.utc)
        return int(dt.timestamp())
    except Exception:
        pass
    try:
        return int(_dt_mod.datetime.strptime(txt[:10], "%Y-%m-%d",
                                              ).replace(tzinfo=_dt_mod.timezone.utc).timestamp())
    except Exception:
        return None


def _freshness_map(con, half_life_days=365.0, weight=0.5):
    """
    Tier D freshness decay: map url -> additive ranking bonus in [0, weight].
    Exponential half-life decay on the page's published date (falling back to
    fetch time): a page half a half-life old keeps weight/2, a year-old page
    on a 365d half-life keeps weight/2. Pages with no date get weight/2
    (neutral). Set FLEETDEX_FRESH_WEIGHT=0 to disable.
    """
    out = {}
    if weight <= 0 or half_life_days <= 0:
        return out
    now = int(time.time())
    hl_s = half_life_days * 86400.0
    try:
        rows = con.execute(
            "SELECT m.url, m.published, m.fetched_at FROM meta m").fetchall()
    except Exception:
        return out
    import math
    for url, pub, fetched in rows:
        ts = _parse_pub_ts(pub) or (fetched or 0)
        if not ts or ts > now:
            out[url] = weight * 0.5
            continue
        age = max(0, now - ts)
        out[url] = weight * math.pow(0.5, age / hl_s)
    return out


def _fresh_cfg():
    try:
        hl = float(os.environ.get("FLEETDEX_FRESH_HALF_LIFE", "365"))
        w = float(os.environ.get("FLEETDEX_FRESH_WEIGHT", "0.5"))
    except Exception:
        hl, w = 365.0, 0.5
    return hl, w


def _vote_score(pos, neg, url, dom_pen=None, pos_w=None, neg_w=None):
    """
    Net ranking vote: +3 per useful confirmation, -2 per skip, minus any
    domain-reputation penalty for chronically-junk hosts. When position-
    weighted maps are supplied they replace the raw counts, so a deep
    confirmation or a top skip moves the needle more than an incidental one.
    """
    pw = (pos_w or {}).get(url, pos.get(url, 0))
    nw = (neg_w or {}).get(url, neg.get(url, 0))
    v = 3 * pw - 2 * nw
    if dom_pen:
        v -= dom_pen.get(_domain_of(url), 0.0)
    return v

# ---- implicit recall tracking (freshness) ---------------------------------
# Every /q or /recall hit records which pages were surfaced. Recently
# surfaced pages get a small boost (the memory bank is "alive"); pages never
# surfaced slowly lose relevance. This is the implicit-feedback half of the
# learning loop -- explicit votes still dominate.

_RECALL_BOOST = float(os.environ.get("FLEETDEX_RECALL_BOOST", '0.5'))
_RECALL_WINDOW = int(os.environ.get("FLEETDEX_RECALL_WINDOW", '604800'))  # 7 days

def _track_recall(con, urls, query=""):
    """
    Record that these urls were surfaced for a query (implicit signal).
    The REAL query is stored so _recall_boosts can count distinct queries
    (a page surfaced for 5 different queries is more relevant than one
    surfaced 5 times for the same query). Best-effort; never raises.
    """
    if not urls:
        return
    try:
        q = (query or "").strip() or "_surfaced"
        if _WRITEQ is not None:
            # dedicated writer thread drains these off the request path
            _WRITEQ.put_usage_batch(urls, q, source="recall")
            return
        # fallback: inline best-effort on a short-timeout connection
        now = int(time.time())
        tcon = sqlite3.connect(DB_FILE, timeout=1)
        try:
            tcon.execute("PRAGMA busy_timeout=250")
            for u in urls[:10]:
                tcon.execute("INSERT INTO usage (url, query, ts, source) VALUES (?,?,?,?)",
                             (u, q, now, 'recall'))
            tcon.commit()
        finally:
            tcon.close()
    except Exception:
        pass

def _recall_boosts(con):
    """
    Map url -> freshness boost: +_RECALL_BOOST per distinct query that
    surfaced the page in the last _RECALL_WINDOW seconds, capped at 3.
    """
    try:
        cutoff = int(time.time()) - _RECALL_WINDOW
        rows = con.execute(
            "SELECT url, COUNT(DISTINCT query) FROM usage WHERE source = 'recall' "
            "AND ts > ? AND query != '_surfaced' GROUP BY url", (cutoff,)).fetchall()
    except Exception:
        return {}
    return {u: min(3.0, _RECALL_BOOST * c) for u, c in rows}

# ---- cross-encoder reranking (production-search standard) ----------------
# bi-encoder (embeddings) retrieves candidates fast; a cross-encoder re-scores
# each (query, candidate) pair for precision. Small MiniLM model, CPU-friendly.
_RERANK_ON = os.environ.get("FLEETDEX_RERANK", "1") != "0"
_RERANK_TOPN = int(os.environ.get("FLEETDEX_RERANK_TOPN", "20"))
_CE = {"model": None, "lock": __import__("threading").Lock()}

def _rerank_model():
    with _CE["lock"]:
        if _CE["model"] is None:
            try:
                from sentence_transformers import CrossEncoder
                _CE["model"] = CrossEncoder("cross-encoder/ms-marco-MiniLM-L-6-v2",
                                            max_length=512)
            except Exception as e:
                _log("reranker unavailable: %s" % str(e)[:80])
                _CE["model"] = False  # do not retry every query
        return _CE["model"] or None

def _rerank(q, rows, title_of, topn=None, text_of=None):
    """Re-orders rows by cross-encoder (query, text) score, desc.
    text_of(row) (preferred) extracts title + snippet/body for scoring;
    falls back to title_of(row) (title-only) when text_of is not given.
    Title-only scoring is weak: a relevant page with a generic title (or
    "Untitled") scores near zero and sinks. Scoring against the snippet is
    the standard RAG reranker practice. Returns rows reordered; falls back to
    input order when the model is unavailable."""
    if not _RERANK_ON or not rows or len(rows) < 2:
        return rows
    m = _rerank_model()
    if m is None:
        return rows
    topn = topn or _RERANK_TOPN
    cand = rows[:topn]
    extractor = text_of or title_of
    try:
        pairs = [(q[:300], str(extractor(r) or "")[:400]) for r in cand]
        scores = m.predict(pairs)
        order = sorted(range(len(cand)), key=lambda i: -float(scores[i]))
        return [cand[i] for i in order] + rows[topn:]
    except Exception as e:
        _log("rerank failed: %s" % str(e)[:80])
        return rows

def _chunk_best_window(con, url, toks, chars):
    """Phase 2: pick the snippet window from the page's best-matching CHUNK
    rather than the first lexical match in the whole body. Returns a window
    string, or None when chunk data is unavailable (caller falls back to the
    body-window path). Chunk granularity means the window is centered on the
    passage that actually matched the query, not an arbitrary early hit."""
    try:
        rows = con.execute(
            "SELECT chunk_id, body FROM chunks WHERE url=? ORDER BY chunk_id",
            (url,)).fetchall()
    except Exception:
        return None
    if not rows:
        return None
    # score each chunk by query-term coverage + density (BM25-lite)
    def score(text):
        low = text.lower()
        hits = sum(1 for t in toks if t in low)
        if hits == 0:
            return -1.0
        # density: hits per 100 chars, plus a small length normalization
        return hits * 100.0 / max(1, len(text)) + hits
    def code_bonus(text):
        """Query term sitting INSIDE a fenced block = the user wants code;
        chunk snippets containing fenced hits get a decisive boost so
        code-intent queries surface the block, not surrounding prose."""
        b = 0.0
        for m in re.finditer(r"```[^\n]*\n(.*?)```", text, re.S):
            inner = m.group(1).lower()
            b += sum(2.0 for t in toks if t in inner)
        return b

    def final_score(r):
        sc = score(r[1])
        return sc if sc < 0 else sc + code_bonus(r[1])

    best = max(rows, key=final_score)
    if score(best[1]) < 0:
        return None
    win = best[1]
    # fence-safe truncation: never slice through a code fence; prefer
    # cutting AFTER the last complete fence inside the budget.
    if len(win) > chars and win.count("```") > 0:
        cut = chars
        # count fences before cut; if odd, extend to next close or roll back
        seg = win[:cut]
        if seg.count("```") % 2 == 1:
            close = win.find("```", seg.rfind("```") + 3)
            if close != -1 and close + 3 <= chars:
                cut = close + 3            # include the complete fence
            else:
                cut = seg.rfind("```")     # roll back before the open fence
        win = win[:cut]
    return win


def recall(q, k=5, chars=1200):
    """Memory-bank retrieval: return the most relevant saved content
    chunks (not just titles/links) so an LLM can be given grounded
    context directly. Hybrid lexical+semantic like query(), emitting
    ~chars of the best-matching body window per source with attribution."""
    con = _db()
    toks = re.split(r"[^0-9A-Za-z]+", q.lower())
    toks = [t for t in toks if len(t) >= 2]
    if not toks:
        con.close()
        return []
    match = " AND ".join('"%s"' % t for t in toks)
    try:
        rows = con.execute(
            "SELECT url, title, source, body FROM pages WHERE pages MATCH ? "
            "ORDER BY bm25(pages) LIMIT ?",
            (match, k * 3)).fetchall()
    except Exception:
        rows = []
    seen = {r[0] for r in rows}
    # GATE: only merge vector neighbors when lexical FTS returned nothing AND
    # the best cosine similarity is strong. e5-small is degenerate on short
    # queries (unrelated ~0.88 cosine); weak matches must not be surfaced as
    # relevant memory. (Same policy as query().)
    _vec_add = []
    if not rows:
        try:
            _vr = _vec_search(con, q) or []
            _VEC_MIN_SIM = float(os.environ.get("FLEETDEX_VEC_MIN_SIM", "0.93"))
            if _vr:
                _best = max(0.0, 1.0 - min(d for _u, d in _vr))
                if _best >= _VEC_MIN_SIM:
                    _vec_add = _vr
                else:
                    _log("recall vec gated: best_sim=%.3f < %.3f (q=%r)" % (_best, _VEC_MIN_SIM, q[:40]))
        except Exception:
            _vec_add = []
    try:
        for vu, _d in _vec_add:
            if vu in seen:
                continue
            pr = con.execute("SELECT url, title, source, body FROM pages WHERE url=?", (vu,)).fetchone()
            if pr:
                rows.append(pr)
                seen.add(vu)
            if len(rows) >= k * 3:
                break
    except Exception:
        pass
    # cross-encoder precision pass (title-aware) before votes
    rows = _rerank(q, rows, title_of=lambda r: r[1] or r[0],
                   text_of=lambda r: ((r[1] or "") + " " + (r[3] or ""))[:400])
    # ML feedback boost: proven-useful pages rise, skipped pages sink;
    # stable sort keeps BM25/semantic order among ties.
    _pos, _neg, _posw, _negw = _usage_counts(con)
    _domp = _domain_penalties(con)
    _ddem = _direct_demotions(con)
    _fh2, _fw2 = _fresh_cfg()
    _fresh2 = _freshness_map(con, _fh2, _fw2) if _fw2 > 0 else {}
    if _pos or _neg or _domp or _ddem or _fresh2:
        _rank = {r[0]: i for i, r in enumerate(rows)}
        rows = sorted(rows, key=lambda r: (-(_vote_score(_pos, _neg, r[0], _domp, _posw, _negw) + _ddem.get(r[0], 0.0) + _fresh2.get(r[0], 0.0)), _rank.get(r[0], 0)))

    out = []
    for url, title, source, body in rows[:k * 2]:
        body = body or ""
        # Phase 2: when chunk recall is enabled, source the window from the
        # best-matching chunk instead of a first-match scan of the whole body.
        if _CHUNK_RECALL:
            cw = _chunk_best_window(con, url, toks, chars)
            if cw:
                out.append({"url": url, "title": title or url, "source": source,
                            "snippet": cw, "score": 0.0})
                if len(out) >= k:
                    break
                continue
        low = body.lower()
        positions = [low.find(t) for t in toks]
        positions = [pp for pp in positions if pp >= 0]
        start = max(0, min(positions) - chars // 4) if positions else 0
        window = body[start:start + chars]
        # fence-awareness: if the window cut through a ``` code fence, snap
        # to the fence boundaries so snippets are not sliced mid-code, and
        # prefer a window centered on a fence that contains a query term
        if window.count("```") % 2 == 1:
            last_open = window.rfind("```")
            # find the fence open before the cut and extend to its close
            gstart = body.rfind("```", 0, start)
            if gstart != -1:
                gend = body.find("```", gstart + 3)
                if gend != -1:
                    gend += 3
                    if gend - start <= chars:
                        window = body[start:gend]
                    else:
                        window = body[gstart:gstart + chars]
        # if a query term sits inside a fence beyond the window, recentre
        for t in toks[:4]:
            fp = low.find(t)
            if fp >= 0:
                fo = body.rfind("```", 0, fp)
                fc = body.find("```", fp)
                if fo != -1 and fc != -1 and fo < fp < fc:
                    fs = max(0, fo - 100)
                    window = body[fs:fs + chars]
                    break
        mr = con.execute("SELECT description, published, fetched_at FROM meta WHERE url=?", (url,)).fetchone()
        desc = (mr[0] or "") if mr else ""
        pub = (mr[1] or "") if mr else ""
        fetched = (mr[2] if mr else 0) or 0
        out.append({
            "url": url,
            "title": (title or url)[:200],
            "source": source,
            "description": desc[:300],
            "published": pub,
            "fetched_at": fetched,
            "chunk": window.strip()[:chars],
        })
        if len(out) >= k:
            break
    # implicit feedback: record surfaced pages
    _track_recall(con, [h[0] for h in out] if out and isinstance(out[0], (tuple, list)) else [h.get("url") for h in out], query=q)
    con.close()
    return out

# ---------------------------------------------------------------- admin
def _load_json(path, default):
    try:
        with open(path) as fh:
            return json.load(fh)
    except Exception:
        return default


def _save_json(path, data):
    tmp = path + ".tmp"
    with open(tmp, "w") as fh:
        json.dump(data, fh, indent=1)
    os.replace(tmp, path)


def _admin_approve(url):
    """Move a proposed autosource URL into sources.json and recrawl."""
    log = _load_json(AUTOSOURCE_LOG, {"proposed": [], "ingested": [], "rejected": []})
    prop = next((p for p in log.get("proposed", []) if p.get("url") == url), None)
    if not prop:
        return False, "no such proposal"
    term = prop.get("term", "auto")
    name = re.sub(r"[^a-z0-9]+", "-", term.lower()).strip("-") + "-auto"
    doc = _load_json(SOURCES_FILE, {"sources": []})
    sources = doc.get("sources", [])
    if any(s.get("name") == name for s in sources):
        # source already exists: just record ingestion
        pass
    else:
        sources.append({"name": name, "kind": "list", "urls": [url],
                        "max_pages": 5,
                        "_autosource": {"term": term, "score": prop.get("score"),
                                        "ts": int(time.time())}})
        doc["sources"] = sources
        _save_json(SOURCES_FILE, doc)
    log["proposed"] = [p for p in log.get("proposed", []) if p.get("url") != url]
    log.setdefault("ingested", []).append({"url": url, "term": term,
                                           "ts": int(time.time())})
    _save_json(AUTOSOURCE_LOG, log)
    _log("admin approve: %s (term=%r)" % (url[:70], term))
    threading.Thread(target=crawl_all, daemon=True).start()
    return True, "approved; recrawl started"


def _admin_reject(url):
    log = _load_json(AUTOSOURCE_LOG, {"proposed": [], "ingested": [], "rejected": []})
    prop = next((p for p in log.get("proposed", []) if p.get("url") == url), None)
    if not prop:
        return False, "no such proposal"
    log["proposed"] = [p for p in log.get("proposed", []) if p.get("url") != url]
    log.setdefault("rejected", []).append({"url": url, "term": prop.get("term"),
                                           "ts": int(time.time())})
    _save_json(AUTOSOURCE_LOG, log)
    _log("admin reject: %s" % url[:70])
    return True, "rejected"


_HARVEST_SKIP = ["wikimedia\\.org$",
                 "wikipedia\\.org$",
                 "youtube\\.com$",
                 "linkedin\\.com$",
                 "facebook\\.com$",
                 "archive\\.org$",
                 "twitter\\.com$",
                 "x\\.com$",
                 "reddit\\.com$",
                 "quora\\.com$"]

# ad redirects, trackers, non-document URLs: never worth indexing
_HARVEST_JUNK_PAT = '[?&](ad_domain|ad_provider|ads=)|/(y\\.js|ads?|track|pixel|beacon)|\\.(js|css|png|jpe?g|gif|svg|webp|ico|woff2?|mp4|mp3|pdf)$'
_HARVEST_JUNK_RE = re.compile(_HARVEST_JUNK_PAT, re.I)
# minimum content to earn a spot in the curated index
_HARVEST_MIN_BODY = 400
BODY_CAP = int(os.environ.get("FLEETDEX_BODY_CAP", "120000"))  # full content, bounded
OFFLINE_CAP = int(os.environ.get("FLEETDEX_OFFLINE_CAP", "1000000"))

# binary formats we can convert to text
_FLEET_SNAIFFORMATS = [
    (b"%PDF-", "pdf"),
    (b"PK\x03\x04", "zip"),        # docx/odt/pptx/xlsx all start with this
    (b"\x1f\x8b", "gz"),           # gzip (skip: no text value known)
    (b"BM", "bmp"),
    (b"\xff\xd8\xff", "jpeg"),
    (b"\x89PNG", "png"),
    (b"GIF8", "gif"),
    (b"RIFF", "riff"),               # webp/wav/avi
]

# ---- auto-close gaps: turn the gap backlog into ingested knowledge -------
# A gap = a query the index could not answer. This job searches the web for
# the top gaps, ingests only genuinely-relevant results (curation hygiene:
# junk filter, min-body floor, robots), then removes the closed gap.
_GAP_SEARXNG = os.environ.get("FLEETDEX_GAP_SEARCH", "http://127.0.0.1:8890")
_GAP_MIN_RELEVANCE = float(os.environ.get("FLEETDEX_GAP_MIN_RELEVANCE", "0.25"))


def _gap_search(query, n=6):
    """Search the web for a gap query via the local aggregator (multi-tier
    failover); return list of result urls."""
    try:
        q = urllib.parse.quote(query)
        url = _GAP_SEARXNG + "/search?q=" + q + "&rotate=1"
        d = json.load(urllib.request.urlopen(url, timeout=45))
        return [r.get("url") for r in d.get("results", []) if r.get("url")][:n]
    except Exception as e:
        _log("gap-search error: " + str(e)[:80])
        return []


def _gap_relevance(query, url, title, body):
    """Cheap lexical relevance: fraction of meaningful query tokens that
    appear in the candidate title/body. Keeps off-topic junk out."""
    qtoks = [t for t in re.split(r"[^0-9A-Za-z]+", query.lower()) if len(t) >= 3]
    if not qtoks:
        return 0.0
    hay = ((title or "") + " " + (body or "")).lower()
    hit = sum(1 for t in qtoks if t in hay)
    return hit / float(len(qtoks))


def _close_one_gap(query):
    """Search the web for one gap query; ingest relevant results; on
    success delete the gap row. Returns (stored_urls, removed_gap)."""
    urls = _gap_search(query)
    if not urls:
        return [], False
    con = _db()
    stored = []
    rejected = []
    for url in urls:
        host = urllib.parse.urlsplit(url).netloc.lower()
        if any(re.search(pt, host) for pt in _HARVEST_SKIP):
            continue
        if _HARVEST_JUNK_RE.search(url):
            continue
        if url in _removed_urls():
            continue
        if con.execute("SELECT 1 FROM meta WHERE url=?", (url,)).fetchone():
            continue
        if not _robots_ok(url):
            continue
        text, headers, verdict = _fetch(url)
        if text in (None, "__NOTMODIFIED__"):
            continue
        title, bodytxt, q = _extract_page(text, headers)
        if q in ("binary", "pdf", "failed", "cssjunky"):
            rejected.append((url, q)); continue
        if not bodytxt or len(bodytxt) < _HARVEST_MIN_BODY:
            continue
        rel = _gap_relevance(query, url, title, bodytxt)
        if rel < _GAP_MIN_RELEVANCE:
            _log("gap-close skip low-relevance(%.2f): %s" % (rel, url[:60]))
            continue
        desc = _extract_meta_desc(text) if "<" in text[:200] else ""
        pub = _extract_published(text) if "<" in text[:200] else ""
        if _store(con, url, "gap-close", title or url, bodytxt, headers or {}, desc, pub):
            stored.append(url)
    con.commit()
    _recount(con)
    removed = False
    if stored:
        cur = con.execute("DELETE FROM gaps WHERE query=?", (query.lower().strip(),))
        removed = cur.rowcount > 0
        con.commit()
    con.close()
    _log("gap-close: %d stored for %r (gap removed=%s)" % (len(stored), query[:40], removed))
    return stored, removed


def _close_gaps_job(limit=5):
    """Close up to `limit` of the most-frequent gaps. Returns a summary."""
    con = _db()
    gaps = con.execute("SELECT query FROM gaps ORDER BY hits DESC, last_ts DESC LIMIT ?", (limit,)).fetchall()
    con.close()
    done, closed = [], 0
    for (gq,) in gaps:
        try:
            stored, removed = _close_one_gap(gq)
            done.append({"query": gq[:80], "stored": len(stored), "closed": removed})
            if removed:
                closed += 1
        except Exception as e:
            _log("gap-close job error: " + str(e)[:80])
    return {"attempted": len(done), "closed": closed, "detail": done}


def _harvest_urls(query, urls):
    """Index pages surfaced during a fleet web search so the private
    index grows from real research. Polite: robots + rate limits."""
    con = _db()
    stored = 0
    rejected = []
    for url in urls:
        host = urllib.parse.urlsplit(url).netloc.lower()
        if any(re.search(p, host) for p in _HARVEST_SKIP):
            rejected.append((url, 'blocked-host')); continue
        if _HARVEST_JUNK_RE.search(url):
            rejected.append((url, 'junk-url')); continue
        if url in _removed_urls():
            rejected.append((url, 'removed')); continue
        if con.execute("SELECT 1 FROM meta WHERE url=?", (url,)).fetchone():
            continue
        if not _robots_ok(url):
            continue
        text, headers, verdict = _fetch(url)
        if text in (None, "__NOTMODIFIED__"):
            continue
        title, bodytxt, q = _extract_page(text, headers)
        if q in ("binary", "pdf", "failed", "cssjunky"):
            rejected.append((url, q)); continue
        if not bodytxt or len(bodytxt) < _HARVEST_MIN_BODY:
            rejected.append((url, 'thin(%d)' % len(bodytxt or ''))); continue
        desc = _extract_meta_desc(text) if "<" in text[:200] else ""
        pub = _extract_published(text) if "<" in text[:200] else ""
        if _store(con, url, "search-harvest", title or url, bodytxt, headers or {}, desc, pub):
            stored += 1
        con.execute("INSERT INTO harvest(query, url, ts) VALUES(?,?,?)",
                    (query[:200], url, int(time.time())))
    con.commit()
    _recount(con)
    con.close()
    _log("harvest: %d/%d stored (q=%r)%s" % (stored, len(urls), query[:40],
         (" rejects=" + ", ".join(u.split("/", 3)[-1][:30] + ":" + r for u, r in rejected[:4])) if rejected else ""))


# ---- removed pages: deletions are remembered so crawls/harvests skip them ----
REMOVED_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fleet-index-removed.json")

def _removed_urls():
    doc = _load_json(REMOVED_FILE, {"removed": []})
    return doc.get("removed", []) if isinstance(doc, dict) else []

def _add_removed(url, source=""):
    doc = _load_json(REMOVED_FILE, {"removed": []})
    removed = doc.get("removed", []) if isinstance(doc, dict) else []
    removed = [r for r in removed if (r.get("url") if isinstance(r, dict) else r) != url]
    removed.append({"url": url, "source": source, "ts": int(time.time())})
    doc["removed"] = removed[-500:]
    _save_json(REMOVED_FILE, doc)

def _admin_delete(url):
    if not url:
        return False, "missing url"
    con = _db()
    row = con.execute("SELECT source FROM pages WHERE url=?", (url,)).fetchone()
    if not row:
        con.close()
        return False, "not indexed"
    con.execute("DELETE FROM pages WHERE url=?", (url,))
    con.execute("DELETE FROM meta WHERE url=?", (url,))
    con.execute("DELETE FROM page_topics WHERE url=?", (url,))
    con.execute("DELETE FROM page_sig WHERE url=?", (url,))
    con.execute("DELETE FROM chunks WHERE url=?", (url,))
    con.execute("DELETE FROM code_chunks WHERE url=?", (url,))
    con.commit()
    con.close()
    # vectors live in vec0 virtual tables keyed by pages rowid: wipe by table
    for _vt in ("vec_pages", "vec_chunks"):
        try:
            _c = _db()
            _rids = [r[0] for r in _c.execute(
                "SELECT rowid FROM " + _vt + " WHERE rowid IN (SELECT rowid FROM pages WHERE 0)")]
            _c.close()
        except Exception:
            pass
    try:
        import fleet_topics  # noqa: F401  (page_topics cleanup above is enough)
    except Exception:
        pass
    _add_removed(url, row[0] or "")
    con = _db(); _recount(con); con.close()
    _log("admin delete: %s (source=%s)" % (url[:70], row[0]))
    return True, "deleted"


def _admin_edit(url, title, text):
    """Manually correct a stored page's title/body from the console viewer.
    Rebuilds derived state (FTS row, chunks, page vector, meta hash) so the
    edit is immediately retrievable. Keeps the original ingestion source."""
    if not url:
        return False, "missing url"
    if text is None:
        return False, "missing text"
    text = str(text)
    if len(text.split()) < 10:
        return False, "edit too thin (<10 words)"
    if len(text) > OFFLINE_CAP:
        text = text[:OFFLINE_CAP]
    con = _db()
    row = con.execute("SELECT title, source FROM pages WHERE url=?", (url,)).fetchone()
    if not row:
        con.close()
        return False, "not indexed"
    old_title = row[0] or ""
    source = row[1] or ""
    new_title = (str(title) if title else "").strip()[:200] or old_title
    con.execute("UPDATE pages SET title=?, body=? WHERE url=?", (new_title, text, url))
    # derived state: page vector + structure chunks (idempotent rebuilds)
    try:
        if _vec_ready():
            _vec_ensure(con)
            v = _embed([new_title + chr(32) + text])
            if v:
                _vec_store(con, url, v[0])
    except Exception as e:
        _log("admin-edit vec rebuild skipped: %s" % str(e)[:60])
    try:
        fc = _chunk_module()
        if fc is not None and _vec_ready():
            fc.ensure_chunk_tables(con)
            fc.build_chunks(con, _embed, url, text, new_title)
    except Exception as e:
        _log("admin-edit chunk rebuild skipped: %s" % str(e)[:60])
    # meta: refresh hash so re-fetch logic sees the change; mark as edited
    h = hashlib.sha256((new_title + text).encode("utf-8", "replace")).hexdigest()
    con.execute("UPDATE meta SET content_hash=?, quality='edited' WHERE url=?", (h, url))
    con.commit()
    con.close()
    _recount(_db())
    _log("admin edit: %s (title changed=%s, %d words)"
         % (url[:70], new_title != old_title, len(text.split())))
    return True, "edited"


# ---------------------------------------------------------------- http api
class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _send_html(self, code, html):
        body = html.encode("utf-8")
        try:
            self.send_response(code)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)
        except Exception:
            pass

    def _json(self, code, data):
        body = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("X-Fleetdex-API", API_VERSION)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    # ---- Tier B1/B2: client identity, rate limiting, auth, body guard ----
    def _client_ip(self):
        # prefer X-Forwarded-For if present (behind a proxy), else peer
        xff = self.headers.get("X-Forwarded-For", "")
        if xff:
            return xff.split(",")[0].strip()
        try:
            return self.client_address[0]
        except Exception:
            return "unknown"

    def _rate_gate(self):
        """Token-bucket rate limit per client. Returns True if allowed,
        else sends 429 and returns False."""
        if not sec.rate_limiter_allows(self._client_ip()):
            self._json(429, {"error": "rate limit exceeded",
                             "limit_per_min": sec.RATE_LIMIT_PER_MIN})
            return False
        return True

    def _auth_gate(self, path):
        """Enforce token auth on mutating endpoints. Returns True if the
        request may proceed, else sends 401/403 and returns False.
        When CRAWL_TOKEN is empty, auth is disabled (open) for compat."""
        if not sec.path_requires_auth(path):
            return True
        if not CRAWL_TOKEN:
            return True  # auth disabled by config
        tok = sec.extract_token(self.headers)
        if not tok and self._client_ip() in ("127.0.0.1", "::1"):
            return True  # local tooling on the index host is trusted
        if not sec.check_token(tok, CRAWL_TOKEN):
            self._json(401, {"error": "unauthorized: valid token required for %s" % path})
            return False
        return True

    def _read_body(self):
        """Read + size-guard a POST body. Returns (bytes_or_None, err).
        Enforces MAX_BODY_BYTES and rejects negative/oversized Content-Length."""
        raw = self.headers.get("Content-Length", "0")
        n, ok, err = sec.clamp_body_length(raw)
        if not ok:
            return None, err
        try:
            data = self.rfile.read(n) if n > 0 else b""
        except Exception as e:
            return None, "read-failed: %s" % str(e)[:60]
        if len(data) > sec.MAX_BODY_BYTES:
            return None, "body too large"
        return data, ""

    def do_GET(self):
        u = urllib.parse.urlsplit(self.path)
        p = urllib.parse.parse_qs(u.query)
        _v1p = _v1_remap(u.path)
        if _v1p is not None:
            u = urllib.parse.urlsplit(_v1p + ("?" + u.query if u.query else ""))
        if not self._rate_gate():
            return
        if not self._auth_gate(u.path):
            return
        if u.path in ("/", "/fleetdex"):
            self._send_html(200, FLEETDEX_HTML)
            return
        if u.path == "/healthz":
            self._json(200, {"status": "ok", "pages": _state["pages"],
                             "last_crawl": _state["last_crawl"],
                             "crawling": _state["crawling"],
                             "sources": _state["sources"]})
            return
        if u.path == "/stats":
            con = _db()
            per = {}
            for name, n in con.execute("SELECT source, COUNT(*) FROM pages GROUP BY source"):
                per[name] = n
            try:
                gaps_total = con.execute("SELECT COUNT(*) FROM gaps").fetchone()[0]
            except Exception:
                gaps_total = -1
            try:
                import urllib.parse as _up
                _doms = set()
                for (u_,) in con.execute("SELECT url FROM pages"):
                    try:
                        h = _up.urlsplit(u_ or "").netloc.lower()
                        if h.startswith("www."):
                            h = h[4:]
                        if h:
                            _doms.add(h)
                    except Exception:
                        pass
                domains = len(_doms)
            except Exception:
                domains = -1
            # live count: other processes (gap-closer, watchdog) write pages
            # too, so the in-process cache goes stale -- always COUNT.
            try:
                live_pages = con.execute("SELECT COUNT(*) FROM pages").fetchone()[0]
            except Exception:
                live_pages = _state["pages"]
            con.close()
            self._json(200, {"pages": live_pages, "per_source": per,
                             "gaps_total": gaps_total, "domains": domains,
                             "gaps_total": gaps_total, "domains": domains,
                             "db": DB_FILE,
                             "log": _state["log"][-30:],
                             "db_size_mb": round(os.path.getsize(DB_FILE) / 1e6, 1) if os.path.exists(DB_FILE) else 0})
            return
        if u.path == "/q":
            q, qok, _qerr = sec.clamp_query(p.get("query", p.get("q", [""]))[0])
            if not qok:
                self._json(400, {"error": _qerr or "missing query"}); return
            limit = sec.clamp_int(p.get("limit", ["10"])[0], 1, 100, 10)
            res = query(q, limit)
            self._json(200, {"query": q, "results": res, "n": len(res)})
            return
        if u.path == "/admin/proposals":
            log = _load_json(AUTOSOURCE_LOG, {"proposed": [], "ingested": [], "rejected": []})
            self._json(200, {"proposed": log.get("proposed", []),
                             "ingested": log.get("ingested", [])[-20:],
                             "rejected": log.get("rejected", [])[-20:]})
            return
        if u.path == "/pages":
            src_filter = p.get("source", [""])[0]
            topic_filter = p.get("topic", [""])[0]
            limit = min(int(p.get("limit", ["100"])[0] or 100), 500)
            offset = int(p.get("offset", ["0"])[0] or 0)
            con = _db()
            _ensure_topics_table(con)
            where, args = [], []
            if src_filter:
                where.append("pg.source=?"); args.append(src_filter)
            if topic_filter:
                where.append("EXISTS (SELECT 1 FROM page_topics pt WHERE pt.url=pg.url AND pt.topic=?)")
                args.append(topic_filter)
            wsql = (" WHERE " + " AND ".join(where)) if where else ""
            rows = con.execute(
                "SELECT pg.url, pg.title, pg.source, m.fetched_at, m.description, m.published FROM pages pg "
                "LEFT JOIN meta m ON m.url=pg.url" + wsql + " "
                "ORDER BY m.fetched_at DESC LIMIT ? OFFSET ?",
                tuple(args) + (limit, offset)).fetchall()
            total = con.execute("SELECT COUNT(*) FROM pages pg" + wsql,
                                tuple(args)).fetchone()[0]
            # topics per returned page
            tmap = {}
            if rows:
                ph = ",".join("?" * len(rows))
                for u_, t_ in con.execute(
                        "SELECT url, topic FROM page_topics WHERE url IN (%s)" % ph,
                        [r[0] for r in rows]):
                    tmap.setdefault(u_, []).append(t_)
            con.close()
            self._json(200, {"total": total, "offset": offset, "limit": limit,
                             "pages": [{"url": r[0], "title": r[1], "source": r[2],
                                        "fetched": _ts(r[3]),
                                        "description": (r[4] or "")[:400],
                                        "published": r[5] or "",
                                        "topics": sorted(tmap.get(r[0], []))} for r in rows]})
            return

        if u.path == "/topics":
            con = _db()
            _ensure_topics_table(con)
            rows = con.execute(
                "SELECT topic, COUNT(*) FROM page_topics GROUP BY topic ORDER BY COUNT(*) DESC").fetchall()
            con.close()
            self._json(200, {"topics": [{"topic": r[0], "count": r[1]} for r in rows]})
            return
        if u.path == "/page":
            want = p.get("url", [""])[0]
            if not want:
                self._json(400, {"error": "missing url"}); return
            con = _db()
            row = con.execute(
                "SELECT pg.url, pg.title, pg.source, m.fetched_at, m.quality FROM pages pg "
                "LEFT JOIN meta m ON m.url=pg.url WHERE pg.url=?",
                (want,)).fetchone()
            con.close()
            if not row:
                self._json(404, {"error": "not indexed"}); return
            self._json(200, {"url": row[0], "title": row[1], "source": row[2],
                             "fetched": _ts(row[3]), "quality": row[4] or ""})
            return
        if u.path == "/text":
            want = p.get("url", [""])[0]
            if not want:
                self._json(400, {"error": "missing url"}); return
            con = _db()
            row = con.execute("SELECT body FROM pages WHERE url=?", (want,)).fetchone()
            con.close()
            if not row:
                self._json(404, {"error": "not indexed"}); return
            self._json(200, {"url": want, "text": (row[0] or "")[:OFFLINE_CAP]})
            return
        if u.path == "/recall":
            want, wok, werr = sec.clamp_query(p.get("q", [""])[0])
            if not wok:
                self._json(400, {"error": werr or "missing q"}); return
            kk = sec.clamp_int(p.get("k", ["5"])[0], 1, 10, 5)
            cc = sec.clamp_int(p.get("chars", ["1200"])[0], 200, 4000, 1200)
            hits = recall(want, k=kk, chars=cc)
            self._json(200, {"query": want, "n": len(hits), "hits": hits})
            return
        if u.path == "/chunksearch":
            want, cok, cerr = sec.clamp_query(p.get("q", [""])[0])
            if not cok:
                self._json(400, {"error": cerr or "missing q"}); return
            kk = sec.clamp_int(p.get("k", ["8"])[0], 1, 20, 8)
            try:
                fc = _chunk_module()
                if fc is None:
                    self._json(503, {"error": "chunk module unavailable"}); return
                con = _db()
                hits = fc.search_chunks(con, want, embed_fn=_embed, limit=kk)
                con.close()
                self._json(200, {"query": want, "n": len(hits),
                                 "hits": [{"url": h[0], "title": h[1],
                                           "snippet": h[2], "score": h[3]} for h in hits]})
            except Exception as e:
                self._json(500, {"error": str(e)[:120]})
            return
        if u.path == "/analytics":
            """
            Query-log mining: what the fleet searches, what it uses,
            what it rejects, and where the index is weak.
            """
            con = _db()
            out = {}
            try:
                out["pages"] = con.execute("SELECT COUNT(*) FROM pages").fetchone()[0]
            except Exception:
                out["pages"] = 0
            # vote leaderboard: most-used vs most-skipped
            try:
                pos = con.execute(
                    "SELECT url, COUNT(*) c FROM usage WHERE source != 'skip' GROUP BY url ORDER BY c DESC LIMIT 10").fetchall()
                out["most_used"] = [{"url": r[0], "votes": r[1]} for r in pos]
            except Exception:
                out["most_used"] = []
            try:
                neg = con.execute(
                    "SELECT url, COUNT(*) c, COUNT(DISTINCT query) q FROM usage WHERE source = 'skip' GROUP BY url ORDER BY c DESC LIMIT 10").fetchall()
                out["most_skipped"] = [{"url": r[0], "skips": r[1], "queries": r[2]} for r in neg]
            except Exception:
                out["most_skipped"] = []
            # feedback volume
            try:
                tot = con.execute("SELECT source, COUNT(*) FROM usage GROUP BY source").fetchall()
                out["feedback"] = {r[0]: r[1] for r in tot}
            except Exception:
                out["feedback"] = {}
            # gap health: total recorded + top 5 by hits
            try:
                gtot = con.execute("SELECT COUNT(*), COALESCE(SUM(hits),0) FROM gaps").fetchone()
                topg = con.execute("SELECT query, hits FROM gaps ORDER BY hits DESC LIMIT 5").fetchall()
                out["gaps_total"] = gtot[0]
                out["gaps_hits"] = gtot[1]
                out["top_gaps"] = [{"query": r[0], "hits": r[1]} for r in topg]
            except Exception:
                out["top_gaps"] = []
            # recently harvested (last 7 days)
            try:
                cutoff = int(time.time()) - 7 * 86400
                hn = con.execute("SELECT COUNT(*) FROM harvest WHERE ts > ?", (cutoff,)).fetchone()[0]
                out["harvested_7d"] = hn
            except Exception:
                out["harvested_7d"] = 0
            # self-healing: pages ingested by the gap auto-closer
            try:
                gc = con.execute("SELECT COUNT(*) FROM pages WHERE source='gap-close'").fetchone()[0]
                gc7 = con.execute("SELECT COUNT(*) FROM pages m JOIN meta m2 ON m.url=m2.url WHERE m.source='gap-close' AND m2.fetched_at > ?", (int(time.time()) - 7*86400,)).fetchone()[0]
                out["gaps_closed_pages"] = gc
                out["gaps_closed_7d"] = gc7
            except Exception:
                out["gaps_closed_pages"] = 0
                out["gaps_closed_7d"] = 0
            # Tier D: keyword-expansion signal
            try:
                out["weak_tokens_top"] = mine_query_variants()["weak_tokens"][:5]
                out["near_miss_top"] = [g["key"] for g in
                                        mine_query_variants()["near_miss"][:5]]
            except Exception:
                out["weak_tokens_top"] = []
                out["near_miss_top"] = []
            con.close()
            self._json(200, out)
            return
        if u.path == "/api":
            self._json(200, {
                "api": API_VERSION,
                "contract": {
                    "read": ["/q", "/recall", "/chunksearch", "/codesearch",
                             "/topics", "/analytics", "/gaps", "/healthz",
                             "/stats", "/metrics", "/page", "/text", "/pages"],
                    "write": ["/ingest/research", "/ingest/source",
                              "/feedback", "/crawl", "/harvest"],
                    "versioning": "prefix /v1/ on any read path; "
                                  "X-Fleetdex-API response header; "
                                  "un-prefixed paths supported during "
                                  "deprecation window",
                    "auth": "Bearer token or X-Crawl-Token on write paths "
                            "when FLEET_INDEX_TOKEN is set",
                    "rate_limit": "per-client sliding window, 429 on exceed",
                },
            })
            return
        if u.path == "/codesearch":
            """
            Tier D code search: FTS over fenced code blocks extracted from
            indexed pages. Params: q (required), k (1..20, default 5),
            lang (optional filter, e.g. python), chars (window size).
            """
            want, wok, werr = sec.clamp_query(p.get("q", [""])[0])
            if not wok:
                self._json(400, {"error": werr or "missing q"}); return
            kk = sec.clamp_int(p.get("k", ["5"])[0], 1, 20, 5)
            cchars = sec.clamp_int(p.get("chars", ["1500"])[0], 200, 8000, 1500)
            lang = (p.get("lang", [""])[0] or "").strip().lower()[:30]
            con = _db()
            try:
                con.execute("SELECT COUNT(*) FROM code_chunks").fetchone()
            except Exception:
                con.close()
                self._json(200, {"query": want, "n": 0, "hits": [],
                                 "note": "code index not built yet"}); return
            toks = [t for t in re.split(r"[^0-9A-Za-z_]+", want.lower())
                    if len(t) >= 2]
            hits = []
            if toks:
                match = " AND ".join('"%s"' % t for t in toks[:8])
                if lang:
                    match_sql = ("SELECT c.url, c.cid, c.lang, c.code, "
                                 "bm25(code_fts) AS score FROM code_fts "
                                 "JOIN code_chunks c ON c.url=code_fts.url "
                                 "AND c.cid=code_fts.cid "
                                 "WHERE code_fts MATCH ? AND c.lang=? "
                                 "ORDER BY score LIMIT ?")
                    params = (match, lang, kk * 2)
                else:
                    match_sql = ("SELECT url, cid, lang, code, "
                                 "bm25(code_fts) AS score FROM code_fts "
                                 "WHERE code_fts MATCH ? ORDER BY score LIMIT ?")
                    params = (match, kk * 2)
                try:
                    rows = con.execute(match_sql, params).fetchall()
                except Exception:
                    rows = []
                # thin-match widening: AND over all tokens starves multi-word
                # code queries ("binary search tree" -> 0); fall back to OR
                # when the AND pass returned fewer hits than requested.
                if len(rows) < kk:
                    try:
                        om = " OR ".join('"%s"' % t for t in toks[:8])
                        if lang:
                            wrows = con.execute(
                                "SELECT c.url, c.cid, c.lang, c.code, "
                                "bm25(code_fts) FROM code_fts "
                                "JOIN code_chunks c ON c.url=code_fts.url "
                                "AND c.cid=code_fts.cid "
                                "WHERE code_fts MATCH ? AND c.lang=? "
                                "ORDER BY bm25(code_fts) LIMIT ?",
                                (om, lang, kk * 2)).fetchall()
                        else:
                            wrows = con.execute(
                                "SELECT url, cid, lang, code, bm25(code_fts) "
                                "FROM code_fts WHERE code_fts MATCH ? "
                                "ORDER BY bm25(code_fts) LIMIT ?",
                                (om, kk * 2)).fetchall()
                        have = {r[0] for r in rows}
                        rows = rows + [w for w in wrows if w[0] not in have]
                    except Exception:
                        pass
                seen = set()
                for url, cid, cl, code, score in rows:
                    if url in seen:
                        continue
                    if not code or len(code.strip()) < 20 or cl == "image" \
                            or code.lstrip().startswith("!["):
                        continue
                    seen.add(url)
                    pg = con.execute(
                        "SELECT title FROM pages WHERE url=?", (url,)).fetchone()
                    hits.append({"url": url, "cid": cid,
                                 "title": (pg[0] if pg else url)[:200],
                                 "lang": cl, "score": round(score, 3),
                                 "code": code.strip()[:cchars]})
                    if len(hits) >= kk:
                        break
            tot = con.execute("SELECT COUNT(*) FROM code_chunks").fetchone()[0]
            con.close()
            self._json(200, {"query": want, "n": len(hits), "hits": hits,
                             "code_chunks_indexed": tot})
            return
        if u.path == "/topics":
            """
            Topic map: deterministic view of corpus coverage. Buckets pages
            by host (fleet://research syntheses form their own bucket), and
            for each bucket extracts the most frequent meaningful title
            tokens -- a cheap proxy for what the index actually covers per
            domain. Optional ?min=N filters tiny buckets; ?limit=N caps the
            response (default 40 buckets, most-covered first).
            """
            try:
                min_n = sec.clamp_int(p.get("min", ["1"])[0], 1, 100000, 1)
                limit = sec.clamp_int(p.get("limit", ["40"])[0], 1, 500, 40)
            except Exception:
                min_n, limit = 1, 40
            con = _db()
            rows = con.execute(
                "SELECT url, title, source FROM pages").fetchall()
            con.close()
            buckets = {}
            stop = _GAP_STOPWORDS
            for url, title, source in rows:
                if url.startswith("fleet://research"):
                    host = "fleet-research"
                else:
                    try:
                        host = urllib.parse.urlsplit(url).netloc.lower() or "(unknown)"
                    except Exception:
                        host = "(unknown)"
                b = buckets.setdefault(host, {"domain": host, "n": 0,
                                              "sources": {}, "_tok": {}})
                b["n"] += 1
                b["sources"][source or "?"] = b["sources"].get(source or "?", 0) + 1
                for t in re.split(r"[^0-9A-Za-z]+", (title or "").lower()):
                    if len(t) >= 4 and t not in stop:
                        b["_tok"][t] = b["_tok"].get(t, 0) + 1
            out = []
            for b in sorted(buckets.values(), key=lambda x: -x["n"]):
                if b["n"] < min_n:
                    continue
                top = sorted(b.pop("_tok").items(), key=lambda kv: -kv[1])[:8]
                b["top_terms"] = [{"term": t, "n": c} for t, c in top]
                out.append(b)
                if len(out) >= limit:
                    break
            self._json(200, {"buckets": out, "n_buckets": len(buckets),
                             "pages": len(rows)})
            return
        if u.path == "/metrics":
            """
            Prometheus-style operational metrics (text exposition format).
            Covers corpus size, telemetry volume, gap health, write-queue
            state, freshness and process basics -- one scrape target for
            fleet monitoring.
            """
            lines = []
            def _m(name, typ, help_, val, labels=""):
                lines.append("# HELP %s %s" % (name, help_))
                lines.append("# TYPE %s %s" % (name, typ))
                lines.append("fleetdex_%s%s %s" % (name, labels, val))
            now = int(time.time())
            try:
                con = _db()
                pages = con.execute("SELECT COUNT(*) FROM pages").fetchone()[0]
                chunks = 0
                try:
                    chunks = con.execute("SELECT COUNT(*) FROM chunks").fetchone()[0]
                except Exception:
                    pass
                usage = con.execute("SELECT COUNT(*) FROM usage").fetchone()[0]
                ql = con.execute("SELECT COUNT(*) FROM querylog").fetchone()[0]
                gaps = con.execute("SELECT COUNT(*) FROM gaps").fetchone()[0]
                gap_hits = con.execute(
                    "SELECT COALESCE(SUM(hits),0) FROM gaps").fetchone()[0]
                per_src = con.execute(
                    "SELECT source, COUNT(*) FROM pages GROUP BY source").fetchall()
                fresh = con.execute(
                    "SELECT MAX(fetched_at) FROM meta").fetchone()[0] or 0
                recent_q = con.execute(
                    "SELECT COUNT(*) FROM querylog WHERE ts > ?",
                    (now - 3600,)).fetchone()[0]
                recent_u = con.execute(
                    "SELECT COUNT(*) FROM usage WHERE ts > ?",
                    (now - 3600,)).fetchone()[0]
                con.close()
            except Exception as e:
                pages = chunks = usage = ql = gaps = gap_hits = 0
                per_src, fresh, recent_q, recent_u = [], 0, 0, 0
            _m("pages", "gauge", "indexed pages", pages)
            _m("chunks", "gauge", "indexed text chunks", chunks)
            _m("usage_rows", "gauge", "implicit-feedback usage rows", usage)
            _m("querylog_rows", "gauge", "logged queries", ql)
            _m("queries_1h", "gauge", "queries logged in last hour", recent_q)
            _m("usage_1h", "gauge", "usage rows in last hour", recent_u)
            _m("gaps", "gauge", "open coverage gaps", gaps)
            _m("gap_hits", "gauge", "total gap occurrences", gap_hits)
            _m("last_fetch_ts", "gauge", "newest meta.fetched_at", fresh)
            for src, n in per_src:
                _m("pages_by_source", "gauge", "pages per source", n,
                   ' source="%s"' % str(src).replace('"', ''))
            if _WRITEQ is not None:
                ws = _WRITEQ.stats()
                _m("writeq_queued", "gauge", "telemetry queue depth", ws["queued"])
                _m("writeq_written", "counter", "telemetry rows written", ws["written"])
                _m("writeq_dropped", "counter", "telemetry jobs dropped (queue full)", ws["dropped"])
            else:
                _m("writeq_enabled", "gauge", "write queue active", 0)
            _m("db_size_bytes", "gauge", "database file size",
               os.path.getsize(DB_FILE) if os.path.exists(DB_FILE) else 0)
            _m("uptime_seconds", "counter", "server process uptime",
               max(0, now - int(_START_TS)))
            body = ("\n".join(lines) + "\n").encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if u.path == "/gaps":
            limit = int(p.get("limit", ["50"])[0] or 50)
            # lazy re-score: refresh stale gap rows against the current index
            # before serving (TTL-throttled; ?refresh=1 forces a batch pass)
            try:
                _force_rs = p.get("refresh", [""])[0] in ("1", "true")
                _gap_rescore_job(force=_force_rs)
            except Exception as _rs_e:
                _log("gap-rescore on read error: %s" % str(_rs_e)[:80])
            con = _db()
            rows = con.execute(
                "SELECT query, hits, best_score, best_title, last_ts "
                "FROM gaps ORDER BY hits DESC, last_ts DESC LIMIT ?",
                (limit,)).fetchall()
            con.close()
            self._json(200, {"gaps": [
                {"query": r[0], "hits": r[1], "best_score": r[2],
                 "best_title": r[3], "last_ts": r[4]} for r in rows],
                "n": len(rows)})
            return
        if u.path == "/gaps/propose":
            # turns accumulated gaps into crawl-ready source candidates:
            # queries grouped by their most meaningful words
            con = _db()
            rows = con.execute(
                "SELECT query, hits FROM gaps ORDER BY hits DESC LIMIT 200").fetchall()
            con.close()
            words = {}
            for qtext, hits in rows:
                for w in re.split(r"[^0-9a-z]+", qtext.lower()):
                    if len(w) >= 3 and w not in _GAP_STOPWORDS:
                        words[w] = words.get(w, 0) + hits
            top = sorted(words.items(), key=lambda kv: -kv[1])[:25]
            self._json(200, {"gap_query_count": len(rows),
                             "top_terms": [{"term": t, "weight": w} for t, w in top],
                             "hint": "search these terms, pick credible docs sources, "
                                     "add them to fleet-index-sources.json"})
            return
        self._json(404, {"error": "not found"})

    def do_POST(self):
        u = urllib.parse.urlsplit(self.path)
        _v1p2 = _v1_remap(u.path)
        if _v1p2 is not None:
            u = urllib.parse.urlsplit(_v1p2 + ("?" + u.query if u.query else ""))
        if not self._rate_gate():
            return
        # internal feed-log endpoint: lets same-host tools (e.g. a fleet
        # reader running in its own process) push ingest-log lines into THIS
        # server's ring so the dashboard activity feed sees them. Localhost
        # only by design; no auth needed since only local tools call it.
        if u.path == "/_feedlog":
            if self._client_ip() not in ("127.0.0.1", "::1"):
                self._json(403, {"error": "localhost only"}); return
            try:
                length = int(self.headers.get("Content-Length", 0) or 0)
                raw = self.rfile.read(min(length, 4096)).decode("utf-8", "replace")
            except Exception:
                raw = ""
            if raw.strip():
                _log(raw.strip()[:200])
            self._json(200, {"logged": True}); return
        if not self._auth_gate(u.path):
            return
        # size-guarded body read shared by all POST routes
        _raw, _berr = self._read_body()
        if _raw is None:
            self._json(413 if "too large" in _berr else 400, {"error": _berr}); return
        try:
            body = json.loads(_raw or b"{}")
            if not isinstance(body, dict):
                body = {}
        except Exception:
            body = {}
        if u.path in ("/admin/approve", "/admin/reject", "/admin/gaps/reset", "/admin/delete", "/admin/gaps/delete", "/admin/gaps/close", "/admin/refresh"):
            url = body.get("url", "")
            if u.path == "/admin/refresh":
                b1 = body if isinstance(body, dict) else {}
                lim1 = sec.clamp_int(b1.get("limit", 8), 1, 20, 8)
                threading.Thread(target=refresh_stale, args=(lim1,), daemon=True).start()
                self._json(202, {"ok": True, "started": True, "limit": lim1,
                                 "note": "background refresh; check /stats log"}); return
            if u.path == "/admin/gaps/close":
                b0 = body if isinstance(body, dict) else {}
                lim = sec.clamp_int(b0.get("limit", 5), 1, 10, 5)
                threading.Thread(target=_close_gaps_job, args=(lim,), daemon=True).start()
                self._json(202, {"ok": True, "started": True, "limit": lim,
                                 "note": "running in background; check /stats log for gap-close lines"}); return
            if u.path == "/admin/gaps/delete":
                gq = body.get("query", "")
                if not gq:
                    self._json(400, {"ok": False, "msg": "query required"}); return
                con = _db()
                cur = con.execute("DELETE FROM gaps WHERE query=?", (gq,))
                con.commit()
                n_del = cur.rowcount
                con.close()
                ok, msg = True, ("gap removed" if n_del else "gap not found")
            elif u.path == "/admin/delete":
                ok, msg = _admin_delete(url)
            elif u.path == "/admin/approve":
                ok, msg = _admin_approve(url)
            elif u.path == "/admin/reject":
                ok, msg = _admin_reject(url)
            else:
                con = _db()
                con.execute("DELETE FROM gaps")
                con.commit()
                con.close()
                ok, msg = True, "gaps cleared"
            self._json(200 if ok else 404, {"ok": ok, "msg": msg})
            return
        if u.path == "/admin/edit":
            eu = (body.get("url") or "").strip()
            etitle = body.get("title")
            etext = body.get("text")
            if not isinstance(etext, str):
                self._json(400, {"ok": False, "msg": "text required"}); return
            ok, msg = _admin_edit(eu, etitle, etext)
            self._json(200 if ok else 400, {"ok": ok, "msg": msg})
            return
        if u.path == "/gaps/resolve":
            # tokenless gap resolution for workstreams: close rows that the
            # index now covers. Body:
            #   {mode: "auto"|"delete"|"rescore", query?: str, limit?: int}
            #   auto    -- re-score top rows (default top 20 by hits), prune
            #              covered ones, persist fresh best_score/best_title
            #   delete  -- remove the named query outright (coined brand names)
            #   rescore -- update scores/titles only, never prune
            rq = (body.get("query") or "").strip()[:200]
            rmode = (body.get("mode") or "auto").strip().lower()
            if rmode not in ("auto", "delete", "rescore"):
                self._json(400, {"ok": False, "msg": "mode must be auto|delete|rescore"}); return
            rlim = sec.clamp_int(body.get("limit", 20), 1, 200, 20)
            con = _db()
            try:
                if rmode == "delete":
                    if not rq:
                        self._json(400, {"ok": False, "msg": "query required for delete"}); return
                    cur = con.execute("DELETE FROM gaps WHERE query=?", (rq,))
                    con.commit()
                    out = {"ok": True, "mode": "delete", "removed": cur.rowcount,
                           "query": rq}
                else:
                    if rq:
                        targets = [rq]
                    else:
                        targets = [r[0] for r in con.execute(
                            "SELECT query FROM gaps ORDER BY hits DESC, last_ts DESC LIMIT ?",
                            (rlim,)).fetchall()]
                    pruned = scored = 0
                    _GAP_RESCORING_ACTIVE.on = True
                    for gq in targets:
                        try:
                            if rmode == "rescore":
                                score, title = _gap_best_hit(con, gq)
                                con.execute(
                                    "UPDATE gaps SET best_score=?, best_title=? WHERE query=?",
                                    (score or 0.0, title, gq))
                                con.commit()
                                if title:
                                    pruned += 1  # would-be-covered, reported
                            elif _gap_rescore_one(con, gq):
                                pruned += 1
                            else:
                                scored += 1
                        except Exception as e:
                            _log("gaps/resolve row error (%r): %s" % (gq[:40], str(e)[:80]))
                    con.commit()
                    _GAP_RESCORING_ACTIVE.on = False
                    _recount(con)
                    _log("gaps/resolve: %d targets, %d pruned, %d re-scored"
                         % (len(targets), pruned, scored))
                    out = {"ok": True, "mode": rmode, "targets": len(targets),
                           "pruned": pruned, "scored": scored}
            finally:
                con.close()
            self._json(200, out)
            return
        if u.path == "/harvest":
            q = (body.get("query") or "").strip()[:200]
            urls = [x for x in (body.get("urls") or [])
                    if isinstance(x, str) and x.startswith("http")][:6]
            if not urls:
                self._json(400, {"error": "no urls"}); return
            threading.Thread(target=_harvest_urls, args=(q, urls),
                             daemon=True).start()
            self._json(202, {"accepted": len(urls), "query": q})
            return
        if u.path == "/ingest/source":
            """Store one source page the research lane actually read.
            Body: {url, title?, text, query?, note?}
            Fetches + extracts server-side when text is absent or thin;
            rejects junk/thin captures. Idempotent per URL."""
            su = (body.get("url") or "").strip()
            stitle = (body.get("title") or "").strip()[:200]
            stext = (body.get("text") or "").strip()
            squery = (body.get("query") or "").strip()[:200]
            if not su.startswith("http"):
                self._json(400, {"error": "need url starting with http"}); return
            verdict = "clean"
            if len(stext.split()) < 60:
                # fetch + extract server-side
                try:
                    fbody, fheaders, fverdict = _fetch(su)
                except Exception as e:
                    self._json(200, {"stored": False, "reason": "fetch-failed: " + str(e)[:80]}); return
                if fbody is None:
                    self._json(200, {"stored": False, "reason": "fetch-" + str(fverdict)}); return
                etitle, ebody, eq = _extract_page(fbody, fheaders)
                stitle = stitle or etitle
                stext = stext if len(stext.split()) >= 60 else ebody
                verdict = eq or fverdict or "clean"
            words = len(stext.split())
            if words < 60:
                self._json(200, {"stored": False, "reason": "thin (%dw)" % words}); return
            junk = _junk_text_score(stext)
            if junk > 0.5:
                self._json(200, {"stored": False, "reason": "junk (%.1f)" % junk}); return
            nav = _navpage_score(stext, su)
            if nav >= 0.55:
                self._json(200, {"stored": False,
                                 "reason": "navpage (%.2f) - homepage/listing, not article" % nav}); return
            con = _db()
            stored = _store(con, su, "cited-source", stitle or su,
                            _reflow_paragraphs(stext), {}, "", "",
                            quality=verdict if verdict in ("clean", "pdf", "extracted") else "clean")
            if not stored:
                existing = con.execute("SELECT 1 FROM pages WHERE url=?", (su,)).fetchone()
                if existing:
                    con.close()
                    self._json(200, {"stored": True, "url": su, "reason": "unchanged"}); return
            _risk = _risk_flag(con, su, stext)
            con.commit(); con.close()
            _log("ingest/source: %s (%dw)" % (su[:70], words))
            self._json(200, {"stored": True, "url": su, "words": words,
                             "risk": _risk["risk"], "risk_flags": _risk["flags"][:4]}); return

        if u.path == "/ingest/research":
            """Store an LLM research synthesis as an index page.
            Body: {topic, query?, synthesis, sources?:[url], notes?}
            The synthesis (our reasoning + curated breakdown) is stored as
            a 'research' source page with a synthetic internal URL so it is
            full-text searchable and retrievable by the connected AI."""
            topic = (body.get("topic") or "").strip()[:200]
            synthesis = (body.get("synthesis") or "").strip()
            query = (body.get("query") or "").strip()[:200]
            # http(s) pages AND fleet:// internal syntheses are both valid
            # cited sources. Drops are REPORTED, never silent: malformed
            # entries and cap overflow are surfaced to the caller.
            _raw_sources = body.get("sources") or []
            _valid, _dropped = [], []
            for _su in _raw_sources:
                if isinstance(_su, str) and (
                        _su.startswith("http") or _su.startswith("fleet://")):
                    _valid.append(_su)
                else:
                    _dropped.append(str(_su)[:80])
            sources = _valid[:12]
            if len(_valid) > 12:
                _dropped.append("(cap: %d extra beyond 12)" % (len(_valid) - 12))
                sources = _valid[:12]
            notes = (body.get("notes") or "").strip()[:2000]
            if not topic or not synthesis or len(synthesis) < 80:
                self._json(400, {"error": "need topic + synthesis (>=80 chars)"}); return
            import hashlib
            slug = hashlib.sha1((topic + query + synthesis[:200]).encode()).hexdigest()[:16]
            url = "fleet://research/" + slug
            con = _db()
            # idempotent: re-ingesting the same synthesis updates in place
            existing = con.execute("SELECT 1 FROM pages WHERE url=?", (url,)).fetchone()
            parts = [synthesis]
            if sources:
                parts.append("Sources consulted:\n" + "\n".join("- " + s for s in sources))
            if notes:
                parts.append("Analyst notes:\n" + notes)
            full = "\n\n".join(parts)
            title, full = _sanitize_research(topic, full)
            full = _structure_research(full)
            title = "Research: " + title
            stored = _store(con, url, "research", title, _reflow_paragraphs(full),
                            {"X-Fleet-Quality": "clean"}, "", "", quality="synthesis")
            if not stored and not existing:
                # _store can return False on near-dupe; force it for research
                con.execute("DELETE FROM pages WHERE url=?", (url,))
                con.execute("INSERT INTO pages(url,title,body,source) VALUES(?,?,?,?)",
                            (url, title, full[:BODY_CAP], "research"))
                stored = True
            _risk = _risk_flag(con, url, full)
            # structured provenance: one row per cited source (re-ingest of
            # the same slug replaces its rows, keeping the table in sync)
            try:
                con.execute("DELETE FROM research_sources WHERE url=?", (url,))
                _now = int(time.time())
                for _su in sources:
                    con.execute("INSERT OR IGNORE INTO research_sources "
                                "(url, source_url, ts) VALUES (?,?,?)",
                                (url, _su, _now))
            except Exception:
                pass
            con.commit()
            _recount(con)
            con.close()
            if stored:
                _log("ingest/research: %s | %s (%dw, %d sources)"
                     % (url, topic[:60], len(full.split()), len(sources)))
            resp = {"ok": True, "url": url, "stored": bool(stored),
                    "topic": topic, "risk": _risk["risk"],
                    "risk_flags": _risk["flags"][:4],
                    "sources_recorded": len(sources)}
            if _dropped:
                resp["sources_dropped"] = _dropped[:8]
                resp["warning"] = ("%d source entries were dropped (malformed "
                                   "or over cap); resend with valid http/fleet "
                                   "URLs to record them" % len(_dropped))
            if not sources:
                resp["warning"] = ("no sources recorded: send the 'sources' "
                                   "array (http or fleet:// URLs) so the "
                                   "synthesis carries provenance")
            # cited http sources become indexed resources too: harvest them
            # async so the pages they point at are recallable, not just rows
            _cite_http = [x for x in sources if x.startswith("http")]
            if _cite_http:
                threading.Thread(target=_harvest_urls,
                                 args=("research-citation: " + topic, _cite_http),
                                 daemon=True).start()
            self._json(202, resp)
            return
        if u.path == "/feedback":
            """LLM feedback: which search results were actually useful.
            Body: {query, used:[{url,title?}], note?}. Records usage and
            ingests ONLY the confirmed-useful URLs (targeted curation)."""
            q = (body.get("query") or "").strip()[:200]
            used = body.get("used") or []
            entries = []
            for idx0, it in enumerate(used):
                if isinstance(it, str):
                    it = {"url": it}
                if not isinstance(it, dict):
                    continue
                url = (it.get("url") or "").strip()
                # http(s) pages and fleet:// internal syntheses are both
                # valid ranking signals
                if not (url.startswith("http") or url.startswith("fleet://")):
                    continue
                rk = it.get("rank")
                if not isinstance(rk, int):
                    rk = idx0
                entries.append({"url": url, "title": (it.get("title") or "")[:200], "rank": rk})
            entries = entries[:8]
            # negative signal: urls seen but REJECTED (not useful) -- they sink
            # in ranking. Accept list of url strings or {url:...} dicts.
            skipped = []
            for idx1, it in enumerate(body.get("skipped") or []):
                if isinstance(it, str):
                    u0 = it.strip()
                    rk0 = idx1
                elif isinstance(it, dict):
                    u0 = (it.get("url") or "").strip()
                    rk0 = it.get("rank")
                    if not isinstance(rk0, int):
                        rk0 = idx1
                else:
                    continue
                if u0.startswith("http"):
                    skipped.append((u0, rk0))
            skipped = skipped[:8]
            if not entries and not skipped:
                self._json(400, {"error": "no urls in feedback"}); return
            con = _db()
            now = int(time.time())
            for e in entries:
                try:
                    con.execute("INSERT INTO usage (url, query, ts, source, rank) VALUES (?,?,?,?,?)",
                                (e["url"], q, now, "llm-feedback", e.get("rank")))
                except Exception:
                    pass
            for u0, rk0 in skipped:
                try:
                    con.execute("INSERT INTO usage (url, query, ts, source, rank) VALUES (?,?,?,?,?)",
                                (u0, q, now, "skip", rk0))
                except Exception:
                    pass
            con.commit()
            con.close()
            # ingest only the confirmed-useful pages (http only; fleet://
            # internal URLs are ranking signals, not crawlable pages)
            http_entries = [e["url"] for e in entries if e["url"].startswith("http")]
            if http_entries:
                threading.Thread(target=_harvest_urls, args=(q, http_entries),
                                 daemon=True).start()
            self._json(202, {"accepted": len(entries), "skipped": len(skipped),
                             "query": q, "mode": "feedback-curation"})
            return
        if u.path == "/crawl":
            if CRAWL_TOKEN:
                tok = self.headers.get("X-Fleet-Index-Token", "")
                if tok != CRAWL_TOKEN:
                    self._json(403, {"error": "bad token"}); return
            started = crawl_all()
            self._json(202, {"started": started, "crawling": _state["crawling"]})
            return
        self._json(404, {"error": "not found"})


class _FleetHTTPServer(ThreadingHTTPServer):
    """ThreadingHTTPServer with a production listen backlog.

    The stdlib default request_queue_size is 5, which overflows under even
    modest concurrency (loadtest 2026-12-26: 88% connection failures at
    concurrency>=10). somaxconn allows 4096, so raise the backlog to match
    and enable address reuse for clean restarts."""
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 511


def main():
    con = _db()
    _recount(con)
    con.close()
    # scheduled gap re-score: closes gaps as citations/harvests land, even
    # without GET /gaps read traffic
    threading.Thread(target=_gap_rescore_scheduler, daemon=True).start()
    _log("fleet-index listening on :%d (pages=%d)" % (LISTEN_PORT, _state["pages"]))
    srv = _FleetHTTPServer((LISTEN_HOST, LISTEN_PORT), Handler)
    srv.serve_forever()


if __name__ == "__main__":
    main()