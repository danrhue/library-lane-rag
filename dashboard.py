#!/usr/bin/env python3
"""Fleet Console — unified admin dashboard (full rewrite, 2027-style).

Two real pages sharing one admin shell:
  /          Fleet Search  — node health, tier grades, engines, activity
  /fleetdex  Fleetdex      — private curated index: search, absorbed pages,
                             proposals, gaps, KPIs

Design direction (from fleet web research, 2027 trends):
  - cognitive-load first: KPIs up top, progressive disclosure everywhere
  - screen density for analytical sessions, WCAG 2.2 contrast
  - one accent, near-black surfaces, elevation via surface color
  - conversational search bar as the primary interaction on both pages

Runs as a systemd service. Read-only against the stack.
"""
import json, os, re, time, urllib.parse, urllib.request, html, socket
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# Nodes to poll for /tiers + /engines, as [(name, ip), ...] pairs.
# Configure via DASH_NODES JSON: [["name", "ip"], ...].
try:
    NODES = [(str(n), str(ip)) for (n, ip) in json.loads(os.environ.get("DASH_NODES", "[]"))]
except Exception:
    NODES = []
AGG_PORT = int(os.environ.get("DASH_AGG_PORT", "8890"))
LISTEN_HOST = os.environ.get("DASH_BIND", "0.0.0.0")
LISTEN_PORT = int(os.environ.get("DASH_PORT", "8899"))
REFRESH_MS = int(os.environ.get("DASH_REFRESH_MS", "5000"))
FETCH_TIMEOUT = 4
FLEETDEX = os.environ.get("DASH_FLEETDEX", "http://127.0.0.1:8895")
PROMPTLOG = "http://127.0.0.1:8892"

STATE = {"ts": 0, "nodes": {}, "error": ""}


def _get(url, timeout=FETCH_TIMEOUT):
    req = urllib.request.Request(url, headers={"User-Agent": "fleet-dashboard/2.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8", "replace"))


def collect(apage=1):
    nodes = {}
    for name, ip in NODES:
        entry = {"reachable": False, "tiers": None, "engines": None,
                 "error": "", "ip": ip}
        try:
            entry["tiers"] = _get("http://%s:%d/tiers" % (ip, AGG_PORT), timeout=FETCH_TIMEOUT)
            entry["engines"] = _get("http://%s:%d/engines" % (ip, AGG_PORT), timeout=FETCH_TIMEOUT)
            entry["reachable"] = True
        except Exception as e:
            entry["error"] = str(e)[:100]
        nodes[name] = entry

    # ingest events: the index server logs every successful write; surface
    # them in the activity feed too so no source addition is invisible.
    # Defensive typing: malformed log entries must never break the feed.
    ingest_evs = []
    try:
        st = _get(FLEETDEX + "/stats", timeout=12)  # stats can be slow under load
        _log = st.get("log") if isinstance(st, dict) else None
        if not isinstance(_log, list):
            _log = []
        for entry in _log[-200:]:
            if not isinstance(entry, dict):
                continue
            msg = entry.get("msg", "")
            if not isinstance(msg, str):
                continue
            if msg.startswith(("ingest/source:", "ingest/research:",
                               "ingest/harvest:", "ingest/read:", "harvest:")):
                kind, rest = msg.split(":", 1)
                rest = rest.strip()
                # research lines lead with the stored url then " | topic (stats)"
                if " | " in rest:
                    qval, note = rest.split(" | ", 1)
                    qval, note = qval.strip(), note.strip()
                else:
                    # url/topic first token, then any parenthesised stats suffix
                    _m = re.match(r"^(\S+?)\s*\((?:cached,\s*)?\d+w.*\)$", rest)
                    try:
                        if _m:
                            qval, note = _m.group(1), rest[_m.end():].strip()
                        else:
                            qval, note = rest, ""
                    except Exception:
                        qval, note = rest, ""
                ingest_evs.append({"ts": entry.get("ts", 0), "tier": "ingest",
                                   "q": qval[:200], "n": 0,
                                   "node": "index", "ingest_kind": kind,
                                   "read_note": note})
    except Exception:
        pass

    # fleet-wide activity feed: pull the requested page of /events from EVERY
    # reachable node so the console shows all nodes' searches, not just one.
    feed = []
    feed_total = 0
    feed_pages = 1
    for name, entry in nodes.items():
        if not entry.get("reachable"):
            continue
        try:
            pd = _get("http://%s:%d/events?page=%d" % (entry.get("ip", ""), AGG_PORT, apage),
                      timeout=FETCH_TIMEOUT + 2)
            for ev in (pd.get("events") or []):
                if not isinstance(ev, dict):
                    continue
                ev = dict(ev)
                ev.setdefault("node", name)
                ev["_src_node"] = name
                feed.append(ev)
            feed_total += int(pd.get("total") or 0)
            feed_pages = max(feed_pages, int(pd.get("pages") or 1))
        except Exception:
            pass
    # de-dupe ingest entries (the log repeats across polls)
    _seen = set()
    _uniq = []
    for e in ingest_evs:
        k = (e["ts"], e["q"])
        if k not in _seen:
            _seen.add(k)
            _uniq.append(e)
    feed.extend(_uniq)
    feed.sort(key=lambda e: e.get("ts", 0), reverse=True)
    STATE["events_feed"] = feed
    STATE["events_feed_page"] = apage
    STATE["events_feed_total"] = feed_total
    STATE["events_feed_pages"] = feed_pages
    try:
        STATE["fleetdex"] = _get(FLEETDEX + "/stats", timeout=FETCH_TIMEOUT)
    except Exception:
        STATE["fleetdex"] = None
    STATE["nodes"] = nodes
    STATE["ts"] = time.time()
    return STATE


def _grade_class(grade):
    if not grade or grade == "F": return "bad"
    if grade.startswith("#"):
        try:
            n = int(grade[1:])
            if n <= 2: return "good"
            if n <= 4: return "warn"
            return "bad"
        except Exception:
            return "warn"
    if grade.startswith("A"): return "good"
    if grade.startswith("B"): return "good"
    if grade.startswith("C"): return "warn"
    return "bad"


def _letter_grade_local(score):
    if score is None: return None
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


CSS = """
:root{--bg:#0b0f14;--card:#131a22;--card2:#1a232e;--border:#263039;--fg:#e2e8f0;--mut:#8494a7;
--good:#3fb950;--warn:#d29922;--bad:#f85149;--accent:#58a6ff;--accent2:#7dd3fc}
*{box-sizing:border-box}
body{background:var(--bg);color:var(--fg);font:15px/1.55 -apple-system,'Segoe UI',Roboto,sans-serif;margin:0}
a{color:var(--accent);text-decoration:none} a:hover{text-decoration:underline}
h1{font-size:20px;margin:0;font-weight:800;letter-spacing:.2px}
h2{font-size:12px;text-transform:uppercase;letter-spacing:.1em;color:var(--mut);margin:0 0 12px;font-weight:700}
.muted{color:var(--mut)}
.shell{display:flex;min-height:100vh}
.sidebar{width:220px;flex:0 0 220px;background:var(--card);border-right:1px solid var(--border);
padding:16px 12px;display:flex;flex-direction:column;gap:4px;position:sticky;top:0;height:100vh}
.brand{display:flex;align-items:center;gap:10px;padding:4px 8px 16px;border-bottom:1px solid var(--border);margin-bottom:12px}
.brand .mark{width:34px;height:34px;border-radius:9px;flex:0 0 auto;display:flex;align-items:center;justify-content:center;
background:linear-gradient(135deg,rgba(88,166,255,.3),rgba(125,211,252,.08));border:1px solid var(--accent);font-size:16px}
.brand .bt{display:flex;flex-direction:column;line-height:1.25}
.brand .bt b{font-size:14.5px}
.brand .bt span{font-size:10.5px;color:var(--mut)}
.navlabel{font-size:10px;text-transform:uppercase;letter-spacing:.14em;color:var(--mut);padding:12px 8px 4px}
.navitem{display:flex;align-items:center;gap:10px;padding:9px 12px;border-radius:8px;border:1px solid transparent;
color:var(--mut);font-size:14px;font-weight:600;cursor:pointer;background:none;text-align:left;width:100%}
.navitem:hover{color:var(--fg);background:rgba(88,166,255,.07);text-decoration:none}
.navitem.on{color:var(--fg);background:linear-gradient(135deg,rgba(88,166,255,.16),rgba(88,166,255,.03));border-color:var(--accent)}
.navitem:focus-visible{outline:2px solid var(--accent);outline-offset:2px}
.sidebar .foot{margin-top:auto;padding:10px 8px;font-size:11px;color:var(--mut);border-top:1px solid var(--border)}
.main{flex:1;min-width:0;padding:20px 24px;max-width:1500px}
.topbar{display:flex;align-items:center;gap:10px;flex-wrap:wrap;margin-bottom:18px}
.topbar h1{margin-right:auto}
.chip{display:inline-flex;align-items:center;gap:6px;background:var(--card);border:1px solid var(--border);
border-radius:20px;padding:3px 12px;font-size:12px;color:var(--mut)}
.chip b{color:var(--fg);font-weight:600}
.livedot{width:7px;height:7px;border-radius:50%;background:var(--good);display:inline-block;animation:pulse 2s infinite}
@keyframes pulse{0%,100%{opacity:1}50%{opacity:.35}}
.card{background:var(--card);border:1px solid var(--border);border-radius:10px;padding:16px 18px;margin-bottom:14px}
.card h2{display:flex;align-items:center;gap:8px}
.kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:12px;margin-bottom:14px}
.kpi{background:var(--card);border:1px solid var(--border);border-radius:10px;padding:14px 16px}
.kpi .kv{font-size:24px;font-weight:800;line-height:1.1}
.kpi .kl{font-size:11px;color:var(--mut);text-transform:uppercase;letter-spacing:.08em;margin-top:3px}
.kpi .kv.good{color:var(--good)} .kpi .kv.warn{color:var(--warn)} .kpi .kv.bad{color:var(--bad)}
.pill{display:inline-flex;align-items:center;gap:5px;background:var(--card2);border:1px solid var(--border);
border-radius:20px;padding:1px 9px;font-size:11.5px;color:var(--mut)}
.pill.warn{color:var(--warn);border-color:rgba(210,153,34,.4)}
.pill.research{color:var(--accent2);border-color:rgba(125,211,252,.4)}
.grade{display:inline-block;border-radius:5px;padding:0 7px;font-size:11.5px;font-weight:700;border:1px solid var(--border)}
.grade.good{color:var(--good);border-color:rgba(63,185,80,.4)}
.grade.warn{color:var(--warn);border-color:rgba(210,153,34,.4)}
.grade.bad{color:var(--bad);border-color:rgba(248,81,73,.4)}
.srplist{display:flex;flex-direction:column;gap:2px;padding:4px 0}
.srp{position:relative;padding:14px 16px 13px;border:1px solid transparent;border-radius:12px;background:var(--card);margin-bottom:8px;transition:transform .15s ease,border-color .15s ease,box-shadow .15s ease;opacity:0;transform:translateY(6px);animation:srpIn .3s ease forwards}
@keyframes srpIn{to{opacity:1;transform:translateY(0)}}
.srp:hover{transform:translateY(-2px);border-color:var(--border);box-shadow:0 6px 18px rgba(0,0,0,.35)}
.srp.best{border-color:rgba(88,166,255,.45);background:linear-gradient(135deg,rgba(88,166,255,.09),rgba(88,166,255,.02))}
.srp.best .srp-title{text-shadow:0 0 18px rgba(88,166,255,.25)}
.srp::after{content:"";position:absolute;inset:0;border-radius:12px;pointer-events:none;opacity:0;transition:opacity .2s;background:radial-gradient(600px circle at var(--mx,50%) var(--my,50%),rgba(88,166,255,.06),transparent 40%)}
.srp:hover::after{opacity:1}
.srp .srp-head{display:flex;align-items:center;gap:8px;margin-bottom:6px}
.srp .srp-fav{width:18px;height:18px;border-radius:5px;background:var(--card2);border:1px solid var(--border);flex:0 0 18px}
.srp .srp-site{font-size:12px;color:var(--mut);font-weight:600;letter-spacing:.2px}
.srp .srp-rank{margin-left:auto;font-size:10.5px;color:var(--mut);background:var(--card2);border:1px solid var(--border);border-radius:20px;padding:1px 9px;white-space:nowrap}
.srp.best .srp-rank{color:var(--accent);border-color:rgba(88,166,255,.4)}
.srp .srp-title{display:-webkit-box;-webkit-line-clamp:3;-webkit-box-orient:vertical;overflow:hidden;font-size:20px;font-weight:600;line-height:1.3;color:var(--accent);cursor:pointer;margin:0 0 5px;letter-spacing:-.015em}
.srp .srp-title:hover{text-decoration:underline}
.srp .srp-url{font-size:11px;color:var(--mut);word-break:break-all;line-height:1.4;margin-bottom:7px}
.srp .srp-url a{color:var(--mut)}
.srp .srp-url a:hover{color:var(--accent)}
.srp .srp-desc{font-size:20px;color:var(--fg);opacity:.88;line-height:1.4;display:-webkit-box;-webkit-line-clamp:3;-webkit-box-orient:vertical;overflow:hidden;letter-spacing:-.015em}
.srp .srp-foot{display:flex;gap:8px;align-items:center;margin-top:9px;flex-wrap:wrap}
.srp .srp-badge{background:var(--card2);border:1px solid var(--border);border-radius:20px;padding:2px 11px;font-size:11px;color:var(--mut)}
.srp .srp-local{color:var(--good);border-color:rgba(63,185,80,.35)}
.srp .srp-bar{flex:1;height:3px;border-radius:2px;background:var(--card2);overflow:hidden;min-width:60px;max-width:140px}
.srp .srp-bar i{display:block;height:100%;border-radius:2px;background:linear-gradient(90deg,var(--accent),var(--accent2))}
.srp-meta-row{display:flex;align-items:baseline;gap:10px;margin:2px 0 10px}
.srp-meta-row .srp-count{font-size:12px;color:var(--mut)}
.srp-meta-row .srp-q{font-size:12px;color:var(--mut)}
.srp-meta-row .srp-q b{color:var(--fg)}
.srp-ia{border:1px solid rgba(88,166,255,.35);border-radius:12px;padding:14px 16px;margin-bottom:12px;background:linear-gradient(135deg,rgba(88,166,255,.07),rgba(163,113,247,.05))}
.srp-ia .srp-ia-head{display:flex;align-items:center;gap:8px;margin-bottom:6px}
.srp-ia .srp-ia-tag{font-size:10px;font-weight:700;letter-spacing:.8px;text-transform:uppercase;color:var(--accent);border:1px solid rgba(88,166,255,.4);border-radius:20px;padding:1px 8px}
.srp-ia .srp-ia-src{font-size:11px;color:var(--mut)}
.srp-ia .srp-ia-body{font-size:18px;line-height:1.5;color:var(--fg);opacity:.92;display:-webkit-box;-webkit-line-clamp:4;-webkit-box-orient:vertical;overflow:hidden}
.srp-ia .srp-ia-cite{display:inline-block;margin-top:8px;font-size:11.5px;color:var(--accent);cursor:pointer}
.srp-ia .srp-ia-cite:hover{text-decoration:underline}
#plist tr td{padding:10px 8px;vertical-align:top}
#plist tr:hover td{background:rgba(88,166,255,.04)}
#plist a{font-size:16px;font-weight:600;color:var(--accent);cursor:pointer}
#plist td small.muted{font-size:11.5px}
#plist .pl-orighref{font-size:11.5px;color:var(--mut);word-break:break-all;text-decoration:none}
#plist .pl-orighref:hover{color:var(--accent);text-decoration:underline}
#plist .pl-meta{display:inline-block;margin-top:2px}
#plist td small.muted a{font-size:11.5px;font-weight:400;color:var(--mut)}
#plist .pl-desc{font-size:16px;color:var(--fg);opacity:.85;line-height:1.45;margin-top:4px;display:-webkit-box;-webkit-line-clamp:3;-webkit-box-orient:vertical;overflow:hidden}
.searchbar{display:flex;gap:8px;align-items:center;margin-bottom:14px}
.searchbar input{flex:1;background:var(--card);border:1px solid var(--border);border-radius:9px;
color:var(--fg);font:inherit;padding:11px 14px}
.searchbar input:focus{outline:none;border-color:var(--accent)}
.searchbar button{background:linear-gradient(135deg,rgba(88,166,255,.25),rgba(88,166,255,.1));
border:1px solid var(--accent);color:var(--fg);border-radius:9px;padding:11px 18px;font:inherit;font-weight:700;cursor:pointer}
.searchbar button:hover{border-color:var(--fg)}
button:focus-visible,input:focus-visible,a:focus-visible{outline:2px solid var(--accent);outline-offset:2px}
table{border-collapse:collapse;width:100%;font-size:13.5px}
td,th{padding:6px 8px;border-bottom:1px solid var(--border);text-align:left;vertical-align:top}
th{color:var(--mut);font-weight:600;font-size:11px;text-transform:uppercase;letter-spacing:.06em}
tr:hover td{background:rgba(88,166,255,.04)}
td.num{text-align:right;font-variant-numeric:tabular-nums}
.dot{width:9px;height:9px;border-radius:50%;display:inline-block}
.dot.up{background:var(--good)}.dot.down{background:var(--bad)}
.tier-name{font-weight:600}
.bar{display:inline-block;height:11px;border-radius:5px;background:var(--border);width:110px;vertical-align:middle;overflow:hidden}
.bar>i{display:block;height:100%;border-radius:4px}
.bar>i.good{background:var(--good)}.bar>i.warn{background:var(--warn)}.bar>i.bad{background:var(--bad)}
.pct{font-size:12.5px;color:var(--mut);margin-left:6px}
.ev{padding:7px 0;border-bottom:1px solid var(--border)}
.ev .q{color:var(--accent);font-weight:600}
.ev .q:hover{text-decoration:underline}
.ev .meta{color:var(--mut);font-size:12.5px}
.ev.fail .q{color:var(--bad)}
.ev.research .q{color:var(--accent2)}
.copyq{background:var(--card2);border:1px solid var(--border);border-radius:6px;color:var(--fg);cursor:pointer;font-size:13px;padding:2px 8px;margin-left:8px;vertical-align:middle;line-height:1.4}
.copyq:hover{border-color:var(--accent)}
.copyq.copied{border-color:var(--good);color:var(--good)}
.evprev{display:none;margin:6px 0 2px 0;padding:8px 10px;background:var(--card2);border:1px solid var(--border);border-radius:8px}
.evprev.open{display:block}
.evp-hdr{font-size:11.5px;color:var(--mut);text-transform:uppercase;letter-spacing:.4px;padding:2px 0 6px;border-bottom:1px solid var(--border);margin-bottom:6px}
.evprev{max-height:420px;overflow-y:auto}
.evprev .evp-item{padding:5px 0;border-bottom:1px dashed var(--border)}
.evprev .evp-item:last-child{border-bottom:none}
.evprev .evp-title{font-size:13px;font-weight:600;color:var(--accent);text-decoration:none}
.evprev .evp-title:hover{text-decoration:underline}
.evprev .evp-url{font-size:11px;color:var(--mut);word-break:break-all}
.evprev .evp-snip{font-size:12px;color:var(--fg);opacity:.85;line-height:1.45;margin-top:2px}
.evtoggle{background:var(--card2);border:1px solid var(--border);border-radius:6px;color:var(--mut);cursor:pointer;font-size:12px;padding:2px 8px;margin-left:8px;vertical-align:middle}
.evtoggle:hover{border-color:var(--accent);color:var(--accent)}
.ev .qused{font-size:11.5px;color:var(--warn);font-style:italic}
.enggrid{display:grid;grid-template-columns:repeat(auto-fill,minmax(190px,1fr));gap:10px}
.eng{background:var(--card2);border:1px solid var(--border);border-radius:8px;padding:10px 12px;font-size:13px}
.eng .nm{font-weight:700;margin-bottom:6px;font-size:13.5px}
.err{color:var(--bad);font-size:14px}
*{scrollbar-width:thin;scrollbar-color:#39424e var(--card)}
::-webkit-scrollbar{width:10px;height:10px}
::-webkit-scrollbar-track{background:var(--card);border-radius:5px}
::-webkit-scrollbar-thumb{background:#39424e;border-radius:5px;border:2px solid var(--card)}
.grid2{display:grid;grid-template-columns:1fr 1fr;gap:14px;align-items:start}
.grid32{display:grid;grid-template-columns:1fr;gap:14px;align-items:start}
.fxtabs{display:flex;gap:6px;margin-bottom:12px;flex-wrap:wrap}
.fxtab{cursor:pointer;background:var(--card2);border:1px solid var(--border);color:var(--mut);
border-radius:8px;padding:6px 14px;font-size:12.5px;font-weight:600;letter-spacing:.4px}
.fxtab.on{border-color:var(--accent);color:var(--accent);background:rgba(88,166,255,.08)}
.fxpanel{display:none}
.fxpanel.on{display:block}
.fxstatgrid{display:grid;grid-template-columns:repeat(auto-fit,minmax(130px,1fr));gap:10px;margin-bottom:14px}
.fxstat{background:var(--card2);border:1px solid var(--border);border-radius:10px;padding:10px 12px}
.fxstat .v{font-size:20px;font-weight:700;font-variant-numeric:tabular-nums}
.fxstat .l{font-size:11px;color:var(--mut);text-transform:uppercase;letter-spacing:.5px;margin-top:2px}
.fxrow{padding:6px 0;border-bottom:1px solid var(--border);font-size:12.5px;display:flex;
justify-content:space-between;gap:10px;align-items:baseline}
.fxrow a{color:var(--accent);text-decoration:none;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.fxrow .ct{color:var(--mut);white-space:nowrap;font-variant-numeric:tabular-nums}
@media(max-width:1100px){.grid2,.grid32{grid-template-columns:1fr}}
@media(max-width:860px){.shell{flex-direction:column}
.sidebar{width:100%;flex:none;height:auto;position:static;flex-direction:row;align-items:center;flex-wrap:wrap}
.sidebar .foot{display:none}.main{padding:12px}}
"""

JS_COMMON = """
function fxesc(s){ return String(s==null?'':s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;'); }
  // fxReflowCode: harvest-time extraction sometimes double-spaces code (a blank
  // line injected between every source line), which renders as a tall panel of
  // empty rows with the real code scattered at the edges. Blank lines carry no
  // meaning in code (python/bash ignore them), so collapsing them recovers clean,
  // readable code instead of an empty box. We only drop blank lines and trailing
  // whitespace -- never content -- so this is lossless for the reader. If a block
  // is genuinely empty (no non-blank content), we leave a minimal placeholder.
  function fxReflowCode(codeStr){
    var lines = String(codeStr==null?'':codeStr).split(String.fromCharCode(10));
    var out = [];
    for(var i=0;i<lines.length;i++){
      var s = lines[i].replace(/\s+$/,'');   // strip trailing whitespace, keep indent
      if(s === '') continue;                  // drop blank lines (harvest artifact)
      out.push(s);
    }
    return out.join(String.fromCharCode(10));
  }
  function fxRenderText(txt){
    // Render stored text into readable blocks: fenced ``` code panels,
    // pipe tables, headings, lists, figure blocks, definition lines;
    // everything else becomes paragraphs (newlines -> <br>).
    var NL = String.fromCharCode(10);
    var parts = String(txt==null?'':txt).split(NL);
    var out = [], i = 0, buf = [];
    function flush(){
      if(buf.length){
        out.push('<p style="margin:0 0 1em 0">' + fxesc(buf.join(NL)).split(NL).join('<br>') + '</p>');
        buf = [];
      }
    }
    function isTableLine(s){ return /^\\s*\\|.*\\|\\s*$/.test(s); }
    function splitCells(s){
      var t = s.trim().replace(/^\\||\\|$/g, '');
      return t.split('|').map(function(c){ return c.trim(); });
    }
    while(i < parts.length){
      var ln = parts[i];
      var trimmed = ln.replace(/^\\s+|\\s+$/g, '');
      // fenced block (code or image)
      if(trimmed.indexOf('```') === 0){
        flush();
        var lang = trimmed.slice(3).replace(/\\s/g, '') || '';
        var code = [];
        i++;
        while(i < parts.length && parts[i].replace(/\\s/g, '') !== '```'){ code.push(parts[i]); i++; }
        i++; // skip closing fence
        if(lang === 'image'){
          // figure block: ![alt](src) then optional "Figure: caption"
          var md = code.join(NL);
          var img = md.match(/!\\[([^\\]]*)\\]\\(([^)]+)\\)/);
          var cap = md.match(/Figure:\\s*(.+)/);
          var fig = '<div class="fxfig">';
          if(img){
            var srcUrl = fxesc(img[2]);
            var isData = srcUrl.indexOf('data:') === 0;
            fig += isData
              ? '<img alt="' + fxesc(img[1]) + '" src="' + srcUrl + '" loading="lazy">'
              : '<a href="' + srcUrl + '" target="_blank" rel="noopener">'
                + '<img alt="' + fxesc(img[1]) + '" src="' + srcUrl + '" loading="lazy" '
                + 'onerror="fxFigFail(this)"></a>';
          }
          if(cap){ fig += '<div class="fxfig-cap">' + fxesc(cap[1]) + '</div>'; }
          fig += '</div>';
          out.push(fig);
          continue;
        }
        var langBadge = lang ? '<span class="fxcode-lang">' + fxesc(lang) + '</span>' : '';
        var codeText = fxReflowCode(code.join(NL));
        if(codeText === ''){
          // genuinely empty block: small dashed placeholder, not a tall void
          out.push('<div class="fxfignone">[empty code block &mdash; source content could not be recovered]</div>');
        } else {
          out.push('<div class="fxcode">' + langBadge
                 + '<pre><code>' + fxesc(codeText) + '</code></pre></div>');
        }
        continue;
      }
      // pipe table: header row + separator row + body rows
      if(isTableLine(ln) && i + 1 < parts.length && /^\\s*\\|[\\s:|-]+\\|\\s*$/.test(parts[i+1])){
        flush();
        var head = splitCells(ln);
        i += 2; // skip header + separator
        var body = [];
        while(i < parts.length && isTableLine(parts[i])){ body.push(splitCells(parts[i])); i++; }
        var tb = '<div class="fxtablewrap"><table class="fxtable"><thead><tr>';
        head.forEach(function(c){ tb += '<th>' + fxesc(c) + '</th>'; });
        tb += '</tr></thead><tbody>';
        body.forEach(function(row){
          tb += '<tr>';
          for(var c = 0; c < head.length; c++){ tb += '<td>' + fxesc(row[c]||'') + '</td>'; }
          tb += '</tr>';
        });
        tb += '</tbody></table></div>';
        out.push(tb);
        continue;
      }
      // heading: # .. ######
      var hm = trimmed.match(/^(#{1,6})\\s+(.*)$/);
      if(hm){
        flush();
        var lvl = Math.min(hm[1].length + 2, 6);
        out.push('<h' + lvl + ' class="fxhead fxhead-' + lvl + '">' + fxesc(hm[2]) + '</h' + lvl + '>');
        i++;
        continue;
      }
      // list item: -, *, or N.  (indent = nesting)
      var lm = ln.match(/^(\\s*)([-*]|\\d+\\.)\\s+(.*)$/);
      if(lm){
        // gather a contiguous run of list lines
        flush();
        var items = [];
        while(i < parts.length){
          var m2 = parts[i].match(/^(\\s*)([-*]|\\d+\\.)\\s+(.*)$/);
          if(!m2) break;
          items.push({ind: Math.floor(m2[1].replace(/\t/g,'  ').length / 2),
                      ordered: /\\d/.test(m2[2]), text: m2[3]});
          i++;
        }
        out.push(fxRenderList(items));
        continue;
      }
      // definition line: **term** -- def   (or **term** - def)
      var dm = trimmed.match(/^\\*\\*(.+?)\\*\\*\\s*--?\\s*(.+)$/);
      if(dm){
        flush();
        out.push('<div class="fxdef"><span class="fxdef-term">' + fxesc(dm[1]) + '</span>'
               + '<span class="fxdef-body">' + fxesc(dm[2]) + '</span></div>');
        i++;
        continue;
      }
      buf.push(ln);
      i++;
    }
    flush();
    return out.join('');
  }
  function fxRenderList(items){
    // Build nested <ul>/<ol> from {ind, ordered, text} items.
    var pos = 0;
    function build(level){
      var tag = (pos < items.length && items[pos].ordered) ? 'ol' : 'ul';
      var html = '<' + tag + ' class="fxlist fxlist-' + level + '">';
      while(pos < items.length && items[pos].ind >= level){
        if(items[pos].ind > level){ html += build(items[pos].ind); continue; }
        var it = items[pos];
        if(it.ordered !== (tag === 'ol')){ break; }
        html += '<li>' + fxesc(it.text) + '</li>';
        pos++;
      }
      return html + '</' + tag + '>';
    }
    return build(items[0] ? items[0].ind : 0);
  }
  function fxFigFail(img){
    var d = document.createElement('div');
    d.className = 'fxfignone';
    d.textContent = 'image unavailable';
    img.style.display = 'none';
    if(img.parentNode){ img.parentNode.appendChild(d); }
  }
function fxdate(v){ return v ? String(v).slice(0,10) : ''; }
function fxCollected(v){  if(!v) return '&mdash;';  var d = new Date(v);  if(isNaN(d.getTime())) return fxesc(String(v).slice(0,16));  try {    var p = new Intl.DateTimeFormat('en-US', {timeZone:'America/Chicago', month:'numeric', day:'numeric', year:'numeric', hour:'numeric', minute:'2-digit', hour12:true, timeZoneName:'short'});    var parts = p.formatToParts(d); var o = {};    parts.forEach(function(x){ o[x.type] = x.value; });    return o.month + '/' + o.day + '/' + o.year + ' ' + o.hour + ':' + o.minute + o.dayPeriod + ' ' + (o.timeZoneName || 'CST');  } catch(e) { return fxesc(d.toTimeString().slice(0,5)); }}
function fxj(u){ return fetch(u).then(function(r){return r.json();}); }
"""


def _family_group(events):
    """Collapse events sharing a q_family into one row per family.
    Keeps the newest event of each family; records how many variants."""
    fams = {}
    out = []
    for ev in events:  # already newest-first
        fam = ev.get("q_family")
        if not fam:
            out.append(ev)
            continue
        if fam in fams:
            fams[fam]["family_groups"] = fams[fam].get("family_groups", 1) + 1
            continue
        ev = dict(ev)
        ev["family_groups"] = 1
        fams[fam] = ev
        out.append(ev)
    return out, len(events) - len(out)


def render_home(apage=1):
    nodes = STATE.get("nodes", {})
    ts = STATE.get("ts", 0)
    age = int(time.time() - ts) if ts else -1
    order = []
    for name, _ in NODES:
        t = nodes.get(name, {}).get("tiers")
        if t:
            order = t.get("order", [])
            break
    fd = STATE.get("fleetdex") or {}
    up_n = sum(1 for e in nodes.values() if e.get("reachable"))

    p = []
    p.append("<!DOCTYPE html><html lang='en'><head><meta charset='utf-8'>")
    p.append("<title>Fleet Console — Fleet Search</title>")
    p.append("<style>" + CSS + "</style></head><body>")

    p.append("<div class='shell'><div class='sidebar'>")
    p.append("<div class='brand'><div class='mark'>&#128269;</div>"
             "<div class='bt'><b>Fleet Console</b><span>custom search area</span></div></div>")
    p.append("<div class='navlabel'>Workspace</div>")
    p.append("<a class='navitem on' href='/'>&#128269; Fleet Search</a>")
    p.append("<a class='navitem' href='/fleetdex'>&#128218; Fleetdex</a>")
    p.append("<a class='navitem' href='/inference'>&#128200; Inference</a>")
    p.append("<div class='foot'>fleet admin &middot; %d nodes<br>%s</div>"
             % (len(NODES), html.escape(" · ".join(n for n, _ in NODES))))
    p.append("</div><div class='main'>")

    p.append("<div class='topbar'><h1>Fleet Search</h1>"
             "<span class='chip'><span class='livedot'></span>live &middot; refresh %ds</span>"
             "<span class='chip'>data age <b>%ss</b></span>"
             "<span class='chip'>operator <b>%s</b></span>"
             "<span class='chip'><b>%d/%d</b> nodes up</span></div>"
             % (REFRESH_MS // 1000, age if age >= 0 else "?",
                html.escape(socket.gethostname()), up_n, len(NODES)))

    kpis = []
    kpis.append(("nodes up", "%d/%d" % (up_n, len(NODES)),
                 "good" if up_n == len(NODES) else ("warn" if up_n else "bad")))
    if order:
        kpis.append(("tier order", str(len(order)), ""))
    if fd:
        kpis.append(("fleetdex pages", str(fd.get("pages", 0)), ""))
        kpis.append(("fleetdex sources", str(len(fd.get("per_source", {}))), ""))
    p.append("<div class='kpis'>")
    for label, val, cls in kpis:
        p.append("<div class='kpi'><div class='kv %s'>%s</div><div class='kl'>%s</div></div>"
                 % (cls, html.escape(val), html.escape(label)))
    p.append("</div>")

    # fleet-wide tier rank: pool every node's tier health, rank by composite
    # score desc so #1 = best tier across the whole fleet (not per node)
    _pool = {}
    for _name, _ip in NODES:
        _e = nodes.get(_name, {})
        if not _e.get("reachable"): continue
        for _t, _h in ((_e.get("tiers") or {}).get("health") or {}).items():
            _sc = _h.get("score", 0.0)
            cur = _pool.get(_t)
            if cur is None or _sc > cur:
                _pool[_t] = _sc
    _ranked = sorted(_pool.items(), key=lambda kv: (-kv[1], kv[0]))
    FLEET_TIER_RANK = {t: i + 1 for i, (t, _) in enumerate(_ranked)}

    p.append("<div class='grid2'>")
    for name, ip in NODES:
        e = nodes.get(name, {})
        up = e.get("reachable")
        c = ["<div class='card'>",
             "<h2>%s %s</h2>" % (html.escape(name),
                                 "<span class='pill'>up</span>" if up else "<span class='pill warn'>down</span>")]
        if not up:
            c.append("<div class='muted'>unreachable: %s</div>" % html.escape(e.get("error", "?")))
        else:
            t = e.get("tiers") or {}
            health = t.get("health", {})
            # sort by fleet rank so #1 sits at the top of every node card
            tier_names = sorted(health.keys(),
                                key=lambda t: (FLEET_TIER_RANK.get(t, 999), t))
            c.append("<div class='muted' style='font-size:12px;margin-bottom:6px'>%s</div>" % html.escape(ip))
            if health:
                _own = t.get('order') or []
                _own_s = (' &mdash; <b>this node learned order:</b> ' + ' &gt; '.join(html.escape(x) for x in _own)) if _own else ''
                c.append("<div class='muted' style='font-size:11px;margin-bottom:4px'>rank = fleet-wide tier score "
                         "(0.5 success + 0.3 volume + 0.2 speed, blended with result quality) &mdash; "
                         "hits/tries column shows how much data each rank is based on" + _own_s + "</div>")
                c.append("<table><tr><th>tier</th><th>rank</th><th>success</th>"
                         "<th class='num'>hits/tries</th>"
                         "<th class='num'>quality</th><th class='num'>avg ms</th></tr>")
                for tn in tier_names:
                    h = health.get(tn, {})
                    if not h:
                        c.append("<tr><td class='tier-name'>%s</td><td colspan='5' class='muted'>no data</td></tr>"
                                 % html.escape(tn))
                        continue
                    rk = FLEET_TIER_RANK.get(tn)
                    rank_s = ("#%d" % rk) if rk else "-"
                    rcls = _grade_class(rank_s)
                    sr = h.get("success_rate", 0)
                    pct = int(sr * 100)
                    bcls = "good" if pct >= 80 else ("warn" if pct >= 50 else "bad")
                    quality = h.get("quality", 0)
                    avgms = h.get("avg_ms", 0)
                    avgms_s = ("%.0f" % avgms) if avgms else "-"
                    hits = h.get("hits", 0); att = h.get("attempts", 0)
                    c.append("<tr><td class='tier-name'>%s</td>"
                             "<td><span class='grade %s'>%s</span></td>"
                             "<td><span class='bar'><i class='%s' style='width:%d%%'></i></span><span class='pct'>%d%%</span></td>"
                             "<td class='num muted'>%d/%d</td>"
                             "<td class='num'>%.2f</td>"
                             "<td class='num'>%s</td></tr>"
                             % (html.escape(tn), rcls, rank_s,
                                bcls, pct, pct, hits, att, quality, avgms_s))
                c.append("</table>")
        c.append("</div>")
        p.append("".join(c))
    p.append("</div>")

    # fleet-wide feed (merged from every reachable node's /events + the
    # index server's ingest log, collected in collect())
    p.append("<div class='grid32'><div>")

    ac = []
    ac.append("<div class='card'><h2>Activity history")
    ac.append(" &mdash; fleet-wide (all nodes)")
    ac.append("</h2>")
    feed = STATE.get("events_feed") or []
    page_num = STATE.get("events_feed_page") or 1
    page_total = STATE.get("events_feed_total") or len(feed)
    page_pages = STATE.get("events_feed_pages") or 1
    page_events = feed
    # newest first, always (per-node feeds already sorted in collect())
    # collapse same-family paraphrases: one row per q_family, variants folded in
    page_events, _fam_n = _family_group(page_events)
    ac.append("<div class='muted' style='margin-bottom:8px'>%d events%s &middot; page %d/%d</div>"
              % (page_total, (" &middot; %d shown (families)" % len(page_events)) if _fam_n else "", page_num, page_pages))
    if not page_events:
        ac.append("<div class='muted'>no events yet</div>")
    else:
        for ev in page_events:
            ts_e = ev.get("ts", 0)
            when = time.strftime("%b %d, %I:%M:%S %p", time.localtime(ts_e)) if ts_e else "?"
            q = ev.get("q", "?"); tier = ev.get("tier", "?"); n = ev.get("n", 0)
            degraded = ev.get("degraded", False)
            quality = ev.get("quality")
            is_research = (tier == "research")
            is_read = (tier == "direct-read")
            is_ingest = (tier == "ingest")
            failed = (n == 0 and not is_research and not is_read and not is_ingest)
            cls = "ev research" if is_research else ("ev fail" if (failed or degraded) else "ev")
            qgrade = _letter_grade_local(quality) if quality is not None else None
            badge = " <span class='pill research'>RESEARCH</span>" if is_research else (
                    " <span class='pill'>READ</span>" if is_read else (
                    " <span class='pill'>INGEST</span>" if is_ingest else ""))
            gbadge = (" <span class='pct'>q%.2f</span>" % quality) if quality is not None else ""
            warn = " <span class='pill warn'>degraded</span>" if degraded else ""
            research_note = ""
            if is_research:
                research_note = " <span class='muted'>(%d nodes)</span>" % ev.get("research", {}).get("nodes_queried", 0)
            node_note = ""
            ev_node = ev.get("node"); ev_pref = ev.get("preferred_engine")
            if is_read:
                _rn = ev.get("read_note") or ""
                node_note = " <span class='muted'>(direct fetch%s)</span>" % (
                    (" -- " + html.escape(str(_rn))) if _rn else "")
                if ev_node:
                    node_note += " <span class='muted'>on %s</span>" % html.escape(str(ev_node))
            elif is_ingest:
                _rn = ev.get("read_note") or ""
                node_note = " <span class='muted'>(%s%s)</span>" % (
                    html.escape(str(ev.get("ingest_kind", "ingest"))),
                    (" -- " + html.escape(str(_rn))) if _rn else "")
            elif ev_node and not is_research:
                node_note = " <span class='muted'>on %s</span>" % html.escape(str(ev_node))
                if ev_pref:
                    node_note += " <span class='muted'>(tried %s)</span>" % html.escape(str(ev_pref))
            # if the event's query IS a direct url (direct-read / ingest rows),
            # link straight to the source instead of a Google search
            _q = str(q).strip()
            if _q.startswith(("http://", "https://", "fleet://")):
                gurl = _q
            else:
                gurl = "https://www.google.com/search?q=" + urllib.parse.quote(_q, safe="")
            qattr = html.escape(str(q), quote=True)
            famn = ev.get("family_groups", 0)
            famnote = (" <span class='pill'>%d variants</span>" % famn) if famn and famn > 1 else ""
            q_used = ev.get("q_used") or ""
            qused_note = (" <span class='qused' title='rewritten keyword variant actually searched'>&#8627; searched as: " + html.escape(str(q_used)) + "</span>") if q_used and q_used != q else ""
            prev = ev.get("results_preview") or []
            prev_html = ""
            tog_html = ""
            if prev:
                items = []
                for it in prev:
                    t = html.escape(str(it.get("title", "") or ""))
                    u = html.escape(str(it.get("url", "") or ""))
                    sn = html.escape(str(it.get("snippet", "") or ""))
                    items.append("<div class='evp-item'><a class='evp-title' href='" + u + "' target='_blank' rel='noopener'>" + (t or u) + "</a><div class='evp-url'>" + u + "</div><div class='evp-snip'>" + sn + "</div></div>")
                hdr = "<div class='evp-hdr'>showing all " + str(len(items)) + " result" + ("" if len(items)==1 else "s") + " the search returned</div>"
                prev_html = "<div class='evprev'>" + hdr + "".join(items) + "</div>"
                tog_html = "<button class='evtoggle' data-prev='1' title='show all results received'>&#128196; results (" + str(len(items)) + ")</button>"
            qesc = html.escape(str(q))
            ac.append("<div class='" + cls + "'><span class='meta'>" + when + "</span>" + (badge + famnote)
                      + " <a class='q' href='" + gurl + "' target='_blank' rel='noopener' title='" + ("open source" if _q.startswith(("http://", "https://", "fleet://")) else "open on Google") + "'>&ldquo;" + qesc + "&rdquo;</a>"
                      + "<button class='copyq' data-q='" + qattr + "' title='copy query'>&#128203;</button>" + tog_html
                      + " &rarr; <b>" + html.escape(str(tier)) + "</b> n=" + str(n)
                      + warn + gbadge + research_note + node_note + qused_note + "</div>")
            if prev_html:
                ac.append(prev_html)
    prev_p = max(1, page_num - 1); next_p = min(page_pages, page_num + 1)
    ac.append("<div style='display:flex;gap:8px;align-items:center;margin-top:10px;font-size:13px'>")
    ac.append("<a class='pill %s' href='/?apage=%d' data-pager='1'>&larr; newer</a>" % ("" if page_num > 1 else "warn", prev_p))
    ac.append("<a class='pill %s' href='/?apage=%d' data-pager='1'>older &rarr;</a>" % ("" if page_num < page_pages else "warn", next_p))
    ac.append("<span style='display:inline-flex;gap:5px;align-items:center'>"
              "<input id='gtpage' type='text' value='%d' style='width:52px;background:var(--card2);"
              "border:1px solid var(--border);border-radius:6px;color:var(--fg);padding:3px 6px;text-align:center'>"
              "<button id='gtgo' data-pages='%d' style='background:var(--card2);border:1px solid var(--border);"
              "border-radius:6px;color:var(--accent);padding:3px 9px;cursor:pointer'>go</button></span>"
              % (page_num, page_pages))
    ac.append("</div></div>")
    p.append("".join(ac))
    p.append("</div>")

    rc = []
    # fleet-wide per-engine grades (merge engine_quality across reachable nodes,
    # keep the most-attempted sample per engine)
    eng_merge = {}
    for name, _ in NODES:
        e = nodes.get(name, {})
        if not e.get("reachable"): continue
        for ename, edata in ((e.get("engines") or {}).get("engine_quality", {}) or {}).items():
            cur = eng_merge.get(ename)
            if cur is None or edata.get("attempts", 0) > cur.get("attempts", 0):
                eng_merge[ename] = edata
    ec = ["<div class='card'><h2>Per-engine quality <span class='muted'>(fleet-wide)</span></h2>"
          "<div class='muted' style='font-size:11.5px;margin-bottom:8px'>rank #1 best = "
          "(0.6&middot;result quality + 0.4&middot;success rate) &times; attempts/(attempts+100) "
          "&mdash; small samples are weighted down</div>"]
    if eng_merge:
        ec.append("<div class='enggrid'>")
        for ename in sorted(eng_merge, key=lambda k: -eng_merge[k].get("quality", 0)):
            ed = eng_merge[ename]
            grade = ed.get("grade", "F")
            sr = int(ed.get("success_rate", 0) * 100)
            bcls = "good" if sr >= 80 else ("warn" if sr >= 50 else "bad")
            hits_e = ed.get("hits", 0); att_e = ed.get("attempts", 0)
            ec.append("<div class='eng'><div class='nm'>%s <span class='grade %s'>%s</span></div>"
                      "<span class='bar'><i class='%s' style='width:%d%%'></i></span>"
                      "<span class='pct'>%d%% (%d/%d) &middot; q%.2f</span></div>"
                      % (html.escape(ename), _grade_class(grade), html.escape(grade),
                         bcls, sr, sr, hits_e, att_e, ed.get("quality", 0)))
        ec.append("</div>")
    else:
        ec.append("<div class='muted'>no engine data</div>")
    ec.append("</div>")
    rc.append("".join(ec))

    fc = ["<div class='card'><h2>Fleetdex <span class='pill'>private index</span></h2>"]
    if fd:
        fc.append("<div class='kpis' style='margin-bottom:10px'>"
                  "<div class='kpi'><div class='kv'>%s</div><div class='kl'>pages</div></div>"
                  "<div class='kpi'><div class='kv'>%s</div><div class='kl'>sources</div></div></div>"
                  % (fd.get("pages", 0), len(fd.get("per_source", {}))))
    fc.append("<a class='pill' href='/fleetdex'>open Fleetdex &rarr;</a>")
    fc.append("</div>")
    rc.append("".join(fc))
    p.append("<div>" + "".join(rc) + "</div>")

    p.append("</div>")  # grid32
    p.append("</div>")  # main
    p.append("</div>")  # shell

    p.append("<script>" + JS_COMMON + """
(function(){var b=document.getElementById('gtgo');if(b){b.addEventListener('click',function(){
var i=document.getElementById('gtpage');var v=parseInt(i.value,10);var mx=parseInt(b.getAttribute('data-pages'),10)||1;
if(v>=1&&v<=mx){window.location='/?apage='+v;}});
var gi=document.getElementById('gtpage');gi&&gi.addEventListener('keydown',function(ev){if(ev.key==='Enter'){b.click();}});}})();
(function(){
  // pager scroll memory: stay where you were when paging through activity history
  var KEY='fleetdash_scroll';
  function actTop(){
    var hs=document.querySelectorAll('h2');
    for(var i=0;i<hs.length;i++){ if((hs[i].textContent||'').indexOf('Activity history')===0){
      var card=hs[i].parentElement; if(card) return card.getBoundingClientRect().top+window.scrollY; } }
    return -1;
  }
  document.addEventListener('click', function(e){
    var a=e.target.closest?e.target.closest('a[data-pager]'):null;
    if(!a) return;
    var t=actTop();
    try{ sessionStorage.setItem(KEY, JSON.stringify({y:window.scrollY, act:t})); }catch(err){}
  });
  var raw=null; try{ raw=sessionStorage.getItem(KEY); }catch(err){}
  if(raw){
    try{
      var s=JSON.parse(raw); sessionStorage.removeItem(KEY);
      if(s && typeof s.act==='number' && s.act>=0){
        // scroll so the activity card lands just below the viewport top
        var y=Math.max(0, s.act-16);
        if('scrollTo' in window){ window.scrollTo(0,y); } else { document.documentElement.scrollTop=y; }
      } else if(s && typeof s.y==='number'){ window.scrollTo(0, s.y); }
    }catch(err){}
  }
})();
document.addEventListener('click', function(e){
  var b = e.target.closest ? e.target.closest('.copyq') : null;
  if(!b) return;
  e.preventDefault();
  var txt = b.getAttribute('data-q') || '';
  function done(ok){
    var t = b.textContent;
    b.textContent = ok ? '\u2713' : '\u2717';
    b.classList.toggle('copied', ok);
    setTimeout(function(){ b.textContent = t; b.classList.remove('copied'); }, 1200);
  }
  function fallback(){
    try{
      var ta = document.createElement('textarea');
      ta.value = txt; ta.setAttribute('readonly','');
      ta.style.position='fixed'; ta.style.left='-9999px';
      document.body.appendChild(ta); ta.select();
      var ok = document.execCommand('copy');
      document.body.removeChild(ta); done(ok);
    }catch(err){ done(false); }
  }
  if(navigator.clipboard && navigator.clipboard.writeText){
    navigator.clipboard.writeText(txt).then(function(){done(true);}, function(){fallback();});
  } else { fallback(); }
});
document.addEventListener('click', function(e){
  var b = e.target.closest ? e.target.closest('.evtoggle') : null;
  if(!b) return;
  e.preventDefault();
  var row = b.closest('.ev');
  if(!row) return;
  var prev = row.parentNode ? null : null;
  // the preview block is the next sibling .evprev after this .ev
  var sib = row.nextElementSibling;
  while(sib && !(sib.classList && sib.classList.contains('evprev'))) sib = sib.nextElementSibling;
  if(sib){ sib.classList.toggle('open'); b.textContent = sib.classList.contains('open') ? '\u25BE results' : '\u2750 results'; }
});
</script>""")
    p.append("</body></html>")
    return "".join(p)


FX_PAGE_JS = """
var FX = {src:"", topic:"", page:1, per:50, all:[], total:0, q:"", sort:"fetched"};
document.addEventListener('DOMContentLoaded', function(){
  var tb = document.getElementById('fxtabs');
  if(tb) tb.querySelectorAll('.fxtab').forEach(function(b){
    b.onclick = function(){
      tb.querySelectorAll('.fxtab').forEach(function(x){ x.classList.remove('on'); });
      b.classList.add('on');
      document.querySelectorAll('.fxpanel').forEach(function(pn){ pn.classList.remove('on'); });
      var target = document.getElementById('fxp-' + b.getAttribute('data-fxtab'));
      if(target) target.classList.add('on');
    };
  });
});
var _fxTimer = null;
function fxLoad(){
  fxj('/fleetdex/data').then(function(d){
    if(d.error){ return; }
    var s = d.stats||{}, per = s.per_source||{};
    document.getElementById('k-pages').textContent = s.pages||0;
    document.getElementById('k-sources').textContent = Object.keys(per).length;
    var kd = document.getElementById('k-domains');
    if(kd) kd.textContent = (s.domains>=0)?s.domains:'&mdash;';
    document.getElementById('k-size').textContent = (s.db_size_mb||0)+' MB';
    var kg = document.getElementById('k-gaps');
    if(kg) kg.textContent = (s.gaps_total>=0)?s.gaps_total:((d.gaps&&d.gaps.gaps)?d.gaps.gaps.length:0);
    var upd = document.getElementById('fx-updated');
    if(upd){ var t = new Date(); upd.textContent = 'updated ' + t.toTimeString().slice(0,8); }
    FX.all = d.pages || [];
    FX.total = d.pages_total || FX.all.length;
    var bar = document.getElementById('srcbar');
    var h = '<span data-src="" class="'+(FX.src===''?'on':'')+'pill">all</span>';
    Object.keys(per).forEach(function(k){
      h += '<span data-src="'+fxesc(k)+'" class="'+(FX.src===k?'on':'')+'pill">'+fxesc(k)+' '+per[k]+'</span>'; });
    bar.innerHTML = h;
    bar.querySelectorAll('span').forEach(function(el){
      el.onclick = function(){ FX.src = el.getAttribute('data-src'); FX.topic=''; FX.page = 1; fxRender(); }; });
    // topic pills (fetched from /topics)
    var tbar = document.getElementById('topicbar');
    if(tbar){
      var tl = (d.topics && d.topics.topics) || [];
      var th = '<span data-topic="" class="'+(FX.topic===''?'on':'')+'pill">all topics</span>';
      tl.forEach(function(t){
        th += '<span data-topic="'+fxesc(t.topic)+'" class="'+(FX.topic===t.topic?'on':'')+'pill">'+fxesc(t.topic)+' '+t.count+'</span>'; });
      tbar.innerHTML = th;
      tbar.querySelectorAll('span').forEach(function(el){
        el.onclick = function(){ FX.topic = el.getAttribute('data-topic'); FX.src=''; FX.page = 1; fxRender(); }; });
    }
    document.getElementById('breakdown').innerHTML = '<div class="muted" style="margin-bottom:8px">pipelines \u2014 which part of the fleet pulled each page in (not the website it came from)</div>'
      + Object.keys(per).map(function(k){
      return '<span class="pill" style="margin:2px;cursor:pointer" data-src="'+fxesc(k)+'" title="filter by this pipeline">'+fxesc(k)+' <b>'+per[k]+'</b></span>'; }).join('')
      || '<span class="muted">no pipelines yet</span>';
    document.getElementById('breakdown').querySelectorAll('[data-src]').forEach(function(el){
      el.onclick = function(){ FX.src = el.getAttribute('data-src'); FX.page = 1; fxRender();
        document.getElementById('plist').scrollIntoView({behavior:'smooth', block:'nearest'}); }; });
    fxRender(); fxProps(d.props); fxGaps(d.gaps); fxAnalytics(d.analytics);
  }).catch(function(){});
}
function fxRowsHtml(list){
  return list.map(function(pg){
    var dsc = pg.description ? '<div class="pl-desc">' + fxesc(pg.description) + '</div>' : '';
    var pub = pg.published ? ' &middot; ' + fxesc(fxdate(pg.published)) : '';
    return '<tr><td><a href="" data-peek="'+encodeURIComponent(pg.url)+'" data-view="1" title="read our locally stored copy">' + fxesc(pg.title||pg.url) + '</a>'
      + '<br><a class="pl-orighref" href="'+fxesc(pg.url)+'" target="_blank" rel="noopener">' + fxesc(pg.url) + '</a>'
      + '<br><small class="muted pl-meta">Published: ' + (pg.published ? fxCollected(pg.published) : '&mdash;')
      + ' &middot; Pipeline: <span style="cursor:pointer" data-src="'+fxesc(pg.source)+'" title="filter by pipeline '+fxesc(pg.source)+'">'+fxesc(pg.source)+'</span>'
      + (pg.topics && pg.topics.length ? ' &middot; Topics: ' + pg.topics.map(function(t){
          return '<span style="cursor:pointer;color:var(--accent)" data-topic="'+fxesc(t)+'" title="filter by topic '+fxesc(t)+'">'+fxesc(t)+'</span>'; }).join(', ') : '')
      + ' &middot; Collected: ' + fxCollected(pg.fetched) + '</small>' + dsc + '</td>'
      + '<td><button title="remove from index" style="cursor:pointer;background:none;border:1px solid var(--bad);color:var(--bad);border-radius:6px;padding:2px 8px;font-size:11px" data-fxdel="'+encodeURIComponent(pg.url)+'">&#10005;</button></td></tr>'; }).join('');
}
function fxWireRows(){
  document.getElementById('plist').querySelectorAll('a[data-peek]').forEach(function(a){
    a.onclick = function(e){ e.preventDefault(); var u = decodeURIComponent(a.getAttribute('data-peek')); fxPeek(u); }; });
  document.getElementById('plist').querySelectorAll('button[data-fxdel]').forEach(function(b){
    b.onclick = function(ev){ ev.stopPropagation(); fxDelete(decodeURIComponent(b.getAttribute('data-fxdel'))); }; });
  document.getElementById('plist').querySelectorAll('span[data-src]').forEach(function(sp){
    sp.onclick = function(ev){ ev.stopPropagation(); FX.src = sp.getAttribute('data-src'); FX.topic=''; FX.page = 1; fxRender(); }; });
  document.getElementById('plist').querySelectorAll('span[data-topic]').forEach(function(sp){
    sp.onclick = function(ev){ ev.stopPropagation(); FX.topic = sp.getAttribute('data-topic'); FX.src=''; FX.page = 1; fxRender(); }; });
}
function fxPagerHtml(pages, count){
  var pager = document.getElementById('fxpager');
  if(!pager) return;
  if(pages > 1){
    pager.style.display = '';
    pager.innerHTML =
      '<button id="fxprev" style="cursor:pointer;background:var(--card2);border:1px solid var(--border);color:var(--fg);border-radius:7px;padding:5px 12px;' + (FX.page<=1?'opacity:.4;cursor:default':'') + '" ' + (FX.page<=1?'disabled':'') + '>&#8592; prev</button> ' +
      '<span class="muted" style="font-size:12px;margin:0 8px">page <input id="fxpagein" type="number" min="1" max="' + pages + '" value="' + FX.page + '" style="width:58px;background:var(--card2);border:1px solid var(--border);color:var(--fg);border-radius:6px;padding:3px 6px;text-align:center"> of ' + pages + ' (' + count + ' pages)</span> ' +
      '<button id="fxnext" style="cursor:pointer;background:var(--card2);border:1px solid var(--border);color:var(--fg);border-radius:7px;padding:5px 12px;' + (FX.page>=pages?'opacity:.4;cursor:default':'') + '" ' + (FX.page>=pages?'disabled':'') + '>next &#8594;</button>';
    var pv = document.getElementById('fxprev'), nx = document.getElementById('fxnext');
    if(pv) pv.onclick = function(){ FX.page--; fxRender(); };
    if(nx) nx.onclick = function(){ FX.page++; fxRender(); };
    var pi = document.getElementById('fxpagein');
    if(pi) pi.onchange = function(){
      var v = parseInt(pi.value, 10);
      if(!isNaN(v)){ FX.page = Math.min(Math.max(1, v), pages); fxRender(); }
    };
  } else { pager.style.display = 'none'; }
}
function fxSrcPage(){
  var off = (FX.page-1)*FX.per;
  var qs = '/fleetdex/pages?limit='+FX.per+'&offset='+off;
  if(FX.topic) qs += '&topic='+encodeURIComponent(FX.topic);
  else if(FX.src) qs += '&source='+encodeURIComponent(FX.src);
  fxj(qs).then(function(d){
    var total = d.total||0;
    var pages = Math.max(1, Math.ceil(total/FX.per));
    if(FX.page > pages){ FX.page = pages; fxSrcPage(); return; }
    document.getElementById('plist').innerHTML = (d.pages&&d.pages.length) ? fxRowsHtml(d.pages) : '<tr><td colspan="2" class="muted">no pages in this source</td></tr>';
    fxWireRows();
    fxPagerHtml(pages, total);
    document.getElementById('ptotal').textContent = total + ' (filtered)';
    var fc = document.getElementById('fx-filterchip');
    if(fc){
      var what = FX.topic ? ('topic ' + fxesc(FX.topic)) : ('pipeline ' + fxesc(FX.src));
      fc.innerHTML = 'showing: ' + what + ' &middot; newest first &middot; full index <a href="#" id="fx-clear" style="color:var(--accent)">clear</a>';
      var cl = document.getElementById('fx-clear');
      if(cl) cl.onclick = function(e){ e.preventDefault(); FX.src=''; FX.topic=''; FX.page=1; fxRender(); };
    }
  }).catch(function(){
    document.getElementById('plist').innerHTML = '<tr><td colspan="2" class="muted">failed to load pages</td></tr>';
  });
}
function fxRender(){
  if(FX.src || FX.topic){ fxSrcPage(); return; }
  var list = FX.all;
  var q = (FX.q||'').toLowerCase();
  if(q) list = list.filter(function(p){
    return (p.title||'').toLowerCase().indexOf(q) >= 0 || (p.url||'').toLowerCase().indexOf(q) >= 0; });
  if(FX.sort === 'title') list = list.slice().sort(function(a,b){ return (a.title||'').localeCompare(b.title||''); });
  else if(FX.sort === 'source') list = list.slice().sort(function(a,b){ return (a.source||'').localeCompare(b.source||'') || (a.title||'').localeCompare(b.title||''); });
  else list = list.slice().sort(function(a,b){ return (b.fetched||'').localeCompare(a.fetched||''); });
  var pages = Math.max(1, Math.ceil(list.length / FX.per));
  if(FX.page > pages) FX.page = pages;
  if(FX.page < 1) FX.page = 1;
  var shown = list.slice((FX.page-1)*FX.per, FX.page*FX.per);
  document.getElementById('plist').innerHTML = shown.length ? fxRowsHtml(shown) : '<tr><td colspan="2" class="muted">no pages match</td></tr>';
  fxWireRows();
  fxPagerHtml(pages, list.length);
  document.getElementById('ptotal').textContent = list.length + (q ? ' (filtered)' : '');
  var fc = document.getElementById('fx-filterchip');
  if(fc){
    var active = q||FX.sort!=='fetched';
    fc.innerHTML = active ?
      'showing: all sources' + [q?('match: \u201c'+fxesc(q)+'\u201d'):null, FX.sort!=='fetched'?('sort: '+FX.sort):null].filter(Boolean).join(' \u00b7 ')
      + ' <a href="#" id="fx-clear" style="color:var(--accent)">clear</a>'
      : 'showing: newest ' + FX.all.length + ' of ' + FX.total + ' absorbed pages \u2014 click a topic or pipeline pill to browse the full set';
    var cl = document.getElementById('fx-clear');
    if(cl) cl.onclick = function(e){ e.preventDefault(); FX.q=''; FX.sort='fetched'; FX.topic=''; FX.page=1;
      var iq=document.getElementById('fxq'); if(iq) iq.value='';
      var is_=document.getElementById('fxsort'); if(is_) is_.value='fetched';
      fxRender(); }; }
}
function fxPeek(url){
  fxj('/fleetdex/page?url='+encodeURIComponent(url)).then(function(d){
    if(!d || d.error){ window.open(url,'_blank','noopener'); return; }
    document.getElementById('vtitle').textContent = d.title || d.url;
    var qbadge = '';
    if(d.quality === 'extracted') qbadge = ' <span style="color:#3fb950">&#10003; text extracted from document</span>';
    else if(d.quality === 'thin') qbadge = ' <span style="color:#d29922">&#9888; partial capture</span>';
    else if(d.quality === 'unreadable') qbadge = ' <span style="color:#f85149">&#9888; stored text is not human-readable &mdash; needs re-capture</span>';
    else if(d.quality === 'failed' || d.quality === 'binary' || d.quality === 'pdf') qbadge = ' <span style="color:#f85149">&#9888; capture failed &mdash; original document could not be converted to text</span>';
    document.getElementById('vmeta').innerHTML = fxesc(d.source)+' &middot; fetched '+fxesc((d.fetched||'').slice(0,19).replace('T',' '))+'Z'+qbadge;
    document.getElementById('vorig').href = d.url;
    document.getElementById('viewer').style.display='flex';
    document.getElementById('veil').style.display='block';
    var body = document.getElementById('vbody'); body.textContent = 'loading...';
    VE.url = url; VE.editing = false; VE.text = '';
    var eb = document.getElementById('vedit'); if(eb){ eb.textContent='\u270e edit'; eb.style.display=''; eb.disabled=false; }
    var svb = document.getElementById('vsave'); if(svb){ svb.style.display='none'; }
    var st = document.getElementById('vstat'); if(st) st.textContent='';
    fxj('/fleetdex/text?url='+encodeURIComponent(url)).then(function(t){
      var txt = (t && t.text) || '(no text stored)';
      VE.text = txt;
      body.innerHTML = fxRenderText(txt); }).catch(function(){ body.textContent='fetch failed'; });
  }).catch(function(){ window.open(url,'_blank','noopener'); });
}
function vclose(){
  document.getElementById('viewer').style.display='none';
  document.getElementById('veil').style.display='none';
}
var VE = {url:'', text:'', editing:false};
function veRender(){
  var body = document.getElementById('vbody');
  body.innerHTML = '';
  var ta = document.createElement('textarea');
  ta.id = 'veditarea';
  ta.value = VE.text;
  ta.style.cssText = 'width:100%;height:60vh;background:#0d1117;color:var(--text);border:1px solid var(--accent);border-radius:8px;padding:12px;font:13px/1.5 monospace;resize:vertical';
  body.appendChild(ta);
}
function veToggle(){
  var eb = document.getElementById('vedit');
  var svb = document.getElementById('vsave');
  var st = document.getElementById('vstat');
  if(!VE.editing){
    VE.editing = true;
    if(eb) eb.textContent = '\u2716 cancel edit';
    if(svb) svb.style.display = '';
    if(st) st.textContent = 'editing stored copy (ctrl+s saves)';
    veRender();
  } else {
    VE.editing = false;
    if(eb) eb.textContent = '\u270e edit';
    if(svb) svb.style.display = 'none';
    if(st) st.textContent = '';
    document.getElementById('vbody').innerHTML = fxRenderText(VE.text);
  }
}
function veSave(){
  var ta = document.getElementById('veditarea');
  if(!ta) return;
  var st = document.getElementById('vstat');
  if(st) st.textContent = 'saving...';
  var payload = {url: VE.url, text: ta.value};
  fetch('/fleetdex/admin/edit', {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify(payload)})
    .then(function(r){ return r.json(); })
    .then(function(d){
      if(d && d.ok){
        VE.text = ta.value; VE.editing = false;
        var eb = document.getElementById('vedit'); if(eb) eb.textContent='\u270e edit';
        var svb2 = document.getElementById('vsave'); if(svb2) svb2.style.display='none';
        document.getElementById('vbody').innerHTML = fxRenderText(VE.text);
        if(st) st.textContent = 'saved \u2713';
        setTimeout(function(){ if(st) st.textContent=''; }, 4000);
      } else {
        if(st) st.textContent = 'save failed: ' + ((d && d.msg) || 'error');
      }
    })
    .catch(function(){ if(st) st.textContent = 'save failed (network)'; });
}
document.getElementById('vclose').onclick = vclose;
document.getElementById('veil').onclick = vclose;
var _veb = document.getElementById('vedit');
if(_veb) _veb.onclick = function(){ veToggle(); };
var _vsvb = document.getElementById('vsave');
if(_vsvb) _vsvb.onclick = function(){ veSave(); };
document.addEventListener('keydown', function(e){
  if((e.ctrlKey||e.metaKey) && e.key.toLowerCase()==='s' && VE.editing){ e.preventDefault(); veSave(); return; }
  if(e.key==='Escape'){ if(VE.editing){ veToggle(); } else { vclose(); } }
});
function fxSearch(){
  var q = document.getElementById('fxq').value.trim(); if(!q) return;
  document.getElementById('qres').innerHTML = '<div class="muted" style="padding:8px 0">searching...</div>';
  fxj('/fleetdex/q?query='+encodeURIComponent(q)+'&limit=15').then(function(d){
    if(!d.results || !d.results.length){
      document.getElementById('qres').innerHTML = '<div class="muted" style="padding:8px 0">no hits in our index</div>'; return; }
  var DQS = String.fromCharCode(34);
  var ia = '';  if (d.results[0]) {    var r0 = d.results[0];    var t0 = r0.description || (r0.snippet ? String(r0.snippet).replace(/<[^>]+>/g, '') : '');    if (t0) { ia = '<div class=' + DQS + 'srp-ia' + DQS + '>'      + '<div class=' + DQS + 'srp-ia-head' + DQS + '><span class=' + DQS + 'srp-ia-tag' + DQS + '>instant answer</span>'      + '<span class=' + DQS + 'srp-ia-src' + DQS + '>from our stored copy of ' + fxesc((function(){ try { return new URL(r0.url).hostname; } catch(e){ return ''; } })()) + '</span></div>'      + '<div class=' + DQS + 'srp-ia-body' + DQS + '>' + fxesc(t0) + '</div>'      + '<a class=' + DQS + 'srp-ia-cite' + DQS + ' href=' + DQS + '#' + DQS + ' data-peek=' + DQS + encodeURIComponent(r0.url) + DQS + ' data-view=' + DQS + '1' + DQS + '>read full stored copy &#8594;</a></div>'; }  }  var hdr = '<div class=' + DQS + 'srp-meta-row' + DQS + '><span class=' + DQS + 'srp-count' + DQS + '>' + d.results.length + ' results</span><span class=' + DQS + 'srp-q' + DQS + '>from our private index</span></div>';  document.getElementById('qres').innerHTML = hdr + ia + '<div class=' + DQS + 'srplist' + DQS + '>' + d.results.map(function(r, ri){
    var host = ''; try { host = new URL(r.url).hostname.replace('www.',''); } catch(e) {}
    var desc = r.description ? fxesc(r.description) : (r.snippet ? fxesc(String(r.snippet).replace(/<[^>]+>/g, '')) : '');
    var pub = r.published ? '<span class=' + DQS + 'srp-badge' + DQS + '>&#128197; ' + fxesc(fxdate(r.published)) + '</span>' : '';
    var pct = Math.max(8, Math.min(100, Math.round((parseFloat(r.score)||0) * 100)));
    var cls = 'srp' + (ri === 0 ? ' best' : '');
    var peek = encodeURIComponent(r.url);
    var delay = ' style=' + DQS + 'animation-delay:' + (ri*45) + 'ms' + DQS;
    return '<div class=' + DQS + cls + DQS + delay + '>'
      + '<div class=' + DQS + 'srp-head' + DQS + '>'
      + '<img class=' + DQS + 'srp-fav' + DQS + ' src=' + DQS + 'https://www.google.com/s2/favicons?domain=' + encodeURIComponent(host) + '&sz=32' + DQS
      + ' onerror=' + DQS + 'this.style.visibility=' + DQS + String.fromCharCode(39) + 'hidden' + String.fromCharCode(39) + DQS + ' alt=' + DQS + DQS + '><span class=' + DQS + 'srp-site' + DQS + '>' + fxesc(host || r.source || '') + '</span>'
      + '<span class=' + DQS + 'srp-rank' + DQS + '>#' + (ri+1) + (ri === 0 ? ' best match' : '') + '</span></div>'
      + '<a class=' + DQS + 'srp-title' + DQS + ' href=' + DQS + '#' + DQS + ' data-peek=' + DQS + peek + DQS + ' data-view=' + DQS + '1' + DQS + ' title=' + DQS + 'read our locally stored copy' + DQS + '>' + fxesc(r.title||r.url) + '</a>'
      + '<div class=' + DQS + 'srp-url' + DQS + '>&#128279; <a href=' + DQS + peek + DQS + ' target=' + DQS + '_blank' + DQS + ' rel=' + DQS + 'noopener' + DQS + '>' + fxesc(r.url) + '</a></div>'
      + (desc ? '<div class=' + DQS + 'srp-desc' + DQS + '>' + desc + '</div>' : '')
      + '<div class=' + DQS + 'srp-foot' + DQS + '><span class=' + DQS + 'srp-badge srp-local' + DQS + '>&#128218; stored copy</span>' + pub
      + '<span class=' + DQS + 'srp-bar' + DQS + ' title=' + DQS + 'lexical relevance' + DQS + '><i style=' + DQS + 'width:' + pct + '%' + DQS + '></i></span></div>'
      + '</div>'; }).join('') + '</div>';document.getElementById('qres').querySelectorAll('a[data-peek]').forEach(function(a){
      a.onclick = function(e){ e.preventDefault(); var u = decodeURIComponent(a.getAttribute('data-peek')); fxPeek(u); }; });
  });
}
document.getElementById('fxqb').onclick = fxSearch;
document.getElementById('fxq').addEventListener('keydown', function(e){ if(e.key==='Enter') fxSearch(); });

var _fxq = document.getElementById('fxq');
if(_fxq){ _fxq.oninput = function(){ FX.q = _fxq.value; FX.page = 1; fxRender(); }; }
var _fxsort = document.getElementById('fxsort');
if(_fxsort){ _fxsort.onchange = function(){ FX.sort = _fxsort.value; FX.page = 1; fxRender(); }; }
function fxProps(props){
  var h = '';
  (props||[]).forEach(function(pr){
    h += '<div style="padding:8px 0;border-bottom:1px solid var(--border)">'
      +'<a href="'+fxesc(pr.url)+'" target="_blank">'+fxesc(pr.url)+'</a> <small class="muted">score '+fxesc(pr.score)+'</small><br>'
      +'<button style="cursor:pointer;background:none;border:1px solid var(--good);color:var(--good);border-radius:6px;padding:3px 10px" data-fxact="approve" data-url="'+fxesc(pr.url)+'">&#10003;</button> '
      +'<button style="cursor:pointer;background:none;border:1px solid var(--bad);color:var(--bad);border-radius:6px;padding:3px 10px" data-fxact="reject" data-url="'+fxesc(pr.url)+'">&#10007;</button></div>';
  });
  document.getElementById('props').innerHTML = h || '<div class="muted">no pending proposals</div>';
}
document.addEventListener('click', function(e){
  var b = e.target.closest ? e.target.closest('[data-fxact]') : null;
  if(!b) return;
  var act = b.getAttribute('data-fxact'), url = b.getAttribute('data-url');
  b.parentElement.querySelectorAll('button').forEach(function(x){ x.disabled = true; });
  fetch('/admin/action', {method:'POST', headers:{'Content-Type':'application/json'},
    body: JSON.stringify({act: act, url: url})})
    .then(function(){ fxLoad(); })
    .catch(function(){ b.parentElement.querySelectorAll('button').forEach(function(x){ x.disabled = false; }); });
});
function fxDelete(url){
  if(!confirm('Remove this page from the fleetdex index?')) return;
  return fetch('/admin/action', {method:'POST', headers:{'Content-Type':'application/json'},
    body: JSON.stringify({act: 'delete', url: url})}).then(function(){ fxLoad(); });
}
function fxGapDel(q, btn){
  if(btn){ btn.style.opacity = '0.4'; }
  return fetch('/admin/action', {method:'POST', headers:{'Content-Type':'application/json'},

    body: JSON.stringify({act: 'gap_delete', query: q})})

    .then(function(r){ return r.json(); })

    .then(function(){ fxLoad(); })

    .catch(function(){ if(btn){ btn.style.opacity = '1'; } });
}
var FXGAP_LIST = [];
function fxAnalytics(a){
  var host = document.getElementById('analytics');
  if(!host) return;
  if(!a){ host.innerHTML = '<div class="muted">analytics unavailable</div>'; return; }
  function stat(v, l){ return '<div class="fxstat"><div class="v">' + (v||0) + '</div><div class="l">' + l + '</div></div>'; }
  function rowlist(items, valKey, valLabel){
    if(!items || !items.length) return '<div class="muted">none yet</div>';
    return items.map(function(it){
      var u = it.url || it.query || '';
      var short = u.length > 72 ? u.slice(0,72)+'\u2026' : u;
      var href = it.url ? '<a href="' + fxesc(it.url) + '" target="_blank" rel="noopener" title="' + fxesc(u) + '">' + fxesc(short) + '</a>' : '<span>' + fxesc(short) + '</span>';
      return '<div class="fxrow">' + href + '<span class="ct">' + it[valKey] + ' ' + valLabel + '</span></div>';
    }).join('');
  }
  var fb = a.feedback || {};
  var uses = (fb['llm-feedback']||0), skips = (fb['skip']||0);
  var h = '';
  h += '<div class="fxstatgrid">'
    + stat(a.pages, 'pages indexed')
    + stat(uses, 'useful votes')
    + stat(skips, 'skips')
    + stat(a.harvested_7d, 'harvested 7d')
    + stat(a.gaps_total, 'gap queries')
    + stat(a.gaps_closed_7d, 'gaps closed 7d')
    + stat(a.gaps_closed_pages, 'gap-close pages')
    + '</div>';
  h += '<div style="display:grid;grid-template-columns:1fr 1fr;gap:16px">';
  h += '<div><div class="kl" style="margin-bottom:6px">MOST USEFUL (fleet-confirmed)</div>' + rowlist(a.most_used, 'votes', 'votes') + '</div>';
  h += '<div><div class="kl" style="margin-bottom:6px">MOST SKIPPED (demoted)</div>' + rowlist(a.most_skipped, 'skips', 'skips') + '</div>';
  h += '</div>';
  if(a.top_gaps && a.top_gaps.length){
    h += '<div style="margin-top:14px"><div class="kl" style="margin-bottom:6px">TOP UNANSWERED QUERIES <span class="muted">(auto-closer trickles through these every ~45min)</span></div>';
    h += rowlist(a.top_gaps, 'hits', 'x') + '</div>';
  }
  host.innerHTML = h;
}
function fxGaps(gaps){
  var host = document.getElementById('gaps');
  FXGAP_LIST = (gaps&&gaps.gaps)||[];
  host.innerHTML = FXGAP_LIST.map(function(g, i){
    return '<div style="padding:5px 0;border-bottom:1px solid var(--border)">'
      + '<button class="gapdel" data-gqi="'+i+'" title="remove gap" style="float:right;cursor:pointer;background:none;border:none;color:var(--muted);font-size:13px">&#10005;</button>'
      + fxesc(g.query)
      + '<br><small class="muted">asked '+fxesc(g.hits)+'&#215;</small></div>'; }).join('')
    || '<div class="muted">no gaps recorded</div>';
  var btns = host.querySelectorAll('button.gapdel');
  for(var k=0;k<btns.length;k++){
    btns[k].addEventListener('click', function(ev){
      ev.preventDefault(); ev.stopPropagation();
      var idx = parseInt(ev.currentTarget.getAttribute('data-gqi'), 10);
      var row = FXGAP_LIST[idx];
      if(row){ fxGapDel(row.query, ev.currentTarget); }
    });
  }
}
fxLoad();
setInterval(fxLoad, """ + str(REFRESH_MS) + """);
"""


def render_fleetdex():
    p = []
    p.append("<!DOCTYPE html><html lang='en'><head><meta charset='utf-8'>")
    p.append("<title>Fleet Console — Fleetdex</title>")
    p.append("<style>" + CSS + """
.srcbar span{cursor:pointer;margin-right:6px}
.srcbar .on{border-color:var(--accent);color:var(--accent)}
#veil{display:none;position:fixed;inset:0;background:rgba(0,0,0,.7);z-index:50}
#viewer{display:none;position:fixed;top:4vh;left:50%;transform:translateX(-50%);width:min(920px,94vw);
max-height:92vh;z-index:51;background:var(--card);border:1px solid var(--border);border-radius:12px;
flex-direction:column;overflow:hidden}
#vhead{display:flex;align-items:center;gap:12px;padding:14px 18px;border-bottom:1px solid var(--border)}
#vhead .vt{flex:1;min-width:0}
#vhead h3{margin:0;font-size:16px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
#vbody{overflow:auto;padding:18px 22px;font-size:14px;line-height:1.6}
.fxcode{position:relative;margin:0 0 1.1em 0;border:1px solid var(--border);border-radius:10px;
background:#0d1117;overflow:hidden}
.fxcode pre{margin:0;padding:14px 16px;overflow-x:auto}
.fxcode code{font:13px/1.55 ui-monospace,'Cascadia Code','JetBrains Mono',Consolas,monospace;
color:#e6edf3;white-space:pre}
.fxcode-lang{position:absolute;top:0;right:0;font-size:10.5px;letter-spacing:.4px;
text-transform:uppercase;color:#8b949e;background:#161b22;border-left:1px solid var(--border);
border-bottom:1px solid var(--border);border-radius:0 9px 0 8px;padding:3px 9px}
.fxtablewrap{margin:0 0 1.2em 0;overflow-x:auto;border:1px solid var(--border);border-radius:10px}
.fxtable{border-collapse:collapse;width:100%;font-size:13px}
.fxtable th,.fxtable td{padding:8px 12px;text-align:left;border-bottom:1px solid var(--border);vertical-align:top}
.fxtable th{background:#161b22;color:#e6edf3;font-weight:600;white-space:nowrap}
.fxtable tr:last-child td{border-bottom:none}
.fxtable tbody tr:hover{background:rgba(110,118,129,.06)}
.fxhead{margin:1.3em 0 .5em 0;color:#e6edf3;line-height:1.3}
.fxhead-3{font-size:1.25em;border-bottom:1px solid var(--border);padding-bottom:.3em}
.fxhead-4{font-size:1.1em}
.fxhead-5,.fxhead-6{font-size:1em}
.fxlist{margin:0 0 1em 0;padding-left:1.4em}
.fxlist li{margin:.25em 0}
.fxlist .fxlist{margin:.25em 0;padding-left:1.3em}
.fxdef{margin:0 0 .7em 0;padding:8px 12px;border-left:3px solid var(--border);
background:rgba(110,118,129,.05);border-radius:0 8px 8px 0}
.fxdef-term{font-weight:600;color:#e6edf3;margin-right:.5em}
.fxfig{margin:0 0 1.2em 0;text-align:center}
.fxfig img{max-width:100%;border:1px solid var(--border);border-radius:10px}
.fxfig-cap{margin-top:.5em;font-size:12.5px;color:#8b949e}
.fxfignone{padding:14px;color:#8b949e;font-size:12.5px;border:1px dashed var(--border);border-radius:10px}
</style></head><body>""")

    p.append("<div class='shell'><div class='sidebar'>")
    p.append("<div class='brand'><div class='mark'>&#128269;</div>"
             "<div class='bt'><b>Fleet Console</b><span>custom search area</span></div></div>")
    p.append("<div class='navlabel'>Workspace</div>")
    p.append("<a class='navitem' href='/'>&#128269; Fleet Search</a>")
    p.append("<a class='navitem on' href='/fleetdex'>&#128218; Fleetdex</a>")
    p.append("<a class='navitem' href='/inference'>&#128200; Inference</a>")
    p.append("<div class='foot'>fleet admin &middot; %d nodes<br>%s</div>"
             % (len(NODES), html.escape(" · ".join(n for n, _ in NODES))))
    p.append("</div><div class='main'>")

    p.append("<div class='topbar'><h1>Fleetdex</h1>"
             "<span class='chip'>private curated index &middot; :8895</span>"
             "<span class='chip'><span class='livedot'></span>live</span></div>")

    p.append("<div class='kpis'>"
             "<div class='kpi'><div class='kv' id='k-pages'>&mdash;</div><div class='kl'>pages absorbed</div></div>"
             "<div class='kpi'><div class='kv' id='k-sources'>&mdash;</div><div class='kl'>ingestion channels</div></div>"
             "<div class='kpi'><div class='kv' id='k-domains'>&mdash;</div><div class='kl'>distinct domains</div></div>"
             "<div class='kpi'><div class='kv' id='k-size'>&mdash;</div><div class='kl'>index size</div></div>"
             "<div class='kpi'><div class='kv' id='k-gaps'>&mdash;</div><div class='kl'>open gaps</div></div>"
             "</div>")

    p.append("<div class='card'><h2>Search our index</h2>"
             "<div class='searchbar'><input id='fxq' placeholder='ask the private index... (Enter)'>"
             "<button id='fxqb'>Search</button></div>"
             "<div id='qres'></div></div>")

    p.append("<div class='grid32'>")
    p.append("<div class='card'><h2>Absorbed pages <span class='pill' id='ptotal'></span>"
             "<span class='muted' style='font-size:11px;text-transform:none'>&mdash; click a title to read it</span>"
             "<select id='fxsort' style='float:right;background:var(--card2);border:1px solid var(--border);"
             "color:var(--fg);border-radius:7px;padding:4px 8px;font-size:12px' title='sort order'>"
             "<option value='fetched'>newest first</option>"
             "<option value='title'>title A&#8211;Z</option>"
             "<option value='source'>by source</option></select></h2>"
             "<div id='fx-filterchip' class='muted' style='font-size:12px;margin-bottom:6px'></div>"
             "<div class='srcbar' id='topicbar' style='margin-bottom:6px' title='article topics'></div>"
             "<div class='muted' style='font-size:11px;margin:0 0 3px'>topics</div>"
             "<div class='srcbar' id='srcbar' style='margin-bottom:10px'></div>"
             "<div class='muted' style='font-size:11px;margin:-6px 0 6px'>pipelines (how pages entered the index)</div>"
             "<table><thead><tr><th>title</th><th></th></tr></thead>"
             "<tbody id='plist'></tbody></table>"
             "<div id='fxpager' style='margin-top:10px;display:none'></div>"
             "</div>")

    p.append("<div class='card'>"
             "<div class='fxtabs' id='fxtabs'>"
             "<button class='fxtab on' data-fxtab='analytics'>LEARNING ANALYTICS</button>"
             "<button class='fxtab' data-fxtab='gaps'>GAP QUERIES</button>"
             "<button class='fxtab' data-fxtab='props'>PROPOSALS</button>"
             "<button class='fxtab' data-fxtab='sources'>PIPELINES</button>"
             "</div>"
             "<div class='fxpanel on' id='fxp-analytics'><div id='analytics'></div></div>"
             "<div class='fxpanel' id='fxp-gaps'><div id='gaps'></div></div>"
             "<div class='fxpanel' id='fxp-props'><div id='props'></div></div>"
             "<div class='fxpanel' id='fxp-sources'><div id='breakdown'></div></div>"
             "</div>")

    p.append("</div>")  # grid32
    p.append("</div>")  # main
    p.append("</div>")  # shell

    p.append("<div id='veil'></div><div id='viewer'>"
             "<div id='vhead'><div class='vt'><h3 id='vtitle'></h3>"
             "<div class='muted' style='font-size:12px' id='vmeta'></div></div>"
             "<a id='vorig' class='pill' target='_blank'>open original &#8599;</a>"
             "<button id='vedit' style='cursor:pointer;background:none;border:1px solid var(--accent);"
             "color:var(--accent);border-radius:6px;padding:4px 10px'>&#9998; edit</button>"
             "<button id='vsave' style='display:none;cursor:pointer;background:var(--accent);border:1px solid var(--accent);"
             "color:#0d1117;font-weight:600;border-radius:6px;padding:4px 12px'>&#128190; save</button>"
             "<span id='vstat' class='muted' style='font-size:11px'></span>"
             "<button id='vclose' style='cursor:pointer;background:none;border:1px solid var(--bad);"
             "color:var(--bad);border-radius:6px;padding:4px 10px'>&#10005;</button></div>"
             "<div id='vbody'></div></div>")

    p.append("<script>" + JS_COMMON + FX_PAGE_JS + "</script>")
    p.append("</body></html>")
    return "".join(p)


INFER_JS = 'var INF = {lanes: [], prompts: [], sel: null};var INF_Q = \'\';var _infqT = null;\ndocument.addEventListener(\'DOMContentLoaded\', function(){\n  var el = document.getElementById(\'infq\');\n  if(el) el.oninput = function(){\n    clearTimeout(_infqT);\n    _infqT = setTimeout(function(){ INF_Q = el.value.trim(); infLoad(); }, 350);\n  };\n});\nfunction infSpark(vals, w, h, color){\n  vals = (vals||[]).filter(function(v){ return typeof v === \'number\' && isFinite(v); });\n  if(!vals.length) return \'<svg width="\'+w+\'" height="\'+h+\'"></svg>\';\n  var max = Math.max.apply(null, vals), min = Math.min.apply(null, vals);\n  if(max <= 0) max = 1;\n  var n = vals.length, step = n > 1 ? w/(n-1) : w;\n  var pts = vals.map(function(v,i){\n    var x = i*step;\n    var y = h - 2 - ((v - min) / ((max - min) || 1)) * (h - 4);\n    return x.toFixed(1)+\',\'+y.toFixed(1);\n  }).join(\' \');\n  var area = \'0,\'+h+\' \'+pts+\' \'+((n-1)*step).toFixed(1)+\',\'+h;\n  return \'<svg width="\'+w+\'" height="\'+h+\'" viewBox="0 0 \'+w+\' \'+h+\'" preserveAspectRatio="none">\'\n    + \'<polygon points="\'+area+\'" fill="\'+color+\'" opacity="0.14"/>\'\n    + \'<polyline points="\'+pts+\'" fill="none" stroke="\'+color+\'" stroke-width="1.6"/></svg>\';\n}\n\nfunction infGauge(label, val, unit, pct, color){\n  var p = Math.max(0, Math.min(100, pct||0));\n  return \'<div class="ig">\'\n    + \'<div class="igl"><span class="muted">\'+fxesc(label)+\'</span><b>\'+fxesc(val)+(unit||\'\')+\'</b></div>\'\n    + \'<span class="ibar"><i style="width:\'+p.toFixed(0)+\'%;background:\'+color+\'"></i></span></div>\';\n}\n\nfunction infTempColor(c){\n  c = parseFloat(c);\n  if(!isFinite(c)) return \'var(--muted)\';\n  if(c >= 85) return \'var(--bad)\';\n  if(c >= 70) return \'var(--warn)\';\n  return \'var(--good)\';\n}\n\nfunction renderLanes(){\n  var host = document.getElementById(\'lanes\');\n  if(!host) return;\n  if(!INF.lanes.length){\n    host.innerHTML = \'<div class="muted">no lane telemetry yet &mdash; is inference-collector running?</div>\';\n    return;\n  }\n  host.innerHTML = INF.lanes.map(function(L){\n    var gpu = L.gpu || {}, live = L.live || {};\n    var hist = L.tok_hist || [];\n    var curTok = live.tok_s;\n    var state = live.state || (L.reachable ? \'idle\' : \'down\');\n    var stateCls = (!L.reachable) ? \'bad\' : (state === \'generating\' || state === \'prefill\' ? \'good\' : \'muted\');\n    var slots = live.slots || {};\n    var h = \'<div class="lane\' + (L.reachable ? \'\' : \' lane-down\') + \'">\';\n    h += \'<div class="lanehead"><div><b>\'+fxesc(L.node)+\'</b> <span class="pill">\'+fxesc(L.engine)+\'</span></div>\'\n       + \'<div class="muted" style="font-size:11.5px">\'+fxesc(L.model)+\'</div></div>\';\n    // throughput headline\n    h += \'<div class="lanetok"><div class="big">\'+(curTok!=null ? curTok.toFixed(0) : \'&mdash;\')\n       + \'<span class="unit">tok/s</span></div>\'\n       + \'<span class="pill \'+stateCls+\'">\'+fxesc(state)+\'</span></div>\';\n    // sparkline of recent tok/s\n    h += \'<div class="lanespark">\'+infSpark(hist, 260, 40, \'var(--accent)\')+\'</div>\';\n    if(hist.length){\n      var nz = hist.filter(function(v){return v>0;});\n      if(nz.length){\n        var avg = nz.reduce(function(a,b){return a+b;},0)/nz.length;\n        var peak = Math.max.apply(null, nz);\n        h += \'<div class="muted" style="font-size:11px">avg \'+avg.toFixed(0)+\' &middot; peak \'+peak.toFixed(0)+\' tok/s</div>\';\n      }\n    }\n    // prefill / slots\n    var meta = [];\n    if(live.prefill_tok_s != null) meta.push(\'prefill \'+live.prefill_tok_s.toFixed(0)+\' t/s\');\n    if(slots.total != null) meta.push((slots.active!=null?slots.active:0)+\'/\'+slots.total+\' slots\');\n    if(L.queued) meta.push(L.queued+\' queued\');\n    if(L.prompts_recorded) meta.push(L.prompts_recorded+\' prompts\');\n    if(L.avg_latency_ms) meta.push(\'avg \'+L.avg_latency_ms+\'ms\');\n    if(meta.length) h += \'<div class="muted" style="font-size:11.5px;margin-top:4px">\'+meta.join(\' &middot; \')+\'</div>\';\n    // GPU gauges\n    h += \'<div class="lanegpu">\';\n    if(gpu.temp_c != null && gpu.temp_c !== \'\'){\n      var tc = parseFloat(gpu.temp_c);\n      h += infGauge(\'GPU temp\', tc.toFixed(0), \'&deg;C\', (tc/100)*100, infTempColor(tc));\n    }\n    if(gpu.fan_pct != null && gpu.fan_pct !== \'\'){\n      h += infGauge(\'fan\', gpu.fan_pct, \'%\', parseFloat(gpu.fan_pct), \'var(--accent)\');\n    } else if(gpu.fan_rpm != null){\n      h += infGauge(\'fan\', gpu.fan_rpm, \' rpm\', Math.min(100,(gpu.fan_rpm/2500)*100), \'var(--accent)\');\n    }\n    if(gpu.util_pct != null && gpu.util_pct !== \'\'){\n      h += infGauge(\'util\', gpu.util_pct, \'%\', parseFloat(gpu.util_pct), \'var(--warn)\');\n    }\n    if(gpu.watts != null && gpu.watts !== \'\'){\n      h += infGauge(\'power\', parseFloat(gpu.watts).toFixed(0), \'W\', Math.min(100,(parseFloat(gpu.watts)/250)*100), \'var(--good)\');\n    }\n    if(gpu.clock_mhz != null && gpu.clock_mhz !== \'\'){\n      h += \'<div class="igl"><span class="muted">clock</span><b>\'+fxesc(gpu.clock_mhz)+\' MHz</b></div>\';\n    }\n    if(gpu.temps_c && gpu.temps_c.length){\n      h += \'<div class="igl"><span class="muted">sensors</span><b>\'+gpu.temps_c.map(function(t){return t.toFixed(0)+\'\\u00b0\';}).join(\' \')+\'</b></div>\';\n    }\n    h += \'</div>\';\n    // recent request rows (basalt gives rich per-request detail)\n    if(L.requests && L.requests.length){\n      h += \'<table class="lanetbl"><tr><th>req</th><th class="num">tok/s</th><th class="num">out</th><th class="num">ttft</th></tr>\';\n      L.requests.slice(0,6).forEach(function(r){\n        h += \'<tr><td class="muted">\'+fxesc(r.id)+\'</td><td class="num">\'+(r.tok_s!=null?r.tok_s.toFixed(0):\'&mdash;\')\n          +\'</td><td class="num">\'+(r.otok!=null?r.otok:\'&mdash;\')+\'</td><td class="num">\'+(r.ttft!=null?r.ttft.toFixed(2)+\'s\':\'&mdash;\')+\'</td></tr>\';\n      });\n      h += \'</table>\';\n    }\n    h += \'</div>\';\n    return h;\n  }).join(\'\');\n  var ndHtml = (INF.nodes || []).map(infNodeRow).join(\'\');\n  if(ndHtml){ host.innerHTML += \'<div class="nodestrip">\' + ndHtml + \'</div>\'; }\n}\n\nfunction infNodeRow(N){\n  if(!N) return \'\';\n  var t = N.cpu_temp_c;\n  var fans = (N.fans || []).map(function(f){ return (f.rpm != null ? f.rpm : \'?\') + \' rpm\'; }).join(\', \');\n  var ld = (N.load || []).map(function(x){ return (x||0).toFixed(1); }).join(\' / \');\n  var g = (N.gpus && N.gpus[0]) || null;\n  var reach = N.reachable === false ? \' <span class="pill bad">stale</span>\' : \'\';\n  return \'<div class="nodechip"><b>\' + fxesc(N.node || \'?\') + \'</b>\'\n    + (t != null ? \' <span class="pill">\' + t.toFixed(0) + \'&deg;C</span>\' : \'\')\n    + (N.mb_temp_c != null ? \' <span class="muted">mb \' + N.mb_temp_c.toFixed(0) + \'&deg;C</span>\' : \'\')\n    + (fans ? \' <span class="muted">\' + fxesc(fans) + \'</span>\' : \'\')\n    + (ld ? \' <span class="muted">load \' + ld + \'</span>\' : \'\')\n    + (g && g.temp_c != null ? \' <span class="pill warn">gpu \' + g.temp_c.toFixed(0) + \'&deg;C</span>\' : \'\')\n    + reach + \'</div>\';\n}\n\nfunction fmtWhen(ts){\n  if(!ts) return \'?\';\n  var d = new Date(ts*1000);\n  var mo = [\'Jan\',\'Feb\',\'Mar\',\'Apr\',\'May\',\'Jun\',\'Jul\',\'Aug\',\'Sep\',\'Oct\',\'Nov\',\'Dec\'][d.getMonth()];\n  var hr = d.getHours(), ap = hr >= 12 ? \'PM\' : \'AM\';\n  var h12 = hr % 12; if(h12 === 0) h12 = 12;\n  var mm = (\'0\'+d.getMinutes()).slice(-2), ss = (\'0\'+d.getSeconds()).slice(-2);\n  return mo+\' \'+(\'0\'+d.getDate()).slice(-2)+\', \'+(\'0\'+h12).slice(-2)+\':\'+mm+\':\'+ss+\' \'+ap;\n}\n\nfunction infConvKey(p){\n  if(p.conv_id) return \'x\' + p.conv_id;\n  var s = (p.system || \'\') + \'|\' + (p.preview || \'\');\n  var h = 5381;\n  for(var i = 0; i < s.length; i++){\n    h = ((h * 33) ^ s.charCodeAt(i)) >>> 0;\n  }\n  return \'y\' + h.toString(36);\n}\n\nfunction infGroupRuns(list){\n  var out = [], idx = {};\n  list.forEach(function(p){\n    if(p.run_id){\n      if(!(p.run_id in idx)){\n        idx[p.run_id] = out.length;\n        out.push({run:{kind:\'fanout\', id:p.run_id, ts:p.ts, rows:[]}, p:null});\n      }\n      out[idx[p.run_id]].run.rows.push(p);\n      return;\n    }\n    if(!p.fanout){\n      var ck = infConvKey(p);\n      if(!(ck in idx)){\n        idx[ck] = out.length;\n        out.push({run:{kind:\'conv\', id:ck, ts:p.ts, rows:[]}, p:null});\n      }\n      out[idx[ck]].run.rows.push(p);\n      return;\n    }\n    out.push({run:null, p:p});\n  });\n  return out;\n}\n\nfunction infRowHtml(p, indented){\n  var st = p.status || 0;\n  var stCls = (st >= 200 && st < 300) ? \'good\' : \'bad\';\n  var laneCls = p.lane === \'the aggregator node\' ? \'accent\' : \'warn\';\n  var sflag = p.stream ? \' <span class="pill muted">str</span>\' : \'\';\n  var ttft = (p.ttft_ms != null) ? (p.ttft_ms >= 1000 ? (p.ttft_ms/1000).toFixed(1)+\'s\' : p.ttft_ms+\'ms\') : \'&mdash;\';\n  var cls = \'prow\' + (indented ? \' subrow\' : \'\');\n  var laneCell = \'<span class="pill \' + laneCls + \'">\' + fxesc(p.lane) + \'</span>\' + sflag\n    + ((indented || !p.fanout) ? \'\' : \' <span class="pill">fan-out</span>\');\n  return \'<tr class="\' + cls + \'" data-id="\' + fxesc(p.id) + \'">\'\n    + \'<td class="muted" style="white-space:nowrap">\' + fxesc(fmtWhen(p.ts)) + \'</td>\'\n    + \'<td>\' + laneCell + \'</td>\'\n    + \'<td class="pprev">\' + fxesc(p.preview || \'(no text)\') + \'</td>\'\n    + \'<td class="num">\' + (p.response_tokens!=null?p.response_tokens:\'&mdash;\') + \'</td>\'\n    + \'<td class="num muted">\' + (p.prompt_tokens!=null?p.prompt_tokens:\'&mdash;\') + \'</td>\'\n    + \'<td class="num">\' + ttft + \'</td>\'\n    + \'<td class="num">\' + (p.latency_ms!=null?p.latency_ms:\'&mdash;\') + \'</td>\'\n    + \'<td class="num"><span class="pill \' + stCls + \'">\' + st + \'</span></td></tr>\';\n}\n\nfunction renderPrompts(){\n  var host = document.getElementById(\'prompts\');\n  if(!host) return;\n  if(!INF.prompts.length){\n    host.innerHTML = \'<div class="muted">no prompts recorded yet</div>\';\n    return;\n  }\n  var groups = infGroupRuns(INF.prompts);\n  var h = \'<table class="ptbl"><thead><tr><th>when</th><th>lane</th><th>prompt</th>\'\n    + \'<th class="num">out</th><th class="num">in</th><th class="num">ttft</th><th class="num">ms</th><th></th></tr></thead><tbody>\';\n  var runSeq = 0;\n  groups.forEach(function(g){\n    if(g.run){\n      var rid = g.run.id;\n      var gid = \'run\' + (runSeq++);\n      var lanes = {};\n      g.run.rows.forEach(function(r){ lanes[r.lane] = 1; });\n      var laneNames = Object.keys(lanes);\n      var totOut = 0;\n      g.run.rows.forEach(function(r){ totOut += (r.response_tokens||0); });\n      h += \'<tr class="prow runrow" data-run="\' + gid + \'">\'\n        + \'<td class="muted" style="white-space:nowrap">\' + fxesc(fmtWhen(g.run.ts)) + \'</td>\'\n        + \'<td>\' + laneNames.map(function(l){\n              return \'<span class="pill \' + (l === \'the aggregator node\' ? \'accent\' : \'warn\') + \'">\' + fxesc(l) + \'</span>\';\n            }).join(\' \') + \'</td>\'\n        + \'<td class="pprev"><span class="runchev">&#9656;</span> \' + (g.run.kind === \'conv\' ? \'conversation &middot; \' : \'fan-out run &middot; \') + g.run.rows.length + (g.run.kind === \'conv\' ? \' turns\' : \' sub-prompts\')\n        + \' &middot; <span class="muted">\' + (laneNames.length === 1 ? \'1 lane\' : laneNames.length + \' lanes\') + \' &middot; \' + totOut + \' out tok</span></td>\'\n        + \'<td class="num">\' + totOut + \'</td>\'\n        + \'<td class="num"></td>\'\n        + \'<td class="num"></td>\'\n        + \'<td class="num"></td>\'\n        + \'<td class="num"><span class="pill good">\' + g.run.rows.length + \'</span></td></tr>\';\n      g.run.rows.forEach(function(p){\n        h += \'<tr class="subrow" style="display:none" data-parent="\' + gid + \'">\'\n          + \'<td></td><td></td><td></td><td></td><td></td><td></td><td></td><td></td></tr>\';\n      });\n      // real sub rows built by JS after injection\n      g.run._subhtml = g.run.rows.map(function(p){ return infRowHtml(p, true); }).join(\'\');\n    } else {\n      h += infRowHtml(g.p, false);\n    }\n  });\n  h += \'</tbody></table>\';\n  host.innerHTML = h;\n  // fill real sub rows + wire events\n  var gi = 0;\n  groups.forEach(function(g){\n    if(!g.run) return;\n    var gid = \'run\' + (gi++);\n    var subs = host.querySelectorAll(\'tr.subrow[data-parent="\' + gid + \'"]\');\n    var htmls = g.run._subhtml;\n    var tmp = document.createElement(\'tbody\');\n    tmp.innerHTML = htmls;\n    var real = tmp.querySelectorAll(\'tr\');\n    for(var k = 0; k < subs.length && k < real.length; k++){\n      subs[k].innerHTML = real[k].innerHTML;\n      subs[k].setAttribute(\'data-id\', real[k].getAttribute(\'data-id\'));\n    }\n  });\n  host.querySelectorAll(\'tr.runrow\').forEach(function(tr, i){\n    if(INF_OPEN[\'run\' + i]){\n      tr.setAttribute(\'data-open\', \'1\');\n      var ch0 = tr.querySelector(\'.runchev\');\n      if(ch0) ch0.innerHTML = \'&#9662;\';\n      host.querySelectorAll(\'tr.subrow[data-parent="\' + (\'run\' + i) + \'"]\').forEach(function(sr){ sr.style.display = \'\'; });\n    }\n    tr.onclick = function(){\n      var gid = tr.getAttribute(\'data-run\');\n      var show = tr.getAttribute(\'data-open\') !== \'1\';\n      tr.setAttribute(\'data-open\', show ? \'1\' : \'0\');\n      host.querySelectorAll(\'tr.subrow[data-parent="\' + gid + \'"]\').forEach(function(sr){\n        sr.style.display = show ? \'\' : \'none\';\n      });\n      var chev = tr.querySelector(\'.runchev\');\n      if(chev) chev.innerHTML = show ? \'&#9662;\' : \'&#9656;\';\n    };\n  });\n  host.querySelectorAll(\'tr.prow:not(.runrow)\').forEach(function(tr){\n    tr.onclick = function(){ infOpen(tr.getAttribute(\'data-id\')); };\n  });\n  host.querySelectorAll(\'tr.subrow\').forEach(function(tr){\n    tr.onclick = function(ev){ ev.stopPropagation(); infOpen(tr.getAttribute(\'data-id\')); };\n  });\n}\n\n\n\nfunction infOpen(id){\n  var v = document.getElementById(\'veil\'), box = document.getElementById(\'iviewer\');\n  if(!v || !box) return;\n  fxj(\'/inference/api/prompt?id=\'+encodeURIComponent(id)).then(function(p){\n    if(p.error){ return; }\n    INF.sel = p;\n    document.getElementById(\'ititle\').textContent = p.preview || p.id;\n    var meta = [];\n    meta.push(fmtWhen(p.ts));\n    meta.push(p.lane + \' · \' + p.engine);\n    if(p.model) meta.push(p.model);\n    if(p.latency_ms != null) meta.push(p.latency_ms+\'ms\');\n    if(p.response_tokens != null) meta.push(p.response_tokens+\' out tok\');\n    if(p.prompt_tokens != null) meta.push(p.prompt_tokens+\' in tok\');\n    if(p.ttft_ms != null) meta.push(\'ttft \'+p.ttft_ms+\'ms\');\n    if(p.finish_reason) meta.push(\'finish: \'+p.finish_reason);\n    if(p.nturns) meta.push(p.nturns+\' turns\');\n    if(p.stream) meta.push(\'stream\');\n    if(p.run_id) meta.push(\'run \' + p.run_id);\n    if(p.fanout) meta.push(\'fan-out sub-call\');\n    document.getElementById(\'imeta\').textContent = meta.join(\'  ·  \');\n    var body = [];\n    body.push(\'<div class="iblock"><div class="ilabel">prompt</div><div class="itext">\'+fxesc(p.prompt || \'(none)\')+\'</div></div>\');\n    if(p.system){\n      body.push(\'<div class="iblock"><div class="ilabel">system</div><div class="itext sys">\'+fxesc(p.system)+\'</div></div>\');\n    }\n    var par = p.params || {};\n    var pk = Object.keys(par).filter(function(k){ return par[k]!=null; });\n    if(pk.length){\n      body.push(\'<div class="iblock"><div class="ilabel">params</div><div class="itext muted">\'\n        + fxesc(pk.map(function(k){ return k+\'=\'+par[k]; }).join(\'  \')) + \'</div></div>\');\n    }\n    body.push(\'<div class="iblock"><div class="ilabel">response</div><div class="itext resp">\'\n      + fxesc(p.response || \'(no response recorded)\') + \'</div></div>\');\n    document.getElementById(\'ibody\').innerHTML = body.join(\'\');\n    v.style.display = \'block\'; box.style.display = \'flex\';\n  }).catch(function(){});\n}\n\nfunction infClose(){\n  var v = document.getElementById(\'veil\'), box = document.getElementById(\'iviewer\');\n  if(v) v.style.display = \'none\';\n  if(box) box.style.display = \'none\';\n  INF.sel = null;\n}\n\nvar INF_OPEN = {};\nfunction infLoad(){\n  var host0 = document.getElementById(\'prompts\');\n  if(host0){\n    host0.querySelectorAll(\'tr.runrow\').forEach(function(tr){\n      if(tr.getAttribute(\'data-open\') === \'1\')\n        INF_OPEN[tr.getAttribute(\'data-run\')] = 1;\n    });\n  }\n  if(Object.keys(INF_OPEN).length){ return; }\n  fxj(\'/inference/api/lanes\').then(function(d){\n    INF.lanes = d.lanes || [];\n    INF.nodes = d.nodes || [];\n    renderLanes();\n    var u = document.getElementById(\'inf-updated\');\n    if(u){ u.textContent = \'updated \' + new Date().toTimeString().slice(0,8); }\n  }).catch(function(){});\n  fxj(\'/inference/api/prompts?limit=60&q=\'+encodeURIComponent(INF_Q)\').then(function(d){\n    INF.prompts = d.prompts || [];\n    renderPrompts();\n    var c = document.getElementById(\'inf-count\');\n    if(c) c.textContent = d.total || 0;\n  }).catch(function(){});\n}\n\ndocument.addEventListener(\'DOMContentLoaded\', function(){\n  var cl = document.getElementById(\'iclose\');\n  if(cl) cl.onclick = infClose;\n  var ve = document.getElementById(\'veil\');\n  if(ve) ve.onclick = infClose;\n  document.addEventListener(\'keydown\', function(e){ if(e.key === \'Escape\') infClose(); });\n});\n\ninfLoad();\nsetInterval(infLoad, 4000);'

INFER_CSS = """
.lanes{display:grid;grid-template-columns:repeat(auto-fit,minmax(320px,1fr));gap:14px}
.lane{background:var(--card2);border:1px solid var(--border);border-radius:10px;padding:14px 16px}
.lane-down{opacity:.55}
.lanehead{display:flex;justify-content:space-between;align-items:baseline;gap:8px;flex-wrap:wrap;margin-bottom:8px}
.lanetok{display:flex;align-items:center;gap:10px;margin-bottom:6px}
.lanetok .big{font-size:30px;font-weight:600;line-height:1}
.lanetok .unit{font-size:13px;color:var(--muted);margin-left:4px;font-weight:400}
.lanespark{margin:4px 0 2px}
.lanespark svg{display:block;width:100%;height:40px}
.lanegpu{display:grid;grid-template-columns:1fr 1fr;gap:6px 14px;margin-top:10px}
.ig .igl{display:flex;justify-content:space-between;font-size:12px;margin-bottom:2px}
.ibar{display:block;height:5px;background:rgba(255,255,255,.07);border-radius:3px;overflow:hidden}
.ibar i{display:block;height:100%;border-radius:3px}
.lanetbl{width:100%;margin-top:10px;font-size:11.5px;border-collapse:collapse}
.lanetbl th{text-align:left;color:var(--muted);font-weight:500;padding:2px 4px;border-bottom:1px solid var(--border)}
.lanetbl td{padding:2px 4px;border-bottom:1px solid rgba(255,255,255,.04)}
.ptbl{width:100%;border-collapse:collapse;font-size:13px}
.ptbl th{text-align:left;color:var(--muted);font-weight:500;padding:6px 8px;border-bottom:1px solid var(--border);font-size:11.5px}
.ptbl td{padding:7px 8px;border-bottom:1px solid rgba(255,255,255,.04);vertical-align:top}
.ptbl tr.subrow td{padding-left:26px;background:rgba(255,255,255,.02);font-size:12.5px}
.ptbl tr.runrow td{background:rgba(122,162,247,.05);cursor:pointer}
.ptbl tr.runrow:hover td{background:rgba(122,162,247,.09)}
.runchev{display:inline-block;width:14px;color:var(--muted)}
.hidden{display:none}
.nodestrip{display:flex;gap:10px;flex-wrap:wrap;margin-top:12px}
.nodechip{background:rgba(255,255,255,.03);border:1px solid var(--border);border-radius:8px;padding:6px 10px;font-size:12px;display:flex;gap:8px;align-items:center}
tr.prow{cursor:pointer}
tr.prow:hover{background:rgba(88,166,255,.07)}
.pprev{max-width:420px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.pill.accent{border-color:var(--accent);color:var(--accent)}
#veil{display:none;position:fixed;inset:0;background:rgba(0,0,0,.7);z-index:50}
#iviewer{display:none;position:fixed;top:4vh;left:50%;transform:translateX(-50%);width:min(960px,94vw);
max-height:92vh;z-index:51;background:var(--card);border:1px solid var(--border);border-radius:12px;
flex-direction:column;overflow:hidden}
#ihead{display:flex;align-items:center;gap:12px;padding:14px 18px;border-bottom:1px solid var(--border)}
#ihead .it{flex:1;min-width:0}
#ihead h3{margin:0;font-size:16px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
#ibody{overflow:auto;padding:16px 20px}
.iblock{margin-bottom:16px}
.ilabel{font-size:11px;text-transform:uppercase;letter-spacing:.6px;color:var(--muted);margin-bottom:5px}
.itext{white-space:pre-wrap;font-size:13.5px;line-height:1.6;background:var(--card2);
border:1px solid var(--border);border-radius:8px;padding:10px 12px;max-height:34vh;overflow:auto}
.itext.resp{border-left:3px solid var(--good)}
.itext.sys{border-left:3px solid var(--warn);font-size:12.5px}
"""


def render_inference():
    p = []
    p.append("<!DOCTYPE html><html lang='en'><head><meta charset='utf-8'>")
    p.append("<title>Fleet Console — Inference</title>")
    p.append("<style>" + CSS + INFER_CSS + "</style></head><body>")

    p.append("<div class='shell'><div class='sidebar'>")
    p.append("<div class='brand'><div class='mark'>&#128269;</div>"
             "<div class='bt'><b>Fleet Console</b><span>custom search area</span></div></div>")
    p.append("<div class='navlabel'>Workspace</div>")
    p.append("<a class='navitem' href='/'>&#128269; Fleet Search</a>")
    p.append("<a class='navitem' href='/fleetdex'>&#128218; Fleetdex</a>")
    p.append("<a class='navitem on' href='/inference'>&#128200; Inference</a>")
    p.append("<div class='foot'>fleet admin &middot; %d nodes<br>%s</div>"
             % (len(NODES), html.escape(" · ".join(n for n, _ in NODES))))
    p.append("</div><div class='main'>")

    p.append("<div class='topbar'><h1>Inference</h1>"
             "<span class='chip'>GPU lanes &middot; basalt + llama.cpp</span>"
             "<span class='chip'><span class='livedot'></span>live &middot; <span id='inf-updated'>&mdash;</span></span>"
             "<span class='chip'>prompts <b id='inf-count'>&mdash;</b></span></div>")

    p.append("<div class='card'><h2>Lane throughput &amp; thermals</h2>"
             "<div class='muted' style='font-size:11.5px;margin-bottom:10px'>decode tok/s stream, GPU temp/fan/power per lane &mdash; "
             "sparkline is the recent tok/s history</div>"
             "<div class='lanes' id='lanes'><div class='muted'>loading&hellip;</div></div></div>")

    p.append("<div class='card'><h2>Prompt history <span class='pill'>click a row for the response</span>"
             "<input id='infq' placeholder='search prompts...' style='float:right;background:var(--card2);border:1px solid var(--border);"
             "color:var(--fg);border-radius:7px;padding:5px 10px;font-size:12px;width:220px'></h2>"
             "<div class='muted' style='font-size:11.5px;margin-bottom:8px'>every prompt sent through the "
             "promptlog sidecar (:8892), newest first &mdash; click to see the full response</div>"
             "<div id='prompts'><div class='muted'>loading&hellip;</div></div></div>")

    p.append("</div>")  # main
    p.append("</div>")  # shell

    p.append("<div id='veil'></div><div id='iviewer'>"
             "<div id='ihead'><div class='it'><h3 id='ititle'></h3>"
             "<div class='muted' style='font-size:12px' id='imeta'></div></div>"
             "<button id='iclose' style='cursor:pointer;background:none;border:1px solid var(--bad);"
             "color:var(--bad);border-radius:6px;padding:4px 10px'>&#10005;</button></div>"
             "<div id='ibody'></div></div>")

    p.append("<script>" + JS_COMMON + "\n" + INFER_JS + "</script>")
    p.append("</body></html>")
    return "".join(p)



class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a): pass

    def _send(self, code, data):
        body = json.dumps(data).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_html(self, code, html_text):
        body = html_text.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store, must-revalidate")
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        qs = urllib.parse.urlsplit(self.path)
        if qs.path.startswith("/fleetdex/"):
            target = qs.path[len("/fleetdex/"):]
            length = int(self.headers.get("Content-Length", 0) or 0)
            raw = self.rfile.read(length) if length else b"{}"
            try:
                _hdrs = {"Content-Type": "application/json",
                         "User-Agent": "fleet-dashboard/2.0"}
                try:
                    _tk = open(os.path.expanduser("~/.fleetdex_token")).read().strip()
                    if _tk:
                        _hdrs["Authorization"] = "Bearer " + _tk
                except Exception:
                    pass
                req = urllib.request.Request(FLEETDEX + "/" + target,
                                             data=raw, headers=_hdrs)
                with urllib.request.urlopen(req, timeout=60) as r:
                    self._send(r.status, json.loads(r.read().decode("utf-8", "replace")))
            except urllib.error.HTTPError as he:
                try:
                    body = json.loads(he.read().decode("utf-8", "replace"))
                except Exception:
                    body = {"error": "upstream %d" % he.code}
                self._send(he.code, body)
            except Exception as e:
                self._send(502, {"error": "fleetdex unreachable", "detail": str(e)[:120]})
            return
        if qs.path == "/admin/action":
            length = int(self.headers.get("Content-Length", 0) or 0)
            try:
                body = json.loads(self.rfile.read(length) or b"{}")
            except Exception:
                body = {}
            act = body.get("act", "")
            url = body.get("url", "")
            target = {"approve": "/admin/approve", "reject": "/admin/reject", "delete": "/admin/delete", "gap_delete": "/admin/gaps/delete",
                      "gaps_reset": "/admin/gaps/reset"}.get(act)
            if not target:
                self._send(400, {"error": "unknown action"})
                return
            try:
                _hdrs = {"Content-Type": "application/json",
                         "User-Agent": "fleet-dashboard/2.0"}
                try:
                    _tk = open(os.path.expanduser("~/.fleetdex_token")).read().strip()
                    if _tk:
                        _hdrs["Authorization"] = "Bearer " + _tk
                except Exception:
                    pass
                req = urllib.request.Request(
                    FLEETDEX + target,
                    data=json.dumps({"url": url, "query": body.get("query", "")}).encode(),
                    headers=_hdrs)
                with urllib.request.urlopen(req, timeout=10) as r:
                    self._send(r.status, json.loads(r.read().decode()))
            except urllib.error.HTTPError as he:
                try:
                    body = json.loads(he.read().decode("utf-8", "replace"))
                except Exception:
                    body = {"error": "upstream %d" % he.code}
                self._send(he.code, body)
            except Exception as e:
                self._send(502, {"error": "index server unreachable", "detail": str(e)[:120]})
            return
        self._send(404, {"error": "not found"})

    def do_GET(self):
        qs = urllib.parse.urlsplit(self.path)

        if qs.path.startswith("/fleetdex/"):
            target = qs.path[len("/fleetdex/"):]
            q = ("?" + qs.query) if qs.query else ""
            if target == "data":
                out = {"stats": None, "gaps": None, "props": [], "pages": []}
                try:
                    out["stats"] = _get(FLEETDEX + "/stats", timeout=6)
                except Exception:
                    pass
                try:
                    pg = _get(FLEETDEX + "/pages?limit=200", timeout=8)
                    out["pages"] = pg.get("pages", [])
                    out["pages_total"] = pg.get("total", len(out["pages"]))
                except Exception:
                    pass
                try:
                    out["gaps"] = _get(FLEETDEX + "/gaps?limit=20", timeout=6)
                except Exception:
                    pass
                try:
                    pr = _get(FLEETDEX + "/admin/proposals", timeout=6)
                    out["props"] = pr.get("proposed", [])
                except Exception:
                    pass
                try:
                    out["analytics"] = _get(FLEETDEX + "/analytics", timeout=6)
                except Exception:
                    out["analytics"] = None
                try:
                    out["topics"] = _get(FLEETDEX + "/topics", timeout=6)
                except Exception:
                    out["topics"] = None
                self._send(200, out)
                return
            try:
                _hdrs = {"User-Agent": "fleet-dashboard/2.0"}
                try:
                    _tk = open(os.path.expanduser("~/.fleetdex_token")).read().strip()
                    if _tk:
                        _hdrs["Authorization"] = "Bearer " + _tk
                except Exception:
                    pass
                req = urllib.request.Request(
                    FLEETDEX + "/" + target + q, headers=_hdrs)
                with urllib.request.urlopen(req, timeout=15) as r:
                    self._send(r.status, json.loads(r.read().decode("utf-8", "replace")))
            except urllib.error.HTTPError as he:
                # propagate the upstream status (404 etc.) instead of masking as 502
                try:
                    body = json.loads(he.read().decode("utf-8", "replace"))
                except Exception:
                    body = {"error": "upstream %d" % he.code}
                self._send(he.code, body)
            except Exception as e:
                self._send(502, {"error": "fleetdex unreachable", "detail": str(e)[:120]})
            return

        if qs.path.startswith("/inference/api/"):
            target = qs.path[len("/inference/api/"):]
            q = ("?" + qs.query) if qs.query else ""
            try:
                req = urllib.request.Request(PROMPTLOG + "/api/" + target + q,
                                             headers={"User-Agent": "fleet-dashboard/2.0"})
                with urllib.request.urlopen(req, timeout=15) as r:
                    self._send(r.status, json.loads(r.read().decode("utf-8", "replace")))
            except urllib.error.HTTPError as he:
                try:
                    body = json.loads(he.read().decode("utf-8", "replace"))
                except Exception:
                    body = {"error": "upstream %d" % he.code}
                self._send(he.code, body)
            except Exception as e:
                self._send(502, {"error": "promptlog unreachable", "detail": str(e)[:120]})
            return

        try:
            _ap = 1
            for _k, _v in urllib.parse.parse_qs(qs.query).items():
                if _k == "apage":
                    try: _ap = max(1, int(_v[0]))
                    except Exception: _ap = 1
            collect(apage=_ap)
            if qs.path == "/fleetdex":
                self._send_html(200, render_fleetdex())
                return
            if qs.path == "/inference":
                self._send_html(200, render_inference())
                return
            if qs.path in ("/", ""):
                ap = 1
                for k, v in urllib.parse.parse_qs(qs.query).items():
                    if k == "apage":
                        try: ap = max(1, int(v[0]))
                        except Exception: ap = 1
                self._send_html(200, render_home(apage=ap))
                return
            self._send_html(404, "<h1>404</h1>")
        except Exception as e:
            self.send_response(500)
            self.send_header("Content-Type", "text/plain")
            self.end_headers()
            self.wfile.write(("dashboard error: %s" % e).encode())


def main():
    srv = ThreadingHTTPServer((LISTEN_HOST, LISTEN_PORT), Handler)
    import sys
    sys.stderr.write("fleet console listening on %s:%d\n" % (LISTEN_HOST, LISTEN_PORT))
    srv.serve_forever()


if __name__ == "__main__":
    main()