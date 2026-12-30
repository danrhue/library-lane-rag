#!/usr/bin/env python3
"""Corpus watchdog: scan stored pages for harvest-quality degradation and
repair them automatically.

Detects three failure signatures (the ones seen in the wild):
  1. orphaned code  - code-signature lines (def/if/return/import/.get()...)
                     sitting OUTSIDE fenced blocks = shredded code markup
                     (e.g. Claude cookbook <div data-code-line> pattern)
  2. blank-split    - fenced blocks where >35% of lines are blank (the
                     double-spacing artifact)
  3. run-on prose   - very long single-line paragraphs (collapse bug)

For each flagged page: re-fetch, re-extract with the current (fixed)
harvester, keep the new body only if it scores better AND preserves content.
Commits per-page (short transactions) so the live recall server is never
blocked for long. WAL mode + busy_timeout.

Runs from cron every 30 minutes; idempotent (already-good pages skipped
by the score gate). Logs to /tmp/corpus-watchdog.log.
"""
import os, sys, time, sqlite3, re, hashlib

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import importlib.util
_spec = importlib.util.spec_from_file_location(
    "fi", os.path.join(os.path.dirname(os.path.abspath(__file__)), "fleet-index.py"))
fi = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(fi)
import sys as _sys
_sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import fleet_fetch as ff

DB = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fleet-index.db")

SIG = re.compile(r'^\s*(def \w+\(|if \w+ ==|return \w|import \w|from \w+ import|'
                 r'class \w+\(|console\.log|await \w|\w+\.get\()')

def fences(body):
    return re.findall(r'```(\w*)\n(.*?)```', body, re.S)

def degrade_score(body):
    """Higher = more degraded. 0 = clean."""
    if not body:
        return 0
    # 1. orphaned code lines outside fences
    infence = False
    orphan = 0
    for l in body.split("\n"):
        if l.strip().startswith("```"):
            infence = not infence
            continue
        if not infence and SIG.match(l):
            orphan += 1
    # 2. blank-split fences
    blank_split = 0
    for lang, code in fences(body):
        lines = code.split("\n")
        nb = [x for x in lines if x.strip()]
        if len(nb) >= 4:
            blank = sum(1 for x in lines if not x.strip()) / max(len(lines), 1)
            if blank > 0.35:
                blank_split += 1
    # 3. run-on prose: single lines > 3000 chars with no punctuation breaks
    runon = sum(1 for l in body.split("\n") if len(l) > 3000)
    return orphan * 2 + blank_split * 3 + runon * 2


def structural_census(body):
    """Count meaningful artifacts in a stored body. Used to compare source vs
    stored structure (e.g. source has 41 code blocks but stored has 0 fences)."""
    if not body:
        return {"fences": 0, "tables": 0, "headings": 0, "words": 0}
    fence_count = len(re.findall(r"```", body)) // 2
    table_rows = len([l for l in body.split("\n") if l.strip().startswith("|")])
    headings = len([l for l in body.split("\n") if l.strip().startswith("#")])
    return {"fences": fence_count, "tables": table_rows,
            "headings": headings, "words": len(body.split())}


def source_census(html):
    """Count meaningful source elements in raw HTML for comparison."""
    if not html:
        return {"code": 0, "tables": 0, "headings": 0, "words": 0}
    code = len(re.findall(r"<pre\b|<code\b|data-code-line|data-line=", html, re.I))
    tables = len(re.findall(r"<table\b", html, re.I))
    headings = len(re.findall(r"<h[1-6]\b", html, re.I))
    txt = re.sub(r"<(script|style|noscript)\b[^>]*>[\s\S]*?</\1>", " ", html, flags=re.I)
    txt = re.sub(r"<[^>]+>", " ", txt)
    import html as _hm
    txt = _hm.unescape(txt)
    words = len(re.sub(r"\s+", " ", txt).split())
    return {"code": code, "tables": tables, "headings": headings, "words": words}


def completeness_flag(body, html):
    """Detect silent content loss: stored body drastically smaller than the
    source, or missing structural artifacts the source clearly has. Returns
    a penalty score (0 = fine) and a reason string."""
    sc = source_census(html)
    bc = structural_census(body)
    # size ratio: stored words vs source visible words
    if sc["words"] >= 800:
        ratio = bc["words"] / max(sc["words"], 1)
        if ratio < 0.20 and bc["words"] < 4000:
            return 10, "size-ratio %.2f (src %d words, stored %d)" % (ratio, sc["words"], bc["words"])
    # code census: source has many code elements but stored has few/no fences
    if sc["code"] >= 5 and bc["fences"] == 0:
        return 8, "code-lost (src %d code els, stored 0 fences)" % sc["code"]
    # code census is noisy (syntax-highlight token spans inflate source counts);
    # only flag when stored has essentially no fences despite many source code
    # elements AND the page is prose-heavy (fences should be a real fraction).
    if sc["code"] >= 10 and bc["fences"] == 0 and bc["words"] > 800:
        return 6, "code-lost-prose (src %d code els, stored 0 fences, %d words)" % (sc["code"], bc["words"])
    # table census
    if sc["tables"] >= 2 and bc["tables"] < sc["tables"]:
        return 4, "table-thin (src %d tables, stored %d rows)" % (sc["tables"], bc["tables"])
    return 0, ""

def fetch(url, timeout=20):
    import urllib.request
    req = urllib.request.Request(url, headers={
        "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) rv:150.0 Gecko/20100101 Firefox/150.0"})
    return urllib.request.urlopen(req, timeout=timeout).read().decode("utf-8", "replace")

def total_score(body):
    """Reuse the reextract scorer for keep/reject decisions."""
    import importlib.util as iu
    sp = iu.spec_from_file_location(
        "cr", os.path.join(os.path.dirname(os.path.abspath(__file__)), "corpus-reextract.py"))
    cr = iu.module_from_spec(sp)
    sp.loader.exec_module(cr)
    return cr.total_score(body)

def main():
    limit = int(sys.argv[1]) if len(sys.argv) > 1 else 40  # max repairs per run
    con = sqlite3.connect(DB, timeout=60)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA busy_timeout=60000")
    rows = con.execute(
        "select url, body from pages where source='search-harvest' and url like 'http%'").fetchall()
    flagged = []
    for u, b in rows:
        d = degrade_score(b)
        # pre-screen for silent loss: article-class pages stored with very
        # little text are suspect (e.g. the Real Python 425-char case).
        thin = len(b.split()) < 120 and len(b) > 200
        if d >= 5 or thin:
            flagged.append((d + (4 if thin else 0), u, b))
    flagged.sort(reverse=True)
    print(time.strftime("%H:%M:%S"), "flagged:", len(flagged), "of", len(rows), flush=True)
    repaired = 0
    for d, url, old_body in flagged[:limit]:
        # conditional GET: if the server says unchanged (304), skip repair
        try:
            html, etag, lastmod = ff.cond_fetch(url, DB, timeout=20)
        except Exception:
            html, etag, lastmod = None, None, None
        if html is None:
            try:
                html = fetch(url)
            except Exception as e:
                print("FETCH-FAIL", url[:70], type(e).__name__, flush=True)
                continue
        if len(html) < 500:
            print("BLOCKED   ", url[:70], flush=True)
            continue
        try:
            new_title, new_body = fi._extract_html(html)
        except Exception as e:
            print("EXTRACT-FAIL", url[:70], type(e).__name__, flush=True)
            continue
        new_d = degrade_score(new_body)
        # completeness check against the freshly fetched source
        comp_d, comp_why = completeness_flag(new_body, html)
        content_ok = len(new_body) > len(old_body) * 0.6 or len(new_body) > 1500
        # also verify the re-extraction did not itself lose content vs source
        if comp_d >= 6:
            print("INCOMPLETE  %s (%s)" % (url[:60], comp_why), flush=True)
        if new_d < d and content_ok and comp_d < 6:
            try:
                con.execute("update pages set body=? where url=?", (new_body, url))
                h = hashlib.sha256((new_title + new_body).encode("utf-8", "replace")).hexdigest()
                con.execute("update meta set content_hash=? where url=?", (h, url))
                ff.save_meta(con, url, etag, lastmod)
                con.commit()  # per-page commit: short lock windows
                repaired += 1
                print("REPAIRED deg:%d->%d %s" % (d, new_d, url[:70]), flush=True)
            except sqlite3.OperationalError as e:
                print("DB-LOCK  ", url[:70], str(e)[:40], flush=True)
                time.sleep(5)
                try:
                    con.execute("update pages set body=? where url=?", (new_body, url))
                    con.commit()
                    repaired += 1
                except Exception:
                    pass
        else:
            print("REJECTED  deg:%d->%d content_ok=%s %s" % (d, new_d, content_ok, url[:60]), flush=True)
    con.close()
    print(time.strftime("%H:%M:%S"), "watchdog done: repaired=%d" % repaired, flush=True)

if __name__ == "__main__":
    main()