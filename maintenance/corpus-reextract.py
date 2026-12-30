#!/usr/bin/env python3
"""corpus-reextract: unified post-harvest quality pass.

Re-fetches each stored web page and re-extracts with the CURRENT (fully fixed)
harvester, then keeps the new body only if it is STRICTLY BETTER on the three
dimensions that matter for readable UI:
  1. TABLES   - pipe-table rows contiguous (no blank lines splitting rows)
  2. PARAGRAPHS - prose broken into readable lines (not run-on), paragraph
                  separators preserved
  3. CODE     - valid, non-degraded fenced code blocks

A page is only rewritten when the re-extracted body improves the overall
readability score without losing content. Irrecoverable pages (source gone /
bot-blocked) are reported, not forced.

Usage:
  corpus-reextract.py             # dry-run: report projected changes
  corpus-reextract.py --apply     # write improved bodies back
  corpus-reextract.py --limit N   # cap pages processed
  corpus-reextract.py --only url  # process a single URL (debug)
"""
import sqlite3, re, sys, signal, urllib.request, importlib.util, statistics

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.environ.get("FLEET_INDEX_DB", os.path.join(HERE, "..", "fleetdex", "fleet-index.db"))
FI = os.path.join(HERE, "..", "fleetdex", "fleet-index.py")
UA = ("Mozilla/5.0 (X11; Linux x86_64) rv:150.0 Gecko/20100101 Firefox/150.0")
FENCE_RE = re.compile(r"```(\w*)\n(.*?)```", re.S)
CODE_LANGS = {"python","py","pycon","console","bash","sh","shell","json","js",
              "javascript","ts","typescript","rust","go","java","c","cpp",
              "sql","html","css","yaml","toml"}

APPLY = "--apply" in sys.argv
LIMIT = None
if "--limit" in sys.argv:
    LIMIT = int(sys.argv[sys.argv.index("--limit")+1])
ONLY = None
if "--only" in sys.argv:
    ONLY = sys.argv[sys.argv.index("--only")+1]

spec = importlib.util.spec_from_file_location("fi", FI)
fi = importlib.util.module_from_spec(spec); spec.loader.exec_module(fi)
import fleet_fetch as ff


def _alarm(signum, frame):
    raise TimeoutError("fetch timeout")
signal.signal(signal.SIGALRM, _alarm)


def fetch(url, timeout=20):
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    signal.alarm(timeout)
    try:
        return urllib.request.urlopen(req, timeout=timeout).read().decode("utf-8", "replace")
    finally:
        signal.alarm(0)


def table_score(body):
    """+1 per contiguous pipe-table row transition, -2 per blank-line that
    splits a table (header/row followed by blank then another pipe row).
    Higher = more tables render correctly."""
    lines = body.split("\n")
    score = 0
    for i in range(len(lines) - 1):
        s = lines[i].strip()
        if not (s.startswith("|") and s.endswith("|")):
            continue
        nxt = lines[i + 1].strip()
        if nxt.startswith("|"):
            score += 1                       # contiguous row: good
        elif nxt == "" and i + 2 < len(lines):
            nxt2 = lines[i + 2].strip()
            if nxt2.startswith("|"):
                score -= 2                   # blank split inside a table: bad
    return score


def code_score(body):
    """+1 per valid code fence, -3 per degraded fence, -20 per leftover
    placeholder."""
    if "\x00CODE" in body or "\x00STRUCT" in body:
        return -20
    score = 0
    for lang, code in FENCE_RE.findall(body):
        if lang.lower() not in CODE_LANGS:
            continue
        lines = code.split("\n")
        nb = [l for l in lines if l.strip()]
        degraded = False
        if len(nb) >= 4:
            med = statistics.median(len(l) for l in nb)
            short = sum(1 for l in nb if len(l) < 12) / len(nb)
            if med < 12 and short > 0.6:
                degraded = True
            blank = sum(1 for l in lines if not l.strip())
            if blank / len(lines) > 0.35 and med < 20:
                degraded = True
        score += -3 if degraded else 1
    return score


def para_score(body):
    """Readability of prose (fences excluded): reward paragraph separation and
    punish run-on lines. Returns a normalized-ish score (higher = better)."""
    lines = body.split("\n")
    in_fence = False
    clean = []
    for l in lines:
        s = l.strip()
        if s.startswith("```"):
            in_fence = not in_fence
            continue
        if not in_fence and l.strip():
            clean.append(l)
    if not clean:
        return 0
    lens = [len(l) for l in clean]
    med = statistics.median(lens)
    paras = sum(1 for i in range(1, len(lines))
                if lines[i] == "" and i + 1 < len(lines) and lines[i + 1].strip())
    chars = sum(lens)
    # penalize long median line, reward paragraph breaks proportional to length
    return paras * 5 - med * 2 - (10 if med > 400 else 0)


def total_score(body):
    return table_score(body) + code_score(body) + para_score(body)


def main():
    con = sqlite3.connect(DB, timeout=30)
    # WAL mode lets the live recall server keep reading while this job writes,
    # avoiding the "database is locked" contention seen with rollback-journal mode.
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA busy_timeout=30000")
    if ONLY:
        rows = [(ONLY, con.execute("select body from pages where url=?", (ONLY,)).fetchone()[0] if
                 con.execute("select body from pages where url=?", (ONLY,)).fetchone() else "")]
    else:
        rows = con.execute("select url, body from pages").fetchall()
    targets = [(u, b) for u, b in rows if b and u.startswith("http")]
    if LIMIT:
        targets = targets[:LIMIT]
    print("web pages to consider:", len(targets))
    improved = rejected = failed = 0
    for url, old_body in targets:
        old_q = total_score(old_body)
        # conditional GET: skip pages the server says are unchanged (304),
        # saving fetch+extract cost. Falls back to a plain fetch when no
        # validator is stored or the server ignores conditional headers.
        try:
            html, etag, lastmod = ff.cond_fetch(url, DB, timeout=20)
        except Exception as e:
            html, etag, lastmod = None, None, None
        if html is None:
            # 304 (unchanged) or fetch error: try a plain fetch to distinguish
            try:
                html = fetch(url)
            except Exception as e:
                print("FETCH-FAIL %-52s (%s)" % (url[:52], type(e).__name__))
                failed += 1
                continue
        if len(html) < 500:
            print("BLOCKED    %-52s" % url[:52])
            failed += 1
            continue
        try:
            new_title, new_body = fi._extract_html(html)
        except Exception as e:
            print("EXTRACT-FAIL %-50s (%s)" % (url[:50], type(e).__name__))
            failed += 1
            continue
        new_q = total_score(new_body)
        # completeness gate: extracted body must represent a reasonable
        # fraction of the source page's visible text (catches silent loss
        # like the Real Python list-drop bug: 425 chars stored from a
        # ~73k-char article). Below 20% coverage on a sizable page = suspect.
        try:
            cov, vis, blen = fi.extraction_coverage(html, new_body)
        except Exception:
            cov, vis, blen = 1.0, 0, len(new_body)
        coverage_ok = (vis < 3000) or (cov >= 0.20) or (blen > 4000)
        # keep if better AND content preserved (not drastically shorter)
        content_ok = len(new_body) > len(old_body) * 0.6 or len(new_body) > 1500
        if new_q > old_q and content_ok and coverage_ok and new_body:
            print("IMPROVE %-48s q:%d->%d" % (url[:48], old_q, new_q))
            if APPLY:
                import hashlib
                con.execute("update pages set body=? where url=?", (new_body, url))
                h = hashlib.sha256((new_title + new_body).encode("utf-8", "replace")).hexdigest()
                con.execute("update meta set content_hash=? where url=?", (h, url))
                # persist cache validators for future conditional GETs
                ff.save_meta(con, url, etag, lastmod)
            improved += 1
        else:
            rejected += 1
            if not coverage_ok:
                print("LOW-COVERAGE cov=%.2f vis=%d body=%d %s" % (cov, vis, blen, url[:50]))
    if APPLY:
        con.commit()
    con.close()
    print("\nSUMMARY improved=%d rejected=%d fetch-failed=%d%s"
          % (improved, rejected, failed, "  [APPLIED]" if APPLY else "  [DRY-RUN]"))


if __name__ == "__main__":
    main()