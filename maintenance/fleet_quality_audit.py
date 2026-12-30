#!/usr/bin/env python3
"""fleet_quality_audit: score stored pages for CONTENT MEANINGFULNESS.

Complements fleet-audit-standalone.py (which re-fetches to check
completeness). This one inspects the STORED body and flags pages that
look indexed but carry little topical value:

  1. thin        - body far below corpus median
  2. low-lexical - very low unique-token ratio (boilerplate/repetition)
  3. repetitive  - duplicated lines/sentences dominating the body
  4. stub-signals- cookie banners, "enable javascript", nav fragments,
                   "subscribe", share widgets, pure link lists
  5. titleless   - title is just the URL or empty
  6. orphaned    - page surfaced for zero queries AND zero feedback votes

Each page gets a 0..1 quality score (higher = more meaningful). Pages
below a threshold are reported. REPORT ONLY: deletion is a separate,
deliberate step (fleet-index.py /admin/delete).

Usage: fleet_quality_audit.py [--threshold 0.45] [--limit-report 40]
"""

import argparse
import json
import os
import re
import sqlite3
import sys
import time
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(HERE, "fleet-index.db")

WS = re.compile(r"\s+")
STUB_SIGNALS = [
    r"enable javascript", r"js required", r"please enable",
    r"cookie (settings|policy|preference)", r"we use cookies",
    r"accept all", r"sign up to continue", r"subscribe to (continue|read)",
    r"share this", r"follow us on", r"all rights reserved",
    r"privacy policy", r"terms of (service|use)",
    r"loading\.\.\.", r"404", r"page not found",
    r"access denied", r"bot detection", r"captcha",
]
STUB_RE = re.compile("|".join(STUB_SIGNALS), re.I)
TAGISH_RE = re.compile(r"[\[\]{}|_=*<>~`]{3,}")


def tokenize(text):
    return [t for t in re.split(r"[^a-z0-9]+", text.lower()) if len(t) >= 2]


def line_stats(body):
    """Repetition: fraction of lines that are duplicates of earlier lines.
    Lines inside ``` code fences are excluded -- code blocks legitimately
    repeat statements/imports and must not count as boilerplate."""
    lines, in_fence = [], False
    for l in body.splitlines():
        ls = l.strip()
        if ls.startswith("```"):
            in_fence = not in_fence
            continue
        if in_fence:
            continue
        if ls:
            lines.append(ls)
    if len(lines) < 8:
        return 0.0
    seen, dups = set(), 0
    for l in lines:
        k = l[:120]
        if k in seen:
            dups += 1
        else:
            seen.add(k)
    return dups / float(len(lines))


def link_ratio(body):
    """Very link-heavy bodies (link farms / nav dumps) have few prose
    words relative to url-ish tokens and short lines."""
    urls = len(re.findall(r"https?://\S+", body))
    words = len(body.split())
    if words == 0:
        return 1.0
    return min(1.0, urls * 8.0 / words)


RANGE_RE = re.compile(r"\b\d{1,4}\s*-\s*\d{1,4}\b")

# --- Gopher quality rules (Rae et al. 2021 / datatrove defaults) ----------
GOPHER_STOP = {"the", "be", "to", "of", "and", "that", "have", "with"}
_WORD_RE = re.compile(r"[A-Za-z0-9']+")


def gopher_rules(body):
    """Deterministic Gopher-style quality rules. Returns list of failed
    rule labels. Line-based rules run on prose lines (code fences excluded)
    so code-heavy legit pages are not penalized."""
    fails = []
    words = _WORD_RE.findall(body)
    non_symbol = [w for w in words if any(c.isalpha() for c in w)]
    n = len(non_symbol)
    if n and n < 50:
        fails.append("gopher-short-doc(%d)" % n)
    if n > 100000:
        fails.append("gopher-long-doc")
    if n:
        avg = sum(len(w) for w in non_symbol) / float(n)
        if avg < 3:
            fails.append("gopher-short-words(%.1f)" % avg)
        elif avg > 10:
            fails.append("gopher-long-words(%.1f)" % avg)
        nw = max(1, len(words))
        # markdown headings (### Foo) are legitimate structure in our
        # extracted bodies, not hashtag spam: strip heading markers first
        no_headings = re.sub(r"(?m)^\s*#{1,6}\s", "", body)
        if no_headings.count("#") / nw > 0.1:
            fails.append("gopher-hash-heavy")
        if (body.count("...") + body.count("\u2026")) / nw > 0.1:
            fails.append("gopher-ellipsis-heavy")
        alpha = sum(1 for w in words if any(c.isalpha() for c in w)) / float(nw)
        if alpha < 0.8:
            fails.append("gopher-non-alpha(%.2f)" % alpha)
    lines = _prose_lines(body)
    if len(lines) >= 8:
        bl = sum(1 for l in lines if l.lstrip().startswith(("\u2022", "-", "*")))
        if bl / float(len(lines)) > 0.9:
            fails.append("gopher-bullet-wall")
        el = sum(1 for l in lines if l.rstrip().endswith(("...", "\u2026")))
        if el / float(len(lines)) > 0.3:
            fails.append("gopher-ellipsis-lines")
    sw = len(GOPHER_STOP & set(w.lower() for w in words))
    if sw < 2:
        fails.append("gopher-stopword-poverty(%d)" % sw)
    return fails


def _prose_lines(body):
    """Non-empty lines outside ``` code fences. Code samples legitimately
    repeat statements, so they must never feed chrome/repetition metrics."""
    out, in_fence = [], False
    for l in body.splitlines():
        ls = l.strip()
        if ls.startswith("```"):
            in_fence = not in_fence
            continue
        if not in_fence and ls:
            out.append(ls)
    return out


def chrome_density(body):
    """(short-line ratio, repeated-short-line count, range-line ratio)
    over prose lines only. Leaderboards/nav dumps are walls of short UI
    lines ('Read the post', 'Instances 1-100') with little prose."""
    lines = _prose_lines(body)
    if len(lines) < 8:
        return 0.0, 0, 0.0
    short = sum(1 for l in lines if len(l) < 40)
    c = Counter(l for l in lines if len(l) < 60)
    rep = sum(n - 1 for l, n in c.items() if n > 2)
    rng = sum(1 for l in lines if RANGE_RE.search(l))
    return short / float(len(lines)), rep, rng / float(len(lines))


def score_page(url, title, body, votes, surfaced):
    body = body or ""
    n = len(body)
    reasons = []
    score = 1.0
    gfails = gopher_rules(body)
    if gfails:
        # each failed rule chips away; >=2 independent failures = strong junk
        score -= 0.12 * min(4, len(gfails))
        reasons.extend(gfails[:4])

    # 1. thinness (corpus median ~9000; penalize below 3000 hard)
    if n == 0:
        return 0.0, ["empty"]
    if n < 800:
        score -= 0.45
        reasons.append("very-thin(%d)" % n)
    elif n < 2000:
        score -= 0.25
        reasons.append("thin(%d)" % n)
    elif n < 3500:
        score -= 0.10
        reasons.append("short(%d)" % n)

    toks = tokenize(body)
    _lines = _prose_lines(body)
    _subst = sum(1 for l in _lines if len(l) > 80)
    prose_density = _subst / float(len(_lines)) if _lines else 0.0
    prose_rich = prose_density >= 0.25 or len(body) > 20000
    if toks:
        # 2. lexical richness (gated: long prose pages naturally repeat
        #    function words; only penalize when the page is chrome-heavy)
        ur = len(set(toks)) / float(len(toks))
        if ur < 0.25 and not prose_rich:
            score -= 0.20
            reasons.append("low-variety(%.2f)" % ur)
        # 5. title meaningfulness
        t = (title or "").strip()
        if not t or t == url or t.lower().startswith(url.lower()[:40]):
            score -= 0.10
            reasons.append("titleless")
        # common-word dominance: top-10 tokens covering > 60% of text
        c = Counter(toks)
        top = sum(n_ for _, n_ in c.most_common(10))
        if top / float(len(toks)) > 0.55 and not prose_rich:
            score -= 0.15
            reasons.append("word-loop")
    else:
        score -= 0.40
        reasons.append("no-tokens")

    # 3. repetition (gated on prose scarcity: legit long-form pages have
    #    repeated headings/list patterns without being junk)
    lr = line_stats(body)
    if not prose_rich:
        if lr > 0.5:
            score -= 0.25
            reasons.append("repetitive(%.0f%%)" % (lr * 100))
        elif lr > 0.3:
            score -= 0.10
            reasons.append("some-repeat(%.0f%%)" % (lr * 100))

    # 4. stub signals
    hits = [h for h in STUB_RE.findall(body[:4000]) if isinstance(h, str)]
    if hits:
        hits = [h.lower() for h in hits]
        score -= min(0.30, 0.10 * len(set(hits)))
        reasons.append("stub-signals(%s)" % ",".join(sorted(set(hits))[:3]))

    # link-farm hint
    lk = link_ratio(body)
    if lk > 0.5:
        score -= 0.15
        reasons.append("link-heavy(%.2f)" % lk)

    # 7. chrome density: nav/leaderboard pages are walls of short UI lines
    #    with little actual prose. Prose density = share of lines that are
    #    substantial (>80 chars). Only fires when prose is scarce, so
    #    code-heavy or list-heavy legit pages are not penalized.
    shr, rep, rng = chrome_density(body)
    if not prose_rich:
        # repeated UI-line signature (e.g. 'Read the post' x4, pagination
        # rows): fires even on short pages where the chrome ratio is modest
        _ui = Counter(l for l in _lines if len(l) < 60 and len(l) > 3)
        _ui_rep = sum(n - 1 for l, n in _ui.items() if n >= 3)
        if _ui_rep >= 3:
            score -= 0.30
            reasons.append("ui-repeat(x%d)" % _ui_rep)
        if shr > 0.75:
            score -= 0.35
            reasons.append("chrome-wall(%.0f%%)" % (shr * 100))
        elif shr > 0.60:
            score -= 0.15
            reasons.append("chrome-heavy(%.0f%%)" % (shr * 100))
        if rep >= 8:
            score -= 0.15
            reasons.append("boilerplate-loop(x%d)" % rep)
        if rng > 0.25:
            score -= 0.20
            reasons.append("range-list(%.0f%%)" % (rng * 100))

    # 6. engagement: never surfaced, never voted -> suspicious
    if votes == 0 and surfaced == 0 and n < 6000:
        score -= 0.10
        reasons.append("never-engaged")

    return max(0.0, min(1.0, score)), reasons


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--threshold", type=float, default=0.45)
    ap.add_argument("--limit-report", type=int, default=40)
    args = ap.parse_args()

    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    pages = con.execute("SELECT url, title, source, body FROM pages").fetchall()
    votes = dict(con.execute(
        "SELECT url, COUNT(*) FROM usage GROUP BY url").fetchall())
    surfaced = dict(con.execute(
        "SELECT url, COUNT(*) FROM usage WHERE source='recall' "
        "GROUP BY url").fetchall())
    con.close()

    results = []
    for url, title, source, body in pages:
        s, reasons = score_page(url, title, body,
                                votes.get(url, 0), surfaced.get(url, 0))
        results.append({"url": url, "title": (title or "")[:100],
                        "source": source, "len": len(body or ""),
                        "score": round(s, 2), "reasons": reasons,
                        "gopher_fails": len(gopher_rules(body or ""))})

    results.sort(key=lambda r: r["score"])
    bad = [r for r in results if r["score"] < args.threshold]
    scores = sorted(r["score"] for r in results)
    print("pages: %d | median score: %.2f | below %.2f: %d" %
          (len(results), scores[len(scores) // 2], args.threshold, len(bad)))
    # reason frequency
    rc = Counter()
    for r in bad:
        for reason in r["reasons"]:
            rc[reason.split("(")[0]] += 1
    print("reason frequency among flagged:", dict(rc.most_common(10)))
    print("\n--- worst %d ---" % min(args.limit_report, len(bad)))
    for r in bad[:args.limit_report]:
        print("%.2f  %-6d  %-14s  %s" % (
            r["score"], r["len"], r["source"][:14], r["url"][:75]))
        print("       %s | %s" % ((r["title"] or "(no title)")[:60],
                                   ",".join(r["reasons"][:4])))
    out = os.path.join(HERE, "quality-audit-last.json")
    json.dump({"threshold": args.threshold, "n_flagged": len(bad),
               "flagged": bad}, open(out, "w"), indent=1)
    print("\nfull list -> %s" % out)


if __name__ == "__main__":
    main()