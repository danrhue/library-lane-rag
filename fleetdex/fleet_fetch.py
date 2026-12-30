#!/usr/bin/env python3
"""Shared fetch + change-detection helpers for Fleetdex maintenance tools.

Gives corpus-reextract.py and corpus-watchdog.py the same production-grade
fetch behavior the live harvester (_fetch in fleet-index.py) has:

  * conditional GET  - send If-None-Match / If-Modified-Since from the stored
    meta row; a 304 Not Modified returns None (caller skips re-extraction,
    saving fetch+extract cost and avoiding needless rewrites).
  * ETag / Last-Modified capture - returned so callers can persist them.
  * diff-based change detection - for sites that send no cache headers,
    compare the freshly extracted body against the stored body via a
    token-set Jaccard similarity; only treat as "changed" past a threshold.

This is the change-detection / freshness integration: it lets background
refresh jobs skip unchanged pages cheaply and detect meaningful drift.
"""
import urllib.request
import urllib.error
import sqlite3
import re
import time

UA = ("Mozilla/5.0 (X11; Linux x86_64) rv:150.0 Gecko/20100101 Firefox/150.0")


def cond_fetch(url, db_path, timeout=20):
    """Fetch with conditional GET. Returns (text, etag, last_modified).

    text is None when the server returned 304 Not Modified (page unchanged)
    or on fetch error. etag/last_modified are whatever the server sent (may
    be None). Callers should persist etag/last_modified back to meta on a
    successful (non-304) fetch.
    """
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    try:
        con = sqlite3.connect("file:%s?mode=ro" % db_path, uri=True, timeout=5)
        row = con.execute(
            "SELECT etag, last_modified FROM meta WHERE url=?", (url,)).fetchone()
        con.close()
        if row:
            if row[0]:
                req.add_header("If-None-Match", row[0])
            if row[1]:
                req.add_header("If-Modified-Since", row[1])
    except Exception:
        pass
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            h = dict(r.headers)
            return (raw.decode("utf-8", "replace"),
                    h.get("ETag"), h.get("Last-Modified"))
    except urllib.error.HTTPError as e:
        if e.code == 304:
            return None, None, None  # not modified
        return None, None, None
    except Exception:
        return None, None, None


def _token_set(text):
    """Lowercased word tokens, ignoring whitespace/punctuation noise."""
    return set(re.findall(r"[a-z0-9]+", (text or "").lower()))


def jaccard(a, b):
    """Token-set Jaccard similarity in [0,1]."""
    sa, sb = _token_set(a), _token_set(b)
    if not sa or not sb:
        return 0.0
    inter = len(sa & sb)
    return inter / float(len(sa) + len(sb) - inter)


def changed_meaningfully(old_body, new_body, threshold=0.90, min_words=200):
    """True when new_body differs from old_body beyond noise.

    Uses token-set Jaccard: pages that are essentially the same content score
    ~1.0. A threshold of 0.90 means <90% token overlap counts as a real change
    (rewrite, major edit, or truncation). Very short bodies skip the check
    (not enough signal)."""
    if not old_body or not new_body:
        return True
    if len(new_body.split()) < min_words:
        return False
    return jaccard(old_body, new_body) < threshold


def save_meta(con, url, etag, last_modified, content_hash=None):
    """Persist cache validators (+ optional content hash) for a url."""
    try:
        if content_hash is not None:
            con.execute(
                "UPDATE meta SET etag=?, last_modified=?, content_hash=? WHERE url=?",
                (etag, last_modified, content_hash, url))
        else:
            con.execute(
                "UPDATE meta SET etag=?, last_modified=? WHERE url=?",
                (etag, last_modified, url))
        return True
    except Exception:
        return False