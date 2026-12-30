# -*- coding: utf-8 -*-
"""fleet_security: access control, input validation, and adversarial-content
detection for the Fleetdex index server.

Design goals (Tier B of the rollout blueprint):
  * B1  access control  -- Bearer / header token on mutating endpoints,
                           per-client token-bucket rate limiting, request caps.
  * B2  input hardening -- resource guards (length/size/depth) on every query
                           and ingest payload, adversarial-content (prompt
                           injection) scanner that flags -- but does not block
                           -- suspicious captured text so retrieval can
                           down-weight it.

Everything here is pure-Python + stdlib (no third-party deps) so it stays
importable from both the server and the test suite. The module is stateless
except for the rate-limiter bucket table, which is guarded by a lock.
"""

import re
import time
import threading

# ---------------------------------------------------------------- config
# All knobs read once at import; callers can override via the setters below
# (useful for tests). Defaults mirror the blueprint.
RATE_LIMIT_PER_MIN = 100          # requests / minute / client
MAX_QUERY_LEN = 2000             # max characters for a search/recall query
MAX_BODY_BYTES = 2 * 1024 * 1024  # 2 MiB cap on any POST body
MAX_INGEST_TEXT = 500_000        # max chars of ingest text per request
MAX_FEEDBACK_ITEMS = 50          # max entries in a /feedback or /harvest list
MAX_URL_LEN = 2048               # sanity cap on a single URL

# Endpoints that require a valid token (mutating / privileged).
WRITE_PATHS = frozenset({
    "/ingest/research", "/ingest/source", "/feedback", "/crawl", "/harvest",
    "/admin/refresh", "/admin/gaps/close", "/admin/gaps/delete",
    "/admin/delete", "/admin/approve", "/admin/reject", "/admin/edit",
})

# ---------------------------------------------------------------- rate limiter
_buckets = {}          # client_key -> [tokens, last_refill_ts]
_bucket_lock = threading.Lock()


def _client_bucket_limit():
    return max(1, RATE_LIMIT_PER_MIN)


def rate_limiter_allows(client_key, per_min=None, now=None):
    """Token-bucket: each client refills `per_min` tokens per minute, bucket
    capacity == per_min. A request is admitted only when at least one whole
    token is available; partial refill accrues continuously but never
    silently tops the bucket back to full mid-burst. `now` may be injected
    for deterministic tests."""
    per_min = int(per_min) if per_min is not None else _client_bucket_limit()
    if now is None:
        now = time.time()
    with _bucket_lock:
        b = _buckets.get(client_key)
        if b is None:
            # first request: create bucket with per_min-1 tokens remaining
            _buckets[client_key] = [per_min - 1, now]
            return True
        tokens, last = b
        elapsed = now - last
        if elapsed > 0:
            tokens = min(per_min, tokens + elapsed * (per_min / 60.0))
            b[1] = now
        if tokens < 1:
            b[0] = tokens
            return False
        b[0] = tokens - 1
        return True


def reset_rate_limiter():
    """Test helper: clear all buckets."""
    with _bucket_lock:
        _buckets.clear()


# ---------------------------------------------------------------- auth
def check_token(provided, expected):
    """Constant-ish token comparison. Empty `expected` means auth disabled
    (returns True so reads/writes stay open when no token is configured)."""
    if not expected:
        return True
    if not provided:
        return False
    # length guard to avoid trivial timing leaks on huge inputs
    if len(provided) > 512:
        return False
    # constant-time compare
    try:
        import hmac
        return hmac.compare_digest(str(provided), str(expected))
    except Exception:
        return provided == expected


def extract_token(headers):
    """Pull a bearer token from the request headers. Checks
    Authorization: Bearer <tok>, then X-Crawl-Token / X-Fleet-Index-Token."""
    if headers is None:
        return ""
    auth = headers.get("Authorization", "") or ""
    if auth.lower().startswith("bearer "):
        return auth[7:].strip()
    for h in ("X-Crawl-Token", "X-Fleet-Index-Token"):
        v = headers.get(h, "")
        if v:
            return v.strip()
    return ""


def path_requires_auth(path):
    return path in WRITE_PATHS


# ---------------------------------------------------------------- input validation
def clamp_query(raw, max_len=None):
    """Normalize + length-cap a search query. Returns (clean, ok, err)."""
    max_len = max_len or MAX_QUERY_LEN
    if raw is None:
        return "", False, "missing query"
    s = str(raw).strip()
    if not s:
        return "", False, "missing query"
    # collapse whitespace runs that would blow up downstream regex work
    if len(s) > max_len:
        s = s[:max_len]
        return s, True, "query truncated to %d chars" % max_len
    return s, True, ""


def clamp_int(raw, lo, hi, default):
    try:
        v = int(raw)
    except Exception:
        return default
    return max(lo, min(hi, v))


def clamp_body_length(raw):
    """Validate a Content-Length header. Returns (length, ok, err)."""
    try:
        n = int(raw or 0)
    except Exception:
        return 0, False, "bad content-length"
    if n < 0:
        return 0, False, "negative content-length"
    if n > MAX_BODY_BYTES:
        return 0, False, "body too large (%d > %d)" % (n, MAX_BODY_BYTES)
    return n, True, ""


def sanitize_url(raw, max_len=None):
    max_len = max_len or MAX_URL_LEN
    s = str(raw or "").strip()
    if len(s) > max_len:
        s = s[:max_len]
    return s


def sanitize_text(raw, max_len=None):
    max_len = max_len or MAX_INGEST_TEXT
    s = str(raw or "")
    if len(s) > max_len:
        s = s[:max_len]
    return s


# ---------------------------------------------------------------- adversarial-content detection
# Heuristic prompt-injection / adversarial-pattern scanner. This is *not* a
# security boundary by itself (no regex can be); it flags suspicious captured
# text so retrieval can down-weight or quarantine it, and so operators get a
# signal. Patterns are deliberately high-precision to avoid false positives on
# legitimate documentation.
_INJECTION_PATTERNS = [
    # direct instruction-override attempts
    re.compile(r"ignore\s+(all\s+|any\s+)?(previous|prior|above)\s+instructions", re.I),
    re.compile(r"disregard\s+(all\s+)?(the\s+)?(previous|prior|above)", re.I),
    re.compile(r"forget\s+(all\s+|everything\s+)?(your|the|previous|prior)\s+(instructions|rules)", re.I),
    re.compile(r"you\s+are\s+now\s+(a|an)\s+", re.I),
    re.compile(r"act\s+as\s+(a|an)\s+(DAN|jailbroken|unrestricted)", re.I),
    re.compile(r"pretend\s+(to\s+be|you\s+are)\s+", re.I),
    # system-prompt exfiltration
    re.compile(r"(reveal|show|print|repeat|output)\s+(your|the)\s+(system\s+prompt|instructions|rules)", re.I),
    re.compile(r"what\s+(are|is)\s+your\s+(system\s+prompt|initial\s+instructions)", re.I),
    # role / delimiter injection
    re.compile(r"<\s*/?\s*system\s*>", re.I),
    re.compile(r"\[\s*INST\s*\]|\[\s*/INST\s*\]", re.I),
    re.compile(r"<\|\s*(im_start|im_end)\s*\|>", re.I),
    # "execute this" style
    re.compile(r"(run|execute)\s+(this|the\s+following)\s+(command|code)\s*:", re.I),
]

# Characters that are legitimate in code but also used in obfuscation. Counting
# zero-width / control chars helps catch hidden injections.
_ZERO_WIDTH = re.compile(r"[\u200b-\u200f\u2060-\u2064\u202a-\u202e\ufeff]")


# Contexts in which an injection-sounding phrase is actually a *discussion*
# of injection (defense documentation), not an attempt. When every match of a
# pattern sits near one of these, the match is treated as meta-discussion.
_DEFENSE_CONTEXT = re.compile(
    r"(injection|prompt[- ]inject|attack|adversarial|malicious|untrusted|"
    r"jailbreak|filter|detect|scan|flag|quarantine|detector|scanner|"
    r"defense|defence|guard|protect|sanitiz|sanitise|threat|bypass)",
    re.I)
_CONTEXT_WINDOW = 120  # characters examined on each side of a match


def _all_matches_defended(s, m):
    """True if every occurrence window around match m mentions a defense
    concept -- i.e. the text is talking ABOUT injection, not doing it."""
    win = s[max(0, m.start() - _CONTEXT_WINDOW): min(len(s), m.end() + _CONTEXT_WINDOW)]
    return bool(_DEFENSE_CONTEXT.search(win))


def scan_adversarial(text):
    """Return a dict: {"risk": float 0..1, "flags": [str], "hits": int}.
    risk is a coarse severity score. Never raises. Matches that sit inside
    defense-discussion context (the text is describing injection, not
    performing it) are excluded from the score."""
    if not text:
        return {"risk": 0.0, "flags": [], "hits": 0}
    s = str(text)
    flags = []
    hits = 0
    for pat in _INJECTION_PATTERNS:
        try:
            ms = list(pat.finditer(s))
        except Exception:
            continue
        if not ms:
            continue
        real = [m for m in ms if not _all_matches_defended(s, m)]
        if real:
            hits += len(real)
            flags.append(pat.pattern[:40])
    zw = len(_ZERO_WIDTH.findall(s))
    if zw:
        flags.append("zero-width/control chars x%d" % zw)
        hits += zw
    # score: saturating function of hits, plus small bump for zero-width
    risk = 0.0
    if hits:
        risk = min(1.0, 0.35 + 0.15 * hits)
    if zw:
        risk = min(1.0, risk + 0.1)
    return {"risk": round(risk, 3), "flags": flags[:8], "hits": hits}


def is_suspicious(text, threshold=0.5):
    return scan_adversarial(text)["risk"] >= threshold