#!/usr/bin/env python3
"""Structure-aware chunking for Fleetdex retrieval.

Why: the corpus stores whole-page bodies (median ~9k chars, up to 122k) and
embeds only the first 2000 chars per page (fleet-index._embed truncation). A
40k-char guide therefore gets ONE vector from its first 2k chars - the other
38k chars are invisible to vector search, and FTS bm25 over a huge document
dilutes term signals. Chunking to the embedding model's context window with
overlap fixes both: every chunk gets its own vector and its own BM25 row, so
retrieval precision improves and the whole document becomes searchable.

Design constraints (from the project's extraction-fidelity work):
  * NEVER split inside a fenced code block or a pipe table - that is the exact
    corruption class the harvester fights. Chunks break on structural
    boundaries (heading > blank line > fence/table edge > sentence).
  * Small overlap (default ~12%) preserves continuity across boundaries.
  * Chunk size is tuned to the embedding model context (e5-small: ~512 token
    window; ~1600 chars is a safe prose budget, code chunks may run longer).

This module is schema-additive: it creates `chunks` (fts5) and `vec_chunks`
(vec0) tables alongside the existing page-level `pages`/`vec_pages`, and a
build_chunks() routine populates them. Search can query chunks and roll up to
pages, or keep page-level search and use chunks only to enrich recall.
"""
import re
import sqlite3
import struct
import hashlib

# A chunk is a [start_char, end_char) span of a page body. Structural
# boundaries, in priority order: heading line, blank line between paragraphs,
# fence edge, table edge, sentence end.
DEFAULT_MAX_CHARS = 1600      # prose budget ~ embedding context window
DEFAULT_MIN_CHARS = 400       # don't emit tiny trailing chunks
DEFAULT_OVERLAP = 0.12        # fraction of a chunk carried into the next
MAX_CODE_CHUNK = 4000         # code/table chunks may exceed the prose budget


def _split_blocks(body):
    """Yield (kind, text) blocks where kind in {'code','table','prose'}.

    Fenced code blocks and contiguous pipe-table runs are kept intact as
    single blocks; everything else is prose. This is the unit that must never
    be split mid-way."""
    lines = body.split("\n")
    blocks = []
    i = 0
    n = len(lines)
    while i < n:
        line = lines[i]
        # fenced code block
        if line.lstrip().startswith("```"):
            j = i + 1
            buf = [line]
            while j < n and not lines[j].lstrip().startswith("```"):
                buf.append(lines[j]); j += 1
            if j < n:
                buf.append(lines[j]); j += 1
            blocks.append(("code", "\n".join(buf)))
            i = j
            continue
        # pipe table: a line with pipes followed by more pipe lines
        if "|" in line and j_is_table(lines, i):
            j = i
            buf = []
            while j < n and "|" in lines[j]:
                buf.append(lines[j]); j += 1
            blocks.append(("table", "\n".join(buf)))
            i = j
            continue
        # prose: accumulate until a blank line
        buf = []
        while i < n and lines[i].strip() != "":
            buf.append(lines[i]); i += 1
        if buf:
            blocks.append(("prose", "\n".join(buf)))
        # skip the blank line(s)
        while i < n and lines[i].strip() == "":
            i += 1
    return blocks


def j_is_table(lines, i):
    """Heuristic: is line i the start of a pipe table? Needs a pipe line
    followed (within 2 lines) by another pipe line."""
    if "|" not in lines[i]:
        return False
    for k in range(i + 1, min(i + 3, len(lines))):
        if "|" in lines[k]:
            return True
    return False


def chunk_body(body, max_chars=DEFAULT_MAX_CHARS, min_chars=DEFAULT_MIN_CHARS,
               overlap=DEFAULT_OVERLAP):
    """Split a page body into structure-respecting chunks.

    Returns a list of chunk strings. Prose blocks are packed up to max_chars
    and split on paragraph/sentence boundaries; code/table blocks are kept
    whole (a single oversized code block becomes one chunk up to MAX_CODE_CHUNK,
    and only splits on blank lines if it exceeds that). Adjacent prose chunks
    overlap by `overlap` fraction to preserve continuity."""
    blocks = _split_blocks(body)
    chunks = []
    cur = []          # list of prose block texts accumulated toward a chunk
    cur_len = 0

    def flush_prose(with_overlap):
        nonlocal cur, cur_len
        if not cur:
            return
        text = "\n\n".join(cur)
        chunks.append(text)
        if with_overlap and overlap > 0 and len(cur) > 1:
            # carry the last block (and part of the second-last) forward
            carry = cur[-1]
            if len(carry) < max_chars * overlap * 2 and len(cur) > 1:
                carry = cur[-2] + "\n\n" + cur[-1]
            cur = [carry]
            cur_len = len(carry)
        else:
            cur = []
            cur_len = 0

    for kind, text in blocks:
        if kind in ("code", "table"):
            flush_prose(with_overlap=False)
            if len(text) <= MAX_CODE_CHUNK:
                chunks.append(text)
            else:
                # oversized code/table: split on blank lines, keep whole lines
                for sub in _split_oversized(text, MAX_CODE_CHUNK):
                    chunks.append(sub)
            continue
        # prose block
        # a heading line starts a new chunk boundary
        if text.lstrip().startswith("#") and cur:
            flush_prose(with_overlap=True)
        # if adding this block would exceed max_chars, flush first
        if cur_len + len(text) > max_chars and cur:
            flush_prose(with_overlap=True)
        # a single prose block longer than max_chars: split on sentences
        if len(text) > max_chars:
            for sub in _split_sentences(text, max_chars):
                cur.append(sub); cur_len += len(sub)
                if cur_len >= max_chars:
                    flush_prose(with_overlap=True)
                    cur_len = 0
            continue
        cur.append(text); cur_len += len(text)
    flush_prose(with_overlap=False)
    # drop tiny trailing chunks by merging back
    if len(chunks) > 1 and len(chunks[-1]) < min_chars:
        chunks[-2] = chunks[-2] + "\n\n" + chunks[-1]
        chunks.pop()
    return [c for c in chunks if c.strip()]


def _split_oversized(text, limit):
    """Split an oversized code/table block on blank lines without breaking
    a line; only emits >limit when a single line exceeds it (kept whole)."""
    parts = text.split("\n\n")
    out = []
    cur = []
    cur_len = 0
    for p in parts:
        if cur_len + len(p) > limit and cur:
            out.append("\n\n".join(cur)); cur = []; cur_len = 0
        cur.append(p); cur_len += len(p) + 2
    if cur:
        out.append("\n\n".join(cur))
    return out


def _split_sentences(text, limit):
    """Split prose on sentence boundaries, packing up to limit chars."""
    # split keeping the delimiter
    sents = re.split(r"(?<=[.!?])\s+", text)
    out = []
    cur = []
    cur_len = 0
    for s in sents:
        if cur_len + len(s) > limit and cur:
            out.append(" ".join(cur)); cur = []; cur_len = 0
        cur.append(s); cur_len += len(s) + 1
    if cur:
        out.append(" ".join(cur))
    return out


# ---- AST-aware code splitting (tree-sitter, optional) --------------------
_TS_LANGS = {}


def _ts_parser(lang):
    """Lazy tree-sitter parser for a language tag, or None if unavailable."""
    if lang in _TS_LANGS:
        return _TS_LANGS[lang]
    _TS_LANGS[lang] = False
    try:
        import tree_sitter as ts
        mod = {"python": "tree_sitter_python", "py": "tree_sitter_python"}.get(lang)
        if not mod:
            return False
        m = __import__(mod)
        _TS_LANGS[lang] = ts.Parser(ts.Language(m.language()))
        return _TS_LANGS[lang]
    except Exception:
        return False


def ast_split_code(code):
    """Split a python code block at top-level function/class boundaries so
    each piece is a complete definition (AST-aware chunking, per the cAST /
    Supermemory guidance). Returns list of strings; falls back to [code]
    when the language has no parser or parsing fails."""
    p = _ts_parser("python")
    if p is None or p is False:
        return [code]
    try:
        src = code.encode("utf-8")
        tree = p.parse(src)
        out = []
        start = 0
        for n in tree.root_node.children:
            if n.type not in ("function_definition", "class_definition"):
                continue
            b0, b1 = n.start_byte, n.end_byte
            if b0 > start:
                pre = src[start:b0].decode("utf-8", "replace")
                if pre.strip():
                    out.append(pre)
            piece = src[b0:b1].decode("utf-8", "replace")
            # keep docstring/decorators with the def: decorators are
            # siblings preceding it; extend start over decorators
            out.append(piece)
            start = b1
        tail = src[start:].decode("utf-8", "replace")
        if tail.strip():
            out.append(tail)
        return [c for c in out if c.strip()] or [code]
    except Exception:
        return [code]


# ---- schema + build ----------------------------------------------------

def ensure_chunk_tables(con):
    """Create the chunk-level FTS + vec tables (idempotent)."""
    con.execute("CREATE VIRTUAL TABLE IF NOT EXISTS chunks USING fts5("
                "url UNINDEXED, chunk_id UNINDEXED, heading UNINDEXED, body, "
                "tokenize = 'porter unicode61')")
    try:
        con.enable_load_extension(True)
        try:
            import sqlite_vec
            con.load_extension(sqlite_vec.loadable_path())
        except Exception:
            con.load_extension("vec0")
        con.execute("CREATE VIRTUAL TABLE IF NOT EXISTS vec_chunks "
                    "USING vec0(chunk_rowid INTEGER PRIMARY KEY, "
                    "embedding float[384])")
    except Exception:
        pass
    con.commit()


def build_chunks(con, embed_fn, url, body, title=""):
    """Chunk a page body, store chunks (fts5) + embeddings (vec_chunks).

    embed_fn: callable(texts)->list[384-dim float vectors] (reuse
    fleet-index._embed). Returns the number of chunks stored. Replaces any
    existing chunks for this url (idempotent rebuild)."""
    chunks = chunk_body(body)
    if not chunks:
        return 0
    # clear prior chunks for this url
    try:
        con.execute("DELETE FROM chunks WHERE url=?", (url,))
    except Exception:
        pass
    # store fts rows; chunk_rowid is the fts5 rowid used as vec key
    headings = _headings_for(chunks)
    rows = []
    for cid, ch in enumerate(chunks):
        rows.append((url, cid, headings[cid] if cid < len(headings) else "", ch))
    con.executemany("INSERT INTO chunks(url, chunk_id, heading, body) "
                    "VALUES (?,?,?,?)", rows)
    # embeddings
    try:
        vecs = embed_fn(chunks)
    except Exception:
        vecs = []
    if vecs:
        try:
            con.enable_load_extension(True)
            try:
                import sqlite_vec
                con.load_extension(sqlite_vec.loadable_path())
            except Exception:
                con.load_extension("vec0")
            # map each chunk to its fts5 rowid for the vec key
            rids = [r[0] for r in con.execute(
                "SELECT rowid FROM chunks WHERE url=? ORDER BY rowid", (url,))]
            for rid, v in zip(rids, vecs):
                con.execute("INSERT OR REPLACE INTO vec_chunks(chunk_rowid, embedding) "
                            "VALUES (?, ?)", (rid, struct.pack("384f", *v)))
        except Exception:
            pass
    con.commit()
    return len(chunks)


def _headings_for(chunks):
    """Best-effort: the first markdown heading line in each chunk, if any."""
    out = []
    for c in chunks:
        h = ""
        for line in c.split("\n"):
            if line.lstrip().startswith("#"):
                h = line.strip("# ").strip()
                break
        out.append(h)
    return out


def search_chunks(con, q, embed_fn=None, limit=20, k_vec=12):
    """Hybrid chunk retrieval: FTS5 bm25 over chunk bodies + vec_chunks cosine,
    fused with RRF, rolled up to pages. Returns [(url, title, snippet, score)]
    ordered by fused score. embed_fn optional (skips vector stage if None)."""
    import importlib.util, os
    # lexical
    toks = re.findall(r"[a-z0-9]+", q.lower())
    rows = []
    if toks:
        expr = " AND ".join('"%s"' % t for t in toks[:5])
        try:
            rows = con.execute(
                "SELECT url, chunk_id, heading, snippet(chunks, 3, '<b>', '</b>', '...', 24), "
                "bm25(chunks) AS score FROM chunks WHERE chunks MATCH ? "
                "ORDER BY bm25(chunks) LIMIT ?", (expr, limit)).fetchall()
        except Exception:
            rows = []
    # vector
    vec_rows = []
    if embed_fn is not None:
        try:
            qv = embed_fn(["query: " + q])
            if qv:
                vec_rows = con.execute(
                    "SELECT c.url, c.chunk_id, v.distance FROM vec_chunks v "
                    "JOIN chunks c ON c.rowid = v.chunk_rowid "
                    "WHERE embedding MATCH ? AND k = ? ORDER BY distance",
                    (struct.pack("384f", *qv[0]), k_vec)).fetchall()
        except Exception:
            vec_rows = []
    # RRF fusion -> page rollup
    K = 60
    rrf = {}
    for i, r in enumerate(rows):
        key = (r[0], r[1])
        rrf[key] = rrf.get(key, 0.0) + 1.0 / (K + i + 1)
    for i, (vu, cid, _d) in enumerate(vec_rows):
        key = (vu, cid)
        rrf[key] = rrf.get(key, 0.0) + 1.0 / (K + i + 1)
    fused = sorted(rrf.items(), key=lambda kv: -kv[1])[:limit]
    # roll up to pages: best chunk score per url
    by_url = {}
    lex_by = {(r[0], r[1]): r for r in rows}
    for (u, cid), s in fused:
        if u in by_url:
            continue
        lex = lex_by.get((u, cid))
        snip = lex[3] if lex else ""
        title = _title_for(con, u)
        by_url[u] = (u, title, snip, s)
    return list(by_url.values())[:limit]


def _title_for(con, url):
    try:
        r = con.execute("SELECT title FROM pages WHERE url=?", (url,)).fetchone()
        return r[0] if r else url
    except Exception:
        return url