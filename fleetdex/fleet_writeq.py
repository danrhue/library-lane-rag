# -*- coding: utf-8 -*-
"""fleet_writeq: dedicated writer queue for Fleetdex telemetry writes
(Tier B write-queue concurrency).

Problem: implicit-feedback writes (usage rows from /recall, querylog rows
from /q) happen on the request path. Under WAL, SQLite allows exactly one
writer; when a background job (re-extraction, watchdog, chunk backfill) holds
the write lock, request-path writes either block (busy_timeout) or fail fast
and get dropped. Fan-out recall storms multiply the contention.

Design: a single daemon writer thread owns the only write connection.
Request paths enqueue tiny append-only jobs (usage rows, querylog rows); the
writer drains the queue in batches, committing once per drain. If the queue
grows past a cap, the oldest jobs are dropped (telemetry is best-effort;
backpressure must never stall user-facing requests).

This module is deliberately dependency-free (stdlib sqlite3 + threading) and
importable from tests with an injected db path.
"""

import os
import queue
import sqlite3
import threading
import time

DEFAULT_MAX_QUEUE = 2000      # jobs buffered before oldest-drop
DEFAULT_BATCH = 200           # rows per commit
DEFAULT_BUSY_MS = 250         # writer-side busy timeout (fail fast, not block)


class WriteQueue:
    """Single-writer telemetry queue.

    Job types:
      ("usage", url, query, ts, source)
      ("querylog", query, n_results, top_url, ts)
    """

    def __init__(self, db_file, max_queue=DEFAULT_MAX_QUEUE,
                 batch=DEFAULT_BATCH, busy_ms=DEFAULT_BUSY_MS):
        self.db_file = db_file
        self.max_queue = int(max_queue)
        self.batch = int(batch)
        self.busy_ms = int(busy_ms)
        self.q = queue.Queue(maxsize=self.max_queue)
        self._stop = threading.Event()
        self._thread = None
        self.dropped = 0
        self.written = 0
        self._lock = threading.Lock()

    # ---- lifecycle
    def start(self):
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, daemon=True,
                                        name="fleet-writeq")
        self._thread.start()

    def stop(self, timeout=5.0):
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=timeout)

    # ---- enqueue (request path; never blocks, never raises)
    def put_usage(self, url, query, source="recall", ts=None):
        self._put(("usage", url, query, ts or int(time.time()), source))

    def put_usage_batch(self, urls, query, source="recall"):
        now = int(time.time())
        for u in urls[:10]:
            self._put(("usage", u, query, now, source))

    def put_querylog(self, query, n_results, top_url=""):
        self._put(("querylog", query[:200], int(n_results), top_url or "",
                   int(time.time())))

    def _put(self, job):
        try:
            self.q.put_nowait(job)
        except queue.Full:
            # drop oldest to make room (bounded memory; telemetry is lossy)
            try:
                self.q.get_nowait()
                with self._lock:
                    self.dropped += 1
            except queue.Empty:
                pass
            try:
                self.q.put_nowait(job)
            except queue.Full:
                pass
        except Exception:
            pass

    # ---- writer loop
    def _run(self):
        con = None
        try:
            con = sqlite3.connect(self.db_file, timeout=1)
            con.execute("PRAGMA busy_timeout=%d" % self.busy_ms)
        except Exception:
            return
        while not self._stop.is_set():
            try:
                job = self.q.get(timeout=0.5)
            except queue.Empty:
                continue
            rows = [job]
            # drain up to batch size without blocking
            while len(rows) < self.batch:
                try:
                    rows.append(self.q.get_nowait())
                except queue.Empty:
                    break
            self._flush(con, rows)

    def _flush(self, con, rows):
        """Insert one drained batch. Per-row failures are isolated so a single
        bad row (missing table, lock held past busy_timeout) drops only that
        row -- the writer thread must never die on telemetry errors."""
        if not rows:
            return
        n_ok = 0
        for r in rows:
            try:
                if r[0] == "usage":
                    con.execute(
                        "INSERT INTO usage (url, query, ts, source) "
                        "VALUES (?,?,?,?)", (r[1], r[2], r[3], r[4]))
                elif r[0] == "querylog":
                    con.execute(
                        "INSERT INTO querylog (query, n_results, top_url, ts) "
                        "VALUES (?,?,?,?)", (r[1], r[2], r[3], r[4]))
                n_ok += 1
            except Exception:
                # bad row: roll back just it and keep going
                try:
                    con.rollback()
                except Exception:
                    pass
        if n_ok:
            try:
                con.commit()
            except Exception:
                pass
        if n_ok:
            with self._lock:
                self.written += n_ok

    def stats(self):
        with self._lock:
            return {"queued": self.q.qsize(), "written": self.written,
                    "dropped": self.dropped}


# module-level singleton (set up by the server at boot)
_wq = None
_wq_lock = threading.Lock()


def init(db_file, **kw):
    global _wq
    with _wq_lock:
        if _wq is None:
            _wq = WriteQueue(db_file, **kw)
            _wq.start()
    return _wq


def get():
    return _wq