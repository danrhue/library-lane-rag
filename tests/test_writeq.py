# -*- coding: utf-8 -*-
"""Tests for fleet_writeq: dedicated writer queue for telemetry writes."""

import os
import sqlite3
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "fleetdex"))

import fleet_writeq
from fleet_writeq import WriteQueue

SCHEMA = """
CREATE TABLE usage (id INTEGER PRIMARY KEY AUTOINCREMENT, url TEXT,
                    query TEXT, ts INTEGER, source TEXT);
CREATE TABLE querylog (id INTEGER PRIMARY KEY AUTOINCREMENT, query TEXT,
                       n_results INTEGER, top_url TEXT, ts INTEGER);
"""


def _make_db(path):
    con = sqlite3.connect(path)
    con.executescript(SCHEMA)
    con.commit()
    con.close()


def _wait_for(pred, timeout=5.0):
    end = time.time() + timeout
    while time.time() < end:
        if pred():
            return True
        time.sleep(0.05)
    return pred()


class WriteQueueTests(unittest.TestCase):
    def setUp(self):
        fd, self.db = tempfile.mkstemp(suffix=".db")
        os.close(fd)
        os.unlink(self.db)
        _make_db(self.db)
        self.wq = WriteQueue(self.db, batch=50)

    def tearDown(self):
        self.wq.stop()
        for suf in ("", "-wal", "-shm"):
            p = self.db + suf
            if os.path.exists(p):
                os.unlink(p)

    def _count(self, table):
        con = sqlite3.connect(self.db)
        try:
            return con.execute("SELECT COUNT(*) FROM %s" % table).fetchone()[0]
        finally:
            con.close()

    def test_enqueue_drain_usage(self):
        self.wq.start()
        self.wq.put_usage_batch(["http://a/1", "http://a/2", "http://a/3"], "q one")
        ok = _wait_for(lambda: self._count("usage") == 3)
        self.assertTrue(ok, "usage rows never drained: %s" % self.wq.stats())
        st = self.wq.stats()
        self.assertEqual(st["written"], 3)
        self.assertEqual(st["dropped"], 0)
        self.assertEqual(st["queued"], 0)

    def test_enqueue_drain_querylog(self):
        self.wq.start()
        self.wq.put_querylog("x" * 500, 7, "http://top/1")
        ok = _wait_for(lambda: self._count("querylog") == 1)
        self.assertTrue(ok, "querylog row never drained")
        con = sqlite3.connect(self.db)
        row = con.execute("SELECT query, n_results, top_url FROM querylog").fetchone()
        con.close()
        self.assertEqual(len(row[0]), 200)  # query clamped to 200 chars
        self.assertEqual(row[1], 7)
        self.assertEqual(row[2], "http://top/1")

    def test_batch_limits_usage_urls(self):
        # put_usage_batch caps at 10 urls per call (matches _track_recall)
        self.wq.start()
        urls = ["http://a/%d" % i for i in range(25)]
        self.wq.put_usage_batch(urls, "cap test")
        ok = _wait_for(lambda: self._count("usage") == 10)
        self.assertTrue(ok)
        time.sleep(0.2)
        self.assertEqual(self._count("usage"), 10)

    def test_oldest_drop_on_full_queue(self):
        wq = WriteQueue(self.db, max_queue=10, batch=1)
        wq.start()
        try:
            # queue holds at most 10; push 30 -> 20 dropped oldest
            for i in range(30):
                wq.put_usage("http://a/%d" % i, "q%d" % i)
            _wait_for(lambda: wq.stats()["written"] + wq.stats()["dropped"] >= 25)
            time.sleep(0.3)
            st = wq.stats()
            self.assertGreaterEqual(st["dropped"], 15)
            self.assertLessEqual(st["queued"], 10)
            # newest jobs survive: last enqueued url should be present
            con = sqlite3.connect(self.db)
            urls = set(r[0] for r in con.execute("SELECT url FROM usage"))
            con.close()
            self.assertIn("http://a/29", urls)
            self.assertNotIn("http://a/0", urls)
        finally:
            wq.stop()

    def test_writer_survives_corrupt_batch(self):
        # drop the usage table: every usage insert fails -> rollback, thread lives
        con = sqlite3.connect(self.db)
        con.execute("DROP TABLE usage")
        con.commit()
        con.close()
        self.wq.start()
        self.wq.put_usage("http://a/1", "boom")
        self.wq.put_querylog("after boom", 1, "")
        ok = _wait_for(lambda: self._count("querylog") >= 1)
        self.assertTrue(ok, "writer thread died after corrupt batch")
        # stats.written must not count the failed batch
        self.assertLess(self.wq.stats()["written"], 2)

    def test_put_never_raises_when_stopped_or_broken(self):
        wq = WriteQueue("/nonexistent/dir/x.db", batch=1)
        # thread can't connect; puts must still be safe no-ops
        wq.start()
        try:
            wq.put_usage("http://a/1", "q")
            wq.put_querylog("q", 0, "")
            wq.put_usage_batch([], "empty")  # no urls -> no jobs, no error
        finally:
            wq.stop()
        st = wq.stats()
        self.assertEqual(st["written"], 0)

    def test_stats_keys(self):
        st = self.wq.stats()
        self.assertEqual(set(st.keys()), {"queued", "written", "dropped"})

    def test_stop_joins_thread(self):
        self.wq.start()
        t = self.wq._thread
        self.assertTrue(t.is_alive())
        self.wq.stop(timeout=3)
        self.assertFalse(t.is_alive())


class SingletonTests(unittest.TestCase):
    def test_init_returns_same_instance(self):
        # guard against double-start leaking threads across server restarts
        fleet_writeq._wq = None
        fd, db = tempfile.mkstemp(suffix=".db")
        os.close(fd)
        os.unlink(db)
        _make_db(db)
        try:
            a = fleet_writeq.init(db, batch=5)
            b = fleet_writeq.init(db, batch=99)
            self.assertIs(a, b)
            self.assertIs(fleet_writeq.get(), a)
        finally:
            a.stop()
            fleet_writeq._wq = None
            for suf in ("", "-wal", "-shm"):
                p = db + suf
                if os.path.exists(p):
                    os.unlink(p)


if __name__ == "__main__":
    unittest.main(verbosity=2)