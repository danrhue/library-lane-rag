# -*- coding: utf-8 -*-
"""Tests for Tier A2 (schema migrations) and A3 (config layer)."""
import sys, os, sqlite3, tempfile, unittest
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "fleetdex"))
import fleet_config
from fleet_config import Config, ConfigError, load_config


class TestConfig(unittest.TestCase):
    def test_defaults_valid(self):
        cfg = Config()
        self.assertTrue(cfg.validate())
        self.assertEqual(cfg.port, 8895)

    def test_port_range_rejected(self):
        for bad in (0, -1, 70000):
            c = Config(port=bad)
            with self.assertRaises(ConfigError):
                c.validate()

    def test_rate_limit_floor(self):
        c = Config(rate_limit_per_min=0)
        with self.assertRaises(ConfigError):
            c.validate()

    def test_query_len_floor(self):
        c = Config(max_query_len=4)
        with self.assertRaises(ConfigError):
            c.validate()

    def test_load_from_env_mapping(self):
        env = {"FLEET_INDEX_PORT": "9999",
               "FLEET_INDEX_TOKEN": "sekret",
               "FLEET_INDEX_RATE_LIMIT": "50",
               "FLEETDEX_MAX_QUERY_LEN": "500",
               "FLEETDEX_BODY_CAP_MB": "4",
               "FLEETDEX_CHUNK_RECALL": "1"}
        cfg = load_config(env=env, here="/tmp")
        self.assertEqual(cfg.port, 9999)
        self.assertEqual(cfg.token, "sekret")
        self.assertEqual(cfg.rate_limit_per_min, 50)
        self.assertEqual(cfg.max_query_len, 500)
        self.assertEqual(cfg.body_cap_bytes, 4 * 1024 * 1024)
        self.assertTrue(cfg.chunk_recall)
        cfg.validate()

    def test_bad_int_raises(self):
        with self.assertRaises(ConfigError):
            load_config(env={"FLEET_INDEX_PORT": "not-a-number"}, here="/tmp")

    def test_empty_token_warns(self):
        import io
        cfg = Config()  # empty token
        buf = io.StringIO()
        warns = cfg.warn_dangerous_defaults(stream=buf)
        out = buf.getvalue()
        self.assertTrue(any("auth is DISABLED" in w for w in warns))
        self.assertIn("auth is DISABLED", out)

    def test_token_set_no_auth_warning(self):
        import io
        cfg = Config(token="x", bind="127.0.0.1")
        buf = io.StringIO()
        warns = cfg.warn_dangerous_defaults(stream=buf)
        self.assertFalse(any("auth is DISABLED" in w for w in warns))


class TestMigrations(unittest.TestCase):
    """Exercise migrate() against a temp DB with the real migration list,
    imported from the server module via importlib (module name has a dash
    so we load it by path)."""

    @classmethod
    def setUpClass(cls):
        import importlib.util
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        path = os.path.join(root, "fleetdex", "fleet-index.py")
        if not os.path.exists(path):  # legacy layout: tests inside fleetdex/
            path = os.path.join(root, "fleet-index.py")
        spec = importlib.util.spec_from_file_location("fleet_index_mod", path)
        cls.mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.mod)

    def _fresh_db(self):
        fd, p = tempfile.mkstemp(suffix=".db")
        os.close(fd)
        self.addCleanup(lambda: os.path.exists(p) and os.remove(p))
        con = sqlite3.connect(p)
        # minimal base tables the migrations touch
        con.execute("CREATE TABLE usage (url TEXT, query TEXT, ts INTEGER, source TEXT)")
        con.execute("CREATE TABLE meta (url TEXT PRIMARY KEY, source TEXT, "
                    "fetched_at INTEGER, etag TEXT, last_modified TEXT, "
                    "content_hash TEXT, status INTEGER DEFAULT 200)")
        con.commit()
        return con

    def test_version_starts_zero(self):
        con = self._fresh_db()
        self.assertEqual(self.mod.current_schema_version(con), 0)
        con.close()

    def test_migrate_applies_all_in_order(self):
        con = self._fresh_db()
        v = self.mod.migrate(con)
        self.assertEqual(v, self.mod.SCHEMA_VERSION)
        self.assertEqual(self.mod.current_schema_version(con),
                         self.mod.SCHEMA_VERSION)
        # columns added by migrations exist
        ucols = [d[1] for d in con.execute("PRAGMA table_info(usage)")]
        mcols = [d[1] for d in con.execute("PRAGMA table_info(meta)")]
        self.assertIn("rank", ucols)
        for c in ("description", "published", "risk"):
            self.assertIn(c, mcols)
        con.close()

    def test_migrate_idempotent(self):
        con = self._fresh_db()
        self.mod.migrate(con)
        self.mod.migrate(con)  # second run: no-op
        self.assertEqual(self.mod.current_schema_version(con),
                         self.mod.SCHEMA_VERSION)
        con.close()

    def test_migrations_are_ordered(self):
        vers = [v for v, _n, _f in self.mod.MIGRATIONS]
        self.assertEqual(vers, sorted(vers))
        self.assertEqual(len(set(vers)), len(vers))


if __name__ == "__main__":
    unittest.main(verbosity=2)