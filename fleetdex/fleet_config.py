# -*- coding: utf-8 -*-
"""fleet_config: centralized, validated configuration for the Fleetdex
services (Tier A3 of the rollout blueprint).

Replaces scattered os.environ.get() calls with one typed Config dataclass,
load-time type coercion, fail-fast validation, and loud warnings for
dangerous defaults (e.g. auth disabled).

Usage:
    from fleet_config import load_config
    cfg = load_config()          # raises ConfigError on invalid values
    cfg.warn_dangerous_defaults()  # logs WARNING lines for unsafe setups

Environment variables (all optional):
    FLEET_INDEX_PORT          int,   1..65535        (default 8895)
    FLEET_INDEX_BIND          str                     (default 0.0.0.0)
    FLEET_INDEX_DB            path                    (default ./fleet-index.db)
    FLEET_INDEX_TOKEN         str   empty = auth DISABLED
    FLEET_INDEX_RATE_LIMIT    int   >=1              (default 100)
    FLEETDEX_MAX_QUERY_LEN    int   >=16             (default 2000)
    FLEETDEX_BODY_CAP_MB      int   >=1              (default 2)
    FLEETDEX_CHUNK_RECALL     "0"/"1"                 (default 0)
"""

import os
import sys
from dataclasses import dataclass


class ConfigError(Exception):
    """Raised when configuration fails validation."""


@dataclass
class Config:
    port: int = 8895
    bind: str = "0.0.0.0"
    db_file: str = "fleet-index.db"
    token: str = ""               # empty => auth disabled
    rate_limit_per_min: int = 100
    max_query_len: int = 2000
    body_cap_bytes: int = 2 * 1024 * 1024
    chunk_recall: bool = True   # A/B verdict 2026-12-26: chunk windows beat first-match (+15% coverage, -36% bulk); opt out with FLEETDEX_CHUNK_RECALL=0

    def validate(self):
        """Fail-fast validation. Raises ConfigError with a specific message."""
        if not (1 <= self.port <= 65535):
            raise ConfigError("port out of range 1..65535: %r" % (self.port,))
        if not isinstance(self.bind, str) or not self.bind.strip():
            raise ConfigError("bind must be a non-empty string")
        if not self.db_file:
            raise ConfigError("db_file must be a non-empty path")
        if self.rate_limit_per_min < 1:
            raise ConfigError("rate_limit_per_min must be >= 1: %r"
                              % (self.rate_limit_per_min,))
        if self.max_query_len < 16:
            raise ConfigError("max_query_len must be >= 16: %r"
                              % (self.max_query_len,))
        if self.body_cap_bytes < 1024:
            raise ConfigError("body_cap_bytes must be >= 1024: %r"
                              % (self.body_cap_bytes,))
        return True

    def warn_dangerous_defaults(self, stream=None):
        """Log WARNING lines for unsafe-but-permissible configurations."""
        stream = stream or sys.stderr
        warned = []
        if not self.token:
            warned.append("FLEET_INDEX_TOKEN is empty - auth is DISABLED "
                          "on all write endpoints")
        if self.bind in ("0.0.0.0", "::"):
            warned.append("binding to %s - service is reachable on all "
                          "interfaces" % self.bind)
        if self.rate_limit_per_min > 1000:
            warned.append("rate_limit_per_min is very high (%d)"
                          % self.rate_limit_per_min)
        for w in warned:
            print("WARNING: " + w, file=stream)
        return warned


def _env_int(name, default, env=None):
    e = env if env is not None else os.environ
    raw = e.get(name)
    if raw is None or str(raw).strip() == "":
        return default
    try:
        return int(raw)
    except ValueError:
        raise ConfigError("%s must be an integer, got %r" % (name, raw))


def _env_bool(name, default, env=None):
    e = env if env is not None else os.environ
    raw = e.get(name)
    if raw is None or str(raw).strip() == "":
        return default
    return str(raw).strip() in ("1", "true", "True", "yes", "on")


def load_config(env=None, here=None):
    """Build a Config from the environment (or the given mapping).
    Does NOT validate; caller should call cfg.validate()."""
    e = env if env is not None else os.environ
    here = here or os.path.dirname(os.path.abspath(__file__))

    def _get(name, default):
        v = e.get(name)
        return v if v is not None and str(v).strip() != "" else default

    db = _get("FLEET_INDEX_DB", os.path.join(here, "fleet-index.db"))
    try:
        port = int(_get("FLEET_INDEX_PORT", 8895))
    except ValueError:
        raise ConfigError("FLEET_INDEX_PORT must be an integer, got %r"
                          % e.get("FLEET_INDEX_PORT"))
    cfg = Config(
        port=port,
        bind=str(_get("FLEET_INDEX_BIND", "0.0.0.0")),
        db_file=db,
        token=str(_get("FLEET_INDEX_TOKEN", "")),
        rate_limit_per_min=_env_int("FLEET_INDEX_RATE_LIMIT", 100, e),
        max_query_len=_env_int("FLEETDEX_MAX_QUERY_LEN", 2000, e),
        body_cap_bytes=_env_int("FLEETDEX_BODY_CAP_MB", 2, e) * 1024 * 1024,
        chunk_recall=_env_bool("FLEETDEX_CHUNK_RECALL", True, e),
    )
    return cfg