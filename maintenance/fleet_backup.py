# -*- coding: utf-8 -*-
"""fleet_backup: safe online backup + restore for the Fleetdex index DB
(Tier B3 durability).

Backup uses SQLite's online backup API (con.backup) so it is consistent even
while the server is writing -- no file copy, no lock storms. Backups are
written to FLEET_BACKUP_DIR (default ./backups) with timestamped names and a
simple retention policy (keep the newest N).

Restore copies a chosen backup file over the live DB path; the server must be
stopped (or restarted after) -- restore refuses to run while a server health
check on the live port succeeds unless --force is given.

Usage:
    fleet_backup.py backup [--keep N]     # take a backup
    fleet_backup.py list                  # list backups
    fleet_backup.py restore FILE          # restore (server should be down)
    fleet_backup.py verify FILE           # integrity_check a backup file
"""

import argparse
import os
import shutil
import sqlite3
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
DB_FILE = os.environ.get("FLEET_INDEX_DB", os.path.join(HERE, "fleet-index.db"))
BACKUP_DIR = os.environ.get("FLEET_BACKUP_DIR", os.path.join(HERE, "backups"))
DEFAULT_KEEP = 1
DAILY_KEEP = 1  # weekly slots kept


def _log(msg):
    print(time.strftime("%Y-%m-%dT%H:%M:%S ") + msg, flush=True)


def list_backups(backup_dir=None):
    backup_dir = backup_dir or BACKUP_DIR
    if not os.path.isdir(backup_dir):
        return []
    out = []
    for name in sorted(os.listdir(backup_dir)):
        if (name.startswith("fleet-index-") or name.startswith("fleet-index-daily-")) and name.endswith(".db"):
            p = os.path.join(backup_dir, name)
            out.append({"name": name, "path": p,
                        "size_mb": round(os.path.getsize(p) / 1e6, 1),
                        "mtime": os.path.getmtime(p)})
    return out


def take_backup(keep=DEFAULT_KEEP, backup_dir=None, db_file=None, daily=False):
    """Online-consistent backup. Returns the backup path.
    daily=True names the file fleet-index-weekly-<ISOweek>.db so the
    retention rule below also protects the newest snapshot of each week
    (flag name kept for compatibility; semantics are weekly)."""
    backup_dir = backup_dir or BACKUP_DIR
    db_file = db_file or DB_FILE
    os.makedirs(backup_dir, exist_ok=True)
    y, wk, _ = time.strftime("%Y"), None, None
    import datetime as _dt
    iso = _dt.date.today().isocalendar()
    prefix = "fleet-index-weekly-" if daily else "fleet-index-"
    stamp = "%d-W%02d" % (iso[0], iso[1]) if daily else time.strftime("%Y%m%d-%H%M%S")
    dest = os.path.join(backup_dir, "%s%s.db" % (prefix, stamp))

    src = sqlite3.connect(db_file)
    dst = sqlite3.connect(dest)
    try:
        with dst:
            src.backup(dst)
    finally:
        src.close()
        dst.close()

    size_mb = round(os.path.getsize(dest) / 1e6, 1)
    _log("backup ok: %s (%s MB)" % (dest, size_mb))

    # retention: keep newest `keep` hourly snapshots PLUS the newest
    # DAILY_KEEP weekly snapshots (fleet-index-weekly-*.db, one per ISO week).
    backups = list_backups(backup_dir)
    hourly = [b for b in backups if "-weekly-" not in b["name"]]
    weeklies = [b for b in backups if "-weekly-" in b["name"]]
    drop = set()
    if keep > 0:
        for b in hourly[:-keep]:
            drop.add(b["path"])
    for b in weeklies[:-DAILY_KEEP]:
        drop.add(b["path"])
    for b in backups:
        if b["path"] in drop:
            try:
                os.remove(b["path"])
                _log("retention: removed old backup %s" % b["name"])
            except Exception as e:
                _log("retention: failed to remove %s: %s" % (b["name"], e))
    return dest


def verify_backup(path):
    """Run PRAGMA integrity_check on a backup file. Returns (ok, detail)."""
    try:
        con = sqlite3.connect(path)
        row = con.execute("PRAGMA integrity_check").fetchone()
        con.close()
        ok = row and row[0] == "ok"
        return bool(ok), (row[0] if row else "no-row")
    except Exception as e:
        return False, str(e)[:120]


def restore(path, db_file=None, force=False):
    """Restore a backup file over the live DB. Refuses if a server appears
    live on the health port unless force=True."""
    db_file = db_file or DB_FILE
    if not os.path.exists(path):
        raise SystemExit("restore: no such file: %s" % path)
    ok, detail = verify_backup(path)
    if not ok:
        raise SystemExit("restore: backup failed integrity_check: %s" % detail)

    if not force:
        # cheap liveness probe: is anything answering on the port?
        try:
            import urllib.request
            urllib.request.urlopen(
                "http://127.0.0.1:%s/healthz" %
                os.environ.get("FLEET_INDEX_PORT", "8895"), timeout=3)
            raise SystemExit(
                "restore: server appears LIVE on :%s -- stop it first "
                "(or pass --force)" %
                os.environ.get("FLEET_INDEX_PORT", "8895"))
        except SystemExit:
            raise
        except Exception:
            pass  # not live -> safe to proceed

    # keep a safety copy of whatever is live now
    if os.path.exists(db_file):
        safe = db_file + ".bak-pre-restore-" + time.strftime("%Y%m%d%H%M%S")
        shutil.copy2(db_file, safe)
        _log("safety copy of live DB: %s" % safe)
    shutil.copy2(path, db_file)
    _log("restored %s -> %s" % (path, db_file))
    return db_file


def main():
    ap = argparse.ArgumentParser(description="Fleetdex DB backup/restore")
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("backup")
    b.add_argument("--keep", type=int, default=DEFAULT_KEEP)
    b.add_argument("--daily", action="store_true",
                   help="name this snapshot as the weekly keep-1 backup")
    sub.add_parser("list")
    r = sub.add_parser("restore")
    r.add_argument("file")
    r.add_argument("--force", action="store_true")
    v = sub.add_parser("verify")
    v.add_argument("file")
    a = ap.parse_args()

    if a.cmd == "backup":
        take_backup(keep=a.keep, daily=a.daily)
    elif a.cmd == "list":
        for b in list_backups():
            print("%-40s %8s MB  mtime=%.0f" %
                  (b["name"], b["size_mb"], b["mtime"]))
        if not list_backups():
            print("(no backups)")
    elif a.cmd == "restore":
        restore(a.file, force=a.force)
    elif a.cmd == "verify":
        ok, detail = verify_backup(a.file)
        print("integrity: %s (%s)" % ("OK" if ok else "FAIL", detail))
        sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()