#!/usr/bin/env python3
"""Create a consistent SQLite backup and run an integrity check."""
from __future__ import annotations
import argparse
import os
import sqlite3
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("database", type=Path)
parser.add_argument("destination", type=Path)
args = parser.parse_args()
args.destination.parent.mkdir(parents=True, exist_ok=True)
source = sqlite3.connect(args.database)
try:
    check = source.execute("PRAGMA integrity_check").fetchone()[0]
    if check != "ok":
        raise SystemExit(f"integrity check failed: {check}")
    target = sqlite3.connect(args.destination)
    try:
        source.backup(target)
        target.execute("PRAGMA wal_checkpoint(PASSIVE)")
    finally:
        target.close()
finally:
    source.close()
os.chmod(args.destination, 0o600)
print(f"backup={args.destination} integrity=ok")
