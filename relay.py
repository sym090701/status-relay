#!/usr/bin/env python3
"""Small HMAC-authenticated event relay for public services and a NAS agent."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import secrets
import shutil
import sqlite3
import threading
import time
from contextlib import closing, contextmanager
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse


def _parse_map(value: str) -> dict[str, str]:
    result: dict[str, str] = {}
    for item in value.split(","):
        item = item.strip()
        if not item:
            continue
        key, sep, secret = item.partition("=")
        if not sep or not key or not secret:
            raise ValueError("credentials must use key=value format")
        result[key] = secret
    return result


def _parse_scope_map(value: str) -> dict[str, set[str]]:
    result: dict[str, set[str]] = {}
    for item in value.split(","):
        item = item.strip()
        if not item:
            continue
        key, sep, projects = item.partition("=")
        if not sep or not key or not projects:
            raise ValueError("scopes must use consumer=project|project format")
        values = {project for project in projects.split("|") if project}
        if not values:
            raise ValueError("consumer scope cannot be empty")
        result[key] = values
    return result


def _valid_payload(value: Any, depth: int = 0) -> bool:
    if depth > 8:
        return False
    if isinstance(value, dict):
        if len(value) > 64:
            return False
        return all(isinstance(key, str) and len(key) <= 128 and _valid_payload(item, depth + 1) for key, item in value.items())
    if isinstance(value, list):
        return len(value) <= 256 and all(_valid_payload(item, depth + 1) for item in value)
    if isinstance(value, str):
        return len(value) <= 4096
    return value is None or isinstance(value, (bool, int, float))


class RelayConfig:
    def __init__(self) -> None:
        self.bind = os.environ.get("RELAY_BIND", "127.0.0.1")
        self.port = int(os.environ.get("RELAY_PORT", "8780"))
        self.db_path = Path(os.environ.get("RELAY_DB", "./data/relay.sqlite3"))
        self.ingest_keys = _parse_map(os.environ.get("RELAY_INGEST_KEYS", ""))
        self.ingest_projects = _parse_map(os.environ.get("RELAY_INGEST_PROJECTS", ""))
        self.agent_tokens = _parse_map(os.environ.get("RELAY_AGENT_TOKENS", ""))
        self.consumer_tokens = _parse_map(os.environ.get("RELAY_CONSUMER_TOKENS", ""))
        self.consumer_projects = _parse_scope_map(os.environ.get("RELAY_CONSUMER_PROJECTS", ""))
        self.query_tokens = _parse_map(os.environ.get("RELAY_QUERY_TOKENS", ""))
        self.admin_tokens = _parse_map(os.environ.get("RELAY_ADMIN_TOKENS", ""))
        self.max_body_bytes = int(os.environ.get("RELAY_MAX_BODY_BYTES", "65536"))
        self.timestamp_skew = int(os.environ.get("RELAY_TIMESTAMP_SKEW", "300"))
        self.event_ttl = int(os.environ.get("RELAY_EVENT_TTL", "604800"))
        self.max_events = int(os.environ.get("RELAY_MAX_EVENTS", "100000"))
        self.rate_limit_events = int(os.environ.get("RELAY_RATE_LIMIT_EVENTS", "120"))
        self.rate_limit_window = int(os.environ.get("RELAY_RATE_LIMIT_WINDOW", "60"))
        self.min_free_bytes = int(os.environ.get("RELAY_MIN_FREE_BYTES", "52428800"))
        if not self.ingest_keys:
            raise ValueError("RELAY_INGEST_KEYS is required")
        if not self.agent_tokens:
            raise ValueError("RELAY_AGENT_TOKENS is required")
        if set(self.ingest_projects) != set(self.ingest_keys):
            raise ValueError("RELAY_INGEST_PROJECTS must bind every ingest key to a project")
        if self.max_events < 1:
            raise ValueError("RELAY_MAX_EVENTS must be positive")
        if self.rate_limit_events < 1 or self.rate_limit_window < 1:
            raise ValueError("RELAY_RATE_LIMIT_* must be positive")


class RelayStore:
    def __init__(self, path: Path, event_ttl: int, max_events: int) -> None:
        self.path = path
        self.event_ttl = event_ttl
        self.max_events = max_events
        self.lock = threading.RLock()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.connection() as db:
            db.executescript(
                """
                PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS events (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_id TEXT NOT NULL UNIQUE,
                    project TEXT NOT NULL,
                    source TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    schema_version INTEGER NOT NULL DEFAULT 1,
                    created_at INTEGER NOT NULL,
                    expires_at INTEGER NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    acked_at INTEGER
                );
                CREATE INDEX IF NOT EXISTS events_pending_idx
                    ON events (acked_at, seq, expires_at);
                CREATE TABLE IF NOT EXISTS nonces (
                    key_id TEXT NOT NULL,
                    nonce TEXT NOT NULL,
                    expires_at INTEGER NOT NULL,
                    PRIMARY KEY (key_id, nonce)
                );
                CREATE TABLE IF NOT EXISTS agent_heartbeats (
                    agent_id TEXT PRIMARY KEY,
                    seen_at INTEGER NOT NULL,
                    cursor INTEGER NOT NULL,
                    status TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS auth_audit (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    at INTEGER NOT NULL,
                    path TEXT NOT NULL,
                    key_id TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    source TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS auth_audit_time_idx ON auth_audit(at);
                CREATE TABLE IF NOT EXISTS rate_limits (
                    bucket TEXT PRIMARY KEY,
                    window_start INTEGER NOT NULL,
                    count INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS consumer_acks (
                    event_id TEXT NOT NULL,
                    consumer_id TEXT NOT NULL,
                    acked_at INTEGER NOT NULL,
                    PRIMARY KEY (event_id, consumer_id)
                );
                """
            )
            columns = {row[1] for row in db.execute("PRAGMA table_info(events)").fetchall()}
            if "schema_version" not in columns:
                db.execute("ALTER TABLE events ADD COLUMN schema_version INTEGER NOT NULL DEFAULT 1")
            if "dead_letter_at" not in columns:
                db.execute("ALTER TABLE events ADD COLUMN dead_letter_at INTEGER")
            if "dead_letter_reason" not in columns:
                db.execute("ALTER TABLE events ADD COLUMN dead_letter_reason TEXT")

    @contextmanager
    def connection(self):
        with closing(sqlite3.connect(self.path, timeout=10)) as db:
            db.row_factory = sqlite3.Row
            with db:
                yield db

    def remember_nonce(self, key_id: str, nonce: str, expires_at: int) -> bool:
        with self.lock, self.connection() as db:
            now = int(time.time())
            db.execute("DELETE FROM nonces WHERE expires_at < ?", (now,))
            try:
                db.execute(
                    "INSERT INTO nonces (key_id, nonce, expires_at) VALUES (?, ?, ?)",
                    (key_id, nonce, expires_at),
                )
            except sqlite3.IntegrityError:
                return False
            return True

    def put_event(self, event: dict[str, Any], now: int) -> tuple[int, bool] | None:
        with self.lock, self.connection() as db:
            row = db.execute("SELECT seq FROM events WHERE event_id = ?", (event["event_id"],)).fetchone()
            if row:
                return int(row["seq"]), True
            db.execute("DELETE FROM events WHERE expires_at < ? AND acked_at IS NOT NULL", (now,))
            db.execute("UPDATE events SET dead_letter_at=?, dead_letter_reason='expired_unacked' WHERE expires_at < ? AND acked_at IS NULL AND dead_letter_at IS NULL", (now, now))
            if db.execute("SELECT COUNT(*) FROM events").fetchone()[0] >= self.max_events:
                return None
            try:
                cur = db.execute(
                    """
                    INSERT INTO events
                    (event_id, project, source, kind, payload, schema_version, created_at, expires_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        event["event_id"],
                        event["project"],
                        event["source"],
                        event["kind"],
                        json.dumps(event["payload"], ensure_ascii=False, separators=(",", ":")),
                        int(event.get("schema_version", 1)),
                        now,
                        now + self.event_ttl,
                    ),
                )
                return int(cur.lastrowid), False
            except sqlite3.IntegrityError:
                row = db.execute(
                    "SELECT seq FROM events WHERE event_id = ?", (event["event_id"],)
                ).fetchone()
                return int(row["seq"]), True

    def mark_expired(self, now: int) -> None:
        with self.lock, self.connection() as db:
            db.execute("UPDATE events SET dead_letter_at=?, dead_letter_reason='expired_unacked' WHERE expires_at < ? AND acked_at IS NULL AND dead_letter_at IS NULL", (now, now))

    def get_events(self, cursor: int, limit: int, now: int) -> list[dict[str, Any]]:
        with self.lock, self.connection() as db:
            db.execute("DELETE FROM events WHERE expires_at < ? AND acked_at IS NOT NULL", (now,))
            db.execute("UPDATE events SET dead_letter_at=?, dead_letter_reason='expired_unacked' WHERE expires_at < ? AND acked_at IS NULL AND dead_letter_at IS NULL", (now, now))
            rows = db.execute(
                """
                SELECT seq, event_id, project, source, kind, payload, schema_version, created_at
                FROM events
                WHERE seq > ? AND acked_at IS NULL AND dead_letter_at IS NULL AND expires_at >= ?
                ORDER BY seq ASC LIMIT ?
                """,
                (cursor, now, limit),
            ).fetchall()
            if rows:
                db.executemany(
                    "UPDATE events SET attempts = attempts + 1 WHERE seq = ?",
                    [(int(row["seq"]),) for row in rows],
                )
            return [
                {
                    "seq": int(row["seq"]),
                    "event_id": row["event_id"],
                    "project": row["project"],
                    "source": row["source"],
                    "kind": row["kind"],
                    "payload": json.loads(row["payload"]),
                    "schema_version": int(row["schema_version"]),
                    "created_at": int(row["created_at"]),
                }
                for row in rows
            ]

    def ack(self, event_ids: list[str], now: int) -> int:
        if not event_ids:
            return 0
        with self.lock, self.connection() as db:
            placeholders = ",".join("?" for _ in event_ids)
            cur = db.execute(
                f"UPDATE events SET acked_at = ? WHERE event_id IN ({placeholders}) AND acked_at IS NULL",
                [now, *event_ids],
            )
            return cur.rowcount

    def get_consumer_events(self, consumer_id: str, projects: set[str] | None, cursor: int, limit: int, now: int) -> list[dict[str, Any]]:
        with self.lock, self.connection() as db:
            db.execute("DELETE FROM events WHERE expires_at < ? AND acked_at IS NOT NULL", (now,))
            db.execute("UPDATE events SET dead_letter_at=?, dead_letter_reason='expired_unacked' WHERE expires_at < ? AND acked_at IS NULL AND dead_letter_at IS NULL", (now, now))
            query = """
                SELECT e.seq,e.event_id,e.project,e.source,e.kind,e.payload,e.schema_version,e.created_at
                FROM events e
                WHERE e.seq > ? AND e.acked_at IS NULL AND e.dead_letter_at IS NULL AND e.expires_at >= ?
                  AND NOT EXISTS (SELECT 1 FROM consumer_acks a WHERE a.event_id=e.event_id AND a.consumer_id=?)
            """
            args: list[Any] = [cursor, now, consumer_id]
            if projects:
                query += " AND e.project IN (" + ",".join("?" for _ in projects) + ")"
                args.extend(sorted(projects))
            query += " ORDER BY e.seq ASC LIMIT ?"
            args.append(limit)
            rows = db.execute(query, args).fetchall()
        return [{"seq":int(row["seq"]),"event_id":row["event_id"],"project":row["project"],"source":row["source"],"kind":row["kind"],"payload":json.loads(row["payload"]),"schema_version":int(row["schema_version"]),"created_at":int(row["created_at"])} for row in rows]

    def ack_consumer(self, consumer_id: str, projects: set[str] | None, event_ids: list[str], now: int) -> int:
        if not event_ids:
            return 0
        with self.lock, self.connection() as db:
            count = 0
            for event_id in event_ids:
                query = "INSERT OR IGNORE INTO consumer_acks(event_id,consumer_id,acked_at) SELECT event_id,?,? FROM events WHERE event_id=?"
                args: list[Any] = [consumer_id, now, event_id]
                if projects:
                    query += " AND project IN (" + ",".join("?" for _ in projects) + ")"
                    args.extend(sorted(projects))
                cur = db.execute(query, args)
                count += cur.rowcount
            return count

    def pending_count(self) -> int:
        with self.lock, self.connection() as db:
            row = db.execute("SELECT COUNT(*) AS n FROM events WHERE acked_at IS NULL AND dead_letter_at IS NULL AND expires_at >= ?", (int(time.time()),)).fetchone()
            return int(row["n"])

    def pending_age(self, now: int) -> int | None:
        with self.lock, self.connection() as db:
            row = db.execute("SELECT MIN(created_at) FROM events WHERE acked_at IS NULL AND dead_letter_at IS NULL AND expires_at >= ?", (now,)).fetchone()
            return max(0, now - int(row[0])) if row[0] is not None else None

    def dead_letter_count(self) -> int:
        self.mark_expired(int(time.time()))
        with self.lock, self.connection() as db:
            return int(db.execute("SELECT COUNT(*) FROM events WHERE dead_letter_at IS NOT NULL AND acked_at IS NULL").fetchone()[0])

    def dead_letters(self, limit: int) -> list[dict[str, Any]]:
        self.mark_expired(int(time.time()))
        with self.lock, self.connection() as db:
            rows = db.execute("SELECT event_id,project,source,kind,created_at,expires_at,dead_letter_at,dead_letter_reason FROM events WHERE dead_letter_at IS NOT NULL AND acked_at IS NULL ORDER BY dead_letter_at DESC LIMIT ?", (limit,)).fetchall()
        return [dict(row) for row in rows]

    def requeue(self, event_id: str, now: int) -> bool:
        with self.lock, self.connection() as db:
            cur = db.execute("UPDATE events SET dead_letter_at=NULL, dead_letter_reason=NULL, expires_at=? WHERE event_id=? AND dead_letter_at IS NOT NULL AND acked_at IS NULL", (now + self.event_ttl, event_id))
            return cur.rowcount == 1

    def allow_rate(self, bucket: str, maximum: int, window: int, now: int) -> bool:
        with self.lock, self.connection() as db:
            row = db.execute("SELECT window_start,count FROM rate_limits WHERE bucket=?", (bucket,)).fetchone()
            if not row or now - int(row["window_start"]) >= window:
                db.execute("INSERT INTO rate_limits(bucket,window_start,count) VALUES(?,?,1) ON CONFLICT(bucket) DO UPDATE SET window_start=excluded.window_start,count=1", (bucket, now))
                return True
            if int(row["count"]) >= maximum:
                return False
            db.execute("UPDATE rate_limits SET count=count+1 WHERE bucket=?", (bucket,))
            return True

    def auth_failure(self, path: str, key_id: str, reason: str, source: str, now: int) -> None:
        with self.lock, self.connection() as db:
            db.execute("DELETE FROM auth_audit WHERE at < ?", (now - 86400,))
            db.execute("INSERT INTO auth_audit(at,path,key_id,reason,source) VALUES(?,?,?,?,?)", (now, path[:128], key_id[:128], reason[:64], source[:128]))

    def auth_failures(self, since: int) -> int:
        with self.lock, self.connection() as db:
            return int(db.execute("SELECT COUNT(*) FROM auth_audit WHERE at >= ?", (since,)).fetchone()[0])

    def heartbeat(self, agent_id: str, cursor: int, status: str, now: int) -> None:
        with self.lock, self.connection() as db:
            db.execute("INSERT INTO agent_heartbeats(agent_id,seen_at,cursor,status) VALUES(?,?,?,?) ON CONFLICT(agent_id) DO UPDATE SET seen_at=excluded.seen_at,cursor=excluded.cursor,status=excluded.status", (agent_id, now, cursor, status))

    def history(self, project: str, start: int, end: int, kind: str | None, limit: int) -> list[dict[str, Any]]:
        with self.lock, self.connection() as db:
            query = "SELECT seq,event_id,project,source,kind,payload,schema_version,created_at,acked_at FROM events WHERE project=? AND created_at BETWEEN ? AND ?"
            args: list[Any] = [project, start, end]
            if kind:
                query += " AND kind=?"; args.append(kind)
            query += " ORDER BY created_at DESC LIMIT ?"; args.append(limit)
            rows=db.execute(query,args).fetchall()
        return [{"seq":int(r["seq"]),"event_id":r["event_id"],"project":r["project"],"source":r["source"],"kind":r["kind"],"schema_version":int(r["schema_version"]),"payload":json.loads(r["payload"]),"created_at":int(r["created_at"]),"acked":r["acked_at"] is not None} for r in rows]

    def latest(self, project: str, limit: int) -> list[dict[str, Any]]:
        rows=self.history(project,0,int(time.time()),None,1000)
        seen=set(); result=[]
        for row in rows:
            key=(row["source"],row["kind"])
            if key in seen: continue
            seen.add(key); result.append(row)
            if len(result)>=limit: break
        return result


class RelayHandler(BaseHTTPRequestHandler):
    server_version = "status-relay/0.1"

    @property
    def cfg(self) -> RelayConfig:
        return self.server.cfg  # type: ignore[attr-defined]

    @property
    def store(self) -> RelayStore:
        return self.server.store  # type: ignore[attr-defined]

    def log_message(self, fmt: str, *args: Any) -> None:
        print(f"[{self.log_date_time_string()}] {self.address_string()} {fmt % args}")

    def send_json(self, status: int, value: dict[str, Any]) -> None:
        body = json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def read_body(self) -> bytes | None:
        try:
            length = int(self.headers.get("Content-Length", "-1"))
        except ValueError:
            self.send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid content length"})
            return None
        if length < 0 or length > self.cfg.max_body_bytes:
            self.send_json(HTTPStatus.REQUEST_ENTITY_TOO_LARGE, {"error": "body too large"})
            return None
        body = self.rfile.read(length)
        if len(body) != length:
            self.send_json(HTTPStatus.BAD_REQUEST, {"error": "incomplete body"})
            return None
        return body

    def verify_ingest(self, body: bytes) -> bool:
        key_id = self.headers.get("X-Relay-Key-Id", "")
        timestamp_text = self.headers.get("X-Relay-Timestamp", "")
        nonce = self.headers.get("X-Relay-Nonce", "")
        provided = self.headers.get("X-Relay-Signature", "")
        secret = self.cfg.ingest_keys.get(key_id)
        if not secret or not timestamp_text or not nonce or not provided:
            self.store.auth_failure(self.path, key_id, "missing_credentials", self.client_address[0], int(time.time()))
            self.send_json(HTTPStatus.UNAUTHORIZED, {"error": "missing webhook credentials"})
            return False
        try:
            timestamp = int(timestamp_text)
        except ValueError:
            self.store.auth_failure(self.path, key_id, "invalid_timestamp", self.client_address[0], int(time.time()))
            self.send_json(HTTPStatus.UNAUTHORIZED, {"error": "invalid webhook timestamp"})
            return False
        if abs(int(time.time()) - timestamp) > self.cfg.timestamp_skew:
            self.store.auth_failure(self.path, key_id, "stale_webhook", self.client_address[0], int(time.time()))
            self.send_json(HTTPStatus.UNAUTHORIZED, {"error": "stale webhook"})
            return False
        digest = hashlib.sha256(body).hexdigest()
        canonical = f"{timestamp}\n{nonce}\n{digest}".encode()
        expected = hmac.new(secret.encode(), canonical, hashlib.sha256).hexdigest()
        if not hmac.compare_digest(provided.removeprefix("sha256="), expected):
            self.store.auth_failure(self.path, key_id, "invalid_signature", self.client_address[0], int(time.time()))
            self.send_json(HTTPStatus.UNAUTHORIZED, {"error": "invalid webhook signature"})
            return False
        if not self.store.allow_rate(f"ingest:{key_id}", self.cfg.rate_limit_events, self.cfg.rate_limit_window, int(time.time())):
            self.send_json(HTTPStatus.TOO_MANY_REQUESTS, {"error": "ingest rate limit exceeded"})
            return False
        if not self.store.remember_nonce(key_id, nonce, timestamp + self.cfg.timestamp_skew):
            self.store.auth_failure(self.path, key_id, "replayed_nonce", self.client_address[0], int(time.time()))
            self.send_json(HTTPStatus.CONFLICT, {"error": "replayed webhook"})
            return False
        return True

    def verify_admin(self) -> bool:
        auth = self.headers.get("Authorization", "")
        scheme, _, token = auth.partition(" ")
        if scheme.lower() != "bearer" or not token or not any(hmac.compare_digest(token, known) for known in self.cfg.admin_tokens.values()):
            self.store.auth_failure(self.path, "admin", "invalid_admin_token", self.client_address[0], int(time.time()))
            self.send_json(HTTPStatus.UNAUTHORIZED, {"error": "admin bearer token required"})
            return False
        return True

    def verify_agent(self) -> bool:
        auth = self.headers.get("Authorization", "")
        scheme, _, token = auth.partition(" ")
        if scheme.lower() != "bearer" or not token:
            self.send_json(HTTPStatus.UNAUTHORIZED, {"error": "agent bearer token required"})
            return False
        if not any(hmac.compare_digest(token, known) for known in self.cfg.agent_tokens.values()):
            self.send_json(HTTPStatus.UNAUTHORIZED, {"error": "invalid agent token"})
            return False
        return True

    def verify_consumer(self, consumer_id: str) -> bool:
        auth = self.headers.get("Authorization", "")
        scheme, _, token = auth.partition(" ")
        expected = self.cfg.consumer_tokens.get(consumer_id)
        if scheme.lower() != "bearer" or not expected or not hmac.compare_digest(token, expected):
            self.store.auth_failure(self.path, consumer_id, "invalid_consumer_token", self.client_address[0], int(time.time()))
            self.send_json(HTTPStatus.UNAUTHORIZED, {"error": "invalid consumer credentials"})
            return False
        return True

    def verify_query(self, project: str) -> bool:
        auth = self.headers.get("Authorization", "")
        scheme, _, token = auth.partition(" ")
        expected = self.cfg.query_tokens.get(project)
        if scheme.lower() != "bearer" or not expected or not hmac.compare_digest(token, expected):
            self.send_json(HTTPStatus.UNAUTHORIZED, {"error": "invalid project query credentials"})
            return False
        return True

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        if parsed.path == "/healthz":
            now=int(time.time())
            self.send_json(HTTPStatus.OK, {"ok": True, "pending": self.store.pending_count(), "oldest_pending_age_seconds": self.store.pending_age(now)})
            return
        if parsed.path == "/readyz":
            try:
                with self.store.connection() as db:
                    db.execute("CREATE TABLE IF NOT EXISTS readiness_probe (id INTEGER PRIMARY KEY CHECK(id=1))")
                    db.execute("INSERT OR IGNORE INTO readiness_probe(id) VALUES(1)")
                free_bytes = shutil.disk_usage(self.store.path.parent).free
                ready = free_bytes >= self.cfg.min_free_bytes
                self.send_json(HTTPStatus.OK if ready else HTTPStatus.SERVICE_UNAVAILABLE, {"ready": ready, "free_bytes": free_bytes, "min_free_bytes": self.cfg.min_free_bytes, "pending": self.store.pending_count(), "dead_letters": self.store.dead_letter_count()})
            except (OSError, sqlite3.Error) as exc:
                self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"ready": False, "error": type(exc).__name__})
            return
        if parsed.path == "/v1/dead-letters":
            if not self.verify_admin(): return
            query = parse_qs(parsed.query)
            try: limit = min(500, max(1, int(query.get("limit", ["100"])[0])))
            except ValueError:
                self.send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid limit"}); return
            self.send_json(HTTPStatus.OK, {"items": self.store.dead_letters(limit)}); return
        if parsed.path == "/metrics":
            if not self.verify_agent(): return
            now=int(time.time())
            with self.store.connection() as db:
                heartbeats=[dict(row) for row in db.execute("SELECT agent_id,seen_at,cursor,status FROM agent_heartbeats").fetchall()]
            self.send_json(HTTPStatus.OK, {"pending": self.store.pending_count(), "oldest_pending_age_seconds": self.store.pending_age(now), "heartbeats":[{**row,"age_seconds":max(0,now-int(row["seen_at"]))} for row in heartbeats]})
            return
        if parsed.path == "/metrics/prometheus":
            if not self.verify_agent(): return
            now = int(time.time())
            lines = [
                "# TYPE status_relay_pending_events gauge",
                f"status_relay_pending_events {self.store.pending_count()}",
                "# TYPE status_relay_dead_letters gauge",
                f"status_relay_dead_letters {self.store.dead_letter_count()}",
                "# TYPE status_relay_auth_failures_total gauge",
                f"status_relay_auth_failures_total {self.store.auth_failures(now - 300)}",
            ]
            age = self.store.pending_age(now)
            lines.extend(["# TYPE status_relay_oldest_pending_age_seconds gauge", f"status_relay_oldest_pending_age_seconds {age if age is not None else 0}"])
            body = ("\n".join(lines) + "\n").encode()
            self.send_response(HTTPStatus.OK); self.send_header("Content-Type", "text/plain; version=0.0.4"); self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body); return
        parts=parsed.path.strip("/").split("/")
        if len(parts)==4 and parts[:2]==["v1","consumers"] and parts[3]=="events":
            consumer_id=parts[2]
            if not self.verify_consumer(consumer_id): return
            query=parse_qs(parsed.query)
            try:
                cursor=max(0,int(query.get("cursor",["0"])[0])); limit=min(100,max(1,int(query.get("limit",["50"])[0])))
            except ValueError:
                self.send_json(HTTPStatus.BAD_REQUEST,{"error":"invalid cursor or limit"}); return
            events=self.store.get_consumer_events(consumer_id,self.cfg.consumer_projects.get(consumer_id),cursor,limit,int(time.time()))
            self.send_json(HTTPStatus.OK,{"events":events,"next_cursor":events[-1]["seq"] if events else cursor}); return
        if len(parts)==4 and parts[:2]==["v1","projects"] and parts[3] in ("history","latest"):
            project=parts[2]
            if not self.verify_query(project): return
            q=parse_qs(parsed.query); now=int(time.time())
            try:
                start=max(0,int(q.get("from",[str(now-604800)])[0])); end=max(start,int(q.get("to",[str(now)])[0])); limit=min(500,max(1,int(q.get("limit",["100"])[0])))
            except ValueError:
                self.send_json(HTTPStatus.BAD_REQUEST,{"error":"invalid history query"}); return
            if parts[3]=="latest": self.send_json(HTTPStatus.OK,{"project":project,"items":self.store.latest(project,limit)}); return
            self.send_json(HTTPStatus.OK,{"project":project,"items":self.store.history(project,start,end,q.get("kind",[None])[0],limit)}); return
        if parsed.path != "/v1/events":
            self.send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})
            return
        if not self.verify_agent():
            return
        query = parse_qs(parsed.query)
        try:
            cursor = max(0, int(query.get("cursor", ["0"])[0]))
            limit = min(100, max(1, int(query.get("limit", ["50"])[0])))
        except ValueError:
            self.send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid cursor or limit"})
            return
        events = self.store.get_events(cursor, limit, int(time.time()))
        next_cursor = events[-1]["seq"] if events else cursor
        self.send_json(HTTPStatus.OK, {"events": events, "next_cursor": next_cursor})

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        body = b""
        if parsed.path not in ("/v1/dead-letters",) and not parsed.path.startswith("/v1/dead-letters/"):
            body = self.read_body()
            if body is None:
                return
        if parsed.path == "/v1/events":
            if not self.verify_ingest(body):
                return
            try:
                event = json.loads(body)
            except json.JSONDecodeError:
                self.send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid JSON"})
                return
            if not isinstance(event, dict):
                self.send_json(HTTPStatus.BAD_REQUEST, {"error": "event must be an object"})
                return
            required = ("event_id", "project", "source", "kind", "payload")
            if any(not isinstance(event.get(field), str) for field in required[:4]) or not isinstance(event.get("payload"), dict) or not _valid_payload(event.get("payload")):
                self.send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid event fields"})
                return
            if not all(isinstance(event.get(field), str) and event[field].strip() for field in required[:4]):
                self.send_json(HTTPStatus.BAD_REQUEST, {"error": "event metadata must be non-empty strings"})
                return
            if type(event.get("schema_version", 1)) is not int or not 1 <= event.get("schema_version", 1) <= 10:
                self.send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid schema_version"}); return
            if self.cfg.ingest_projects.get(self.headers.get("X-Relay-Key-Id", "")) != event["project"]:
                self.send_json(HTTPStatus.FORBIDDEN, {"error": "key not authorized for project"})
                return
            result = self.store.put_event(event, int(time.time()))
            if result is None:
                self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "queue capacity reached; retry later"})
                return
            seq, duplicate = result
            self.send_json(HTTPStatus.OK, {"accepted": True, "duplicate": duplicate, "seq": seq})
            return
        parts=parsed.path.strip("/").split("/")
        if len(parts)==4 and parts[:2]==["v1","consumers"] and parts[3]=="ack":
            consumer_id=parts[2]
            if not self.verify_consumer(consumer_id): return
            try:
                value=json.loads(body); event_ids=value.get("event_ids") if isinstance(value,dict) else None
            except json.JSONDecodeError:
                self.send_json(HTTPStatus.BAD_REQUEST,{"error":"invalid JSON"}); return
            if not isinstance(event_ids,list) or not all(isinstance(item,str) for item in event_ids):
                self.send_json(HTTPStatus.BAD_REQUEST,{"error":"event_ids must be a string array"}); return
            self.send_json(HTTPStatus.OK,{"acked":self.store.ack_consumer(consumer_id,self.cfg.consumer_projects.get(consumer_id),event_ids[:100],int(time.time()))}); return
        if parsed.path == "/v1/heartbeat":
            if not self.verify_agent(): return
            try: value=json.loads(body)
            except json.JSONDecodeError: self.send_json(HTTPStatus.BAD_REQUEST,{"error":"invalid JSON"}); return
            if not isinstance(value,dict) or not isinstance(value.get("agent_id"),str) or not isinstance(value.get("cursor"),int) or value.get("cursor")<0 or not isinstance(value.get("status","ok"),str):
                self.send_json(HTTPStatus.BAD_REQUEST,{"error":"invalid heartbeat"}); return
            self.store.heartbeat(value["agent_id"][:64],value["cursor"],value.get("status","ok")[:32],int(time.time())); self.send_json(HTTPStatus.OK,{"ok":True}); return
        if parsed.path.startswith("/v1/dead-letters/"):
            if not self.verify_admin(): return
            event_id = parsed.path.removeprefix("/v1/dead-letters/")
            if not event_id or len(event_id) > 128:
                self.send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid event id"}); return
            if self.store.requeue(event_id, int(time.time())):
                self.send_json(HTTPStatus.OK, {"ok": True, "event_id": event_id})
            else:
                self.send_json(HTTPStatus.NOT_FOUND, {"error": "dead letter not found"})
            return
        if parsed.path == "/v1/ack":
            if not self.verify_agent():
                return
            try:
                value = json.loads(body)
            except json.JSONDecodeError:
                self.send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid JSON"})
                return
            event_ids = value.get("event_ids") if isinstance(value, dict) else None
            if not isinstance(event_ids, list) or not all(isinstance(item, str) for item in event_ids):
                self.send_json(HTTPStatus.BAD_REQUEST, {"error": "event_ids must be a string array"})
                return
            count = self.store.ack(event_ids[:100], int(time.time()))
            self.send_json(HTTPStatus.OK, {"acked": count})
            return
        self.send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})


class RelayServer(ThreadingHTTPServer):
    def __init__(self, address: tuple[str, int], cfg: RelayConfig) -> None:
        super().__init__(address, RelayHandler)
        self.cfg = cfg
        self.store = RelayStore(cfg.db_path, cfg.event_ttl, cfg.max_events)


def main() -> None:
    cfg = RelayConfig()
    server = RelayServer((cfg.bind, cfg.port), cfg)
    print(f"status-relay listening on {cfg.bind}:{cfg.port}, db={cfg.db_path}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
