from __future__ import annotations

import hashlib
import hmac
import json
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
import uuid
from contextlib import closing
from pathlib import Path

from relay import RelayConfig, RelayServer, RelayStore, _valid_payload
from agent import AgentStore, poll_once


def signed_request(url: str, body: bytes, secret: str, key_id: str = "demo", nonce: str | None = None):
    timestamp = str(int(time.time()))
    nonce = nonce or secrets_token()
    digest = hashlib.sha256(body).hexdigest()
    canonical = f"{timestamp}\n{nonce}\n{digest}".encode()
    signature = hmac.new(secret.encode(), canonical, hashlib.sha256).hexdigest()
    return urllib.request.Request(
        url,
        data=body,
        headers={
            "Content-Type": "application/json",
            "X-Relay-Key-Id": key_id,
            "X-Relay-Timestamp": timestamp,
            "X-Relay-Nonce": nonce,
            "X-Relay-Signature": f"sha256={signature}",
        },
        method="POST",
    )


def secrets_token() -> str:
    return uuid.uuid4().hex


class RelayTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        cfg = object.__new__(RelayConfig)
        cfg.bind = "127.0.0.1"
        cfg.port = 0
        cfg.db_path = Path(self.temp.name) / "relay.sqlite3"
        cfg.ingest_keys = {"demo": "webhook-secret"}
        cfg.ingest_projects = {"demo": "p"}
        cfg.query_tokens = {"p": "query-secret"}
        cfg.agent_tokens = {"nas-agent": "agent-secret"}
        cfg.consumer_tokens = {"backup": "consumer-secret"}
        cfg.consumer_projects = {"backup": {"p"}}
        cfg.max_body_bytes = 65536
        cfg.timestamp_skew = 300
        cfg.event_ttl = 3600
        cfg.max_events = 100000
        cfg.rate_limit_events = 120
        cfg.rate_limit_window = 60
        cfg.min_free_bytes = 1
        cfg.admin_tokens = {"ops": "admin-secret"}
        self.server = RelayServer((cfg.bind, cfg.port), cfg)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.server.server_port}"

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)
        self.temp.cleanup()

    def json_request(self, request):
        with urllib.request.urlopen(request, timeout=2) as response:
            return json.loads(response.read())

    def test_ingest_pull_ack(self):
        event = {
            "event_id": "evt-1",
            "project": "p",
            "source": "quota",
            "kind": "runtime_status",
            "payload": {"healthy": True},
        }
        body = json.dumps(event, separators=(",", ":")).encode()
        self.assertEqual(self.json_request(signed_request(f"{self.base}/v1/events", body, "webhook-secret"))["accepted"], True)

        fetch = urllib.request.Request(
            f"{self.base}/v1/events?cursor=0",
            headers={"Authorization": "Bearer agent-secret"},
        )
        result = self.json_request(fetch)
        self.assertEqual(result["events"][0]["event_id"], "evt-1")
        self.assertEqual(result["next_cursor"], 1)

        ack = urllib.request.Request(
            f"{self.base}/v1/ack",
            data=json.dumps({"event_ids": ["evt-1"]}).encode(),
            headers={
                "Authorization": "Bearer agent-secret",
                "Content-Type": "application/json",
            },
            method="POST",
        )
        self.assertEqual(self.json_request(ack)["acked"], 1)
        result = self.json_request(fetch)
        self.assertEqual(result["events"], [])

    def test_replay_is_rejected(self):
        event = {
            "event_id": "evt-replay",
            "project": "p",
            "source": "s",
            "kind": "k",
            "payload": {},
        }
        body = json.dumps(event).encode()
        nonce = "same-nonce"
        request = signed_request(f"{self.base}/v1/events", body, "webhook-secret", nonce=nonce)
        self.json_request(request)
        with self.assertRaises(urllib.error.HTTPError) as error:
            self.json_request(signed_request(f"{self.base}/v1/events", body, "webhook-secret", nonce=nonce))
        self.assertEqual(error.exception.code, 409)
        error.exception.close()

    def test_duplicate_event_is_idempotent(self):
        event = {
            "event_id": "evt-duplicate",
            "project": "p",
            "source": "s",
            "kind": "k",
            "payload": {"n": 1},
        }
        body = json.dumps(event).encode()
        first = self.json_request(signed_request(f"{self.base}/v1/events", body, "webhook-secret"))
        second = self.json_request(signed_request(f"{self.base}/v1/events", body, "webhook-secret"))
        self.assertFalse(first["duplicate"])
        self.assertTrue(second["duplicate"])
        self.assertEqual(first["seq"], second["seq"])

    def test_agent_persists_and_advances_cursor_after_ack(self):
        event = {
            "event_id": "evt-agent",
            "project": "p",
            "source": "s",
            "kind": "status",
            "payload": {"ok": True},
        }
        body = json.dumps(event).encode()
        self.json_request(signed_request(f"{self.base}/v1/events", body, "webhook-secret"))
        store = AgentStore(Path(self.temp.name) / "agent")
        self.assertEqual(poll_once(self.base, "agent-secret", store, 10), 1)
        self.assertEqual(store.cursor(), 1)
        self.assertEqual(poll_once(self.base, "agent-secret", store, 10), 0)
        with closing(__import__("sqlite3").connect(store.path)) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM events").fetchone()[0], 1)

    def test_cross_project_ingest_is_forbidden(self):
        event = {"event_id": "other", "project": "other", "source": "s", "kind": "k", "payload": {}}
        with self.assertRaises(urllib.error.HTTPError) as error:
            self.json_request(signed_request(f"{self.base}/v1/events", json.dumps(event).encode(), "webhook-secret"))
        self.assertEqual(error.exception.code, 403)
        error.exception.close()
        self.assertEqual(self.server.store.pending_count(), 0)

    def test_capacity_rejects_new_events_but_keeps_duplicates_and_pending(self):
        self.server.store.max_events = 1
        event = {"event_id": "first", "project": "p", "source": "s", "kind": "k", "payload": {}}
        body = json.dumps(event).encode()
        self.json_request(signed_request(f"{self.base}/v1/events", body, "webhook-secret"))
        self.assertTrue(self.json_request(signed_request(f"{self.base}/v1/events", body, "webhook-secret"))["duplicate"])
        event["event_id"] = "second"
        with self.assertRaises(urllib.error.HTTPError) as error:
            self.json_request(signed_request(f"{self.base}/v1/events", json.dumps(event).encode(), "webhook-secret"))
        self.assertEqual(error.exception.code, 503)
        error.exception.close()
        self.assertEqual(self.server.store.pending_count(), 1)

    def test_project_history_latest_and_heartbeat_are_scoped(self):
        event = {"event_id":"history-1","project":"p","source":"s","kind":"status","schema_version":1,"payload":{"ok":True}}
        self.json_request(signed_request(f"{self.base}/v1/events", json.dumps(event).encode(), "webhook-secret"))
        query=urllib.request.Request(f"{self.base}/v1/projects/p/latest",headers={"Authorization":"Bearer query-secret"})
        self.assertEqual(self.json_request(query)["items"][0]["event_id"],"history-1")
        forbidden=urllib.request.Request(f"{self.base}/v1/projects/other/latest",headers={"Authorization":"Bearer query-secret"})
        with self.assertRaises(urllib.error.HTTPError) as error: self.json_request(forbidden)
        self.assertEqual(error.exception.code,401); error.exception.close()
        heartbeat=urllib.request.Request(f"{self.base}/v1/heartbeat",data=b'{"agent_id":"nas-agent","cursor":1}',headers={"Authorization":"Bearer agent-secret","Content-Type":"application/json"},method="POST")
        self.assertEqual(self.json_request(heartbeat)["ok"],True)
        metrics=urllib.request.Request(f"{self.base}/metrics",headers={"Authorization":"Bearer agent-secret"})
        self.assertEqual(self.json_request(metrics)["heartbeats"][0]["agent_id"],"nas-agent")

    def test_dead_letter_requeue_rate_limit_and_payload_bounds(self):
        store = RelayStore(Path(self.temp.name) / "store.sqlite", event_ttl=1, max_events=10)
        now = int(time.time())
        event = {"event_id":"expired", "project":"p", "source":"s", "kind":"k", "payload":{}}
        self.assertEqual(store.put_event(event, now - 2), (1, False))
        store.mark_expired(now)
        self.assertEqual(store.dead_letter_count(), 1)
        self.assertEqual(store.dead_letters(10)[0]["event_id"], "expired")
        self.assertTrue(store.requeue("expired", now))
        self.assertEqual(store.dead_letter_count(), 0)
        self.assertTrue(store.allow_rate("demo", 2, 60, 100))
        self.assertTrue(store.allow_rate("demo", 2, 60, 101))
        self.assertFalse(store.allow_rate("demo", 2, 60, 102))
        self.assertTrue(_valid_payload({"nested": {"ok": True}}))
        self.assertFalse(_valid_payload({"nested": "x" * 4097}))

    def test_readiness_metrics_and_dead_letter_admin_routes(self):
        event = {"event_id":"admin-expired", "project":"p", "source":"s", "kind":"k", "payload":{}}
        self.json_request(signed_request(f"{self.base}/v1/events", json.dumps(event).encode(), "webhook-secret"))
        with self.server.store.connection() as db:
            db.execute("UPDATE events SET expires_at=? WHERE event_id=?", (int(time.time()) - 1, "admin-expired"))
        admin = {"Authorization": "Bearer admin-secret"}
        listing = urllib.request.Request(f"{self.base}/v1/dead-letters", headers=admin)
        self.assertEqual(self.json_request(listing)["items"][0]["event_id"], "admin-expired")
        requeue = urllib.request.Request(f"{self.base}/v1/dead-letters/admin-expired", headers=admin, method="POST")
        self.assertTrue(self.json_request(requeue)["ok"])
        ready = urllib.request.Request(f"{self.base}/readyz")
        self.assertTrue(self.json_request(ready)["ready"])
        metrics = urllib.request.Request(f"{self.base}/metrics/prometheus", headers={"Authorization": "Bearer agent-secret"})
        self.assertIn(b"status_relay_dead_letters", urllib.request.urlopen(metrics).read())

    def test_consumer_group_has_independent_ack(self):
        event = {"event_id":"consumer-event", "project":"p", "source":"s", "kind":"k", "payload":{}}
        self.json_request(signed_request(f"{self.base}/v1/events", json.dumps(event).encode(), "webhook-secret"))
        headers = {"Authorization": "Bearer consumer-secret"}
        fetch = urllib.request.Request(f"{self.base}/v1/consumers/backup/events?cursor=0", headers=headers)
        self.assertEqual(self.json_request(fetch)["events"][0]["event_id"], "consumer-event")
        ack = urllib.request.Request(f"{self.base}/v1/consumers/backup/ack", data=b'{"event_ids":["consumer-event"]}', headers={**headers,"Content-Type":"application/json"}, method="POST")
        self.assertEqual(self.json_request(ack)["acked"], 1)
        self.assertEqual(self.json_request(fetch)["events"], [])
        legacy = urllib.request.Request(f"{self.base}/v1/events?cursor=0", headers={"Authorization":"Bearer agent-secret"})
        self.assertEqual(self.json_request(legacy)["events"][0]["event_id"], "consumer-event")


if __name__ == "__main__":
    unittest.main()
