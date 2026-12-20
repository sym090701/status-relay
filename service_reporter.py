#!/usr/bin/env python3
"""Collect a narrowly scoped service status and deliver it to Status Relay."""
import argparse
import hashlib
import hmac
import ipaddress
import json
import os
from pathlib import Path
import secrets
import sqlite3
import subprocess
import time
import urllib.request
import uuid
from urllib.parse import urlsplit


def is_tailscale_ipv4(hostname):
    try:
        return ipaddress.ip_address(hostname) in ipaddress.ip_network('100.64.0.0/10')
    except ValueError:
        return False


def collect(mode):
    if mode == 'ecs':
        try:
            with urllib.request.urlopen('http://127.0.0.1:8790/api/session', timeout=5) as response:
                value = json.loads(response.read(16384))
            return {'healthy': value.get('ok') is True, 'service': 'aliyun-ecs-control', 'probe': 'local_session_endpoint'}
        except (OSError, ValueError, TypeError):
            return {'healthy': False, 'service': 'aliyun-ecs-control', 'reason': 'health_check_failed'}
    try:
        result = subprocess.run(['/usr/bin/docker', 'inspect', '--format', '{{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}', 'tg-insight'], capture_output=True, text=True, timeout=8, check=True)
        state, health = result.stdout.strip().split()
        if state not in ('created', 'running', 'paused', 'restarting', 'removing', 'exited', 'dead') or health not in ('healthy', 'unhealthy', 'starting', 'none'):
            raise ValueError('unexpected docker state')
        return {'healthy': state == 'running' and health == 'healthy', 'service': 'tg-insight', 'container_state': state, 'health': health}
    except (OSError, ValueError, subprocess.SubprocessError):
        return {'healthy': None, 'service': 'tg-insight', 'reason': 'container_inspect_failed'}


def send(url, key_id, secret, body):
    timestamp = str(int(time.time()))
    nonce = secrets.token_urlsafe(18)
    digest = hashlib.sha256(body).hexdigest()
    signature = hmac.new(secret.encode(), f'{timestamp}\n{nonce}\n{digest}'.encode(), hashlib.sha256).hexdigest()
    request = urllib.request.Request(url, data=body, headers={'Content-Type': 'application/json', 'X-Relay-Key-Id': key_id, 'X-Relay-Timestamp': timestamp, 'X-Relay-Nonce': nonce, 'X-Relay-Signature': 'sha256=' + signature}, method='POST')
    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, req, fp, code, msg, headers, newurl):
            return None
    with urllib.request.build_opener(NoRedirect).open(request, timeout=10) as response:
        if response.status != 200:
            raise OSError('relay rejected event')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('mode', choices=['ecs', 'tg'])
    args = parser.parse_args()
    project = {'ecs': 'aliyun-ecs-control', 'tg': 'tg-insight'}[args.mode]
    url = os.environ['RELAY_INGEST_URL']
    parts = urlsplit(url)
    if parts.scheme != 'https' and not (parts.scheme == 'http' and is_tailscale_ipv4(parts.hostname or '') and os.environ.get('RELAY_TRUST_TAILSCALE') == '1'):
        raise SystemExit('Relay requires HTTPS or explicitly trusted Tailscale address')
    secret = Path(os.environ['RELAY_SECRET_FILE']).read_text().strip()
    if not secret:
        raise SystemExit('empty secret')
    db = sqlite3.connect(os.environ['REPORTER_DB'])
    try:
        db.execute('CREATE TABLE IF NOT EXISTS outbox(id TEXT PRIMARY KEY, body BLOB NOT NULL)')
        count = db.execute('SELECT count(*) FROM outbox').fetchone()[0]
        if count >= 10000:
            raise SystemExit('outbox full')
        event = {'event_id': str(uuid.uuid4()), 'project': project, 'source': project, 'kind': 'service_health_v1', 'payload': collect(args.mode)}
        body = json.dumps(event, separators=(',', ':')).encode()
        with db:
            db.execute('INSERT INTO outbox VALUES (?,?)', (event['event_id'], body))
        for event_id, body in db.execute('SELECT id, body FROM outbox ORDER BY rowid LIMIT 100').fetchall():
            send(url, os.environ['RELAY_KEY_ID'], secret, body)
            with db:
                db.execute('DELETE FROM outbox WHERE id=?', (event_id,))
        print('status report delivered')
    finally:
        db.close()


if __name__ == '__main__':
    main()
