#!/usr/bin/env python3
"""Read-only operational checks for Status Relay."""
import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import sys
import time
import urllib.error
import urllib.request
from urllib.parse import urlsplit


def fetch(url, token=None):
    if urlsplit(url).scheme not in ('http', 'https'):
        raise ValueError('unsupported URL scheme')
    headers = {'Accept': 'application/json'}
    if token:
        headers['Authorization'] = 'Bearer ' + token
    req = urllib.request.Request(url, headers=headers)
    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, req, fp, code, msg, headers, newurl):
            return None
    with urllib.request.build_opener(NoRedirect).open(req, timeout=5) as response:
        return json.loads(response.read(1024 * 1024))


def run(args):
    results = []
    def add(name, status, detail):
        results.append({'check': name, 'status': status, 'detail': detail})
    def endpoint(name, url, callback, token=None):
        if not url:
            add(name, 'unknown', '未配置')
            return
        try:
            status, detail = callback(fetch(url, token))
            add(name, status, detail)
        except (OSError, ValueError, KeyError, TypeError) as exc:
            add(name, 'error', type(exc).__name__)

    endpoint('relay_health', args.relay_url.rstrip('/') + '/healthz' if args.relay_url else None,
             lambda d: ('ok' if d['ok'] else 'error', {'pending': d.get('pending'), 'oldest_pending_age_seconds': d.get('oldest_pending_age_seconds')}))
    def metrics(d):
        rows = d['heartbeats']
        matches = [x for x in rows if x['agent_id'] == args.agent_id]
        if not matches:
            return 'unknown', '未发现指定 Agent 心跳'
        row = matches[0]
        return ('ok' if row['status'] == 'ok' and row['age_seconds'] <= args.heartbeat_max_age else 'error',
                {'age_seconds': row['age_seconds'], 'cursor': row['cursor'], 'pending': d['pending']})
    token = os.environ.get('DOCTOR_AGENT_TOKEN')
    endpoint('agent_heartbeat', args.relay_url.rstrip('/') + '/metrics' if args.relay_url and token else None, metrics, token)
    def home(d):
        return ({'fresh': 'ok', 'stale': 'warning', 'offline': 'error'}.get(d['freshness'], 'unknown'),
                {'freshness': d['freshness'], 'age_seconds': d.get('age_seconds')})
    home_token = os.environ.get('DOCTOR_HOME_READ_TOKEN')
    if args.home_url and urlsplit(args.home_url).scheme != 'https':
        add('home_transport', 'error', '家庭状态地址必须使用 HTTPS')
        home_token = None
    endpoint('home_state', args.home_url.rstrip('/') + '/v1/home/state' if args.home_url and home_token else None, home, home_token)
    if args.nas_db:
        try:
            uri = Path(args.nas_db).resolve().as_uri() + '?mode=ro'
            with closing(sqlite3.connect(uri, uri=True, timeout=5)) as db:
                check = db.execute('PRAGMA quick_check').fetchone()[0]
                row = db.execute('SELECT MAX(received_at), COUNT(*) FROM events').fetchone()
            add('nas_database', 'ok' if check == 'ok' else 'error', {'quick_check': check, 'latest_received_at': row[0], 'events': row[1]})
        except (OSError, sqlite3.Error) as exc:
            add('nas_database', 'error', type(exc).__name__)
    else:
        add('nas_database', 'unknown', '未配置本机 NAS 数据库')
    if args.backup_dir:
        try:
            files = [p for p in Path(args.backup_dir).iterdir() if p.is_file() and not p.name.startswith('.')]
            if not files:
                add('backup', 'unknown', '未发现备份文件')
            else:
                age = max(0, int(time.time() - max(p.stat().st_mtime for p in files)))
                add('backup', 'ok' if age <= args.backup_max_age else 'warning', {'age_seconds': age, 'note': '仅检查文件时间，未验证恢复'})
        except OSError as exc:
            add('backup', 'error', type(exc).__name__)
    else:
        add('backup', 'unknown', '未配置本机备份目录')
    return results


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--relay-url', help='Tailscale 内 Relay 地址')
    p.add_argument('--home-url', help='家庭状态 HTTPS 地址')
    p.add_argument('--agent-id', default='nas-agent')
    p.add_argument('--heartbeat-max-age', type=int, default=120)
    p.add_argument('--nas-db')
    p.add_argument('--backup-dir')
    p.add_argument('--backup-max-age', type=int, default=172800)
    args = p.parse_args()
    results = run(args)
    print(json.dumps({'checks': results}, ensure_ascii=False, indent=2))
    return 2 if any(x['status'] == 'error' for x in results) else 1 if any(x['status'] != 'ok' for x in results) else 0


if __name__ == '__main__':
    sys.exit(main())
