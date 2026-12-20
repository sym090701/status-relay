import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import service_reporter


class ReporterTests(unittest.TestCase):
    def test_tailscale_address_range(self):
        self.assertTrue(service_reporter.is_tailscale_ipv4('100.64.0.1'))
        self.assertTrue(service_reporter.is_tailscale_ipv4('100.127.255.254'))
        self.assertFalse(service_reporter.is_tailscale_ipv4('100.128.0.1'))
        self.assertFalse(service_reporter.is_tailscale_ipv4('relay.example.com'))

    def test_failed_send_persists_and_retries_same_id(self):
        with tempfile.TemporaryDirectory() as tmp:
            secret = Path(tmp) / 'secret'
            secret.write_text('test-secret')
            dbpath = str(Path(tmp) / 'outbox.db')
            env = {'RELAY_SECRET_FILE': str(secret), 'RELAY_INGEST_URL': 'https://example.test/v1/events', 'RELAY_KEY_ID': 'ecs', 'REPORTER_DB': dbpath}
            with patch.dict(os.environ, env, clear=True), patch.object(sys, 'argv', ['reporter', 'ecs']), patch.object(service_reporter, 'collect', return_value={'healthy': True}), patch.object(service_reporter, 'send', side_effect=OSError('offline')):
                with self.assertRaises(OSError):
                    service_reporter.main()
            with sqlite3.connect(dbpath) as db:
                old = json.loads(db.execute('select body from outbox').fetchone()[0])['event_id']
            sent = []
            with patch.dict(os.environ, env, clear=True), patch.object(sys, 'argv', ['reporter', 'ecs']), patch.object(service_reporter, 'collect', return_value={'healthy': True}), patch.object(service_reporter, 'send', side_effect=lambda u, k, s, b: sent.append(json.loads(b))):
                service_reporter.main()
            self.assertEqual(sent[0]['event_id'], old)
            self.assertEqual(sent[0]['project'], 'aliyun-ecs-control')
            with sqlite3.connect(dbpath) as db:
                self.assertEqual(db.execute('select count(*) from outbox').fetchone()[0], 0)

    @patch('service_reporter.subprocess.run', side_effect=OSError('denied'))
    def test_unavailable_docker_is_unknown(self, _):
        self.assertIsNone(service_reporter.collect('tg')['healthy'])

    @patch('service_reporter.subprocess.run')
    def test_tg_docker_health(self, run):
        run.return_value = subprocess.CompletedProcess([], 0, stdout='running healthy\n')
        self.assertTrue(service_reporter.collect('tg')['healthy'])
        run.return_value = subprocess.CompletedProcess([], 0, stdout='running unhealthy\n')
        self.assertFalse(service_reporter.collect('tg')['healthy'])
        run.return_value = subprocess.CompletedProcess([], 0, stdout='unexpected status\n')
        self.assertIsNone(service_reporter.collect('tg')['healthy'])


if __name__ == '__main__':
    unittest.main()
