import argparse
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

import doctor


class DoctorTests(unittest.TestCase):
    def args(self, **changes):
        values = dict(relay_url='http://127.0.0.1:8780', home_url='https://example.test', agent_id='nas-agent', heartbeat_max_age=120, nas_db=None, backup_dir=None, backup_max_age=100)
        values.update(changes)
        return argparse.Namespace(**values)

    @patch.dict(os.environ, {'DOCTOR_AGENT_TOKEN': 'agent', 'DOCTOR_HOME_READ_TOKEN': 'home'})
    @patch('doctor.fetch')
    def test_healthy_and_stale(self, fetch):
        fetch.side_effect = [{'ok': True, 'pending': 0}, {'pending': 0, 'heartbeats': [{'agent_id': 'nas-agent', 'status': 'ok', 'age_seconds': 2, 'cursor': 3}]}, {'freshness': 'stale', 'age_seconds': 200}]
        values = {x['check']: x for x in doctor.run(self.args())}
        self.assertEqual(values['agent_heartbeat']['status'], 'ok')
        self.assertEqual(values['home_state']['status'], 'warning')
        self.assertEqual(values['nas_database']['status'], 'unknown')

    @patch.dict(os.environ, {}, clear=True)
    def test_database_read_and_missing_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'events.sqlite3'
            with sqlite3.connect(path) as db:
                db.execute('CREATE TABLE events(received_at INTEGER)')
                db.execute('INSERT INTO events VALUES (123)')
            result = {x['check']: x for x in doctor.run(self.args(relay_url=None, home_url=None, nas_db=str(path)))}
            self.assertEqual(result['nas_database']['detail']['latest_received_at'], 123)
            missing = Path(tmp) / 'missing'
            result = {x['check']: x for x in doctor.run(self.args(relay_url=None, home_url=None, nas_db=str(missing)))}
            self.assertEqual(result['nas_database']['status'], 'error')
            self.assertFalse(missing.exists())

    @patch.dict(os.environ, {'DOCTOR_HOME_READ_TOKEN': 'secret'}, clear=True)
    @patch('doctor.fetch')
    def test_insecure_home_refused(self, fetch):
        result = {x['check']: x for x in doctor.run(self.args(relay_url=None, home_url='http://example.test'))}
        self.assertEqual(result['home_transport']['status'], 'error')
        fetch.assert_not_called()


if __name__ == '__main__':
    unittest.main()
