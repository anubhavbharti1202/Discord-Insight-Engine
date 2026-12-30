"""Offline contract checks. No credentials, gateway, packages or DB required."""
import asyncio
import os
import sys
import unittest
from datetime import datetime, timezone, timedelta
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import MagicMock, patch

class DbError(Exception):
    pgcode = "42P01"

mocks = {m: MagicMock() for m in (
    'functions_framework', 'discord', 'psycopg2', 'psycopg2.extras', 'dotenv')}
mocks["functions_framework"].http = lambda f: f
mocks["psycopg2"].Error = DbError
ns = {"__name__": "sync"}
source = Path(__file__).resolve().parents[1] / "Source" / "main.py"
with patch.dict(sys.modules, mocks):
    exec(compile(source.read_text(encoding='utf8'), str(source), 'exec'), ns)
sync, err, ev = map(ns.get, ['apply_snapshot', 'SyncError', 'execute_values'])
t = datetime(2026, 5, 1, tzinfo=timezone.utc)

def row(i):
    return (i, 'test', 'test', 'test', 'online', 'test', 1, None, '0', False, t, t.isoformat())

def setup(ids, final):
    ev.reset_mock(side_effect=True)
    c = MagicMock()
    c.fetchall.return_value = [(True, i, t.replace(tzinfo=None)) for i in ids] or [(True, None, None)]
    c.fetchone.return_value = (final,)
    c.rowcount = 1
    return c

@patch.dict(os.environ, {"MAX_DEPARTURES": "5", "DISCORD_GUILD_ID": "0"})
class Tests(unittest.TestCase):
    def test_empty(self):
        self.assertRaises(err, sync, setup([], 0), {})

    def test_lock(self):
        c = setup([], 1)
        c.fetchall.return_value = [(False, None, None)]
        self.assertRaises(err, sync, c, {1: row(1)})

    def test_cap(self):
        self.assertRaises(err, sync, setup(range(10), 1), {1: row(1)})

    def test_replace(self):
        self.assertRaises(err, sync, setup([1], 1), {2: row(2)})

    def test_count(self):
        self.assertRaises(err, sync, setup([1], 2), {1: row(1)})

    def test_mix(self):
        c = setup([1, 2], 2)
        self.assertEqual(sync(c, {1: row(1), 3: row(3)}),
                         dict(new=0, changed=1, rejoined=1, left=1, total_members=2))
        self.assertEqual(ev.call_count, 4)

    def test_batch(self):
        c = setup([], 501)
        c.rowcount = 0
        self.assertEqual(sync(c, {i: row(i) for i in range(501)})['new'], 501)
        self.assertEqual([len(x.args[2]) for x in ev.call_args_list], [500, 500, 1, 1])

    def test_partial(self):
        g = NS(unavailable=False, chunked=True, members=[], member_count=1)
        self.assertRaises(err, asyncio.run, ns['snapshot'](g))

    def test_archive_mismatch(self):
        c = setup([1, 2], 1)
        c.rowcount = 0
        self.assertRaises(err, sync, c, {1: row(1)})

    def test_http(self):
        self.assertEqual(ns['run_discord_pull'](None)[1], 500)

    def test_same_interval_join(self):
        c = setup([1], 1)
        c.fetchall.return_value = [(True, 1, t-timedelta(hours=1))]
        sync(c, {1: row(1)})
        self.assertIn('die_ops.join_review', ev.call_args_list[0].args[1])
        self.assertEqual(ev.call_count, 2)
        self.assertNotIn('member_since', ns['UPDATE_SQL'])
        self.assertFalse(any('member_events' in x.args[1] for x in ev.call_args_list))

    def test_collection_utc(self):
        c = setup([1], 1)
        sync(c, {1: row(1)}, t.astimezone(timezone(timedelta(hours=5, minutes=30))))
        self.assertEqual(c.execute.call_args_list[0].args[1], (t.isoformat(), ns['LOCK_ID']))
        self.assertEqual(ev.call_count, 1)

    def test_missing_review_table(self):
        c = setup([1], 1)
        c.fetchall.return_value = [(True, 1, t-timedelta(hours=1))]
        ev.side_effect = [DbError(), None]
        self.assertEqual(sync(c, {1: row(1)})['total_members'], 1)
        c.execute.assert_any_call('ROLLBACK TO SAVEPOINT join_review')

    def test_negative_limit(self):
        with patch.dict(os.environ, {'MAX_DEPARTURES': '-1'}):
            self.assertRaises(err, sync, setup([1], 1), {1: row(1)})

if __name__ == "__main__":
    unittest.main()
