import asyncio
import json
import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import compare
from lab import Budget
from verify import read, receipt_for, replay


class ReadAudit(unittest.TestCase):
    def setUp(self):
        self.key = compare.KEYS[0]
        self.confirmed = {(self.key, "old"): (2, "old"), (compare.KEYS[1], "other"): (99, "other")}
        self.sent = {pair: value for pair, (_, value) in self.confirmed.items()}
        self.reads = []

    def visit(self, version, value, effect=None):
        async def response(*_):
            if effect:
                effect()
            return 200, json.dumps(dict(status="ok", version=version, value=value)).encode()

        with patch.object(compare, "http", response):
            return asyncio.run(compare.visitor((0, 0, "get", None, .3, 0), compare.now(), 1,
                                              Budget(2), self.sent, self.confirmed, self.reads))

    def test_read_may_overlap_write_but_never_go_back(self):
        def confirm():
            self.sent[self.key, "new"] = "new"
            self.confirmed[self.key, "new"] = (7, "new")

        self.assertTrue(self.visit(2, "old", confirm)["ok"])
        with self.assertRaisesRegex(ValueError, "stale"):
            self.visit(2, "old")

    def test_unconfirmed_write_is_possible_until_observed(self):
        self.sent[self.key, "new"] = "new"
        self.assertTrue(self.visit(2, "old")["ok"])
        self.assertTrue(self.visit(5, "new")["ok"])
        with self.assertRaisesRegex(ValueError, "stale"):
            self.visit(2, "old")

    def test_new_write_must_advance_but_retry_may_replay(self):
        async def put(version, retry=False):
            async def reply(*_):
                if retry and (self.key, "later") not in self.confirmed:
                    self.confirmed[self.key, "later"] = (9, "later")
                    raise TimeoutError
                return 200, json.dumps(dict(status="ok", version=version, value="v")).encode()

            with patch.object(compare, "http", reply):
                return await compare.visitor((0, 0, "v", "v", .3, 0), compare.now(), 1,
                                             Budget(2), self.sent, self.confirmed, self.reads)

        with self.assertRaisesRegex(ValueError, "advance"):
            asyncio.run(put(2))
        self.assertTrue(asyncio.run(put(3, retry=True))["ok"])

    def test_ambiguous_reply_fails(self):
        with self.assertRaises(ValueError):
            receipt_for(b'{"status":"busy","status":"ok","version":2,"value":"x"}')

    def test_invalid_success(self):
        for version, value in [(True, "old"), (2.0, "old"), (2, None), (7, "unsent")]:
            with self.subTest(version=version, value=value), self.assertRaises(ValueError):
                self.visit(version, value)


class LogAudit(unittest.TestCase):
    def test_log_row_must_match_embedded_index_and_term(self):
        with TemporaryDirectory() as folder:
            path = Path(folder) / "copy.db"
            db = sqlite3.connect(path)
            db.executescript("""
                CREATE TABLE progress(term, committed, applied);
                INSERT INTO progress VALUES (2, 1, 1);
                CREATE TABLE raft_log(idx, term, encoded);
                INSERT INTO raft_log VALUES (1, 1, X'0410011801');
                CREATE TABLE kv(key, version, value);
                CREATE TABLE receipts(key, request, payload, conflict, version, value);
            """)
            self.addCleanup(db.close)
            read(path)
            for encoded in (b"\x04\x10\x02\x18\x01", b"\x04\x10\x01\x18\x02"):
                db.execute("UPDATE raft_log SET encoded=?", (encoded,))
                db.commit()
                with self.subTest(encoded=encoded), self.assertRaises(ValueError):
                    read(path)

    def test_copy_belongs_to_the_expected_voter(self):
        with TemporaryDirectory() as folder:
            path = Path(folder) / "node-2-shard-0.db"
            db = sqlite3.connect(path)
            db.executescript("""
                CREATE TABLE progress(term, committed, applied, identity);
                INSERT INTO progress VALUES (1, 0, 0, CAST('quorum-v1/1/0/[1, 2, 3]' AS BLOB));
                CREATE TABLE raft_log(idx, term, encoded);
                CREATE TABLE kv(key, version, value);
                CREATE TABLE receipts(key, request, payload, conflict, version, value);
            """)
            db.close()
            with self.assertRaisesRegex(ValueError, "identity"):
                read(path, (2, 0))
            read(path, (1, 0))

    def test_empty_command_is_not_an_election(self):
        with self.assertRaises(ValueError):
            replay(0, [(1, b'\x08\x10\x01\x18\x01\x22\x02{}')], {}, {}, {})
