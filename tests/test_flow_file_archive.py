from contextlib import closing
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import flow_file_archive as files
from manage_schedule import build_plist_dict, default_local_start_hm
from research_archive import ResearchArchive
from trade_review_data import ResearchIndexReader

try:
    import pyarrow as pa
    import pyarrow.parquet as pq
except ImportError:
    pq = None


class FlowWatcherTests(unittest.TestCase):
    def test_launch_agent_is_local_only(self):
        h, m = default_local_start_hm(service="flow-files")
        p = build_plist_dict(Path("/repo"), "/venv/bin/python", h, m, service="flow-files")
        self.assertEqual(p["WatchPaths"], ["/repo/state/research/flow_files"])
        self.assertEqual(p["ProgramArguments"], ["/venv/bin/python", "-B", "/repo/flow_file_archive.py"])
        self.assertEqual(p["StartInterval"], 3600)
        self.assertTrue(p["RunAtLoad"])
        self.assertNotIn("KeepAlive", p)

    def test_old_index_report_is_readonly(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with closing(ResearchArchive(root)) as arch:
                folder = root / "flow_files"
                folder.mkdir()
                (folder / "2026-01-02.parquet").write_bytes(b"missing receipt")
                rep = arch.storage_report()["flow_files"]
                self.assertEqual(rep["unindexed_files"], ["2026-01-02.parquet"])
                self.assertFalse(arch.conn.execute("SELECT 1 FROM sqlite_master WHERE name='flow_files'").fetchone())
                self.assertIn("2026-01-02", files.sync(root)["errors"])
                self.assertEqual(arch.conn.execute("SELECT COUNT(*) FROM flow_files").fetchone()[0], 0)


@unittest.skipUnless(pq, "run with the isolated Flow Parquet environment")
class FlowArchiveTests(unittest.TestCase):
    day = "2026-01-02"
    event = datetime(2026, 1, 2, 15, tzinfo=timezone.utc)
    verified = event + timedelta(days=1)

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.arch = ResearchArchive(self.root)
        self.addCleanup(self.arch.close)
        self.path = self.root / "flow_files" / (self.day + ".parquet")
        self.path.parent.mkdir()
        self.side = self.path.with_suffix(".json")
        self.write()

    def write(self, event=None):
        t = event or self.event
        table = pa.table({
            "occurred_at": [t, t, t + timedelta(seconds=1), t + timedelta(seconds=2)],
            "ticker": ["SPX", "SPX", "SPX", "SPY"], "contract_symbol": ["A", "A", "B", "C"],
            "price_usd": [1., 1., 3., 4.], "contracts": [1, 1, 3, 4], "canceled": [False, False, True, None],
        })
        pq.write_table(table, self.path, compression="zstd", row_group_size=2)
        self.rec = dict(state="verified", date=self.day, version="v3-" + "a"*64,
                        bytes=self.path.stat().st_size, rows=4, verified=self.verified.isoformat(),
                        sha256=hashlib.sha256(self.path.read_bytes()).hexdigest())
        self.side.write_text(json.dumps(self.rec))

    def read(self, **kw):
        with closing(ResearchIndexReader(self.root)) as reader:
            return list(reader.iter_flow_trades(self.day, **kw))

    def test_reconcile_and_read(self):
        (self.path.parent / "2026-01-03.part").write_bytes(b"partial")
        self.assertEqual(files.sync(self.root)["registered"], [self.day])
        with patch.object(files, "_metadata", side_effect=AssertionError):
            self.assertEqual(files.sync(self.root)["unchanged"], [self.day])
        self.assertEqual(self.arch.storage_report()["flow_files"]["indexed_rows"], 4)
        self.assertEqual(self.arch.conn.execute("SELECT COUNT(*) FROM records").fetchone()[0], 0)
        rows = self.read(ticker="SPX", cutoff_utc=self.verified)
        self.assertEqual(len(rows), 3)
        self.assertTrue(rows[-1]["canceled"])
        self.assertTrue(rows[0]["research_only_no_early_entry"])
        self.assertEqual(len(self.read(contract_symbol="A")), 2)
        self.assertEqual(self.read(ticker="SPY", contract_symbol="A"), [])
        self.assertEqual(self.read(start_utc=self.event, end_utc=self.event+timedelta(seconds=1)), rows[:2])
        with self.assertRaises(ValueError):
            self.read(cutoff_utc=self.event)
        with self.assertRaises(ValueError):
            self.read(start_utc=self.event.replace(tzinfo=None))

    def test_bad_receipt_or_wrong_session(self):
        for key, bad in [("rows", 3), ("bytes", 1), ("state", "granted"), ("sha256", "0"*64),
                         ("date", "2026-01-03"), ("verified", "2026-01-02T15:00:00")]:
            with self.subTest(key=key):
                self.side.write_text(json.dumps({**self.rec, key: bad}))
                self.assertIn(self.day, files.sync(self.root)["errors"])
        self.write(self.event - timedelta(days=1))
        self.assertIn(self.day, files.sync(self.root)["errors"])
        self.assertEqual(self.arch.conn.execute("SELECT COUNT(*) FROM flow_files").fetchone()[0], 0)

    def test_stale_data_and_recovery(self):
        files.sync(self.root)
        self.side.write_text(json.dumps({**self.rec, "version": "v1-" + "f"*64}))
        self.assertIn(self.day, files.sync(self.root)["errors"])
        with self.assertRaises(ValueError):
            self.read()
        self.side.write_text(json.dumps(self.rec))
        raw = self.path.read_bytes()
        self.path.write_bytes(b"X" + raw[1:])
        self.assertEqual(self.arch.storage_report()["flow_files"]["stale_files"], [self.day])
        with self.assertRaises(ValueError):
            self.read()
        self.assertIn(self.day, files.sync(self.root)["errors"])
        self.path.write_bytes(raw)
        self.assertEqual(files.sync(self.root, self.day)["registered"], [self.day])
        self.assertEqual(len(self.read()), 4)
        self.path.unlink()
        self.assertEqual(self.arch.storage_report()["flow_files"]["missing_files"], [self.day])
        self.assertIn(self.day, files.sync(self.root)["errors"])
