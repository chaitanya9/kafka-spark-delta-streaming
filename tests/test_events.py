import sys, unittest
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from events import StreamProcessor, aggregate_gold
from local_simulator import run
import tempfile

BASE = {"event_id": "e1", "user_id": "u1", "event_type": "page_view",
        "event_ts": "2026-02-01T00:00:00+00:00"}

class TestProcessor(unittest.TestCase):
    def test_valid_event_accepted_and_partitioned(self):
        a, r = StreamProcessor().process_batch([dict(BASE)])
        self.assertEqual(len(a), 1); self.assertEqual(a[0]["event_date"], "2026-02-01")
        self.assertEqual(r, [])

    def test_duplicate_rejected(self):
        p = StreamProcessor()
        p.process_batch([dict(BASE)])
        a, r = p.process_batch([dict(BASE)])
        self.assertEqual(a, []); self.assertEqual(r[0].reason, "duplicate_event_id")

    def test_malformed_and_bad_amount_rejected(self):
        p = StreamProcessor()
        _, r = p.process_batch([
            {"event_id": "x", "event_type": "purchase"},
            {**BASE, "event_id": "e2", "event_type": "purchase", "amount": -1},
            {**BASE, "event_id": "e3", "event_type": "hover"}])
        self.assertEqual(len(r), 3)

    def test_late_beyond_watermark_rejected(self):
        p = StreamProcessor(watermark_lateness_seconds=600)
        p.process_batch([{**BASE, "event_ts": "2026-02-01T02:00:00+00:00"}])
        a, r = p.process_batch([{**BASE, "event_id": "e9"}])  # 2h old
        self.assertEqual(a, []); self.assertEqual(r[0].reason, "late_beyond_watermark")

    def test_gold_aggregation(self):
        p = StreamProcessor()
        a, _ = p.process_batch([
            {**BASE, "event_type": "purchase", "amount": 50.0},
            {**BASE, "event_id": "e2", "event_type": "purchase", "amount": 25.5}])
        gold = aggregate_gold(a)
        self.assertEqual(gold[0]["revenue"], 75.5)
        self.assertEqual(gold[0]["unique_users"], 1)

    def test_end_to_end_simulation(self):
        with tempfile.TemporaryDirectory() as d:
            s = run(d)
        self.assertEqual(s["bronze"], 1006)
        self.assertEqual(s["silver"] + s["dead_letter"], 1006)
        self.assertEqual(s["rejection_reasons"]["duplicate_event_id"], 2)
        self.assertGreater(s["purchase_revenue"], 0)

if __name__ == "__main__":
    unittest.main()
