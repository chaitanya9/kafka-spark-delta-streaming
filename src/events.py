"""Event schema, validation, dedup and late-data logic.

This module is deliberately dependency-free so the exact logic that runs
inside the Spark job can be unit-tested without a cluster. The Spark job
(src/streaming_job.py) applies the same rules with DataFrame operations.
"""
from dataclasses import dataclass, field
from datetime import datetime, timezone

REQUIRED = ("event_id", "user_id", "event_type", "event_ts")
EVENT_TYPES = {"page_view", "add_to_cart", "purchase", "signup"}

@dataclass
class Rejected:
    event: dict
    reason: str

@dataclass
class StreamProcessor:
    """Stateful micro-batch processor: validate -> dedup -> late check.

    watermark_lateness_seconds: events older than (max_seen_ts - lateness)
    are routed to the dead-letter output as 'late', mirroring a Spark
    Structured Streaming watermark with append mode.
    """
    watermark_lateness_seconds: int = 600
    _seen_ids: set = field(default_factory=set)
    _max_ts: float = 0.0

    @staticmethod
    def _parse_ts(value):
        if isinstance(value, (int, float)):
            return float(value)
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()

    def validate(self, event):
        """Return (ok, reason). Schema validation before anything else."""
        if not isinstance(event, dict):
            return False, "not_a_json_object"
        for key in REQUIRED:
            if event.get(key) in (None, ""):
                return False, f"missing_field:{key}"
        if event["event_type"] not in EVENT_TYPES:
            return False, f"unknown_event_type:{event['event_type']}"
        try:
            ts = self._parse_ts(event["event_ts"])
        except (ValueError, TypeError):
            return False, "bad_event_ts"
        if event["event_type"] == "purchase":
            amount = event.get("amount")
            if not isinstance(amount, (int, float)) or amount < 0:
                return False, "bad_purchase_amount"
        return True, ts

    def process_batch(self, events):
        """Return (accepted, rejected). Accepted events are enriched with
        event_date (partition key) and processed_at."""
        accepted, rejected = [], []
        for event in events:
            ok, info = self.validate(event)
            if not ok:
                rejected.append(Rejected(event if isinstance(event, dict) else {"raw": str(event)}, info))
                continue
            ts = info
            if event["event_id"] in self._seen_ids:
                rejected.append(Rejected(event, "duplicate_event_id"))
                continue
            watermark = self._max_ts - self.watermark_lateness_seconds
            if self._max_ts and ts < watermark:
                rejected.append(Rejected(event, "late_beyond_watermark"))
                continue
            self._seen_ids.add(event["event_id"])
            self._max_ts = max(self._max_ts, ts)
            enriched = dict(event)
            enriched["event_date"] = datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d")
            enriched["processed_at"] = datetime.now(tz=timezone.utc).isoformat()
            accepted.append(enriched)
        return accepted, rejected

def aggregate_gold(events):
    """Gold layer: daily funnel counts + purchase revenue."""
    gold = {}
    for e in events:
        key = (e["event_date"], e["event_type"])
        row = gold.setdefault(key, {"event_date": key[0], "event_type": key[1],
                                    "events": 0, "users": set(), "revenue": 0.0})
        row["events"] += 1
        row["users"].add(e["user_id"])
        if e["event_type"] == "purchase":
            row["revenue"] += float(e.get("amount", 0))
    return [{"event_date": r["event_date"], "event_type": r["event_type"],
             "events": r["events"], "unique_users": len(r["users"]),
             "revenue": round(r["revenue"], 2)}
            for r in sorted(gold.values(), key=lambda r: (r["event_date"], r["event_type"]))]
