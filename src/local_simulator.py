"""Run the full bronze -> silver -> gold flow locally, no Kafka/Spark needed.

Generates a synthetic clickstream (with duplicates, late and malformed
events mixed in), processes it in micro-batches, and writes partitioned
JSONL output that mirrors a Delta Lake layout:
  data/bronze/                 raw events as received
  data/silver/event_date=.../  validated, deduped events
  data/gold/daily_funnel.json  aggregated metrics
  data/dead_letter/            rejected events with reasons
"""
import json, random, sys
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from events import StreamProcessor, aggregate_gold  # noqa: E402

def generate_stream(n=1000, seed=7):
    rng = random.Random(seed)
    base = datetime(2026, 2, 1, tzinfo=timezone.utc)
    events = []
    for i in range(n):
        ts = base + timedelta(seconds=i * 30 + rng.randint(0, 20))
        etype = rng.choices(["page_view", "add_to_cart", "purchase", "signup"],
                            weights=[70, 15, 10, 5])[0]
        e = {"event_id": f"evt-{i:05d}", "user_id": f"user-{rng.randint(1, 200)}",
             "event_type": etype, "event_ts": ts.isoformat(),
             "page": rng.choice(["/home", "/product", "/cart", "/checkout"])}
        if etype == "purchase":
            e["amount"] = round(rng.uniform(10, 250), 2)
        events.append(e)
    # Inject the messy reality: duplicates, a very late event, malformed rows.
    events += [dict(events[10]), dict(events[500])]                       # duplicates
    late = dict(events[5]); late["event_id"] = "evt-late-1"
    events.append(late)                                                   # late beyond watermark
    events.append({"event_id": "evt-bad-1", "event_type": "purchase"})    # missing fields
    events.append({"event_id": "evt-bad-2", "user_id": "user-1",
                   "event_type": "hover", "event_ts": base.isoformat()})  # unknown type
    events.append({"event_id": "evt-bad-3", "user_id": "user-2",
                   "event_type": "purchase", "event_ts": base.isoformat(),
                   "amount": -5})                                         # bad amount
    return events

def write_jsonl(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")

def run(out_dir=None):
    out = Path(out_dir) if out_dir else ROOT / "data"
    events = generate_stream()
    write_jsonl(out / "bronze" / "events.jsonl", events)
    processor = StreamProcessor(watermark_lateness_seconds=600)
    accepted, rejected = [], []
    for i in range(0, len(events), 100):            # micro-batches of 100
        a, r = processor.process_batch(events[i:i + 100])
        accepted += a; rejected += r
    by_date = {}
    for e in accepted:
        by_date.setdefault(e["event_date"], []).append(e)
    for day, rows in by_date.items():
        write_jsonl(out / "silver" / f"event_date={day}" / "events.jsonl", rows)
    gold = aggregate_gold(accepted)
    write_jsonl(out / "gold" / "daily_funnel.jsonl", gold)
    write_jsonl(out / "dead_letter" / "rejected.jsonl",
                [{"event": r.event, "reason": r.reason} for r in rejected])
    return {"bronze": len(events), "silver": len(accepted),
            "dead_letter": len(rejected),
            "rejection_reasons": dict(Counter(r.reason for r in rejected)),
            "gold_rows": len(gold),
            "purchase_revenue": round(sum(g["revenue"] for g in gold), 2)}

if __name__ == "__main__":
    print("Streaming simulation OK")
    for k, v in run().items():
        print(f"  {k}: {v}")
