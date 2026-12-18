# Kafka to Spark Structured Streaming to Delta Lake

Clickstream pipeline. Events come in from Kafka, get checked and cleaned,
and land in Delta Lake tables. Bad events go to a dead-letter table with a
reason instead of quietly breaking a dashboard.

I did Kafka ingestion in production at Snapdeal and Databricks/Delta Lake
work at Kosmix. This repo is me putting those pieces together in one
runnable place, with the parts that usually get skipped: dedup, late
events, malformed JSON. Sample data, personal project, not production
code.

## Why this is harder than it looks

Kafka gives you at-least-once delivery. In practice that means duplicates.
Some events arrive with broken JSON or an event type nobody recognises.
Some show up hours late because a phone was offline.

If you write all of that raw into the lakehouse, every report downstream
is a bit wrong and nobody can say by how much. So the job validates first,
dedupes, handles late data with a watermark, and parks anything it can't
use in dead-letter where I can look at it.

## Layout

```mermaid
flowchart LR
  P[Producer<br/>key=user_id, acks=all] --> K[(Kafka topic<br/>clickstream)]
  K --> S[Spark Structured Streaming<br/>from_json + schema]
  S -->|valid| V[Watermark 10 min<br/>dropDuplicatesWithinWatermark]
  V --> D[(Delta silver<br/>partitioned by event_date)]
  S -->|invalid / late| Q[(Delta dead-letter<br/>with reason)]
  D --> G[Gold: daily funnel<br/>events, users, revenue]
```

## Running it

Quickest way needs no Kafka and no Spark. Just Python:

```bash
python src/local_simulator.py     # writes data/bronze|silver|gold|dead_letter
python -m unittest discover -s tests -v
python src/producer.py --dry-run
```

The simulator runs the same validation, dedup and late-data logic from
`src/events.py` over a generated stream. I injected duplicates, one late
event and some malformed rows so you can see them land in dead-letter.

Full stack, if you have Docker:

```bash
docker compose up -d                       # Kafka (KRaft) on localhost:9092
pip install -r requirements.txt
python src/producer.py --brokers localhost:9092
spark-submit --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  src/streaming_job.py --silver-path /data/silver --dlq-path /data/dead_letter \
  --checkpoint /data/checkpoints/silver
```

On Databricks the same `transform()` would run in a job with Unity Catalog
Delta tables as the output paths. I haven't run that version, just saying
where it would plug in.

## Decisions

I didn't chase exactly-once. The producer is idempotent with `acks=all`,
and the job dedupes on `event_id` inside the watermark. That gives
exactly-once effect for analytics, which is what reports need. True
end-to-end exactly-once across Kafka and Delta needs transactional sinks
and usually isn't worth the complexity.

Watermark is 10 minutes. That's a guess based on normal mobile delay, and
it bounds how much state Spark has to keep for dedup. Events later than
that don't get dropped silently, they go to dead-letter with a reason and
can be replayed in a batch correction job.

Validation happens before the watermark. Malformed events should never
get into streaming state in the first place.

Partitioned by `event_date`, not by user. Dashboards filter by date, so
date pruning helps. Partitioning by user would create millions of tiny
files. Compaction with `OPTIMIZE` or liquid clustering is the follow-up
for small files.

The core logic in `src/events.py` has no dependencies and mirrors the
DataFrame rules. That way CI tests the behaviour in milliseconds without
starting a cluster. The Spark `transform()` is a pure function too, so it
can be tested on static data.

## Notes / what I learned

Writing the local simulator taught me more than the Spark job did, because
I had to decide exactly what "late" and "duplicate" mean instead of
letting the framework hide it. A duplicate inside the watermark is easy.
The same event arriving after the watermark is a business decision, not a
technical one.

Next I'd add schema registry checks (Avro or Protobuf instead of raw
JSON), and a small replay job that reads dead-letter and reprocesses what
it can. Also want to test recovery properly: kill the job mid-stream and
watch what the checkpoint does on restart.

## Things I can talk through from this

- Picking a watermark: latency vs completeness vs state size
- What `dropDuplicatesWithinWatermark` does, and what breaks without a watermark
- Dead-letter plus replay, instead of dropping bad data
- Checkpoints, offset commits, what happens when the driver restarts
- Scaling knobs: partition count, `maxOffsetsPerTrigger`, backpressure
