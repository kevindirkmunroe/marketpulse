---
layout: page
title: "Day 02 — Live Data Profiling: Step-by-Step Guide"
permalink: /recipes/day-02-data-profiling/
---

[Back to engineering journal]({{ '/' | relative_url }})

## 1. Verify public subscriptions

Following Day 01's authentication error for full, level2 and level3, use matches, ticker and heartbeat. Confirm all requested channel/product combinations and inspect actual market messages. The public feed does not provide full order book state.

## 2. Externalize configuration

From repository root:

```bash
mkdir -p ingestion/config ingestion/profiling data/raw/coinbase
touch ingestion/{,connectors/,producers/,validation/,profiling/}__init__.py
```

`ingestion/config/coinbase.json` (Experiment A):

```json
{
  "url": "wss://ws-feed.exchange.coinbase.com",
  "product_ids": ["BTC-USD", "ETH-USD", "SOL-USD"],
  "channels": ["matches", "ticker", "heartbeat"]
}
```

## 3. Persist raw events

`ingestion/producers/file_sink.py`:

```python
import json
from datetime import datetime, timezone
from pathlib import Path

class FileSink:
    def __init__(self, directory):
        directory = Path(directory)
        directory.mkdir(parents=True, exist_ok=True)
        timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")
        self.path = directory / f"events_{timestamp}.jsonl"
        self.file = self.path.open("a", encoding="utf-8")

    def write(self, message):
        record = {
            "ingested_at": datetime.now(timezone.utc).isoformat(),
            "payload": message
        }
        self.file.write(json.dumps(record) + "\n")

    def close(self):
        self.file.close()
```

Keep data/ and generated JSONL files out of Git. Payload bytes measured by the profiler exclude the JSONL envelope and serialization overhead.

## 4. Classify events

`ingestion/validation/classifier.py`:

```python
from enum import Enum

class EventCategory(str, Enum):
    MARKET = "market"
    CONTROL = "control"
    OPERATIONAL = "operational"
    UNKNOWN = "unknown"

MARKET_TYPES = {"match", "ticker", "last_match", "received", "open",
                "done", "change", "activate", "snapshot", "l2update"}
CONTROL_TYPES = {"error", "subscriptions"}
OPERATIONAL_TYPES = {"heartbeat"}

def classify(event):
    event_type = event.get("type")
    if event_type in MARKET_TYPES:
        return EventCategory.MARKET
    if event_type in CONTROL_TYPES:
        return EventCategory.CONTROL
    if event_type in OPERATIONAL_TYPES:
        return EventCategory.OPERATIONAL
    return EventCategory.UNKNOWN
```

Classification is not schema validation. Unknown events remain captured for inspection.

## 5. Implement the profiler

`ingestion/profiling/profiler.py` (consolidated with the summary metrics added after Experiment A):

```python
import time
from collections import Counter
from ingestion.validation.classifier import classify, EventCategory

class StreamProfiler:
    def __init__(self, interval=10):
        self.interval = interval
        self.started_at = time.monotonic()
        self.last_report = self.started_at
        self.total_events = 0
        self.total_bytes = 0
        self.interval_events = 0
        self.interval_market_events = 0
        self.peak_eps = 0
        self.event_types = Counter()
        self.categories = Counter()
        self.products = Counter()

    def record(self, event, raw_message):
        category = classify(event)
        self.total_events += 1
        self.interval_events += 1
        self.total_bytes += len(raw_message.encode("utf-8"))
        self.event_types[event.get("type", "unknown")] += 1
        self.categories[category.value] += 1
        if category == EventCategory.MARKET:
            self.interval_market_events += 1
            product = event.get("product_id")
            if product:
                self.products[product] += 1
        if time.monotonic() - self.last_report >= self.interval:
            self.report()

    def report(self):
        now = time.monotonic()
        elapsed = now - self.last_report
        if elapsed <= 0:
            return
        eps = self.interval_events / elapsed
        market_eps = self.interval_market_events / elapsed
        self.peak_eps = max(self.peak_eps, eps)
        print(f"Total: {self.total_events:,} | EPS: {eps:.2f} | "
              f"Market EPS: {market_eps:.2f} | Peak EPS: {self.peak_eps:.2f}")
        self.interval_events = 0
        self.interval_market_events = 0
        self.last_report = now

    def summary(self):
        elapsed = time.monotonic() - self.started_at
        return {
            "duration_seconds": round(elapsed, 2),
            "total_events": self.total_events,
            "total_bytes": self.total_bytes,
            "average_eps": round(self.total_events / max(elapsed, 0.001), 2),
            "average_market_eps": round(self.categories[EventCategory.MARKET.value] / max(elapsed, 0.001), 2),
            "average_operational_eps": round(self.categories[EventCategory.OPERATIONAL.value] / max(elapsed, 0.001), 2),
            "peak_interval_eps": round(self.peak_eps, 2),
            "average_payload_bytes": round(self.total_bytes / max(self.total_events, 1), 2),
            "event_types": dict(self.event_types),
            "categories": dict(self.categories),
            "market_events_by_product": dict(self.products),
            "trades_per_second": round(self.event_types["match"] / max(elapsed, 0.001), 2)
        }
```

## 6. Update the connector and add timed execution

`ingestion/connectors/coinbase.py` (consolidated Day 02 implementation):

```python
import argparse
import asyncio
import json
import websockets
from pathlib import Path
from ingestion.producers.file_sink import FileSink
from ingestion.profiling.profiler import StreamProfiler

CONFIG_PATH = Path(__file__).resolve().parent.parent / "config" / "coinbase.json"
with CONFIG_PATH.open() as f:
    config = json.load(f)
WS_URL = config["url"]
SUBSCRIPTION = {"type": "subscribe", "product_ids": config["product_ids"],
                "channels": config["channels"]}

def validate_subscriptions(event):
    confirmed = {(channel["name"], product)
                 for channel in event.get("channels", [])
                 for product in channel.get("product_ids", [])}
    requested = {(channel, product) for channel in SUBSCRIPTION["channels"]
                 for product in SUBSCRIPTION["product_ids"]}
    missing = requested - confirmed
    if missing:
        raise RuntimeError(f"Missing subscriptions: {missing}")

async def stream():
    sink = FileSink("data/raw/coinbase")
    profiler = StreamProfiler(interval=10)
    try:
        async with websockets.connect(WS_URL) as ws:
            await ws.send(json.dumps(SUBSCRIPTION))
            print("Connected to Coinbase")
            async for message in ws:
                event = json.loads(message)
                sink.write(event)
                profiler.record(event, message)
                event_type = event.get("type")
                if event_type == "error":
                    raise RuntimeError(str(event))
                elif event_type == "subscriptions":
                    validate_subscriptions(event)
                    print("All subscriptions confirmed")
    finally:
        sink.close()
        if profiler.interval_events:
            profiler.report()
        summary = profiler.summary()
        print("\n--- SESSION SUMMARY ---")
        print(json.dumps(summary, indent=2))
        sink.path.with_suffix(".summary.json").write_text(
            json.dumps(summary, indent=2), encoding="utf-8")

async def run(duration_seconds):
    try:
        await asyncio.wait_for(stream(), timeout=duration_seconds)
    except asyncio.TimeoutError:
        print(f"\nCompleted {duration_seconds}-second capture")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Coinbase live market data ingestion")
    parser.add_argument("--duration_seconds", type=int, default=900,
                        help="Capture duration in seconds (default: 900)")
    args = parser.parse_args()
    if args.duration_seconds <= 0:
        parser.error("duration_seconds must be positive")
    try:
        asyncio.run(run(args.duration_seconds))
    except KeyboardInterrupt:
        print("\nStream stopped manually")
```

Run from repository root with the virtual environment activated:

```bash
python -m ingestion.connectors.coinbase --duration_seconds 30
python -m ingestion.connectors.coinbase --duration_seconds 900
```

The timeout includes connection setup; cancellation cleanup can extend elapsed time. The broad TimeoutError handler can also mislabel an internal timeout as normal completion. Future reliability work should distinguish termination reasons. Interval reports are message-driven, not an independent health timer; a final short interval can affect the reported peak.

## 7. Inspect captured data

```bash
ls -lh data/raw/coinbase/
CAPTURE_FILE=$(ls -t data/raw/coinbase/*.jsonl | head -n 1)
head -n 3 "$CAPTURE_FILE"
jq -r '.payload.type' "$CAPTURE_FILE" | sort | uniq -c | sort -nr
jq 'select(.payload.type == "match")' "$CAPTURE_FILE" | head -n 30
jq 'select(.payload.type == "ticker")' "$CAPTURE_FILE" | head -n 30
```

Inspect product_id, trade_id, sequence, time, price, size, side, best_bid and best_ask where present. Check side semantics before interpreting direction. Sequence gaps on a subset of channels are not automatically evidence of lost messages.

## 8. Capacity calculations

- EPS = event count / elapsed seconds.
- Market EPS = market message count / elapsed seconds.
- Trades/sec = match count / elapsed seconds.
- Daily events = EPS × 86,400.
- Daily payload bytes = daily events × average payload bytes.

Initial calculator input: 36.5 EPS, 327.81 bytes (preliminary, not a formal benchmark): 3,153,600 events/day and 1.034 GB/day.

Experiment C baseline: 64 EPS, 276.06 bytes: 5,529,600 events/day, 1.526 GB/day, approximately 18.08 days to 100 million messages. Excludes storage overhead, compression and replication. Rates are not guaranteed over a full day.

## 9. Experiments

All runs use the same URL, channels and 10-second reporting interval; requested duration 900 seconds. Product lists below are reconstructed from the observed results and planned nested configurations; exact original ordering is not verified.

### Experiment A — 3 pairs

Configuration:

```json
{
  "url": "wss://ws-feed.exchange.coinbase.com",
  "product_ids": [
    "BTC-USD",
    "ETH-USD",
    "SOL-USD"
  ],
  "channels": [
    "matches",
    "ticker",
    "heartbeat"
  ]
}
```

Command: `python -m ingestion.connectors.coinbase --duration_seconds 900`

Premature freeze reported; root cause unknown.

Recorded summary (key order normalized):

```json
{
  "duration_seconds": 730.55,
  "total_events": 24984,
  "total_bytes": 8188511,
  "average_eps": 34.2,
  "peak_interval_eps": 118.98,
  "average_payload_bytes": 327.75,
  "event_types": {
    "subscriptions": 1,
    "last_match": 3,
    "ticker": 11455,
    "match": 11452,
    "heartbeat": 2073
  },
  "categories": {
    "control": 1,
    "market": 22910,
    "operational": 2073
  },
  "market_events_by_product": {
    "BTC-USD": 17228,
    "ETH-USD": 3728,
    "SOL-USD": 1954
  },
  "trades_per_second": 15.68
}
```

### Experiment B — 10 pairs

Configuration:

```json
{
  "url": "wss://ws-feed.exchange.coinbase.com",
  "product_ids": [
    "BTC-USD",
    "ETH-USD",
    "SOL-USD",
    "XRP-USD",
    "DOGE-USD",
    "ADA-USD",
    "AVAX-USD",
    "LINK-USD",
    "LTC-USD",
    "BCH-USD"
  ],
  "channels": [
    "matches",
    "ticker",
    "heartbeat"
  ]
}
```

Command: `python -m ingestion.connectors.coinbase --duration_seconds 900`

Premature freeze reported; root cause unknown.

Recorded summary (key order normalized):

```json
{
  "duration_seconds": 728.6,
  "total_events": 28455,
  "total_bytes": 8215933,
  "average_eps": 39.05,
  "average_market_eps": 29.06,
  "average_operational_eps": 9.99,
  "peak_interval_eps": 161.24,
  "average_payload_bytes": 288.73,
  "event_types": {
    "subscriptions": 1,
    "last_match": 10,
    "ticker": 10587,
    "match": 10577,
    "heartbeat": 7280
  },
  "categories": {
    "control": 1,
    "market": 21174,
    "operational": 7280
  },
  "market_events_by_product": {
    "BTC-USD": 13872,
    "ETH-USD": 2060,
    "SOL-USD": 2230,
    "XRP-USD": 1164,
    "DOGE-USD": 192,
    "ADA-USD": 512,
    "AVAX-USD": 172,
    "LINK-USD": 240,
    "LTC-USD": 564,
    "BCH-USD": 168
  },
  "trades_per_second": 14.52
}
```

### Experiment C — 20 pairs

Configuration:

```json
{
  "url": "wss://ws-feed.exchange.coinbase.com",
  "product_ids": [
    "BTC-USD",
    "ETH-USD",
    "SOL-USD",
    "XRP-USD",
    "DOGE-USD",
    "ADA-USD",
    "AVAX-USD",
    "LINK-USD",
    "LTC-USD",
    "BCH-USD",
    "DOT-USD",
    "UNI-USD",
    "ATOM-USD",
    "NEAR-USD",
    "AAVE-USD",
    "SHIB-USD",
    "HBAR-USD",
    "SUI-USD",
    "XLM-USD",
    "FIL-USD"
  ],
  "channels": [
    "matches",
    "ticker",
    "heartbeat"
  ]
}
```

Command: `python -m ingestion.connectors.coinbase --duration_seconds 900`

Completed full requested duration.

Recorded summary (key order normalized):

```json
{
  "duration_seconds": 900.16,
  "total_events": 57611,
  "total_bytes": 15904248,
  "average_eps": 64,
  "average_market_eps": 44.0,
  "average_operational_eps": 20.0,
  "peak_interval_eps": 261.56,
  "average_payload_bytes": 276.06,
  "event_types": {
    "subscriptions": 1,
    "last_match": 20,
    "ticker": 19805,
    "match": 19785,
    "heartbeat": 18000
  },
  "categories": {
    "control": 1,
    "market": 39610,
    "operational": 18000
  },
  "market_events_by_product": {
    "BTC-USD": 24734,
    "ETH-USD": 3690,
    "SOL-USD": 3266,
    "XRP-USD": 1954,
    "DOGE-USD": 224,
    "ADA-USD": 598,
    "AVAX-USD": 246,
    "LINK-USD": 676,
    "LTC-USD": 594,
    "BCH-USD": 200,
    "DOT-USD": 148,
    "UNI-USD": 830,
    "ATOM-USD": 162,
    "NEAR-USD": 412,
    "AAVE-USD": 378,
    "SHIB-USD": 8,
    "HBAR-USD": 268,
    "SUI-USD": 364,
    "XLM-USD": 842,
    "FIL-USD": 16
  },
  "trades_per_second": 21.98
}
```

### Comparison

| Metric | A | B | C |
|---|---:|---:|---:|
| Market EPS | 31.36 (derived) | 29.06 | 44.00 |
| Operational EPS | 2.84 (derived) | 9.99 | 20.00 |
| BTC market share | 75.2% | 65.5% | 62.4% |
| Peak/average EPS | 3.48 | 4.13 | 4.09 |

Same-window subset analysis using C: 3 products = 31,690 messages (35.20 EPS); 10 products = 36,182 (40.20 EPS); 20 products = 39,610 (44.00 EPS). Marginal contributions: 4,492 and 3,428 messages respectively. This corrects the earlier conversational arithmetic for the 10-product subset. Sequential runs are confounded by changing market conditions and unequal durations.

## 10. Publish and record findings

Place this file in `docs/recipes/day-02-data-profiling.md` and the journal in `docs/_posts/2026-12-10-live-data-profiling.md`. Add the recipe to `docs/recipes.md`:

{% raw %}
```markdown
- [Day 02 — Live Data Profiling]({{ '/recipes/day-02-data-profiling/' | relative_url }})
```
{% endraw %}

Update benchmarks.md with the comparison table and limitations. Commit after reviewing changes:

```bash
git add ingestion docs
git commit -m "Day 02: Live data profiling and capacity planning"
git push
```

## Engineering questions and answers

### What are trading pairs, and how do we increase them?

A pair specifies base and quote assets: BTC-USD expresses Bitcoin prices in US dollars. Add product IDs to the configuration; one WebSocket can multiplex subscriptions. Verify available online products before expanding:

```bash
curl -s https://api.exchange.coinbase.com/products | jq -r '.[] | select(.quote_currency == "USD" and .status == "online" and .trading_disabled != true) | .id' | sort
```

More products increase heartbeat overhead, not necessarily meaningful market throughput.

### Why run for 15 minutes rather than more or less?

A pragmatic initial sample balances iteration speed, storage and exposure to bursts. It is not statistically representative of a day. At the preliminary 36.5 EPS, 15 minutes projects 32,850 messages and 10.77 MB. Use 30 seconds for smoke tests, 1–5 minutes for functional tests, 15 minutes for preliminary baselines, 1–4 hours for sustained tests and 24 hours or more for soak tests. Repeated or same-window comparisons reduce temporal confounding.

### How can the partitioning accommodate unexpected market behavior?

Structural skew is persistent product dominance; seasonal skew is recurring; incidental skew is driven by unexpected events. A hypothetical week-long Bitcoin surge can overload one partition despite idle consumers elsewhere. Adding partitions or consumers alone cannot split a single hot key under standard keyed routing. Changing partition count may also remap keys.

For independent trade aggregates, consider deterministic salting, e.g. `f"{product_id}:{int(trade_id) % 4}"`. This applies to trade messages with a trade ID, not every event. Salted keys may hash to the same physical partition; cross-shard ordering is lost. Flink can aggregate partial counts, volume, min/max and VWAP components per shard, then merge by product and window. Ordered order book reconstruction needs a different strategy. Dynamic resharding introduces state migration and routing complexity.

Monitor per-partition EPS, consumer lag, lag growth, product EPS, latency and backpressure. Skew ratio = max partition EPS / mean partition EPS; skew alone does not prove overload. Start with product_id and capacity headroom, then optimize based on measurements. Kafka buffering handles transient spikes only if retention, disk and catch-up capacity suffice.

Future replay test: BTC at 1x, 5x, 20x and 100x while other products remain at 1x, then return to baseline. Compare lag, latency, correctness and recovery under salted and unsalted routing. Use unique synthetic identifiers or otherwise account for deduplication when amplifying data. This test is proposed, not implemented.

### Where is Market EPS in the first summary?

It was omitted from summary() despite being present in interval reports. A's value is 22,910 / 730.55 = 31.36. Add average_market_eps and average_operational_eps as shown in Step 5. Market EPS counts messages, not unique trades.

### Why did the first two experiments freeze?

Unknown. A and B stopped at 730.55 and 728.60 seconds; C completed 900.16. Investigate connection close codes, ping/pong, network behavior, event loop blocking and termination reasons. Add independent heartbeat/inactivity monitoring and reconnect logic. Similar durations suggest a time-dependent hypothesis but do not establish a cause. A's heartbeat count was about 5.4% below the nominal one-per-product-per-second estimate; this is not proof of loss. C received exactly 18,000 heartbeats. Track as MP-001; investigation deferred.

### How realistic is excluding snapshot, received and other market events?

It is realistic for trade-based risk analytics, not comprehensive order book intelligence.

| Event | Meaning | Received today? |
|---|---|---|
| match | Executed trade | Yes |
| ticker | Trade-associated price/quote update | Yes |
| last_match | Initial latest-trade reference | Yes |
| received | Order accepted by matching engine | No |
| open | Order rests on book | No |
| done | Order completed or removed | No |
| change | Order changed | No |
| activate | Stop order activated | No |
| snapshot | Initial book state | No |
| l2update | Price-level changes | No |

Current feed supports price, volume, VWAP, volatility, trade frequency, sampled bid/ask spread and cross-asset features. It cannot reconstruct depth, order imbalance or individual cancellation behavior. Level 2 depth can support liquidity and slippage estimates; detailed order-level data is needed for individual order lifecycle analytics. Neither alone proves manipulation or fraud.

Order book reconstruction requires initial state, incremental updates, ordering and channel-appropriate gap detection, plus resynchronization after disconnect. These are useful stateful processing challenges, but increase complexity. The current classifier already recognizes additional event types; recognizing them is not the same as subscribing to them.

Proposed Day 02B: verify authentication, permissions and costs; use restricted credentials without committing secrets; profile full or level2 separately; compare schemas and throughput. Authentication is not yet implemented or verified. Retain current captures and trade analytics baseline. Richer data is justified by business capability, not EPS alone.

## Reproducibility and limitations

Code is a consolidated reconstruction of the Day 02 discussion, not a verified checkout of the repository. The three summaries are supplied measurements; no raw capture files were inspected here. No reconnect, loss reconciliation, schema enforcement or authenticated feed has been implemented in this recipe. The peak interval metric may include a short final interval. Preserve original captures and configuration snapshots for future tests.
