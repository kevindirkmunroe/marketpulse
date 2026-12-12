---
layout: page
title: "Day 02B — Level 2 Profiling: Step-by-Step Guide"
permalink: /recipes/day-02b-level2-profiling/
---

[Journal]({{ '/' | relative_url }}) · [Source semantics]({{ '/architecture/source-data-semantics/' | relative_url }}) · [ADR-002]({{ '/decisions/002-orderbook-initialization/' | relative_url }})

## 1. Configuration and scope

From repository root with Day 02 environment activated (Python 3.11+), preserve the existing Exchange connector and FileSink. Create `ingestion/config/coinbase_advanced.json`:

```json
{"url":"wss://advanced-trade-ws.coinbase.com","product_ids":["BTC-USD"],"channels":["level2","heartbeats"]}
```

Subscribe separately to each channel; omit product IDs for heartbeats. No credentials needed for these public channels. Full individual order lifecycle data is out of scope.

## 2. Shared classifier

`ingestion/validation/classifier.py`:

```python
from enum import Enum
class EventCategory(str, Enum):
    MARKET = "market"
    CONTROL = "control"
    OPERATIONAL = "operational"
    UNKNOWN = "unknown"
MARKET_TYPES = {"match", "ticker", "last_match", "received", "open", "done", "change", "activate", "snapshot", "l2update"}
CONTROL_TYPES = {"error", "subscriptions"}
OPERATIONAL_TYPES = {"heartbeat"}
MARKET_CHANNELS = {"l2_data", "market_trades", "ticker", "ticker_batch"}
CONTROL_CHANNELS = {"subscriptions", "error"}
OPERATIONAL_CHANNELS = {"heartbeats"}
def classify(event):
    t, c = event.get("type"), event.get("channel")
    if t in CONTROL_TYPES or c in CONTROL_CHANNELS:
        return EventCategory.CONTROL
    if t in MARKET_TYPES or c in MARKET_CHANNELS:
        return EventCategory.MARKET
    if t in OPERATIONAL_TYPES or c in OPERATIONAL_CHANNELS:
        return EventCategory.OPERATIONAL
    return EventCategory.UNKNOWN
```

## 3. Shared profiler

Reference reconstruction of `ingestion/profiling/profiler.py` from the session design (not a copy of the local repository). Legacy EPS fields count envelopes; explicit MPS aliases remove ambiguity. Snapshot entries do not count toward UPS.

```python
import time
from collections import Counter
from ingestion.validation.classifier import classify, EventCategory

class StreamProfiler:
    def __init__(self, interval=10):
        self.interval = interval
        self.started_at = self.last_report = time.monotonic()
        self.total_events = self.total_bytes = self.total_market_events = 0
        self.interval_events = self.interval_market_events = self.interval_updates = 0
        self.peak_eps = self.peak_interval_ups = 0
        self.snapshot_events = self.snapshot_levels = self.snapshot_bytes = 0
        self.incremental_events = self.incremental_updates = self.incremental_update_bytes = 0
        self.max_payload_bytes = self.max_snapshot_bytes = self.max_updates_per_message = 0
        self.event_types, self.categories, self.products = Counter(), Counter(), Counter()
        self.channels, self.snapshot_levels_by_product, self.updates_by_product = Counter(), Counter(), Counter()

    def record_nested_events(self, message, payload_bytes):
        message_updates = 0
        has_snapshot = has_incremental = False
        for event in message.get("events", []):
            t = event.get("type", message.get("channel", "unknown"))
            product = event.get("product_id")
            self.event_types[t] += 1
            if classify(message) == EventCategory.MARKET:
                self.total_market_events += 1
                if product: self.products[product] += 1
            if message.get("channel") != "l2_data": continue
            n = len(event.get("updates", []))
            if t == "snapshot":
                has_snapshot = True
                self.snapshot_events += 1
                self.snapshot_levels += n
                if product: self.snapshot_levels_by_product[product] += n
            elif t == "update":
                has_incremental = True
                self.incremental_events += 1
                self.incremental_updates += n
                message_updates += n
                if product: self.updates_by_product[product] += n
        if has_snapshot:
            self.snapshot_bytes += payload_bytes
            self.max_snapshot_bytes = max(self.max_snapshot_bytes, payload_bytes)
        if has_incremental: self.incremental_update_bytes += payload_bytes
        self.interval_updates += message_updates
        self.max_updates_per_message = max(self.max_updates_per_message, message_updates)

    def record(self, event, raw_message):
        category = classify(event)
        n = len(raw_message.encode("utf-8"))
        self.total_events += 1
        self.interval_events += 1
        self.total_bytes += n
        self.max_payload_bytes = max(self.max_payload_bytes, n)
        self.categories[category.value] += 1
        if category == EventCategory.MARKET: self.interval_market_events += 1
        if isinstance(event.get("events"), list):
            self.channels[event.get("channel", "unknown")] += 1
            self.record_nested_events(event, n)
        else:
            self.event_types[event.get("type", "unknown")] += 1
            if category == EventCategory.MARKET:
                self.total_market_events += 1
                if event.get("product_id"): self.products[event["product_id"]] += 1
        if time.monotonic() - self.last_report >= self.interval: self.report()

    def report(self):
        now = time.monotonic()
        elapsed = now - self.last_report
        if elapsed <= 0: return
        mps = self.interval_events / elapsed
        ups = self.interval_updates / elapsed
        self.peak_eps = max(self.peak_eps, mps)
        self.peak_interval_ups = max(self.peak_interval_ups, ups)
        print(f"Messages: {self.total_events:,} | MPS: {mps:.2f} | Market MPS: {self.interval_market_events/elapsed:.2f} | UPS: {ups:.2f} | Peak MPS: {self.peak_eps:.2f} | Peak UPS: {self.peak_interval_ups:.2f}")
        self.interval_events = self.interval_market_events = self.interval_updates = 0
        self.last_report = now

    def summary(self):
        elapsed = time.monotonic() - self.started_at
        d = max(elapsed, .001)
        rate = lambda n: round(n/d, 2)
        m = self.categories["market"]
        return {
            "duration_seconds": round(elapsed, 2),
            "total_events": self.total_events, "average_eps": rate(self.total_events),
            "average_market_eps": rate(m), "average_operational_eps": rate(self.categories["operational"]),
            "peak_interval_eps": round(self.peak_eps, 2),
            "total_messages": self.total_events, "total_bytes": self.total_bytes,
            "average_mps": rate(self.total_events), "average_market_mps": rate(m),
            "peak_interval_mps": round(self.peak_eps, 2),
            "average_payload_bytes": round(self.total_bytes/max(self.total_events,1),2),
            "average_bytes_per_second": rate(self.total_bytes), "max_payload_bytes": self.max_payload_bytes,
            "total_market_events": self.total_market_events, "average_market_events_per_second": rate(self.total_market_events),
            "event_types": dict(self.event_types), "categories": dict(self.categories), "channels": dict(self.channels),
            "market_events_by_product": dict(self.products), "trades_per_second": rate(self.event_types["match"]),
            "snapshot_events": self.snapshot_events, "snapshot_levels": self.snapshot_levels,
            "snapshot_bytes": self.snapshot_bytes, "max_snapshot_bytes": self.max_snapshot_bytes,
            "snapshot_levels_by_product": dict(self.snapshot_levels_by_product),
            "incremental_events": self.incremental_events, "incremental_updates": self.incremental_updates,
            "incremental_update_bytes": self.incremental_update_bytes,
            "average_incremental_bytes_per_second": rate(self.incremental_update_bytes),
            "average_ups": rate(self.incremental_updates), "peak_interval_ups": round(self.peak_interval_ups,2),
            "average_updates_per_event": round(self.incremental_updates/max(self.incremental_events,1),2),
            "max_updates_per_message": self.max_updates_per_message, "updates_by_product": dict(self.updates_by_product)
        }
```

Intervals are message-triggered and include a final partial interval. Mixed snapshot/update envelopes would count bytes in both categories; total bytes remain authoritative.

## 4. Connector

`ingestion/connectors/coinbase_advanced.py` (final shared-profiler version):

```python
import argparse
import asyncio
import json
import websockets
from pathlib import Path
from ingestion.producers.file_sink import FileSink
from ingestion.profiling.profiler import StreamProfiler

CONFIG_PATH = Path(__file__).resolve().parent.parent / "config" / "coinbase_advanced.json"
with CONFIG_PATH.open() as f:
    config = json.load(f)

async def subscribe(ws):
    for channel in config["channels"]:
        subscription = {"type": "subscribe", "channel": channel}
        if channel != "heartbeats": subscription["product_ids"] = config["product_ids"]
        await ws.send(json.dumps(subscription))
        print(f"Subscription requested: {channel}")

async def stream(duration_seconds):
    sink = FileSink("data/raw/coinbase_advanced")
    profiler = StreamProfiler(interval=10)
    seen_event_types = set()
    try:
        async with websockets.connect(config["url"], max_size=16*1024*1024) as ws:
            print("Connected to Coinbase Advanced Trade")
            await subscribe(ws)
            capture_timeout = asyncio.timeout(duration_seconds)
            try:
                async with capture_timeout:
                    async for message in ws:
                        event = json.loads(message)
                        sink.write(event)
                        profiler.record(event, message)
                        if event.get("type") == "error" or event.get("channel") == "error":
                            raise RuntimeError(str(event))
                        for item in event.get("events", []):
                            t = item.get("type", event.get("channel", "unknown"))
                            if t not in seen_event_types:
                                seen_event_types.add(t)
                                print(f"First event: {t}")
                    raise ConnectionError("WebSocket closed before capture completed")
            except TimeoutError:
                if not capture_timeout.expired(): raise
                print(f"Completed {duration_seconds}-second capture")
    finally:
        sink.close()
        if profiler.interval_events: profiler.report()
        summary = profiler.summary()
        summary["source"] = "coinbase_advanced"
        summary["product_ids"] = config["product_ids"]
        print(json.dumps(summary, indent=2))
        sink.path.with_suffix(".summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        print(f"Capture saved to: {sink.path}")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--duration_seconds", type=int, default=900)
    args = parser.parse_args()
    if args.duration_seconds <= 0: parser.error("duration_seconds must be positive")
    try: asyncio.run(stream(args.duration_seconds))
    except KeyboardInterrupt: print("Stream stopped manually")
```

No reconnect, formal sequence validation or subscription acknowledgement validation yet. A summary in finally does not prove successful completion.

## 5. Smoke test and workload inspection

```bash
python -m ingestion.connectors.coinbase_advanced --duration_seconds 30
CAPTURE_FILE=$(ls -t data/raw/coinbase_advanced/*.jsonl | head -1)
jq '[.payload.events[]? | select(.type == "snapshot") | .updates[]?] | length' "$CAPTURE_FILE" | awk '{sum += $1} END {print sum}'
jq '[.payload.events[]? | select(.type == "update") | .updates[]?] | length' "$CAPTURE_FILE" | awk '{sum += $1} END {print sum}'
jq -c 'select(any(.payload.events[]?; .type == "snapshot")) | .payload' "$CAPTURE_FILE" | wc -c
jq -c 'select(any(.payload.events[]?; .type == "update")) | .payload' "$CAPTURE_FILE" | wc -c
jq '[.payload.events[]? | select(.type == "update") | .updates[]?] | length' "$CAPTURE_FILE" | sort -nr | head -1
```

Observed smoke test (initial standalone connector): 30.58 s, 576 messages, 5,032,810 source bytes, 544 l2_data messages, 30 heartbeats, two subscriptions, 38,939 snapshot entries, 5,991 incremental entries, 4,305,827 snapshot and 721,143 incremental reserialized bytes, max batch 86. Reserialized bytes differ from wire payload. The initial standalone counters were superseded by the shared profiler above.

Regression check: run `python -m ingestion.connectors.coinbase --duration_seconds 30` and repeat Advanced smoke test. Exchange should retain legacy counters and nonzero match counts when trades occur, with zero level2 UPS. Exchange regression outcome was not reported.

## 6. Benchmark inputs

Set product_ids to each list in turn, retain the same channels, and run `python -m ingestion.connectors.coinbase_advanced --duration_seconds 900` for each. Preserve capture and summary paths before starting the next session.

- D: BTC-USD.
- E: BTC-USD, ETH-USD, SOL-USD.
- F: BTC-USD, ETH-USD, SOL-USD, XRP-USD, DOGE-USD, ADA-USD, AVAX-USD, LINK-USD, LTC-USD, BCH-USD, DOT-USD, UNI-USD, ATOM-USD, NEAR-USD, AAVE-USD, SHIB-USD, HBAR-USD, SUI-USD, XLM-USD, FIL-USD.

See the [journal post]({{ '/devlog/2026/12/11/level2-data-profiling.html' | relative_url }}) for aggregate measurements. If the site's permalink configuration differs, use the journal home to locate the post.

## 7. MP-002 investigation

Set CAPTURE_FILE explicitly to Experiment F (the latest-file command is safe only if no newer capture exists).

```bash
jq -r '.payload.events[]? | select(.type == "snapshot") | .product_id' "$CAPTURE_FILE" | sort | uniq -c | sort -nr
jq -r '.payload as $p | $p.events[]? | select(.type == "snapshot") | [.product_id,$p.timestamp,$p.sequence_num,(.updates|length)] | @tsv' "$CAPTURE_FILE" | sort -k1,1 -k2,2
jq -r '.payload.events[]? | select(.product_id == "XRP-USD" or .product_id == "UNI-USD" or .product_id == "FIL-USD") | [.product_id,.type] | @tsv' "$CAPTURE_FILE" | awk '$2=="snapshot" {snapshots[$1]++; printf "%s | Snapshot #%d | Updates since previous: %d\n",$1,snapshots[$1],updates[$1]; updates[$1]=0} $2=="update" {updates[$1]++}'
```

`ingestion/profiling/analyze_snapshots.py`:

```python
import argparse
import json
from collections import defaultdict
from decimal import Decimal

def analyze_snapshots(path):
    snapshots = defaultdict(list)
    with open(path, encoding="utf-8") as f:
        for line in f:
            payload = json.loads(line)["payload"]
            for event in payload.get("events", []):
                if event.get("type") != "snapshot": continue
                levels = {(u["side"], Decimal(u["price_level"])): Decimal(u["new_quantity"]) for u in event["updates"]}
                snapshots[event["product_id"]].append(levels)
    for product, records in snapshots.items():
        for a, b in zip(records, records[1:]):
            common = a.keys() & b.keys()
            added, removed = b.keys()-a.keys(), a.keys()-b.keys()
            changed = {k for k in common if a[k] != b[k]}
            print(f"\n--- {product} ---")
            print(f"First snapshot levels: {len(a):,}\nSecond snapshot levels: {len(b):,}")
            print(f"Common price levels: {len(common):,}\nUnchanged quantities: {len(common-changed):,}")
            print(f"Changed quantities: {len(changed):,}\nAdded price levels: {len(added):,}\nRemoved price levels: {len(removed):,}")
            print(f"Price level overlap: {100*len(common)/max(len(a.keys()|b.keys()),1):.4f}%")
            print(f"Identical snapshots: {a==b}")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("capture_file")
    analyze_snapshots(parser.parse_args().capture_file)
```

```bash
python -m ingestion.profiling.analyze_snapshots "$CAPTURE_FILE"
```

Observed: FIL sequences 1/104, UNI 16/49, XRP 20/57; overlap 99.9155%, 99.6517%, 100%. All six lifecycle counts were zero. See ADR-002 for interpretation and remaining uncertainty.

## 8. Capacity calculation and review

Daily updates = incremental_updates / duration_seconds × 86400. Daily incremental GB = incremental_update_bytes / duration_seconds × 86400 / 1e9. Monthly = daily × 30. Peak interval UPS is not instantaneous maximum. Preserve raw envelopes and do not treat cumulative snapshot entries as concurrent state. Review the journal and ADR before Kafka configuration.
