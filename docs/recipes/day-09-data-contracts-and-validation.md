---
layout: page
title: "Day 09 — Data Contracts, Validation and Failure Isolation"
permalink: /recipes/day-09-data-contracts-and-validation/
---

## Goal

Repeat the Day 09 implementation and evidence sequence: explicit contracts, semantic checks, historical regression, live reconciliation, controlled DLQ delivery and connector failure. The commands assume the Day 09 code and schemas already exist in your checkout. This is a reproducibility guide, not a replacement for those source files.

Run from repository root in the Python virtual environment. Historical captures should remain unmodified. No Kafka volume deletion or topic reset is required. For each live experiment, stop unrelated producers first or isolate their topic traffic; capture a fresh offset baseline.

## 1. Audit the starting point

```bash
git status --short
docker ps --filter name=marketpulse-
python --version
python -m pytest tests/unit -q

cat ingestion/producers/message_router.py
cat ingestion/validation/validate_routing.py
cat stream-processing/src/main/java/com/marketpulse/serialization/TradeEventParser.java
find data-lake/schemas ingestion/validation tests/unit -type f \
    ! -path '*/__pycache__/*' | sort
python -m pip show jsonschema
```

The original suite had 33 passing unit tests. The initial environment was Python 3.14.2 and lacked jsonschema before this work. Ensure the dependency (with date-time format support) is installed and recorded in the project's dependency manifest; prefer the project's recorded version if available:

```bash
python -m pip install 'jsonschema[format]'
python -m pip show jsonschema
```

The exact installed package version was not supplied in the session logs; don't invent a version pin. Ensure local credentials and unrelated untracked artifacts remain out of the commit.

## 2. Profile actual raw captures

```bash
EXCHANGE=data/raw/coinbase/events_20261226_212622_787777.jsonl
ADVANCED=data/raw/coinbase_advanced/events_20261212_062906_887429.jsonl
```

Inspect a representative record of each Exchange event type. Note that archived records have `ingested_at` and `payload`; the routing envelope adds `source` and `schema_version`.

```bash
python - "$EXCHANGE" <<'PY'
import json, sys
seen = set()
with open(sys.argv[1], encoding="utf-8") as capture:
    for line in capture:
        record = json.loads(line)
        kind = record["payload"].get("type")
        if kind not in seen:
            seen.add(kind)
            print(json.dumps(record, indent=2))
print("Observed types:", sorted(seen))
PY
```

For Advanced, count outer channels, nested event types, sides, missing fields and empty arrays; print only a few levels from the first snapshot rather than dumping megabytes. The following is a reconstructed, read-only profiling command.

```bash
python - "$ADVANCED" <<'PY'
import json, sys
from collections import Counter
channels, types, sides = Counter(), Counter(), Counter()
empty, missing = Counter(), Counter()
required = {"side", "event_time", "price_level", "new_quantity"}
with open(sys.argv[1], encoding="utf-8") as capture:
    for line in capture:
        payload = json.loads(line)["payload"]
        channel = payload.get("channel")
        channels[channel] += 1
        if channel != "l2_data":
            continue
        for event in payload["events"]:
            kind = event["type"]
            types[kind] += 1
            updates = event.get("updates", [])
            if not updates:
                empty[kind] += 1
            for update in updates:
                sides[update.get("side")] += 1
                missing.update(required - update.keys())
print(json.dumps(dict(channels=channels, event_types=types,
                      sides=sides, empty_updates=empty,
                      missing_update_fields=missing), indent=2))
PY
```

Expected captured counts: 19,591 Exchange messages; 102,906 Advanced messages; 804,214 nested Advanced price-level records. See the [benchmark evidence]({{ '/benchmarks/day-09-data-contracts-and-validation/' | relative_url }}).

## 3. Define version-1 contracts

The local schema tree separates the common envelope from the two sources. The following describes the delivered design (confirm actual filenames in the checkout):

```text
data-lake/schemas/v1/
  envelope.schema.json
  coinbase_exchange/
    trade.schema.json
    ticker.schema.json
    heartbeat.schema.json
    subscriptions.schema.json
    error.schema.json
  coinbase_advanced/
    level2.schema.json
    heartbeat.schema.json
    subscriptions.schema.json
    error.schema.json
```

| Family | Required shape and relevant constraints |
|---|---|
| Common | schema_version integer constant 1, source enum, ingested_at date-time, payload object |
| Exchange trade | type match/last_match, product_id pattern, trade_id integer in signed-long nonnegative range, price/size nonempty strings, side buy/sell, time date-time |
| Exchange ticker | type ticker, product_id, price; validate known optional market, ID and time fields |
| Exchange heartbeat | type heartbeat, product_id, sequence, last_trade_id, time |
| Exchange subscriptions | channels array; channel name and product IDs; account_ids may be null |
| Exchange error | error type; provisional shape for message/reason |
| Advanced Level-2 | l2_data, timestamp date-time, nonnegative sequence_num, nonempty events, snapshot/update, product_id, nonempty updates array |
| Level-2 price level (reused definition) | side bid/offer, event_time date-time, textual price_level and new_quantity |
| Advanced heartbeat | heartbeats, timestamp, sequence, events with heartbeat counter and current_time string; current_time may include a nonstandard monotonic suffix |
| Advanced subscriptions | subscriptions channel, timestamp, sequence, nested subscription map |
| Advanced error | Provisional error type/channel representation |

Use Draft 2020-12 with additional properties allowed. The product pattern is `^[A-Z0-9]+-[A-Z0-9]+$`. The design retains source payloads as supplied. New or incompatible semantics should be reviewed rather than silently coerced.

Validate schema documents themselves:

```bash
python - <<'PY'
import json
from pathlib import Path
from jsonschema import Draft202012Validator

for path in sorted(Path("data-lake/schemas/v1").rglob("*.schema.json")):
    with path.open() as f:
        Draft202012Validator.check_schema(json.load(f))
    print(f"PASS: {path}")
PY
```

The initial two schema files passed this check. The completed contracts were exercised through the final unit and historical regression runs.

## 4. Implement and test ContractValidator

`ingestion/validation/contract_validator.py` owns schema loading/selection and validation. Resolve the schema directory relative to the module or repository root rather than to an unpredictable process working directory. Instantiate once per router; do not reload schema JSON on every message.

Validation sequence:

1. Check the envelope schema with a format checker (date-time must actually be tested).
2. Enforce exact integer representation of `schema_version`.
3. Select source-specific payload contract using type/channel; report an unsupported contract if not recognized.
4. Collect structural schema errors, expressing each as a stable code, JSON path and message.
5. Once structural checks pass, check financial values and representation. Traverse every required nested level, not just the first.
6. Return a validation result with a `valid` flag and its issues. No rewriting of the original event.

In semantic checks use Decimal rather than floating point. Reject malformed and non-finite values. Require a compatible numeric grammar (e.g. digits, optional sign/fraction/exponent; no underscores). For trade price and size use strictly positive bounds. For Level-2 price use strictly positive bounds and quantity nonnegative. Accept zero quantity as a level removal. Trade ID must be an actual integral JSON number, not a string or a float with an integer value.

![Different quantity semantics between a trade and order-book update.]({{ '/assets/images/day-09/quantity-semantics.svg' | relative_url }})

### Representative checks

| Input or mutation | Expected result |
|---|---|
| Valid SOL match | accept |
| price numeric instead of textual | schema_type |
| trade_id string | schema_type |
| trade_id float (e.g. 123.0) | semantic_integer_representation |
| price "-1" or "0" | semantic_decimal_out_of_range |
| price "NaN" or "Infinity" | semantic_non_finite_decimal |
| price "abc" or "1_000" | semantic_invalid_decimal |
| price "5.991e1" | accept |
| size "0.00000001" | accept |
| side "unknown" | schema_enum |
| invalid time | schema_format |
| Level-2 quantity "0" | accept |
| Level-2 negative or nonfinite quantity | semantic rejection |
| Level-2 side "ask" | schema_enum (source uses offer) |
| Level-2 events or updates empty | schema_minItems |
| Level-2 sequence negative | schema_minimum |
| Level-2 required quantity absent | schema_required |
| Invalid product ID | schema_pattern |
| Unknown channel passed straight to validator | unsupported_contract |

When testing an input with multiple independent schema errors, expect a collected list rather than only one problem. For a nested error verify the JSON path includes the event and update index. A missing-property issue may point at its containing object. Keep the Java parser defensive; consumer-specific compatibility must still be established independently.

## 5. Integrate routing and failure handling

Add/use:

- `ingestion/producers/dead_letter.py` — standardized failure envelope builder.
- `ingestion/producers/validated_router.py` — wraps MessageRouter, then validates accepted routing; normal output unchanged.
- Both `ingestion/connectors/coinbase.py` and `ingestion/connectors/coinbase_advanced.py` — use ValidatedRouter in Kafka mode.

The wrapper must preserve routing-stage failures as such, rather than relabeling them as contract failures. A rejected record carries the source as Kafka key, stage, structured error list and original payload. If there was a known normal topic/key, retain them; otherwise use null. The DLQ is a transport destination, not the normal input schema.

The actual connector loop records raw file/profile first, invokes the validated router, awaits KafkaSink.write for the returned topic/key/payload, then raises RuntimeError for a DLQ outcome. The application fail-fast check occurs after enqueue, not after an individual async delivery acknowledgement. The outer cleanup attempts the final producer flush.

```bash
grep -nE 'ValidatedRouter|DLQ_TOPIC|router\.route|kafka_sink\.write|failure_stage' \
    ingestion/connectors/coinbase.py \
    ingestion/connectors/coinbase_advanced.py

grep -A 65 'finally:' ingestion/connectors/coinbase.py
grep -A 65 'finally:' ingestion/connectors/coinbase_advanced.py
grep -A 30 'def close(' ingestion/producers/kafka_sink.py
```

Cleanup sequence: close FileSink, stop poll task and await it, flush KafkaSink off the asyncio event loop, write the summary in an outer finally path. Inspect the resulting exception and summary. Flush can itself fail (remaining messages or failed delivery); earlier application exceptions may be masked by a later cleanup exception, so inspect exception context.

## 6. Run unit and historical regression tests

```bash
python -m pytest tests/unit/test_contract_validator.py -v
python -m pytest tests/unit -q

python -m ingestion.validation.validate_contract_regression \
    --source coinbase_exchange --path "$EXCHANGE"

python -m ingestion.validation.validate_contract_regression \
    --source coinbase_advanced --path "$ADVANCED"
```

At the intermediate stage the contract module passed 42 tests. The final suite passed 98 tests: 57 validator cases, eight latency tracker cases, 25 original routing cases and eight validated-router cases. No failure or skip was reported in the final run.

Check the same historical inputs against the reference MessageRouter and new ValidatedRouter. Compare the topic/key, original fields, timestamps, source and payload, and check that inputs aren't mutated. Assert zero mismatch and zero rejects. These are offline measurements and do not include Kafka producer or Flink throughput.

| Source | Total | Normal topic | Operational | Rejected | Mismatches |
|---|---:|---:|---:|---:|---:|
| Exchange | 19,591 | 13,614 | 5,977 | 0 | 0 |
| Advanced | 102,906 | 102,005 | 901 | 0 | 0 |

## 7. Start only Kafka and establish offsets

```bash
docker compose -f infrastructure/kafka/docker-compose.yml up -d
docker exec marketpulse-kafka \
    /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka:29092 --list

offsets() {
    docker exec marketpulse-kafka \
        /opt/kafka/bin/kafka-get-offsets.sh \
        --bootstrap-server kafka:29092 \
        --topic 'market\.(raw\.trades|raw\.orderbook|operational|dlq)' \
        --time -1
}
offsets
```

Run the offsets function immediately before and after each experiment, saving output to a temporary evidence directory if useful. The returned triple is topic:partition:end-offset. Sum the before/after difference across partitions per topic; don't interpret absolute end offsets as retained message counts or consumer lag.

The initial topic end-offset sums in the recorded run were 28,270 trades, 7,710 orderbook, 16,699 operational and zero DLQ. A repeat run will generally have different baselines. Confirm no other producer is publishing to the test topics.

## 8. Independent live captures

Exchange:

```bash
offsets
python -m ingestion.connectors.coinbase --duration_seconds 30 --kafka
offsets
```

Advanced:

```bash
offsets
python -m ingestion.connectors.coinbase_advanced --duration_seconds 30 --kafka
offsets
```

Advanced needs its existing configured credentials and channels. Never paste them into diagnostic documentation. On each run confirm capture_completed, the expected subscription/initialization state, producer totals, zero failed/rejected/pending and topic-specific delivery counts. An initial coordinator-load retry recovered in the Exchange experiment; confirm final acknowledgement rather than interpreting the initial warning alone.

Example summary inspection:

```bash
LATEST=$(ls -t data/raw/coinbase/*.summary.json | head -n 1)
jq '{capture_completed, subscriptions_confirmed, total_messages, event_types,
     kafka: (.kafka | {enqueued, delivered, failed, rejected, pending, topics})}' "$LATEST"

LATEST_ADV=$(ls -t data/raw/coinbase_advanced/*.summary.json | head -n 1)
jq '{capture_completed, initialized_products, total_messages, event_types,
     snapshot_levels, incremental_updates, max_payload_bytes,
     kafka: (.kafka | {enqueued, delivered, failed, rejected, pending, topics})}' "$LATEST_ADV"
```

Original independent observations were 1,261 Exchange messages and 3,625 Advanced messages. All reached normal topics. Verify the recorded duration rather than assuming the requested duration (the first Advanced run measured 40.14 seconds).

## 9. Concurrent live capture

Record offsets immediately before starting both terminals. In one terminal:

```bash
python -m ingestion.connectors.coinbase_advanced --duration_seconds 30 --kafka
```

In another:

```bash
python -m ingestion.connectors.coinbase --duration_seconds 30 --kafka
```

After both finish, capture offsets again. Check summaries for both sources before starting a new run. The concurrent experiment used slightly staggered starts and delivered 3,090 Advanced and 1,451 Exchange messages. Expected deltas for that recorded run were 870 trade-topic, 3,059 orderbook, 612 operational, zero DLQ. Future counts will differ with market activity; require equality to the run's own producer summaries, not these fixed counts.

See [per-partition offsets]({{ '/assets/data/day-09/partition-offsets.csv' | relative_url }}) and [phase reconciliation]({{ '/assets/data/day-09/reconciliation-by-phase.csv' | relative_url }}).

## 10. Verify DLQ delivery using synthetic faults

Do not produce invalid events to normal market topics. Use the controlled integration scripts; these deliberately label synthetic inputs with a run ID and experiment name. Leave the topic and volume intact. Capture baselines immediately before testing.

```bash
offsets
python -m tests.integration.test_dlq_delivery
offsets
```

Expected: three records acknowledged on market.dlq only, no failed/rejected/pending Kafka writes. Check the two validation failures (negative trade price and negative order-book quantity) and one routing failure (unsupported Exchange event).

The recorded baseline was partition 0, end offset 0. Read only the new records. On a repeat, set START to that experiment's actual pre-test log-end offset (verify the partition count first).

```bash
START=0  # Recorded Day 09 baseline; replace for repeat run.
docker exec marketpulse-kafka \
    /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server kafka:29092 \
    --topic market.dlq --partition 0 --offset "$START" \
    --max-messages 3 --timeout-ms 10000 \
    --property print.key=true \
    --property print.partition=true \
    --property print.offset=true
```

Check the reported test_run_id and original payload, stage and error paths. Original experiment run ID: `5a79f6f5-b1fc-4153-ae03-189a5a2af1c2`. Verify no normal-topic offset increased in the test.

![DLQ partition identity and offsets.]({{ '/assets/images/day-09/dlq-offsets.svg' | relative_url }})

## 11. Controlled connector failure

```bash
offsets
python -m tests.integration.test_connector_failure
offsets
```

The test controls the external WebSocket and temporary file sink destination but uses the actual Exchange connector, validated router, profiler and KafkaSink. It injects an invalid negative-price match as the first input and verifies that the sentinel after it is unprocessed. It expects a RuntimeError reporting the validation issue, asserts the WebSocket lifecycle and file-close behavior, inspects the original raw record and its persisted failure summary, and checks the Kafka delivery counters.

Recorded outcome: one observed event, one DLQ delivery, zero normal-topic deliveries, no pending messages, capture_completed=false and subscriptions_confirmed=false. A live producer delivery success is compatible with application-level validation failure.

Read back one new DLQ record using the same console command with `--max-messages 1` and that run's starting offset (3 in the original run). Original test run ID: `d45c95c1-8437-4431-9aef-88f97bdcc25b`. All normal-topic offsets must remain unchanged.

![Controlled connector failure and independent cleanup sequence.]({{ '/assets/images/day-09/connector-fail-fast.svg' | relative_url }})

## 12. Summarize and stop

A successful Day 09 rerun has all original normal-topic counts reconciled, valid historical messages accepted unchanged, intentionally rejected test records confined to the DLQ, and demonstrable connector cleanup. The number of fresh live messages is nondeterministic; use each run's actual evidence.

Once capture and test scripts have exited:

```bash
docker compose -f infrastructure/kafka/docker-compose.yml down
git status --short
```

Do not add `-v`; the Kafka volume contains persistent data, including diagnostic test records. If other services were running on the shared network, use the repository's dependency-aware shutdown script instead.

The [findings]({{ '/benchmarks/day-09-data-contracts-and-validation/' | relative_url }}) record figures and limits. The [ADR]({{ '/decisions/009-ingestion-boundary-contract-enforcement/' | relative_url }}) explains why fail-fast was chosen. Neither the live tests nor offline regression prove exactly-once processing, recovery from broker outage, sequence correctness or order-book reconstruction.
