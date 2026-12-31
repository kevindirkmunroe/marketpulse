---
layout: page
title: "Day 10 — AWS S3, Parquet and Historical Archival"
permalink: /recipes/day-10-s3-parquet-historical-data-lake/
---

## Goal and scope

Repeat the verified local-to-cloud historical archival workflow. The commands assume the Day 10 implementation already exists in the repository. They do not replace source code, provision an ongoing consumer, or commit Kafka offsets. Keep raw captures unchanged and work from the repository root with the Python virtual environment active.

## 1. Preflight and inspect

```bash
python --version
python -m pytest tests/unit -q
aws --version
aws sts get-caller-identity
aws configure get region

python -m pip show pyarrow boto3 confluent-kafka
python -c "import pyarrow as pa; import pyarrow.parquet as pq; import boto3; print(pa.__version__, boto3.__version__)"
git diff -- requirements.txt
find data-lake -maxdepth 4 -type f | sort
du -sh data/raw/coinbase data/raw/coinbase_advanced
docker ps --filter name=marketpulse-
```

Observed environment: Python 3.14.2, PyArrow 27.0.0, Boto3 1.45.10, confluent-kafka 2.16.2, AWS CLI 2.13.38. PyArrow and Boto3 were newly installed and the environment was recorded with `pip freeze > requirements.txt`. Review the actual dependency change rather than overwrite the project's manifest blindly. Day 09 had 98 passing Python tests. No Docker services were necessary to convert historical captures. The AWS account identity and unrelated project buckets were inspected but are intentionally omitted from the public docs.

```bash
EXCHANGE=data/raw/coinbase/events_20261211_072353_010398.jsonl
ADVANCED=data/raw/coinbase_advanced/events_20261212_062906_887429.jsonl
EX_PARQUET=data/parquet/bronze/source=coinbase_exchange/date=2026-12-11/events_20261211_072353_010398.parquet
AD_PARQUET=data/parquet/bronze/source=coinbase_advanced/date=2026-12-12/events_20261212_062906_887429.parquet
wc -lc "$EXCHANGE" "$ADVANCED"
```

Expected 57,611 lines / 20,840,900 bytes and 102,906 lines / 116,305,691 bytes. Inspect rather than dump enormous snapshots:

```bash
python - "$EXCHANGE" "$ADVANCED" <<'PY'
import json, sys
for path in sys.argv[1:]:
    with open(path) as f:
        row = json.loads(next(f))
    p = row["payload"]
    print(path, list(row), row["ingested_at"])
    print("type:", p.get("type"), "channel:", p.get("channel"))
    if p.get("events"):
        event = p["events"][0]
        print(event["type"], event["product_id"], len(event.get("updates", [])))
PY
```

Expected first Exchange type `last_match`, absent channel; first Advanced channel `l2_data`, absent top-level type; first nested event snapshot ATOM-USD with 3,116 levels.

## 2. Storage contract and adapter

`archival/bronze_schema.py` defines `BRONZE_SCHEMA`; `archival/bronze_record.py` maps historical envelopes and (later) Kafka records. Actual Arrow schema:

| Field | Type | Nullable |
|---|---|---|
| schema_version | int32 | yes |
| source | string | no |
| ingested_at | timestamp[us, tz=UTC] | no |
| payload_json | large_string | no |
| kafka_topic | string | yes |
| kafka_partition | int32 | yes |
| kafka_offset | int64 | yes |
| kafka_key | binary | yes |
| capture_file | string | yes |
| capture_line | int64 | yes |

Metadata: `marketpulse.layer=bronze`, `marketpulse.storage_schema_version=1`. The historical mapping uses the explicitly supplied source, aware ingestion timestamp normalized to UTC, compact serialized payload, capture filename and 1-based line; Kafka coordinates and source contract version are null when absent. No source-specific price, size or nested update flattening occurs. The JSON payload is logically preserved; serialization bytes and timestamp lexemes need not be identical to the input.

```bash
python - <<'PY'
from archival.bronze_schema import BRONZE_SCHEMA
print(BRONZE_SCHEMA)
PY
```

The single-record smoke tests for the two sources passed payload, schema and provenance checks; Arrow table sizes were 403 and 320,836 bytes respectively. These are logical table sizes, not measurements of process memory.

## 3. Local writer and conversion

`archival/parquet_writer.py` implements the Bronze writer: explicit schema, maximum 1,000 rows / 16 MiB accumulated payload per batch, Snappy, temporary file, validated Arrow tables and completed footer before publishing the final filename without replacement. The isolated ten-row test used a three-row limit and returned four batches, maximum 863 observed payload bytes and a 16,975-byte output; readback passed.

The byte limit is a batching target, not an RSS limit or a hard bound for a single source message. Empty/invalid captures and existing outputs are intended to fail rather than silently replace evidence. The one-capture/one-date converter rejects crossing UTC ingestion dates; production needs a general date-rotation strategy. These negative local-writer behaviors were not independently fault-injected on Day 10.

```bash
python -m archival.convert_historical --source coinbase_exchange --path "$EXCHANGE"
python -m archival.convert_historical --source coinbase_advanced --path "$ADVANCED"
find data/parquet/bronze -type f | sort
du -sh data/parquet/bronze
```

If outputs already exist, use the verification steps instead of rerunning conversion over the same targets. An isolated alternate output root may be used if supported by the actual checkout; do not delete verified files merely to repeat a benchmark.

Inspect metadata without loading the entire file:

```bash
python - "$EX_PARQUET" "$AD_PARQUET" <<'PY'
import sys, pyarrow.parquet as pq
for path in sys.argv[1:]:
    f = pq.ParquetFile(path)
    m = f.metadata
    sizes = [m.row_group(i).num_rows for i in range(m.num_row_groups)]
    print(path, m.num_rows, m.num_columns, m.num_row_groups, min(sizes), max(sizes))
    print("footer metadata bytes:", m.serialized_size)
    for c in range(m.num_columns):
        chunks = [m.row_group(i).column(c) for i in range(m.num_row_groups)]
        print(chunks[0].path_in_schema, chunks[0].compression,
              sum(x.total_compressed_size for x in chunks),
              sum(x.total_uncompressed_size for x in chunks))
PY
```

Expected counts: 57,611 rows, 58 row groups, 4,720,772 bytes; 102,906 rows, 104 row groups, 18,650,251 bytes. For a single partitioned file, use `ParquetFile` so automatic Hive partition inference does not interfere with the physical schema comparison.

## 4. Independent local reconciliation

```bash
python -m archival.reconcile_historical --source coinbase_exchange \
  --input "$EXCHANGE" --archive "$EX_PARQUET"
python -m archival.reconcile_historical --source coinbase_advanced \
  --input "$ADVANCED" --archive "$AD_PARQUET"
```

Check exact storage schema (including metadata), row order, all ten fields in corresponding rows and equal record counts. The expected values come from original JSONL independently of `historical_record`. Compare decoded payload data rather than compressed bytes. An independent reconciliation detects errors that would be hidden if the writer's mapper also computed expected results.

Expected: zero mismatches, 576,110 and 1,029,060 field checks respectively, schema and order preserved.

## 5. S3 experimental bucket

Use only the dedicated MarketPulse bucket. Reuse its actual name for follow-up experiments; do not generate a new bucket on every terminal session. Set environment variables without committing credentials or private account details:

```bash
export MARKETPULSE_AWS_REGION=us-west-1
# Set this to the existing MarketPulse-only bucket name.
export MARKETPULSE_S3_BUCKET="your-dedicated-marketpulse-bucket"
```

For initial provisioning **only** (not necessary if the bucket exists), the session created a globally unique name with a random suffix and the following syntax:

```bash
export MARKETPULSE_S3_BUCKET="marketpulse-data-lake-$(python -c 'import uuid; print(uuid.uuid4().hex[:12])')"
aws s3api create-bucket --bucket "$MARKETPULSE_S3_BUCKET" \
  --region "$MARKETPULSE_AWS_REGION" \
  --create-bucket-configuration LocationConstraint="$MARKETPULSE_AWS_REGION"
```

Verify before writing:

```bash
aws s3api head-bucket --bucket "$MARKETPULSE_S3_BUCKET" --region "$MARKETPULSE_AWS_REGION"
aws s3api get-bucket-location --bucket "$MARKETPULSE_S3_BUCKET"
aws s3api get-public-access-block --bucket "$MARKETPULSE_S3_BUCKET"
aws s3api get-bucket-encryption --bucket "$MARKETPULSE_S3_BUCKET"
aws s3api get-bucket-ownership-controls --bucket "$MARKETPULSE_S3_BUCKET"
aws s3api get-bucket-versioning --bucket "$MARKETPULSE_S3_BUCKET"
aws s3api get-bucket-lifecycle-configuration --bucket "$MARKETPULSE_S3_BUCKET"
```

Expected private access blocks, BucketOwnerEnforced, AES256 default encryption, no enabled versioning reported, and two enabled lifecycle rules. The experimental policy, represented below, expires Bronze objects after 30 days and aborts incomplete multipart uploads after one day. **Do not apply this policy to unrelated buckets or existing data requiring longer retention.** Applying a lifecycle configuration replaces the existing configuration, and expiration deletes data asynchronously. Keep the local source files.

```json
{
  "Rules": [
    {
      "ID": "ExpireExperimentalBronzeObjects",
      "Filter": {"Prefix": "bronze/"},
      "Status": "Enabled",
      "Expiration": {"Days": 30}
    },
    {
      "ID": "AbortIncompleteMultipartUploads",
      "Filter": {"Prefix": ""},
      "Status": "Enabled",
      "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 1}
    }
  ]
}
```

The recorded experiment verified the policy configuration, not its actual execution. If provisioning another dedicated experimental bucket, use a reviewed lifecycle file and apply it explicitly only after confirming the intended bucket and desired deletion behavior.

## 6. Upload and download verification

```bash
find data/parquet/bronze -name '*.parquet' -exec shasum -a 256 {} \; > data/parquet/bronze.sha256
shasum -a 256 -c data/parquet/bronze.sha256
```

Expected hashes for the actual Day 10 files are listed in the [checksum evidence]({{ '/assets/data/day-10/object-checksums.csv' | relative_url }}). A valid re-encoding of the same logical data might produce different Parquet bytes, so do not assume a newly converted file must match an earlier byte hash.

The installed AWS CLI 2.13.38 returned `Unknown options: --if-none-match, *`. Verify capability using the installed SDK:

```bash
python - <<'PY'
import boto3
s3 = boto3.client("s3")
members = s3.meta.service_model.operation_model("PutObject").input_shape.members
print("Boto3 version:", boto3.__version__)
print("IfNoneMatch supported:", "IfNoneMatch" in members)
print("ChecksumSHA256 supported:", "ChecksumSHA256" in members)
PY
```

`archival/s3_sink.py` checks a nonempty local file, calculates SHA-256, uses `head_object(ChecksumMode="ENABLED")` and compares ContentLength, ChecksumSHA256 and ServerSideEncryption. SHA-256 in the API is base64-encoded; the manifest uses hexadecimal. For absent objects use conditional `put_object` with `IfNoneMatch="*"`, `ChecksumSHA256`, AES256 and Parquet content type. HEAD after successful PUT or conditional-create conflict verifies the stored result. A 403 is not an absent object; the credentials may require list permission on the bucket to distinguish absence from denial. Other failures propagate. The application counters do not count internal SDK/network retries.

```bash
# Review inventory and local root before upload: the command scans Parquet files.
find data/parquet/bronze -name '*.parquet' | sort
python -m archival.upload_historical
aws s3 ls "s3://$MARKETPULSE_S3_BUCKET/bronze/" --recursive --summarize
```

Two objects totaling 23,371,023 bytes were initially uploaded and later verified. On a repeat, expect `already_exists`, `resolution=preflight_match`, zero PUT attempts. A different byte hash under an existing key must fail, not overwrite.

Use a separate readback root (ensure it does not contain unrelated artifacts):

```bash
mkdir -p data/readback/s3/bronze
aws s3 cp "s3://$MARKETPULSE_S3_BUCKET/bronze/" data/readback/s3/bronze/ --recursive
sed 's|data/parquet/bronze/|data/readback/s3/bronze/|g' data/parquet/bronze.sha256 | shasum -a 256 -c -
python -m archival.reconcile_historical --source coinbase_exchange \
  --input "$EXCHANGE" --archive "data/readback/s3/bronze/${EX_PARQUET#data/parquet/bronze/}"
python -m archival.reconcile_historical --source coinbase_advanced \
  --input "$ADVANCED" --archive "data/readback/s3/bronze/${AD_PARQUET#data/parquet/bronze/}"
```

Expected both hashes OK, both reconciliation runs PASS, exactly the original counts. In other shells, use literal matching paths under `data/readback/s3/bronze/`.

## 7. Fault and retry experiments

The original PUT-first uploader was tested before the optimized HEAD-first version. The historical retry results cannot be reproduced by running the new code alone; keep the original benchmark evidence rather than regress the implementation.

- **Identical retry:** run the uploader when both known keys already exist and checksums match. Expect two HEAD requests total and no PUTs.
- **Same-size conflict:** in a temporary directory, copy a verified existing archive, flip one byte, and target the existing object's exact key through the sink. Verify ahead of time that the intended remote key exists with the known original checksum. Never run against an absent or unrelated key, since a corrupt test file could be created. The observed experiment rejected the checksum mismatch and independently verified that the original object remained. Prefer an isolated `bronze/_experiments/` key when repeating.
- **New-object regression:** write a tiny isolated synthetic Parquet file to a UUID-based test key. Expect initial `new_object`, two HEADs, one conditional PUT, then an identical retry with one HEAD and zero PUT. Clean up only the dedicated test object created by that experiment, not the Bronze historical data.
- **Mocked boundary failures:** the test module covers absent remote checksum, size/checksum/encryption conflicts, identical/conflicting conditional-create races, HEAD 403/500/503, PUT 403/409/500/503, missing post-PUT object, missing or empty local file.

```bash
python -m pytest tests/unit/test_s3_sink.py -v
python -m pytest tests/unit -q
```

Observed 18 new tests and 116 passing total tests. No live simulated outage, actual race between writers, local writer crash or continuous consumer recovery was tested. Do not equate mock behavior with observed live network behavior.

## 8. Kafka readiness and mapping only

Start only existing Kafka using the project's Compose configuration; no need to run Flink, ClickHouse or Grafana for metadata probes. Do not reset topics or offsets.

```bash
docker compose -f infrastructure/kafka/docker-compose.yml up -d
nc -vz 127.0.0.1 9092
docker exec marketpulse-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
for when in earliest latest; do
  docker exec marketpulse-kafka /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server kafka:29092 --topic 'market\.(raw\..*|operational)' --time "$when"
done
docker exec marketpulse-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --list
docker exec marketpulse-kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server kafka:29092 \
  --entity-type brokers --entity-name 1 --describe --all | grep -E 'offsets.retention|log.retention'
```

The observed earliest and latest offsets were identical per partition. There was no retained normal-topic range to archive; the output is preserved in the benchmark evidence. Consumer-group absence was noted as an unresolved observation rather than blamed on a proven cause.

Proposed independent archival consumer settings were recorded in `archival/config/consumer.json`:

```json
{
  "bootstrap.servers": "127.0.0.1:9092",
  "group.id": "marketpulse-bronze-archival",
  "client.id": "marketpulse-archival",
  "enable.auto.commit": false,
  "enable.auto.offset.store": false,
  "auto.offset.reset": "error",
  "max.poll.interval.ms": 300000,
  "session.timeout.ms": 45000,
  "fetch.message.max.bytes": 18874368,
  "fetch.max.bytes": 33554432,
  "allow.auto.create.topics": false
}
```

The metadata smoke test used `Consumer.list_topics(timeout=10)` and closed the consumer, without subscribing or committing. It reported 6 trade partitions, 6 order-book partitions and 1 operational partition. The separate synthetic `kafka_record` smoke test verified typed time, decoded payload, topic/partition/offset/key and deterministic mapping. This was a mock record, not a real broker read or a full Day 09 contract-validation test.

## 9. Stop here; record the deferred designs

Do not implement or run a temporary offset-committing consumer for this milestone. The finite range proposal and preview of a durable, partition-aware continuous service are in [ADR-010]({{ '/decisions/010-independent-bronze-archival/' | relative_url }}). A production implementation needs stable range identities, replay/rebalance recovery, explicit retention-gap handling, verified publication and progress commits; even conditional S3 PUT cannot supply these guarantees alone.

Record Day 10 results and proceed with the existing Day 11 Flink fault-tolerance agenda. Avoid publishing AWS account identifiers, access credentials, unrelated bucket details or raw local captures. Keep the temporary test object and generated archives out of Git.
