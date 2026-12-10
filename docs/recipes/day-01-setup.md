---
layout: page
title: "Day 01 — Project Setup: Step-by-Step Guide"
permalink: /recipes/day-01-setup/
---

## Step 1 — Verify development environment

Given your 2019 MacBook Pro, check your existing tools before installing anything new.

```bash
git --version
python3 --version
java -version
mvn --version
docker --version
docker compose version
```

Recommended baseline:

| Tool | Version |
|---|---|
| Python | 3.11 or 3.12 |
| Java | 17 LTS |
| Maven | 3.9+ |
| Git | 2.x |
| Docker | Compatible with your macOS version |
| Docker Compose | V2 |

Check available hardware resources:

```bash
sysctl -n hw.memsize
sysctl -n hw.ncpu
df -h /
sw_vers
```

Record these results in your journal. They will become relevant when you conduct performance benchmarks later.

We will pin Kafka and Flink versions when we configure those services, ensuring compatibility with Java and each other.

## Step 2 — Create GitHub repository

Go to [github.com/new](https://github.com/new).

| Setting | Value |
|---|---|
| Repository name | `marketpulse` |
| Visibility | Public |
| Initialize README | No |
| Add .gitignore | No |
| License | MIT (suggested) |

**Repository description:**

A high-volume, real-time data engineering platform for market risk analytics and AI-ready feature pipelines using Kafka, Flink, Python and Java.

## Step 3 — Initialize project structure

```bash
cd ~/DEV
mkdir marketpulse
cd marketpulse

git init
git branch -M main

mkdir -p ingestion/{connectors,producers,validation,replay}
mkdir -p stream-processing
mkdir -p data-lake/{schemas,transformations}
mkdir -p analytics/{clickhouse,sql}
mkdir -p ml/{training,inference,evaluation}
mkdir -p infrastructure/{kafka,flink,monitoring}
mkdir -p tests/{integration,performance,fault-tolerance}
mkdir -p docs/{_posts,assets/images,decisions}

touch README.md
touch .gitignore
touch .env.example
```

Git doesn't track empty directories. To preserve your initial structure:

```bash
find . -type d -empty \
  -not -path './.git/*' \
  -exec touch {}/.gitkeep \;
```

## Step 4 — Configure Python virtual environment

From the project root:

```bash
python3 -m venv .venv
source .venv/bin/activate

python -m pip install --upgrade pip
```

Install only what we need today.

```bash
pip install websockets python-dotenv pytest

pip freeze > requirements.txt
```

Verify:

```bash
which python
python --version
pip list
```

We'll introduce the Kafka client, data validation libraries and ML dependencies incrementally.

## Step 5 — Create `.gitignore`

```gitignore
# Python
.venv/
__pycache__/
*.pyc
.pytest_cache/
.mypy_cache/
*.egg-info/

# Java
target/
*.class

# Environment and secrets
.env
.env.*
!.env.example
*.pem
*.key

# IDE
.idea/
.vscode/
.settings/
.project
.classpath

# macOS
.DS_Store

# Runtime data
data/
logs/
checkpoints/
savepoints/
*.parquet
*.jsonl
*.log

# Jekyll
_site/
.jekyll-cache/
.jekyll-metadata
```

**Important:** Since the repository is public, never commit raw datasets, credentials, API keys or database connection strings.

## Step 6 — Create the engineering journal

Create `docs/_config.yml`:

```yaml
title: MarketPulse Engineering Journal
description: >
  An eight-week journey building a high-volume,
  real-time data engineering and AI-ready platform.

author: Kevin Munroe
theme: minima
markdown: kramdown
show_excerpts: true

header_pages:
  - architecture.md
  - recipes.md
  - benchmarks.md
```

Create `docs/index.md`:

```markdown
---
layout: home
title: Engineering Journal
---

# Building MarketPulse

MarketPulse is a real-time data engineering
platform for market risk analytics and
AI-ready feature pipelines.

This journal documents the day-to-day
engineering process, architectural decisions,
technical recipes, pitfalls, experiments,
and lessons learned.

## Project Objectives

- High-volume live data ingestion
- Distributed stream processing
- Data quality and fault tolerance
- Real-time analytical infrastructure
- Machine learning feature pipelines
- Performance benchmarking

## Technology Stack

Python, Java, Kafka, Flink, ClickHouse,
Parquet, AWS S3, Docker and Grafana.
```

Create the additional navigation pages:

```bash
touch docs/architecture.md
touch docs/recipes.md
touch docs/benchmarks.md
```

Give each page appropriate Jekyll front matter. For example, `docs/architecture.md`:

```markdown
---
layout: page
title: Architecture
---

Architecture documentation coming soon.
```

## Step 7 — Create the project README

Your repository README is the entry point for technical recruiters.

```markdown
# MarketPulse

**Real-Time Market Risk & Data Intelligence Platform**

MarketPulse is a production-oriented data engineering project designed to ingest, process and analyze high-volume live financial market data while generating reliable, AI-ready feature datasets.

## Business Case

Financial risk analysts require timely, accurate market intelligence to identify abnormal trading activity, volatility spikes and deteriorating liquidity conditions. Traditional batch-processing systems cannot adequately address these real-time requirements.

## Engineering Objectives

- Ingest millions of real-world market events.
- Implement distributed, stateful stream processing.
- Ensure data quality, reliability and replayability.
- Build historical and real-time analytical datasets.
- Generate versioned machine learning features.
- Measure throughput, latency and recovery performance.

## Technology Stack

| Layer | Technology |
|---|---|
| Ingestion | Python, WebSockets |
| Event Streaming | Apache Kafka |
| Stream Processing | Apache Flink, Java |
| Data Lake | Parquet, AWS S3 |
| Analytics | ClickHouse, SQL |
| Machine Learning | Python, Scikit-learn |
| Infrastructure | Docker Compose |
| Observability | Grafana |
| CI/CD | GitHub Actions |

## Project Status

**In development — Week 1 of 8**

Development started December 8, 2026.

## Engineering Journal

Follow the development process, architectural decisions, technical recipes, experiments and lessons learned in the public engineering journal.

## Author

Kevin Munroe — Software Engineer
```

## Step 8 — Push and enable GitHub Pages

```bash
git add .
git commit -m "Initialize MarketPulse project and engineering journal"

git remote add origin \
  https://github.com/YOUR_USERNAME/marketpulse.git

git push -u origin main
```

In GitHub, navigate to:

**Settings → Pages → Build and deployment**

Select:

| Setting | Value |
|---|---|
| Source | Deploy from a branch |
| Branch | main |
| Folder | /docs |

Save and wait for the deployment to complete.

Your engineering journal should become available at:

```text
https://YOUR_USERNAME.github.io/marketpulse/
```

Add that URL to your repository README and the website field in the repository's About section.

## Step 9 — Connect to your first live data stream

Now for the first actual data engineering task.

Create `ingestion/connectors/coinbase.py`:

```python
import asyncio
import json
import websockets

WS_URL = "wss://ws-feed.exchange.coinbase.com"

SUBSCRIPTION = {
    "type": "subscribe",
    "product_ids": [
        "BTC-USD",
        "ETH-USD",
        "SOL-USD"
    ],
    "channels": [
        "full",
        "heartbeat"
    ]
}


async def stream():
    async with websockets.connect(WS_URL) as ws:
        await ws.send(json.dumps(SUBSCRIPTION))

        print("Connected to Coinbase WebSocket")

        async for message in ws:
            event = json.loads(message)
            print(event)


if __name__ == "__main__":
    asyncio.run(stream())
```

Run it from the project root:

```bash
python ingestion/connectors/coinbase.py
```

You should see a continuous stream of JSON events resembling the following:

```text
Terminal — illustrative output
Connected to Coinbase WebSocket
{"type":"received","sequence":10521001,"product_id":"BTC-USD"}
{"type":"open","sequence":10521002,"product_id":"BTC-USD"}
{"type":"match","sequence":10521003,"product_id":"BTC-USD","price":"95124.50","size":"0.025"}
{"type":"done","sequence":10521004,"product_id":"BTC-USD"}
{"type":"received","sequence":20543001,"product_id":"ETH-USD"}
{"type":"match","sequence":20543002,"product_id":"ETH-USD","price":"3452.10","size":"1.250"}
```

Stop the script with `Ctrl+C`.

This is intentionally a minimal connectivity test, not a production ingestion service. Reconnection, error handling, sequence tracking, validation and Kafka publishing will come later. The code has not been executed against the live feed here.

[Coinbase WebSocket documentation](https://docs.cdp.coinbase.com/exchange/websocket-feed/overview)

## Step 10 — Publish your Day 01 journal entry

Create:

`docs/_posts/2026-12-08-project-kickoff.md`

```markdown
---
layout: post
title: "Day 01 — Project Kickoff & Environment Setup"
categories: [devlog]
tags: [architecture, python, github, streaming]
---

## Introduction

Today marks the beginning of MarketPulse, an eight-week data engineering project focused on high-volume streaming data, distributed processing and AI-ready infrastructure.

As an experienced backend software engineer, my objective is to apply established software engineering principles to the challenges of modern data infrastructure, including scalability, reliability, data quality and real-time analytics.

## Today's Objectives

- Establish the development environment.
- Initialize the GitHub repository.
- Publish the public engineering journal.
- Establish connectivity to a live financial market data stream.

## Development Environment

Record hardware specifications, operating system and installed software versions.

## Engineering Decisions

The initial architecture uses Python for data ingestion, Kafka for event streaming, Java and Flink for stateful stream processing, and ClickHouse for analytical workloads.

The technology choices prioritize established engineering practices over novelty.

Development will initially take place locally using Docker Compose to minimize infrastructure costs.

## Completed

Record completed tasks at the end of today's session.

## Pitfalls & Solutions

Document any installation, configuration or connectivity issues encountered.

## Results

Record the outcome of the initial Coinbase WebSocket connectivity test.

## Lessons Learned

Document observations about the incoming data, event types and development environment.

## Next Steps

- Profile incoming market data.
- Measure actual event throughput.
- Analyze event types and schemas.
- Configure the Kafka development environment.
```

Update the entry with your actual results, then commit:

```bash
git add .
git commit -m "Day 01: Live feed connectivity and project kickoff"
git push
```
