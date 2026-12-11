---
layout: post
title: "Day 01 — Project Kickoff & Environment Setup"
categories: [devlog]
tags: [architecture, python, github, streaming]
excerpt: "Establishing the MarketPulse project architecture, configuring the development environment, launching the public engineering journal, and connecting to Coinbase's live market data stream."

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

- Created github repository including Github Pages Journal
- Upgraded development environment to support Coinbase WebSocket connectivity
- Completed initial Coinbase WebSocket connectivity test

## Technical Documentation

The complete setup procedure, including environment
configuration, directory structure, dependencies,
GitHub Pages configuration and the initial Coinbase
WebSocket implementation, is documented separately.

[Day 01 — Project Setup: Step-by-Step Guide]({{ '/recipes/day-01-setup/' | relative_url }})


## Pitfalls & Solutions

### Pitfall #001 — `maven` not found

```bash
# brew install maven
```

### Pitfall #002 — Broken `git` due to broken/outdated `Xcode` Command Line Tools
If you have an older Mac (I'm burning 2019) broken Xcode upgrade issues are common
```bash
# Override to connect to different git
sudo xcode-select --switch /Library/Developer/CommandLineTools
```

### Pitfall #003 — Python Connector failed:
```bash
ssl.SSLCertVerificationError: [SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed: unable to get local issuer certificate (_ssl.c:1081)
```
This error occurs when Python cannot find or trust the root SSL certificates needed to verify Coinbase's WebSocket server. The fastest way to fix this is to install or update the certifi package and point your SSL context to it.

```bash 
pip install --upgrade certifi
```

Upgrade code to use SSL context with certifi:
```python
import asyncio
import ssl
import certifi
import websockets

async def connect():
    ssl_context = ssl.create_default_context(cafile=certifi.where())
    uri = "wss://https://coinbase.com"
    async with websockets.connect(uri, ssl=ssl_context) as websocket:
        print("Connected!")

asyncio.run(connect())

```

### Pitfall #004 — Partial WebSocket Subscription Failure

```bash
{'type': 'error', 'message': 'Failed to subscribe', 'reason': 'level2, level3, and full channels now require authentication. https://docs.cloud.coinbase.com/exchange/docs/websocket-auth'}
{'type': 'error', 'message': 'Failed to subscribe', 'reason': 'level2, level3, and full channels now require authentication. https://docs.cloud.coinbase.com/exchange/docs/websocket-auth'}
{'type': 'error', 'message': 'Failed to subscribe', 'reason': 'level2, level3, and full channels now require authentication. https://docs.cloud.coinbase.com/exchange/docs/websocket-auth'}

```
**Problem:** The initial WebSocket connection succeeded, but the stream contained error messages followed by subscription confirmations and heartbeats rather than the expected market data.

**Root cause:** Coinbase Exchange requires authentication for the `full`, `level2`, and `level3` channels. The unauthenticated subscription request partially succeeded, subscribing only to the heartbeat channel.

**Proposed solution:** Replace the `full` channel with the public `matches` and `ticker` channels and introduce explicit subscription validation.

**Architectural impact:** The ingestion service must distinguish transport-level connectivity from application-level readiness, i.e. just because we're talking doesn't mean we're getting what we want. A successful WebSocket connection does not guarantee that the requested data stream is available.

**Trade-off:** Public channels simplify ingestion but reduce event volume and order book visibility. Actual throughput measurements will determine whether authenticated channels or additional data sources are necessary.

**Lesson learned:** External data source capabilities must be validated empirically before establishing downstream architectural assumptions.

## Results

### System Checks
```
Kevins-Macbook-Pro % sysctl -n hw.memsize
17179869184
Kevins-Macbook-Pro % sysctl -n hw.ncpu
16
Kevins-Macbook-Pro % df -h /
Filesystem        Size    Used   Avail Capacity iused ifree %iused  Mounted on
/dev/disk1s1s1   932Gi    15Gi   438Gi     4%    459k  4.3G    0%   /
Kevins-Macbook-Pro % sw_vers
ProductName:		macOS
ProductVersion:		26.6.2
BuildVersion:		25G83
```
### Test Coinbase Connect

```bash
Connected to Coinbase WebSocket
{'type': 'last_match', 'trade_id': 365979844, 'maker_order_id': '835c2d9e-3609-42a9-a31d-bbc867e87328', 'taker_order_id': '69cd4810-33a8-4c44-82dc-9b111c5a1521', 'side': 'buy', 'size': '0.00016796', 'price': '59.54', 'product_id': 'SOL-USD', 'sequence': 34515512184, 'time': '2026-12-10T09:36:35.094872Z'}
{'type': 'subscriptions', 'channels': [{'name': 'heartbeat', 'product_ids': ['BTC-USD', 'ETH-USD', 'SOL-USD'], 'account_ids': None}, {'name': 'matches', 'product_ids': ['BTC-USD', 'ETH-USD', 'SOL-USD'], 'account_ids': None}, {'name': 'ticker', 'product_ids': ['BTC-USD', 'ETH-USD', 'SOL-USD'], 'account_ids': None}]}
{'type': 'last_match', 'trade_id': 1180236182, 'maker_order_id': '50481ed0-f238-47b2-bcaa-3f2b5657552e', 'taker_order_id': '77dd05f7-638c-40ad-bc9c-ab39f4e3a1e7', 'side': 'sell', 'size': '0.0000399', 'price': '47626.94', 'product_id': 'BTC-USD', 'sequence': 141621054691, 'time': '2026-12-10T09:36:41.073485Z'}
{'type': 'ticker', 'sequence': 141621054691, 'product_id': 'BTC-USD', 'price': '47626.94', 'open_24h': '48148.76', 'volume_24h': '25947.07939289', 'low_24h': '47462.08', 'high_24h': '51134.41', 'volume_30d': '598151.13007663', 'best_bid': '47626.93', 'best_bid_size': '0.02898904', 'best_ask': '47626.94', 'best_ask_size': '0.00115178', 'side': 'buy', 'time': '2026-12-10T09:36:41.073485Z', 'trade_id': 1180236182, 'last_size': '0.0000399'}
{'type': 'last_match', 'trade_id': 862608199, 'maker_order_id': '826b3504-131f-47d9-a29f-7f9322465d42', 'taker_order_id': 'c6efda87-6c51-49c6-8f0c-a1ee0ef01285', 'side': 'sell', 'size': '0.04713070', 'price': '1457.21', 'product_id': 'ETH-USD', 'sequence': 106823648549, 'time': '2026-12-10T09:36:38.725575Z'}


```

## Lessons Learned

### Errors with subscriptions

Observe there are type=error messages. Coinbase now requires authentication for the full, level2 and level3 channels. Our original assumption that we could access the full market data stream anonymously was incorrect.

Connection health ≠ Subscription health ≠ Data health.

Eventually, MarketPulse should monitor all three independently. This is exactly the kind of engineering detail that makes the project more than a straightforward Kafka data engineering tutorial.

## Next Steps

- Profile incoming market data.
- Measure actual event throughput.
- Analyze event types and schemas.
- Configure the Kafka development environment.