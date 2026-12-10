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

### MAVEN NOT FOUND

```bash
# brew install maven
```

### Broken git due to broken/outdated Xcode Command Line Tools
```bash
# Override to connect to different git
sudo xcode-select --switch /Library/Developer/CommandLineTools
```

### Python Connector failed:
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
evins-Macbook-Pro % sw_vers
ProductName:		macOS
ProductVersion:		26.6.2
BuildVersion:		25G83
```
### Test Coinbase Connect

```bash
sh-3.2$ /Users/kevinmunroe/DEV/marketpulse/.venv/bin/python /Users/kevinmunroe/DEV/marketpulse/ingestion/connectors/coinbase.py
Connected to Coinbase WebSocket
{'type': 'error', 'message': 'Failed to subscribe', 'reason': 'level2, level3, and full channels now require authentication. https://docs.cloud.coinbase.com/exchange/docs/websocket-auth'}
{'type': 'error', 'message': 'Failed to subscribe', 'reason': 'level2, level3, and full channels now require authentication. https://docs.cloud.coinbase.com/exchange/docs/websocket-auth'}
{'type': 'error', 'message': 'Failed to subscribe', 'reason': 'level2, level3, and full channels now require authentication. https://docs.cloud.coinbase.com/exchange/docs/websocket-auth'}
{'type': 'subscriptions', 'channels': [{'name': 'heartbeat', 'product_ids': ['BTC-USD', 'ETH-USD', 'SOL-USD'], 'account_ids': None}]}
{'type': 'heartbeat', 'last_trade_id': 862605717, 'product_id': 'ETH-USD', 'sequence': 106822487858, 'time': '2026-12-10T09:09:07.000000Z'}
{'type': 'heartbeat', 'last_trade_id': 365977525, 'product_id': 'SOL-USD', 'sequence': 34515105027, 'time': '2026-12-10T09:09:07.000000Z'}

```

## Lessons Learned

Document observations about the incoming data, event types and development environment.

## Next Steps

- Profile incoming market data.
- Measure actual event throughput.
- Analyze event types and schemas.
- Configure the Kafka development environment.