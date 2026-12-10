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