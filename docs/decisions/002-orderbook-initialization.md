---
layout: page
title: "MP-ADR-002 — Order Book Initialization and Snapshot Replacement"
permalink: /decisions/002-orderbook-initialization/
---

**Date:** 2026-12-11 (local journal date)  
**Status:** Provisionally accepted; protocol validation pending.

## Context

Experiment F received 23 snapshots for 20 products. FIL, UNI and XRP each received two within the first second, with no intervening product updates. Price-level overlap was 99.9155%, 99.6517% and 100% respectively. XRP had identical state but distinct metadata; FIL and UNI changed state. This supports repeated complete snapshots rather than disjoint segmentation. Internal cause is unknown.

## Decision

Preserve raw envelopes; treat validated complete snapshots as authoritative replacements, including repeated initialization snapshots. Apply absolute incremental quantities, deleting zero quantities. Maintain per-product ordered state and validity metadata. Reject/quarantine stale state according to validated source sequencing. Buffer pre-initialization updates only within bounded, protocol-compatible rules or recover. Do not count snapshots as new market activity or impose an arbitrary one-second delay. Publish metrics only from valid state.

## Alternatives

Appending snapshots leaves stale levels; merging presumed segments risks incorrect state without a segmentation contract; dropping identical-content messages at ingestion loses provenance. Unconditional replacement without ordering checks can roll back state. These alternatives are rejected for the proposed consumer.

## Consequences and verification

Support large records, repeated initialization and recovery. Separate cumulative snapshot entries from actual state cardinality. Test first snapshot, replacement with removed levels, identical current snapshot, stale snapshot, absolute update, zero removal, pre-initialization updates, reconnect and confirmed gaps. Validate sequence scope and snapshot completeness against source documentation before production use. Use deterministic replay and independent expected-state assertions. MP-002 empirical investigation complete; implementation and protocol validation pending.
