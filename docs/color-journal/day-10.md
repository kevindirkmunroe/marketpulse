---
layout: page
title: "Day 10 — Director’s Commentary"
permalink: /color-journal/day-10/
---

## Preserve the Evidence; Solve the Right Failure Problem

### Why this is the next step

The analytical pipeline is useful, but a dashboard or aggregation doesn't replace the underlying observations. I want MarketPulse to support later experiments with actual historical data without depending on a live Coinbase session, the continued availability of a Kafka record or a single analytical table. A Bronze data lake gives me a foundation for that work.

Before starting, I asked whether fault tolerance was replacing our roadmap. The important decision was to preserve the roadmap and make failure testing part of each milestone, not to postpone business-facing capabilities indefinitely while pursuing infrastructure perfection.

### Key questions and design changes

**“for coinbase exchange, type='last_match' and channel='None', is that what we want?”**

Yes, for the Bronze layer. Exchange and Advanced are different message shapes. The former uses `type`; the latter uses `channel` and nested events. Python's `None` in this inspection means the field is absent. A `last_match` is an initialization observation, not a newly executed trade for our trade-count job. Preserving the complete observation is different from deciding which events belong in a particular analytical transformation.

**“I don't understand the historical mapping function reference in this context”**

A mapper produces the stored representation. An independent verifier should not call the same mapper to manufacture its expected result. Suppose the mapper accidentally assigns every capture line number one too high. Calling it again during reconciliation would calculate the same wrong number, and the test could pass. Independently enumerating the source lines and comparing to the actual output exposes that mistake. This distinction is more valuable than simply seeing the row counts agree.

**“It looks like the duplicate is pushed to S3 in both cases, which could be optimized- imagine S3 storing the checksum of the existing record, and we compare that FIRST before uploading anything”**

This was a practical design improvement arising directly from measurement. The initial conditional-write solution was correct for the observed identical and conflicting retries, but the unchanged two-file retry took 9.360 seconds, very close to the original upload. Comparing the stored metadata first reduced that retry to 0.201 seconds. We explicitly measured zero PUT attempts and zero payload bytes submitted by the application on the new retry path.

![The observed timing comparison.]({{ '/assets/images/day-10/retry-optimization.svg' | relative_url }})

The improvement could introduce a subtle correctness problem if we eliminated the conditional create. Another writer can create the key after HEAD reports it missing. We retained the conditional PUT and added tests for the race. A metadata-first optimization is useful because it avoids work without weakening the correctness boundary. The actual network transfer volume in the original approach was not measured.

**“There are 0 consumer groups, is that correct?”**

We observed no groups listed by Kafka. That was not something to assume was normal simply because we could proceed. The broker reported seven-day retention for consumer offsets, but we did not establish the reason that previously expected group state was absent. This became a follow-up investigation, not a conclusion that the metadata had definitely expired.

**“this may be an in-the-weeds Kafka question, but if it expires records without moving the offset, won't partitions eventually run out of space as offset number grows?”**

Kafka offsets are logical positions in a particular partition, not addresses in a preallocated physical array. When old log segments are removed, their disk space becomes available, while offsets of remaining records do not change. The earliest available offset can advance to the log end even though the end retains its nonzero value. In the actual trade partition 3, both values were 18,498. The range was empty; a new message could continue from that next logical position. Large offset numbers themselves don't reserve the storage of already deleted records. Consumer offset retention is separate from retention of the message log.

![Logical positions and retention.]({{ '/assets/images/day-10/kafka-retention.svg' | relative_url }})

This is not an abstract concern for MarketPulse. When we started Kafka for the archival work, every examined normal-topic partition had an empty retained span. The historical files remained available. The archive is a separate retention domain, and it has its own experimental 30-day retention limit.

### Knowing when *not* to build an intermediate component

**“If this bounded archival implementation isn't production ready, can we skip it and return to this issue with a production-ready implementation”**

We chose to defer the proposed finite-range consumer, not abandon continuous archival. The bounded proposal would have shown that a fixed Kafka offset range could be written to S3 and that offsets should only advance after storage is verified. That is informative, but the difficult part is what happens after the first failure: how do we recover the *same range*, particularly if a consumer restarts or another member is assigned the partition? A deterministic key for a given range doesn't prevent overlaps between different ranges.

![Why changed retry boundaries can create overlapping objects.]({{ '/assets/images/day-10/bounded-archive-proposal.svg' | relative_url }})

The eventual implementation will need durable progress/range tracking, a manifest publication boundary, ownership recovery, and careful coordination between verified S3 data and Kafka offset commits. We'll test the failure windows deliberately. The proposed architecture stays light at this point; we have not selected a particular manifest store or committed to a specific runtime.

The useful principle here is to build incrementally toward the intended architecture, rather than incrementally toward an architecture we intend to discard. The Bronze schema, record mapping, bounded Parquet writing, independent verification and idempotent S3 sink are reusable. They make Day 10 complete for its agreed historical scope, without overstating what was delivered.

### Milestone reflection

- 160,517 historical records, 1,605,170 field comparisons per verification pass, no mismatches reported.
- 82.96% less storage for the selected files; the very same archive bytes were downloaded back from S3.
- Failure testing resulted in a stricter, faster uploader. The full Python test suite reached 116 passing cases.
- We learned why Kafka cannot be treated as a permanent source of historical truth, and why a successful S3 object write alone cannot guarantee continuous replay safety.
- The roadmap remains intact, with failure testing alongside the upcoming Flink recovery, historical analytics, statistical anomalies, Level 2 state and risk milestones.

*Editorial note: quoted questions are Kevin's actual questions from the Day 10 discussion; surrounding first-person commentary is a reconstructed synthesis for review before publication.*

Related: [Day 10 devlog]({{ '/devlog/2026/12/29/s3-parquet-historical-data-lake.html' | relative_url }}) · [ADR-010]({{ '/decisions/010-independent-bronze-archival/' | relative_url }})
