---
layout: page
title: "Day 06 — Director’s Commentary"
permalink: /color-journal/day-06/
---

## The Difference Between Processing Data and Making Data Useful

### The mental hurdle

I had been looking at this pipeline largely as a sequence of technologies that had to talk to each other. Seeing Flink print a count was satisfying, but it was still a transient result. ClickHouse changed the nature of the question: instead of asking whether the stream processor worked, I could ask what happened in the market and get an answer from the data already stored.

The memory discussion helped me understand the separation. A database is not a giant in-memory object. Its persistent storage is more like a library, and memory is the workbench where the database assembles the answer to a particular question. The library can be much larger than the workbench, although an expensive query can still overwhelm it. That distinction matters more to me than memorizing a recommended memory allocation.

### Key Q&A insights

**Am I only consuming match messages?**

Not quite. Kafka delivers the market-topic envelopes to Flink; the parser emits only the live match events to this particular aggregate. I need to distinguish what enters a component from what emerges from a transformation. Keeping ticker and startup messages in the raw topic does not require treating them as trades, and it preserves information that a later use case may need.

**Why not filter out heartbeats at the Kafka level?**

Because heartbeats answer a different question from trades. They tell me something about the health of ingestion rather than market activity. They already have their own topic, so the trade-count job does not have to read them. I can decide later whether retaining, consolidating or discarding them is worthwhile once I have a reason grounded in operational requirements.

**Why doesn't a database's permanent storage determine its memory allocation?**

Disk capacity determines how much data I can retain. RAM determines how much working data I can manipulate at once, along with buffering and other database work. Both constrain the system, but not in the same way. I should measure the actual workload before treating one as a fixed multiple of the other.

### The aha rule of thumb

**Build one correct, queryable path before optimizing its parts; let a real downstream question tell me which complexity is worth introducing.**

[Day 06 technical journal]({{ '/devlog/2026/12/21/analytical-storage.html' | relative_url }})
