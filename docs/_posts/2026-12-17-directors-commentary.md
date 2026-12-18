# Director's Commentary
## Day 04 — The Difference Between Engineering and Experimenting

The mental hurdle today wasn't understanding Kafka. It was deciding when I understood enough about Kafka to move on.

There is something intellectually satisfying about investigating a component in isolation. Every measurement leads to another question. Every unexpected result suggests another experiment. Before long, I was investigating producer latency, startup behavior, queue depth, callback scheduling, and the relationship between application latency and broker round-trip time.

All legitimate engineering questions.

But I started to realize that I didn't yet have the context necessary to determine which questions actually mattered.

I was measuring the performance of a system that didn't exist yet.

The producer was functioning. The routing was functioning. The tests were passing. Yet the natural inclination was to keep investigating, as though understanding every characteristic of the producer was a prerequisite for connecting it to the next component.

At some point, the experiments themselves had become the project.

## Q: Was the earlier experimentation a waste of time?

No. It established important distinctions between enqueueing and delivery, initialization and steady-state behavior, and application-level latency and broker latency.

It also produced reusable tests and instrumentation that will become valuable later.

The problem wasn't the experimentation itself. It was the sequencing.

There is a difference between collecting information that informs an architectural decision and collecting information because another interesting question has presented itself.

## Q: What changed in the development approach?

I decided that the immediate objective should be establishing a happy-path baseline for every segment of the pipeline.

Get the data into Kafka. Get it out of Kafka through Flink. Process it. Store it. Query it. Produce something meaningful from it.

Once that exists, I can observe where the system struggles and investigate those areas with a much clearer understanding of the consequences.

A producer latency outlier might be insignificant compared to the behavior of a downstream processing window. Or it might turn out to be important. Until the downstream component exists, I don't necessarily know.

## Q: Does this mean sacrificing engineering rigor?

Quite the opposite.

The unit tests stay. The integration tests stay. The historical datasets stay. The instrumentation stays.

What changes is the decision about when to investigate something.

I want the experimentation to serve the architecture, rather than allow the architecture to become subordinate to the experimentation.

## Closing Thoughts

Today ended with two independent live market data sources feeding a shared Kafka broker.

That's the accomplishment that matters most.

MarketPulse now has a functioning ingestion layer, and I can begin building the part of the system that actually transforms raw market activity into useful information.

There will be plenty of opportunities to investigate bottlenecks, unexpected behavior, and performance limitations later.

The difference is that those investigations will take place in the context of a working system.

**Engineering rule of the day: Establish the happy path before investigating the outliers.**
