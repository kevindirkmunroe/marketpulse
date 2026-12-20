## 🎬 Day 05 — The Difference Between Working Code and a Working System

Today was the first day that MarketPulse started producing information rather than simply moving it around.

There is something satisfying about watching a continuous stream of individual market events become a single piece of information. Instead of seeing an endless sequence of trades, I could see how much trading activity occurred within a particular period.

That was the objective. Getting there, however, reinforced a lesson that extends well beyond Apache Flink.

Working code and a working system are not the same thing.

## The Mental Hurdle

As a software engineer, I'm accustomed to treating successful compilation and passing unit tests as meaningful indicators of progress. They are meaningful, but in a distributed system they represent only part of the picture.

Today, I had code that compiled, tests that passed and infrastructure that reported itself as operational. Yet the application wasn't doing what I expected.

At one point, I was looking at a stream of individual trades when I should have been looking at aggregated results. The natural inclination was to assume something was wrong with my aggregation code.

But the aggregation code wasn't even being executed.

That distinction matters. I could have spent considerable time investigating window behavior, state management or Flink internals when the actual problem was somewhere between the build artifact and the running application.

Later, when the aggregate count appeared incorrect, I encountered essentially the same lesson from a different direction.

The system was producing the expected result. My method of observing it was incomplete.

In both cases, the challenge was not to write more code. It was to establish what was actually happening before deciding what needed to change.

## Questions I Asked Myself

**Why isn't a successful build enough?**

Because a build validates an artifact, not necessarily the application that is currently executing.

In a distributed environment, there are several boundaries between source code and observable behavior. Each boundary introduces another opportunity for my assumptions to become disconnected from reality.

I need to verify those boundaries rather than assume that success at one implies success at the next.

**Why didn't I immediately investigate the missing trades?**

Because I hadn't yet established that any trades were missing.

The discrepancy was real in the measurements I had collected, but that didn't mean it was real in the underlying data.

Before investigating a possible processing defect, I needed to determine whether I was comparing equivalent measurements.

The problem ultimately existed in the scope of my diagnostic query.

**Why am I comfortable stopping with such a simple implementation?**

Because simplicity is useful when it gives me a reference point.

I know that processing-time windows are not the final answer for market-data analytics. I know that checkpointing, recovery, deduplication and event-time semantics will matter.

But those capabilities will be much easier to understand when I can compare their behavior against a system whose basic functionality I have already established.

I would rather introduce complexity in response to a requirement I understand than introduce it simply because the technology supports it.

## Closing Reflection

There is a difference between learning the features of a distributed processing framework and learning how to engineer a distributed system.

The former involves understanding APIs, configuration options and execution models.

The latter involves developing confidence that the system is actually behaving the way I believe it is.

Today was much more about the latter.

MarketPulse now has its first working analytical pipeline. More importantly, I have a repeatable way to establish that it works.

**Engineering rule of the day: Verify the system before diagnosing the code.**