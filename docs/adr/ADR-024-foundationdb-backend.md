# ADR-024: FoundationDB backend for the native server

**Status: PROPOSED, 2026-12-06.** Nothing here is implemented or verified. Each
hypothesis lists the smallest test that would confirm or refute it. Do not treat
any of it as a guarantee until that test passes. Planned as
[P9](../IMPLEMENTATION_PLAN.md#p9--foundationdb-backend).

## Context

The Rust core is portable, but its only deployment is Cloudflare Workers with
Durable Objects. A Durable Object runs one resource's requests one at a time,
holds its state in local SQLite and schedules expiry with alarms. A second
backend must provide the same per-resource atomicity, ambiguous-commit handling,
wake-ups and expiry without those platform features. It is the real test of the
storage boundary that [ADR-004](ADR-004-transaction-boundary-candidate.md) left
provisional.

FoundationDB is the first candidate because its documented model matches
Pintle's assumptions: strictly serializable multi-key transactions, an explicit
ambiguous-commit error, and watches for change notification. Its client is a
native C library, so this backend requires the native server from P7. It cannot
run inside a Worker.

## Hypotheses

**H1. Whole-range read keeps the core synchronous.** Each request runs as one
FDB transaction. It reads every key under the resource's prefix, runs the
existing synchronous `Transaction` transition against that in-memory copy, then
writes the buffered changes back. Because the whole range is in the read set,
any concurrent change to the resource makes one transaction conflict and retry.
Resource state is bounded by the existing byte budgets, so the range stays small.
*Test:* two native server processes race conflicting acquisitions on one
resource many times. Assert at most one grant per availability interval and
strictly increasing fences.

**H2. Retries inside a transaction are safe.** FDB reruns the transaction body
after a conflict. The body generates a fresh lease capability on each run, but
only the committed run's result is returned. *Test:* inject conflicts so the body
runs several times. Assert that the returned capability is the persisted one.

**H3. Ambiguous commits become replays.** On `commit_unknown_result`, the server
retries the same session attempt. Request deduplication turns the retry into a
replay of the committed result, never a second grant. *Test:* inject the error
both after and before a real commit. Assert replay and fresh grant respectively,
with exactly one fence increment.

**H4. Watches drive server-owned waiting.** A pending `Acquire` watches the
resource's revision key and re-runs the grant transition when it changes. Watches
are hints only, never proof of ownership. *Test:* the existing
no-lost-wakeup and handoff scenarios from the P8 suite. Measure the
per-connection watch limit and how waiters behave when it is reached.

**H5. Expiry without alarms.** Expiry and session cleanup are checked whenever a
request touches the resource, plus a sweeper that finds due work through a
secondary index of wake-up times. Which process runs the sweeper, and how it
avoids duplicate work, is open. *Test:* expired-queue-head and idle-cleanup
scenarios with no client traffic.

**H6. Clock.** Time comes from the serving process's clock, checked against the
stored high-water mark, which fails closed on regression as today. With several
server processes, clock skew between them becomes a regression from the stored
mark's point of view. This needs analysis: a skew bound, a single designated
time source, or FDB read versions as a monotonic supplement. *Test:* two server
processes with deliberately skewed clocks.

## Known costs

- **Hot keys.** Optimistic concurrency means a heavily contended single resource
  spends throughput on conflict retries. A Durable Object serializes the same
  load in memory without conflicts. Locks are usually low-rate per key, but rate
  limiting on one hot key will be slower. Measure it and publish the numbers.
- **Operations.** Few teams run FoundationDB, which limits its value for
  self-hosting. PostgreSQL (P10) covers that case.

## Consequences if accepted

ADR-004's storage contract is either confirmed or revised from evidence: the
whole-range read plus buffered writes is a concrete candidate for the generic
boundary. The P8 backend conformance suite becomes the acceptance gate for every
backend, including Cloudflare.
