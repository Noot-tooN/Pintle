# Pintle correctness

**Status: P5 in progress. The numbered property list is the stable part.**
Later P5 work turns this into the full report: prose per primitive, links that
replace reading `GUARANTEES.md` and the `*-results.md` files, and P6 results as
they arrive. Property IDs are permanent. The P6 model checker and the P8
conformance suite cite them, so retire an ID rather than reuse it.

This document says what Pintle guarantees, what it does not, and how each claim
is known. A property is only as strong as the evidence listed for it.

## Evidence labels

| Label | Meaning |
| --- | --- |
| **Model** | A bounded native Rust exploration checks one authority's transitions against an independent model, for every event sequence up to a fixed depth. No concurrent clients or network. |
| **Multi-actor** | Checked by the P6 model of clients, a lossy network and the real core. *No property has this label yet.* |
| **Local** | Exercised against the compiled Wasm Worker on local workerd and SQLite, including controlled interleavings, injected faults and process restarts. |
| **Staging** | Observed on Cloudflare staging in a bounded scenario. One origin and small load. Not general hosted availability. |
| **Unverified** | Intended but not established by any test, or depends on a platform behavior Pintle has not tested. |

Every guarantee assumes one continuous authority history per resource: no
snapshot restore, migration or manual edit of authority storage. See
[recovery policy](recovery-policy.md).

## Locks

| ID | Property | Evidence | Was |
| --- | --- | --- | --- |
| **L1** | At most one unexpired lease exists per lock at any authority time. | Model ([lease](../crates/core/tests/lease.rs), [waiting](../crates/core/tests/waiting.rs)); Local (`TestMutexSchedules`, `TestLeaseDeterministic`, `TestLeaseSDK`, `TestProtocol`); Staging (concurrent acquisitions, [results](staging-results.md)) | I1 |
| **L2** | Only the current holder can renew or release: the request must come from the same authenticated subject and carry the lease capability, compared in constant time. A former holder cannot affect a successor. | Model; Local (`TestLeaseSDK`, `TestLeaseDeterministic`); Staging (stale owner) | I4 |
| **L3** | A lease is expired at exactly its expiry time. Renewal never shortens expiry. | Model; Local (`TestLeaseDeterministic` expiry edges) | |

## Fencing

| ID | Property | Evidence | Was |
| --- | --- | --- | --- |
| **F1** | Each distinct grant on a resource receives a fencing token strictly greater than every earlier grant's. Release, expiry and authority restarts never reset it. | Model; Local (`TestMutexStorage`, `TestLeaseDeterministic`); Staging (increasing fences across redeploy, [lifecycle](staging-lifecycle-results.md)) | I2 |
| **F2** | Tokens are exact unsigned 64-bit integers carried as canonical decimal strings, including above 2^53. Counters never wrap. Exhaustion fails with `resource_exhausted` and changes nothing. | Native unit test; Local (`TestMutexStorage` lossless counters and exhaustion) | I10 |
| **F3** | A semaphore permit's token is unique across the resource and increases within its slot. A newer token in one slot does not invalidate another slot's active permit. | Model ([semaphore](../crates/core/tests/semaphore.rs)); Local (`TestP4SemaphoreSchedules`, `TestDownstreamPostgresFencing`) | |

## Atomicity and durability

| ID | Property | Evidence | Was |
| --- | --- | --- | --- |
| **A1** | Every state change commits all of its records or none: owner, fence, revision, session receipt and waiter queue. A fault after any single write leaves storage byte-for-byte unchanged. | Local (fault injection after every write position, comparing all SQLite records: `TestMutexStorage`, `TestSessionDeterministic`, `TestP2Rollback`, `TestP4SemaphoreRollback`, `TestSingleflightStorage`) | I5 |
| **A2** | A success is acknowledged only after the commit is durable in authority storage. | Local (`storage.sync` before reply; process restart after commit in `TestP2UnknownCommit`, `TestLeaseDeterministic`); Staging (state survives redeploy and idle reconstruction) | I5 |
| **A3** | Committed state survives Cloudflare replica loss or failover. | Unverified (platform behavior) | I5, I8 |

## Requests and recovery

| ID | Property | Evidence | Was |
| --- | --- | --- | --- |
| **R1** | Retrying the same prepared attempt never produces a second grant or a second fence increment. It returns the original outcome. | Model ([session](../crates/core/tests/session.rs)); Local (`TestLeaseSDK`, `TestSessionSDK`, `TestProtocol`, `TestMutexSchedules`); Staging (duplicate winner retries) | I3 |
| **R2** | Reusing an attempt with different parameters fails with `already_exists` and changes nothing. | Local (`TestProtocol`, `TestSessionSDK`); Staging (payload conflict) | |
| **R3** | After a timeout or lost reply, the client can learn the outcome by status or same-attempt replay, as long as the attempt is still in its recovery window. | Local (`TestLeaseDeterministic`, `TestP2UnknownCommit`, `TestProtocol`); Staging (committed reply discarded, delayed renewal reply, [capacity](staging-capacity-results.md)) | I7 |
| **R4** | Every lease request carries a session attempt. A request without one is `invalid_argument` and executes nothing. | Local (`TestProtocol`, `TestLeaseSDK`) | |

## Sessions

| ID | Property | Evidence | Was |
| --- | --- | --- | --- |
| **SE1** | An attempt that was acknowledged, or whose session expired, never executes again. It fails explicitly. | Model; Local (`TestSessionDeterministic`, `TestSessionSDK`) | |
| **SE2** | Acknowledgement cannot skip an unexecuted or still-pending sequence, and never releases ownership. | Model; Local (`TestSessionDeterministic`) | |
| **SE3** | Session capacity always leaves room for the current owner to release. One of 16 session slots and the last of 32 window positions are reserved for that. | Model; Local (`TestSessionDeterministic`); Staging (session limit and release reservation) | I10 |

## Waiting

| ID | Property | Evidence | Was |
| --- | --- | --- | --- |
| **W1** | No lost wake-up: a waiter registered against a state that changes concurrently is still considered for the next grant. | Model ([waiting](../crates/core/tests/waiting.rs)); Local (`TestP2Deterministic`, `TestMutexSchedules`) | I6 |
| **W2** | Waiters are granted in FIFO order, and `TryAcquire` cannot take a slot ahead of an eligible waiter. | Model (two-waiter); Local (`TestP2Deterministic`, `TestP4SemaphoreSchedules`) | |
| **W3** | Cancellation and grant are atomic with respect to each other. Cancelling either prevents the grant or returns the grant that already committed. It never releases a grant. | Model; Local (`TestP2Deterministic`, `TestP2WithLeaseQueuedHandoffAndCancellation`); Staging (pending cancellation) | |
| **W4** | A pending wait survives the client disconnecting. Resuming the same attempt continues the same intent rather than queueing again. | Local (`TestP2DuplicateAndDisconnect`, `TestP2SDKResumesSameIntent`, `TestP2TwoProcesses`); Staging (disconnect after admission) | |
| **W5** | Every pending waiter is eventually granted, cancelled or expired, without further client requests. | Local (real alarms in `TestP2Alarm`); Staging (alarm-only handoff, observed). No time bound is claimed: Unverified as a bounded guarantee. | I6 |

## Semaphores

| ID | Property | Evidence | Was |
| --- | --- | --- | --- |
| **SM1** | At most `capacity` unexpired permits exist, with at most one holder per slot. | Model (exhaustive admission and time); Local (`TestP4SemaphoreSchedules`, `TestP4SemaphoreAlarmAndPrecision`) | |
| **SM2** | The first successful grant fixes capacity. Later acquisitions with a different capacity fail and change nothing. | Model; Local (`TestP4SemaphoreSchedules`) | |
| **SM3** | L2, L3, F1, A1, R1–R4, SE1–SE3 and W1–W5 hold for semaphores as for locks. | Local only. **No hosted semaphore test exists:** Staging evidence for locks does not transfer. | |

## Singleflight (experimental, opt-in)

| ID | Property | Evidence | Was |
| --- | --- | --- | --- |
| **SF1** | Each generation has at most one producer, and only the producer can complete it. | Native tests ([singleflight](../crates/core/tests/singleflight.rs)); Local (`TestSingleflightRecovery`); Staging ([results](singleflight-staging-results.md)) | |
| **SF2** | The first terminal outcome of a generation is final. Retrying completion cannot replace it, and every uncancelled participant can read it until 60 seconds after completion. | Native; Local (`TestSingleflightRecovery`, `TestSingleflightStorage`); Staging (lost producer reply, late cancellation) | |
| **SF3** | A producer that does not complete within 30 seconds cannot complete a later generation. Waiters receive `LeaderExpired` at the deadline. | Native; Local (`TestSingleflightCacheFillProcesses`); Staging (producer killed before and after publication) | |

## Clock

| ID | Property | Evidence | Was |
| --- | --- | --- | --- |
| **C1** | Authority time below the stored high-water mark fails closed with `unavailable` and changes nothing. It never resurrects an expired lease. | Model ([lease](../crates/core/tests/lease.rs), [session](../crates/core/tests/session.rs), [waiting](../crates/core/tests/waiting.rs)); native singleflight unit test; Local (`TestLeaseDeterministic` clock regression across restart) | |
| **C2** | Authority time tracks real elapsed time within a known bound. | Unverified: Pintle uses the platform clock and claims no bound | |

## Isolation and limits

| ID | Property | Evidence | Was |
| --- | --- | --- | --- |
| **T1** | Tenants and namespaces never share an authority. Identical key strings in different tenants or namespaces are different resources, and ambiguous tuples such as `a:b`/`c` versus `a`/`b:c` do not collide. | Local (`TestProtocol`, `TestSecurityP2PrincipalBoundaries`); Staging (static credentials) | I9 |
| **T2** | A credential can only reach its own namespaces, and a subject cannot use or observe another subject's session, lease or ticket. | Local (`TestSecurityP2PrincipalBoundaries`, `TestP3StaticAuthAndTransport`, `TestP3CredentialTimeBoundaries`); Staging (rotation) | I9 |
| **T3** | Missing or invalid authentication configuration fails closed. | Local (`TestSecurityConfigurationBoundaries`, `TestP3StaticConfigurationFailsClosed`) | |
| **B1** | Every limit below is enforced and fails explicitly with a documented code, never silently. | Local (limit tests throughout); Staging (17th waiter and session rejected) | I10 |
| **B2** | A resource never has two concurrently deciding authorities. | Unverified: relies on Cloudflare's single-instance guarantee for a Durable Object | I8 |

## Non-guarantees

- **N1. A lease cannot stop a paused worker.** After expiry, a stale holder can
  still act. Only a destination that checks fencing tokens atomically can reject
  its writes ([fencing guidance](../README.md#protecting-writes-after-a-lease-expires)).
- **N2. No exactly-once external effects.** Request deduplication covers Pintle's
  own state, not HTTP calls, payments or files.
- **N3. NotFound is not proof of non-execution.** An in-flight attempt can still
  commit after a status query returns NotFound.
- **N4. Recovery is bounded.** Outcomes stay recoverable only within the session
  window and expiry limits in SE3 and the limits table.
- **N5. No atomicity across resources.** Each resource has its own authority.
- **N6. No snapshot restore or authority migration.** Restoring storage could
  reissue lower fencing tokens, so it is unsupported.
- **N7. No latency bound.** One authority per key can be far from some callers.

## Limits

| Limit | Value | Reason |
| --- | --- | --- |
| Lease TTL | 100 ms to 60 s | Bounds unrenewed ownership; long work renews. |
| Pending waiters per resource | 16 | Bounds queue storage and per-mutation work. |
| Held wait subscriptions per authority instance | 16 | Bounds open requests per instance. |
| Wait duration / unary hold | ≤ 60 s / ≤ 8 s per request | Waits resume across short unary holds. |
| Sessions per resource | 16, one reserved for the owner | Bounds recovery storage (SE3). |
| Attempts per session window | 32, last reserved for Release | Bounds retained outcomes (SE3). |
| Session idle expiry / oldest retained outcome | 5 min / 10 min | Bounds recovery history (N4). |
| Semaphore capacity | 1 to 64 | Bounds synchronous work per mutation. |
| Singleflight waiters / generations / inline result | 16 / 8 / 4,096 bytes | Prototype settings ([ADR-022](adr/ADR-022-singleflight-cache-fill.md)). |
| Singleflight fill deadline / recovery | 30 s / 60 s | Prototype settings. |
| Request body / RPC deadline | 8,192 bytes / 10 s | Gateway bounds. |
| Namespace / key / request ID / holder | 64 / 128 bytes / 128 / 64 | Identifier bounds. |

The 16-waiter limits are low for real contention. Raise or justify them before
adding primitives ([plan](IMPLEMENTATION_PLAN.md#primitive-priorities-after-p9)).

## Targets for P6

The multi-actor model should check, in order: L1, F1, R1, R2, SE1, SE2, C1 and
W3 as safety invariants, then W1 and W5 as liveness under fair scheduling, then
SM1 and F3 for semaphores, then SF1 to SF3.
