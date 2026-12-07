# Pintle correctness

This is the entry point for what Pintle guarantees, what it does not, and how
each claim is known. A property is only as strong as the evidence listed for it.
The phase-by-phase records it summarizes are listed under
[evidence archive](#evidence-archive).

Property IDs are permanent. The P6 model checker and the P8 conformance suite
cite them, so retire an ID rather than reuse it.

## Evidence labels

| Label | Meaning |
| --- | --- |
| **Model** | A bounded native Rust exploration checks one authority's transitions against an independent model, for every event sequence up to a fixed depth. No concurrent clients or network. |
| **Multi-actor** | Checked by the P6 Stateright model: one to four clients, an unordered network that drops and duplicates, clock advances and a regression, all around the unchanged core. Exhaustive within the bounds in [P6 model checking](#p6-model-checking), not beyond them. |
| **Local** | Exercised against the compiled Wasm Worker on local workerd and SQLite, including controlled interleavings, injected faults and process restarts. |
| **Staging** | Observed on Cloudflare staging in a bounded scenario. One origin and small load. Not general hosted availability. |
| **Unverified** | Intended but not established by any test, or depends on a platform behavior Pintle has not tested. |

Every guarantee assumes one continuous authority history per resource: no
snapshot restore, migration or manual edit of authority storage. See
[recovery policy](recovery-policy.md).

"Local" evidence comes from the Cloudflare Worker unless a row says otherwise.
The native server ([ADR-025](adr/ADR-025-native-server-timers.md)) runs the same
core and passes the protocol, lease, session, security, SDK and singleflight
suites, and all 23 instrumented fault-injection suites against its `test-hooks`
build, as listed there. It is a development and test backend, not a deployment
target, so its results add a second implementation of the same evidence rather
than a new evidence label.

## Summary by primitive

### Locks

**You can rely on:** at most one unexpired lease per lock (L1), fencing tokens
that strictly increase across grants and never reset (F1, F2), and only the
current holder renewing or releasing (L2). Every change commits completely or
not at all (A1) and is durable before you are told it succeeded (A2).

**You must:** send the fencing token with every protected write, and have the
destination reject lower tokens atomically with the write (N1). Stop protected
work when the SDK reports ownership as uncertain. Keep using the same prepared
request when you retry.

**What can still go wrong:** a paused worker can act after its lease expired,
and only destination fencing stops it (N1). Effects outside Pintle are not
exactly-once (N2). Durability across Cloudflare failover is untested (A3).

### Retries and recovery

**You can rely on:** retrying the same prepared attempt never creates a second
grant (R1), and reusing it with different parameters is refused (R2). After a
timeout or lost reply you can learn what happened by status or by resending, as
long as the attempt is inside its recovery window (R3). An attempt you
acknowledged never runs again (SE1). An acknowledgement cannot cover a wait that
was still pending, and never releases a lock (SE2). The owner can always release,
because capacity is reserved for it (SE3).

**You must:** acknowledge only outcomes you have received and handled, keep
prepared requests unchanged, and finish recovery before the session expires.

**What can still go wrong:** "not found" from a status query does not prove the
request will never commit (N3). Recovery history is bounded (N4). The reserved
capacity is one session slot per resource: if your client loses track of every
session it opened while all 16 slots are taken, it cannot release until the lease
expires.

### Waiting

**You can rely on:** a waiter is not missed because of a concurrent change (W1),
waiters are served first in, first out, and `TryAcquire` cannot jump the queue
(W2). Cancelling either stops the grant or returns the grant that already
happened, never releasing it (W3). A wait survives your connection dropping (W4),
and pending waits are eventually granted, cancelled or expired without further
requests (W5).

**You must:** if cancellation returns a grant, release it. Resume a dropped wait
with the same attempt instead of starting a new one.

**What can still go wrong:** W5 has no time bound. At most 16 waiters can queue
per resource.

### Semaphores

**You can rely on:** at most `capacity` unexpired permits, one holder per slot
(SM1), a capacity fixed by the first grant (SM2), and fencing tokens that are
unique per resource and increase per slot (F3).

**You must:** fence per slot at the destination. A newer token in one slot does
not invalidate other slots. Use the same capacity everywhere.

**What can still go wrong:** semaphores have no hosted (staging) evidence yet
(SM3).

### Singleflight (experimental)

**You can rely on:** one producer per generation (SF1), a first outcome that
cannot be replaced (SF2), and a stalled producer that cannot complete a later
generation (SF3).

**You must:** include every input that changes the answer in the key, publish to
your cache before reporting completion, and recheck the cache after an expiry.
Use create-if-absent or generation checks so a late producer cannot overwrite
newer data.

**What can still go wrong:** a producer that pauses past its 30-second deadline
can still be computing when the next generation starts. Results above 4,096 bytes
are not shared inline.

### Clock and isolation

**You can rely on:** time going backwards fails closed and never revives an
expired lease (C1). Tenants and namespaces never share state (T1), credentials
reach only their own namespaces and subjects (T2), and bad authentication
configuration fails closed (T3). Every limit fails with an explicit code (B1).

**What can still go wrong:** Pintle claims no bound on clock accuracy (C2). The
single-authority guarantee rests on Cloudflare's Durable Object behavior (B2),
and on the native server's state-directory lock.

## Evidence archive

These records hold the detailed commands, measurements and history behind the
properties. They are kept for traceability; this document is the summary.

| Record | Covers |
| --- | --- |
| [GUARANTEES.md](GUARANTEES.md) | Original invariant list (I1–I10) and phase-by-phase evidence |
| [TEST_PLAN.md](TEST_PLAN.md) | Evidence requirements and the downstream PostgreSQL fencing test |
| [spike-results.md](spike-results.md), [p0b-results.md](p0b-results.md) | Atomic SQLite transactions, exact counters, Connect on Workers |
| [p1-results.md](p1-results.md), [p11-results.md](p11-results.md), [p2-results.md](p2-results.md) | Leases, recovery sessions, server-owned waiting |
| [hardening-results.md](hardening-results.md), [test-consolidation-results.md](test-consolidation-results.md), [upstream-test-review.md](upstream-test-review.md) | Controlled interleavings, fault injection, test consolidation |
| [p3-results.md](p3-results.md), [with-lease-results.md](with-lease-results.md), [sdk-review-results.md](sdk-review-results.md) | Hardening, managed leases, SDK review |
| [p4-semaphore-results.md](p4-semaphore-results.md), [singleflight-staging-results.md](singleflight-staging-results.md) | Semaphores and singleflight |
| [staging-results.md](staging-results.md), [staging-lifecycle-results.md](staging-lifecycle-results.md), [staging-capacity-results.md](staging-capacity-results.md), [staging-preparation-results.md](staging-preparation-results.md) | Cloudflare staging evidence |
| [security-review.md](security-review.md), [security-pass-results.md](security-pass-results.md) | Local security reviews |
| [adapter-refactor-results.md](adapter-refactor-results.md), [just-migration-results.md](just-migration-results.md), [local-test-permissions.md](local-test-permissions.md) | Tooling and refactoring records |

## Locks

| ID | Property | Evidence | Was |
| --- | --- | --- | --- |
| **L1** | At most one unexpired lease exists per lock at any authority time. | Multi-actor ([P6](#p6-model-checking)); Model ([lease](../crates/core/tests/lease.rs), [waiting](../crates/core/tests/waiting.rs)); Local (`TestMutexSchedules`, `TestLeaseDeterministic`, `TestLeaseSDK`, `TestProtocol`); Staging (concurrent acquisitions, [results](staging-results.md)) | I1 |
| **L2** | Only the current holder can renew or release: the request must come from the same authenticated subject and carry the lease capability, compared in constant time. A former holder cannot affect a successor. | Multi-actor ([P6](#p6-model-checking)); Model; Local (`TestLeaseSDK`, `TestLeaseDeterministic`); Staging (stale owner) | I4 |
| **L3** | A lease is expired at exactly its expiry time. Renewal never shortens expiry. | Model; Local (`TestLeaseDeterministic` expiry edges) | |

## Fencing

| ID | Property | Evidence | Was |
| --- | --- | --- | --- |
| **F1** | Each distinct grant on a resource receives a fencing token strictly greater than every earlier grant's. Release, expiry and authority restarts never reset it. | Multi-actor ([P6](#p6-model-checking)); Model; Local (`TestMutexStorage`, `TestLeaseDeterministic`); Staging (increasing fences across redeploy, [lifecycle](staging-lifecycle-results.md)) | I2 |
| **F2** | Tokens are exact unsigned 64-bit integers carried as canonical decimal strings, including above 2^53. Counters never wrap. Exhaustion fails with `resource_exhausted` and changes nothing. | Native unit test; Local (`TestMutexStorage` lossless counters and exhaustion) | I10 |
| **F3** | A semaphore permit's token is unique across the resource and increases within its slot. A newer token in one slot does not invalidate another slot's active permit. | Multi-actor ([P6](#p6-model-checking)) for uniqueness and per-slot increase; Model ([semaphore](../crates/core/tests/semaphore.rs)); Local (`TestP4SemaphoreSchedules`, `TestDownstreamPostgresFencing`) | |

## Atomicity and durability

| ID | Property | Evidence | Was |
| --- | --- | --- | --- |
| **A1** | Every state change commits all of its records or none: owner, fence, revision, session receipt and waiter queue. A fault after any single write leaves storage byte-for-byte unchanged. | Local (fault injection after every write position, comparing all SQLite records: `TestMutexStorage`, `TestSessionDeterministic`, `TestP2Rollback`, `TestP4SemaphoreRollback`, `TestSingleflightStorage`) | I5 |
| **A2** | A success is acknowledged only after the commit is durable in authority storage. | Local (`storage.sync` before reply; process restart after commit in `TestP2UnknownCommit`, `TestLeaseDeterministic`); Staging (state survives redeploy and idle reconstruction) | I5 |
| **A3** | Committed state survives Cloudflare replica loss or failover. | Unverified (platform behavior) | I5, I8 |

## Requests and recovery

| ID | Property | Evidence | Was |
| --- | --- | --- | --- |
| **R1** | Retrying the same prepared attempt never produces a second grant or a second fence increment. It returns the original outcome. | Multi-actor ([P6](#p6-model-checking)); Model ([session](../crates/core/tests/session.rs)); Local (`TestLeaseSDK`, `TestSessionSDK`, `TestProtocol`, `TestMutexSchedules`); Staging (duplicate winner retries) | I3 |
| **R2** | Reusing an attempt with different parameters fails with `already_exists` and changes nothing. | Multi-actor ([P6](#p6-model-checking)) (at most one parameter set takes effect); Local (`TestProtocol`, `TestSessionSDK`); Staging (payload conflict) | |
| **R3** | After a timeout or lost reply, the client can learn the outcome by status or same-attempt replay, as long as the attempt is still in its recovery window. | Local (`TestLeaseDeterministic`, `TestP2UnknownCommit`, `TestProtocol`); Staging (committed reply discarded, delayed renewal reply, [capacity](staging-capacity-results.md)) | I7 |
| **R4** | Every lease request carries a session attempt. A request without one is `invalid_argument` and executes nothing. | Local (`TestProtocol`, `TestLeaseSDK`) | |

## Sessions

| ID | Property | Evidence | Was |
| --- | --- | --- | --- |
| **SE1** | An attempt that was acknowledged, or whose session expired, never executes again. It fails explicitly. | Multi-actor ([P6](#p6-model-checking)), for acknowledged attempts and, through the [session expiry abstraction](#session-capacity-and-expiry), for attempts arriving after their session expired; Model; Local (`TestSessionDeterministic`, `TestSessionSDK`) | |
| **SE2** | Acknowledgement cannot skip an unexecuted sequence, or one whose wait was still pending when the acknowledgement arrived, and never releases ownership. An acknowledgement refused this way still lets the queue progress, and the waiter recovers any resulting grant. | Multi-actor ([P6](#p6-model-checking)); Model; Local (`TestSessionDeterministic`); deterministic regression for [P6-1](#p6-1-an-acknowledgement-racing-a-queue-grant-discarded-the-grant-fixed) | |
| **SE3** | Session capacity always leaves room for the current owner to release. One of 16 session slots and the last of 32 window positions are reserved for that. | Multi-actor ([P6](#session-capacity-and-expiry)), judged per subject; Model; Local (`TestSessionDeterministic`); Staging (session limit and release reservation) | I10 |

## Waiting

| ID | Property | Evidence | Was |
| --- | --- | --- | --- |
| **W1** | No lost wake-up: a waiter registered against a state that changes concurrently is still considered for the next grant. | Multi-actor ([P6](#p6-model-checking)): no transaction ends with an eligible waiter on a free slot, and while one exists the adapter's alarm is due; Model ([waiting](../crates/core/tests/waiting.rs)); Local (`TestP2Deterministic`, `TestMutexSchedules`) | I6 |
| **W2** | Waiters are granted in FIFO order, and `TryAcquire` cannot take a slot ahead of an eligible waiter. | Multi-actor ([P6](#p6-model-checking)), two waiters on a lock and on a capacity-2 semaphore; Model (two-waiter); Local (`TestP2Deterministic`, `TestP4SemaphoreSchedules`) | |
| **W3** | Cancellation and grant are atomic with respect to each other. Cancelling either prevents the grant or returns the grant that already committed. It never releases a grant. | Multi-actor ([P6](#p6-model-checking)); Model; Local (`TestP2Deterministic`, `TestP2WithLeaseQueuedHandoffAndCancellation`); Staging (pending cancellation) | |
| **W4** | A pending wait survives the client disconnecting. Resuming the same attempt continues the same intent rather than queueing again. | Local (`TestP2DuplicateAndDisconnect`, `TestP2SDKResumesSameIntent`, `TestP2TwoProcesses`); Staging (disconnect after admission) | |
| **W5** | Every pending waiter is eventually granted, cancelled or expired, without further client requests. | Multi-actor ([P6](#p6-model-checking)): alarms alone resolve everything due within the horizon; Local (real alarms in `TestP2Alarm`); Staging (alarm-only handoff, observed). No time bound is claimed: Unverified as a bounded guarantee. | I6 |

## Semaphores

| ID | Property | Evidence | Was |
| --- | --- | --- | --- |
| **SM1** | At most `capacity` unexpired permits exist, with at most one holder per slot. | Multi-actor ([P6](#p6-model-checking)); Model (exhaustive admission and time); Local (`TestP4SemaphoreSchedules`, `TestP4SemaphoreAlarmAndPrecision`) | |
| **SM2** | The first successful grant fixes capacity. Later acquisitions with a different capacity fail and change nothing. | Model; Local (`TestP4SemaphoreSchedules`) | |
| **SM3** | L2, L3, F1, A1, R1–R4, SE1–SE3 and W1–W5 hold for semaphores as for locks. | Local only. **No hosted semaphore test exists:** Staging evidence for locks does not transfer. | |

## Singleflight (experimental, opt-in)

| ID | Property | Evidence | Was |
| --- | --- | --- | --- |
| **SF1** | Each generation has at most one producer, and only the producer can complete it. | Multi-actor ([P6](#singleflight-model)); Native tests ([singleflight](../crates/core/tests/singleflight.rs)); Local (`TestSingleflightRecovery`); Staging ([results](singleflight-staging-results.md)) | |
| **SF2** | The first terminal outcome of a generation is final. Retrying completion cannot replace it, and every uncancelled participant can read it until 60 seconds after completion. | Multi-actor ([P6](#singleflight-model)); Native; Local (`TestSingleflightRecovery`, `TestSingleflightStorage`); Staging (lost producer reply, late cancellation) | |
| **SF3** | A producer that does not complete within 30 seconds cannot complete a later generation. Waiters receive `LeaderExpired` at the deadline. | Multi-actor ([P6](#singleflight-model)); Native; Local (`TestSingleflightCacheFillProcesses`); Staging (producer killed before and after publication) | |

## Clock

| ID | Property | Evidence | Was |
| --- | --- | --- | --- |
| **C1** | Authority time below the stored high-water mark fails closed with `unavailable` and changes nothing. It never resurrects an expired lease. | Multi-actor ([P6](#p6-model-checking)), for requests and alarms; Model ([lease](../crates/core/tests/lease.rs), [session](../crates/core/tests/session.rs), [waiting](../crates/core/tests/waiting.rs)); native singleflight unit test; Local (`TestLeaseDeterministic` clock regression across restart) | |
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

## P6 model checking

[`crates/model`](../crates/model/src/lib.rs) checks the request path with
[Stateright](https://crates.io/crates/stateright) 0.31.0. The authority is the
unchanged `pintle-core`: each delivered request runs
`waiting::apply_with_tokens` on a copy of the resource's records, committed on
success and discarded on error, as the adapter's `transactionSync` does. Alarms
run `waiting::drive_with_tokens` whenever `waiting::next_wakeup`, the adapter's
scheduler, says one is due. Properties are judged from records parsed before and
after each transaction and from what clients receive, not from the core's own
replay flags.

Around the core the model has clients that prepare each attempt once and resend
it unchanged, an unordered network that can drop any message and duplicate a
request, and a platform clock that advances in 100 ms steps and can regress
once. A duplicated request delivered late stands for a timeout or crash
followed by a retry of the same attempt. Search is breadth first and exhaustive
within these bounds:

| Run | Clients and program | Faults | Horizon | States | Time |
| --- | --- | --- | --- | --- | --- |
| Lock | 2: TryAcquire, Release; one conflicting resend | 1 drop, 1 duplicate, 1 regression | 200 ms, TTL 100 ms | 761,115 | ~6 s |
| Lock, acknowledging | 2: TryAcquire, Release, acknowledge | 1 drop, 1 duplicate | 200 ms | 990,229 | ~8 s |
| Wait | holder and server-owned waiter; one cancellation | 1 drop, 1 duplicate, 1 regression | 300 ms, wait 300 ms | 868,821 | ~6 s |
| Wait, acknowledging | waiter acknowledges its pending wait early | 1 drop, 1 duplicate | 300 ms | 509,071 | ~4 s |
| Semaphore | 3 sharing capacity 2: AcquirePermit, Release | 1 drop, 1 regression | 200 ms | 471,372 | ~5 s |
| Renewing lock | 2: TryAcquire, Renew, Release | 1 drop, 1 duplicate | 200 ms | 45,567 | <1 s |
| Queue | holder TryAcquire, Release, then TryAcquire again; 2 server-owned waiters | 1 drop, 1 duplicate | 200 ms | 333,687 | ~4 s |
| Semaphore queue | capacity 2: 2 holders, 2 server-owned waiters | 1 drop | 200 ms | 516,668 | ~8 s |
| Sessions | 2 open sessions in the run, TryAcquire, Release; 13 idle sessions already open; owner reopens once | 1 jump to session expiry | 200 ms, then the jump | 418,612 | ~4 s |
| Window | 1: TryAcquire at position 31, Renew refused at 32, Release at 32 | 1 drop, 1 duplicate, 1 regression | 200 ms | 3,324 | <1 s |
| Singleflight | 2 callers: generation, join, complete or observe; one cancellation | 1 drop | 100 s in 10 s steps | 809,891 | ~2 s |
| Singleflight, replaying | 2 callers; a waiter tries to complete | 1 duplicate (join, complete or cancel) | 40 s | 249,966 | <1 s |

`./bin/just test-model` runs these, plus the checks below, in about 55 seconds
(about 70 seconds with compilation), and is part of `./bin/just test`.
`./bin/just test-model-deep` combines the fault budgets; see
[nightly runs](#nightly-runs).

**W2** is judged against registration order, not the core's queue tickets: the
model records the order in which waits first become pending, and a grant that
passes an earlier registered waiter still eligible after the transaction is a
violation. A grant that never waited (TryAcquire) ranks behind every waiter.

**Checks are not vacuous.** Each run must also reach named situations: a
handoff to a second client, a replayed reply, a conflicting resend, a rejected
clock regression, an acknowledged attempt replayed and refused, an early
acknowledgement refused and one accepted, a cancellation before and after the
grant, an alarm-driven grant, an expired wait, a full semaphore, a second
waiter granted after the first, a TryAcquire refused behind the queue, an Open
refused for capacity, an owner opening the reserved slot, a request refused for
an expired session, an alarm cleaning sessions, a Renew refused at the last
window position and a Release accepted there. And each property has a
deliberately broken variant, outside the core, that the checker must catch:

| Property | Broken variant | Counterexample |
| --- | --- | --- |
| L1 | One node's clock runs 300 ms fast | 7 steps |
| L2 | The adapter clears any owner after a Release | 10 steps |
| F1 | Owner and fence restored from an empty snapshot after a release | 7 steps |
| R1 | Session receipts are not persisted | 7 steps (10 with one client) |
| R2 | The SDK sends a retry as a new attempt | 6 steps |
| SE1 | An acknowledgement reports success but its write is lost | 11 steps |
| SE2 | The adapter releases ownership on acknowledgement | 7 steps |
| C1 | The adapter raises regressed time to the stored mark | 6 steps |
| W3 | The adapter drops the cancel flag | 7 steps |
| W1, W5 | Alarms scheduled from session expiry only | 7 and 11 steps |
| SM1, F3 | A client routed to a second authority for the same semaphore | 7 steps |
| W2 | The adapter runs TryAcquire without driving the queue (lock; semaphore) | 10 steps each |
| W2 | An operator tool swaps the first two waiters' queue tickets | 10 steps |
| SE3 | The adapter records each outcome again at the next sequence | 13 steps |
| SF1 | The adapter starts singleflight from an empty snapshot | 10 steps |
| SF2 | A completion's write is lost after its reply was sent | 18 steps |
| SF3 | The adapter judges completions at the producer's send time | 11 steps |

**Not covered.** One resource and one authority (except the split-brain
variant). The adapter's eight-second unary hold is modelled as an immediate
Pending reply followed by a resend of the same attempt. Lease and flight
capabilities are derived from stored state rather than random. The bounded
sessions run loses no messages; its lossy variant runs nightly. Queue runs have
two waiters, not the 16 the core allows. Session expiry is covered only through
the jump described below.

### Session capacity and expiry

The five-minute session idle time is far beyond 100 ms steps, so the sessions run
uses an abstract clock event, a **jump**: once per run, time moves straight to
the earliest session expiry still ahead, and afterwards one more 100 ms step is
allowed. Expiry is exact at the jump: a session whose recorded expiry equals the
new time is expired. What the jump covers: requests delivered after a session
expired (they must fail with `SessionExpired`, SE1), alarm cleanup of expired
sessions, and clients opening fresh sessions afterwards. What it does not cover:
requests at times between the last ordinary step and the expiry, the ten-minute
cap on the oldest retained outcome, and a lease still active when its session
expires. The run cannot reach the last one: leases last at most 60 seconds and
every grant refreshes the session's idle time.

Capacity starts with 13 idle sessions of another subject, so the two clients'
Opens reach the 15-session limit for non-owners. SE3 is checked two ways. Any
Open admitted into the last free slot must come from a current owner. And while
a client holds an unexpired lease, a probe runs the real core on a copy of the
store: a Release at the lowest unused window position of any live session of the
owner's subject, or failing that, a Release from a newly opened session, must
succeed. The probe judges time as the authority does, the later of the platform
clock and the stored high-water mark. Capacity is judged per subject: an owner
whose client has lost track of every session its subject holds, with all 16
slots taken, cannot release until its lease expires. The core reserves one slot,
not one per lost session. The model found exactly that state before the probe was
made per subject, and it is a limit of the client, bounded by the lease TTL.

The window run pre-fills alice's session with 30 contended outcomes through the
real core, so her grant takes position 31, a Renew at 32 is refused because the
last position is reserved for Release, and her Release at 32 succeeds.

### Singleflight model

[`flight.rs`](../crates/model/src/flight.rs) drives the real
`singleflight::durable::Authority` the way the gateway does: restore the stored
snapshot (empty on first use), apply one action, persist after every call
including rejections. Callers follow the Go `CacheFill` helper: read the open
generation, join it with a prepared request, then the producer completes with
its own value while waiters observe until the flight finishes. A producer can
pause for any number of steps before completing, which also covers a producer
that never returns. Time moves in 10-second steps, so the 30-second fill deadline
and 60-second recovery window fall on step boundaries; completions just before a
deadline at a finer grain are not explored.

Checks: one producer per generation and each admission deduplicated, and a
waiter's completion refused (SF1); one terminal outcome per generation in storage
and in every reply, no Pending after an outcome, and a participant's ticket still
readable until 60 seconds after the flight finished (SF2); a generation past its
deadline records `LeaderExpired` whatever the transaction, so a late completion
cannot take effect, and no generation changes another's outcome (SF3). The runs
reach a waiter receiving the value, a waiter seeing `LeaderExpired`, a late
completion refused, a second generation, a replayed join, a refused waiter
completion, an expired recovery window and a cancellation.

### P6-1: an acknowledgement racing a queue grant discarded the grant (fixed)

`waiting::apply_with_tokens` drives the queue before it applies an
acknowledgement. When a waiter acknowledged its still-pending attempt at the
moment the holder's lease expired, one transaction granted that waiter the lock
and then trimmed the grant from its session. The client never received the
grant, every later status query returned `Acknowledged`, and the lock stayed held
until the lease expired. There was no double grant and fences stayed monotonic.
Only a client that acknowledges an outcome it has not consumed, which the SDK
contract forbids, could reach it.

**Fix, 2026-12-06.** Before driving the queue, the core checks whether the
acknowledgement (explicit, or piggybacked on another attempt) covers a wait that
is still pending. If so, it still drives the queue, then refuses the
acknowledgement with `invalid_argument`. The waiter recovers any grant made in
that transaction by status or by resending its attempt.
[`findings.rs`](../crates/model/tests/findings.rs) checks this
deterministically. The model now treats an acknowledgement covering an entry
that was pending when it arrived as an SE2 violation: with the fix disabled it
finds one in 16 steps. The bounded runs and the nightly wait run (24,595,758
states, 5.6 minutes) pass with the fix.

### Nightly runs

`./bin/just test-model-deep` enables the faults that the bounded runs split
apart. These runs search depth first, which visits the same states as breadth
first but keeps only the current path and state fingerprints in memory.
Breadth-first nightly runs peaked near 11 GB, and the first nightly workflow run
on GitHub's 16 GB Linux runner lost its runner after 53 minutes. On the current
model, both searches find identical unique state counts for every bounded run,
and for the deep sessions run. Counterexamples from these runs need not be
shortest. Measured 2026-12-07 on an 18 GB laptop; every run below is exhaustive
and found no violation. The [nightly workflow](../.github/workflows/nightly-model.yml)
runs them daily; its first depth-first run on GitHub passed on 2026-12-07 in
64 minutes, within its 120-minute limit.

| Run | Adds to the bounded run | States | Time | Peak memory |
| --- | --- | --- | --- | --- |
| Lock | duplicate, acknowledgements, early acknowledgement | 22,518,558 | 3.4 min | 1.9 GB |
| Renewing lock | Renew before Release, TTL 200 ms, 300 ms horizon | 5,690,812 | 56 s | 0.4 GB |
| Wait | early acknowledgement with cancellation and regression | 25,090,989 | 3.2 min | 1.0 GB |
| Semaphore | duplicate | 10,025,799 | 2.2 min | 0.8 GB |
| Queue | waiter cancellation | 5,989,481 | 1.5 min | 0.6 GB |
| Semaphore queue | waiter cancellation | 8,319,640 | 2.5 min | 0.6 GB |
| Sessions | a lost message | 1,043,933 | 11 s | 0.1 GB |
| Singleflight | duplicate (join, complete or cancel) | 12,001,590 | 22 s | 0.3 GB |

Some combinations stayed out of the nightly set because they did not finish in
5 to 10 minutes here: a clock regression in the queue run, duplicates in the
semaphore queue run, and the waiter completion together with the other
singleflight faults (the bounded replaying run covers it). No queue run includes
a clock regression; C1 is checked in the lock, wait, semaphore and window runs.

A lock run with every fault at once (duplicate, acknowledgements, early
acknowledgement and clock regression) did not finish: it stopped at a
300-million-state cap after 98 minutes, having explored 75,258,452 states to
depth 23 without a violation. That partial run is not exhaustive and is not
counted as evidence.
