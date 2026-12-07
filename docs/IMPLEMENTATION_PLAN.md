# Implementation Plan — ordered, acceptance-driven

**Important:** `PROJECT_SPEC.md` is canonical. This plan is an implementation sequence, not a date-based promise. Record correctness evidence before extending each milestone. Development progression is separate from formal publication; the maintainer deferred publication and external security review on 2026-10-28.

## P0 — Prove Rust + DO SQLite transaction semantics (first PR)

**Scope:** minimum workspace, gateway/DO wiring, SQLite migration, exercised small state transition, deterministic concurrency test, exact fencing counter integer handling, rollback and idempotency tests. Do *not* begin a complete wait queue or full server protocol.

**Acceptance checks:**

- Rust core crate compiles and tests on native host without Cloudflare dependencies; Rust DO adapter compiles to Wasm and runs under local Wrangler.
- One atomic transition writes at least two logical records, e.g. lease+fence counter+idempotency/revision, and intentionally injected SQL failure leaves none partially updated.
- Concurrent acquisition attempts for the same resource cannot both commit success; conflicting attempt is observed, not overwritten.
- Stable repeated logical request ID produces the same grant/token (or a formally documented terminal status) despite simulated lost response.
- Fencing generation remains exact above 2^53 and after local restart.
- Document the exact `workers-rs` API path for SQLite transactions (native binding, maintained wrapper or minimal JS interop) and explain trade-offs.
- Include reproducible commands and test outputs in `docs/spike-results.md`. If a guarantee cannot be established, mark failed/open and stop progression.

## P0b — Protocol feasibility (second narrowly scoped PR)

- Define minimal `pintle.v1` Protobuf schema and Buf config, generate Rust types and Go client types.
- Test Connect unary interoperability under Cloudflare Worker Fetch and DO binding; **do not assume native connect-rust server networking works under Wasm**. If incompatible, evaluate small Connect-compliant Fetch adapter or HTTPS/ProtoJSON alternative.
- End-to-end `TryAcquire` RPC only to the extent P0 state transitions support it.
- Bound names and payloads; basic authenticated namespace isolation (real auth policy design remains open). CI compatibility check.

## P1 — Mutex state machine and nonblocking service

Local acceptance passed 2026-10-26; see [p1-results.md](p1-results.md) for tests,
bounded receipt retention, clock assumptions, and unsupported production scope.

- Pure Rust authoritative transition model; no storage imports.
- `TryAcquire`, `Renew`, `Release` implemented through atomic DO state transitions; fencing monotonic, correct owner validation, documented time/TTL approach.
- Idempotent request replay, unknown-commit handling and request-status ability or equivalent recovery path.
- Go SDK for those methods; isolated local integration tests with real clients, shutdowns, high contention and retries.
- Publish initial `GUARANTEES.md` with tested vs unsupported behaviors.

## P1.1 — Bounded recovery sessions (completed locally)

Local acceptance passed 2026-10-26. See [p11-results.md](p11-results.md) and
[ADR-009](adr/ADR-009-bounded-recovery-sessions.md).

- Portable Rust session/sequence/ACK transitions reuse the lease core atomically.
- Replace lifetime receipt exhaustion with bounded live sessions and request windows.
- Reject acknowledged/expired attempts without re-executing them; preserve fences.
- Explicit Go SDK ACK and heartbeat, generated Protobuf/Connect against Wrangler.
- Automatic transactional cleanup via actual DO alarms, including rollback/restart.
- Independent bounded model, controlled races/expiry/faults, and measured SQLite reuse.
- No automatic migration of legacy receipts; no hosted production validation.

## P2 — Server-owned blocking Acquire, not SDK spin loop

Local acceptance passed 2026-10-26; see [p2-results.md](p2-results.md) and
[ADR-010](adr/ADR-010-server-owned-bounded-acquire.md). Durable FIFO intents,
bounded unary resumption, atomic cancellation, actual alarms, two-process SDK
handoff, rollback/restart, and capacity tests are implemented. Hosted follow-ups
are recorded under P3 below; the original P2 host CPU/RSS profiling was sandbox-blocked.

- Design wait protocol for Cloudflare lifecycle: compare revision/register interest without lost wakeups, object restarts, expiry alarms, disconnects, timeouts, cancellations, response lost after grant. Decide bounded wait/resume vs streaming based on verified runtime behavior.
- Implement `Acquire` as an authoritative service operation using same grant core; no SDK watch-then-retry contention algorithm.
- Demonstrate two Go processes: B waits while A owns; A releases; B acquires once with greater fencing token.
- Tests: no lost wakeup between check and registration, waiter cancellation crossing grant, ambiguous connection loss, restart and lease expiration.
- Measure cost/compute characteristics of many idle waiters; do not hold an unbounded number of active handlers without proof.

## P3 — Harden v0.1 and prepare public OSS

Local hardening passed 2026-10-26; see [p3-results.md](p3-results.md) and
[ADR-011](adr/ADR-011-p3-local-hardening.md). Renewal/Lost SDK behavior, bounded
static auth, sanitized metrics, expanded deterministic/conformance tests, local
latency, deployment preparation and first-pass security review are complete.
Hosted follow-up, 2026-10-27: generated-client smoke, redeployment persistence,
credential rotation, alarm-only handoff and idle authority reconstruction passed
on isolated Cloudflare Free staging. See [hosted lifecycle evidence](staging-lifecycle-results.md).
The [bounded resilience/capacity pass](staging-capacity-results.md) extends this
with disconnect/recovery, maintenance response faults and small-load measurements.
The [API/Go SDK usability and packaging review](sdk-review-results.md) now supplies
canonical imports, runnable examples, preparation validation and consumer evidence.
**Formal publication is deferred.** External security review is also deferred by
the maintainer; neither blocks further development. Before an eventual publication,
revisit vulnerability-report triage, documentation, candidate validation and approval.
Use the canonical
[release checklist](release-checklist.md). Production deployment and future SaaS
launch have separate operator/service requirements; neither is approved here.

Local follow-up, 2026-10-27: [recovery policy/runbooks](recovery-policy.md) and a
[separate security-focused review](security-review.md) are documented. Two auth/fixture
configuration findings were reproduced and fixed; the full suite passes. This
same-session review does not replace independent external assessment. Subsequent
hosted rehearsals close only the explicitly measured scenarios, not general
failover guarantees. See [ADR-013](adr/ADR-013-safe-authentication-defaults.md).

The later [separate security pass](security-pass-results.md) froze findings before
remediation, fixed Client-value credential formatting and expanded principal-boundary
tests. It leaves the independent-review and vulnerability-triage gates open.

- Conformance/fault-injection suite, live Cloudflare staging checks with approval, p50/p95/p99 local and WAN measurements, hot-key behavior, operational limits, deployment documentation, basic metrics, security review, license approval.
- Open-source release must explicitly state limitations and unsupported resource-fencing semantics.

Current development increment: managed Go `WithLease` callbacks with automatic
renewal, cooperative cancellation, optional destination fencing and deterministic
tests. See [results](with-lease-results.md) and [ADR-020](adr/ADR-020-with-lease-callback.md).
Future publication preparation remains separate in the release checklist.
Public module fetch remains unverified until
publication is separately authorized. Existing hosted measurements
support only their documented scenarios; broader cost/load studies are needed
for new operating claims, not as a substitute for these OSS checks.

Tenant-wide admission/resource quotas, customer provisioning, billing and managed
alerts/on-call are deferred to the future SaaS. Keep existing authenticated
isolation, authorization and per-resource safety limits. OSS supplies telemetry
and runbooks; each deployment operator configures alerts and workload protection.
See [ADR-018](adr/ADR-018-oss-release-and-saas-boundaries.md).

## P4 — Additional helpers (semaphore development started)

- Semaphore implemented locally: see [P4 results](p4-semaphore-results.md) and
  [ADR-021](adr/ADR-021-unweighted-semaphore.md). Fixed capacity 1..64, one permit
  per grant, existing recovery/FIFO lifecycle, Go WithPermit and executable example.
  Hosted semaphore validation and review remain; no publication/deployment implied.
- Singleflight cache-fill development has started. [ADR-022](adr/ADR-022-singleflight-cache-fill.md)
  records the cache-fill contract, executable example and opt-in local Worker/DO
  implementation. Generated clients exercise admission and result recovery across
  restarts. The managed Go cache-fill helper also exercises two processes
  sharing a destination across producer death and late publication.
- New primitives wait for the correctness and portability work in P5–P9. Their
  order afterwards is in [primitive priorities](#primitive-priorities-after-p9).
- P9 validates *true* portability with a native Rust server and FoundationDB. Do
  not build a large generic backend framework for hypothetical capabilities.

The P4 rate-limit/quota primitives are coordination features for applications,
distinct from enforcing SaaS customer plans. P4 development may proceed on the
recorded P3 evidence without publishing a release or commissioning an external
security review. It does not depend on a SaaS control plane. PostgreSQL fencing
would be an optional integration with an application's existing database, never
a second coordination store or a requirement for using Pintle.

## Correctness and portability track (P5–P10)

**Status: PROPOSED sequence, 2026-12-06.** Pintle's differentiator is that its
primitives are correct and that this is demonstrated, not asserted. P5–P8 make
that evidence public and reusable. P9–P10 prove the core is not tied to
Cloudflare. Order: P5, then P6 and P7 in parallel, then P8, then P9. P10 follows
P9. New primitives wait until P8 is done.

## P5 — One correctness report

Done 2026-12-06: [CORRECTNESS.md](CORRECTNESS.md) holds the numbered
properties, evidence labels, a summary per primitive, non-guarantees, limits and
an evidence archive. It replaces `GUARANTEES.md` and the results files as the
entry point; those remain as the archive.

**Scope:** `docs/CORRECTNESS.md`, a single readable account of what Pintle
guarantees, what it does not, and the evidence for each claim. It replaces
phase-by-phase reading of `GUARANTEES.md` and the `*-results.md` files, which
become a linked archive.

- Number every property so later work can cite it. For example: **S1** at most
  one active holder per lock; **S2** at most `capacity` active permits;
  **F1** fencing tokens strictly increase across distinct grants and never reset;
  **I1** retrying a request ID never produces a second grant; **W1** a pending
  waiter is eventually granted, cancelled or expired; **C1** a clock regression
  fails closed.
- Label each property with its strongest evidence: **model-checked** (P6),
  **tested locally**, **observed on staging** or **unverified**. Never upgrade a
  label without the evidence.
- State the non-guarantees just as clearly: a lease does not stop a paused worker,
  fencing needs destination cooperation, NotFound does not rule out a later
  commit, and there is no cross-resource atomicity.
- List every operating limit (TTL range, waiters, permits, session slots,
  singleflight payload and waiters) with its reason.

**Acceptance:** a newcomer can answer "is X guaranteed, and how do we know?"
from this one document. Each property links to the tests or models that support it.

## P6 — Multi-actor model checking

**Scope:** check whole-system interleavings with Stateright, using the real
`pintle-core` transitions as the authority. The existing bounded explorations
compare single transitions with hand-written models. They do not cover
concurrent clients, lost replies, retries, session ACKs, expiry and alarms
interleaving.

- Actors: two or three clients and one authority running `pintle-core` over an
  in-memory `Transaction`. The network may drop, duplicate and reorder messages.
  Clients may crash and retry with the same prepared request. Model the clock as
  explicit advance events, including a regression event.
- Check the P5 safety properties as invariants (S1, S2, F1, I1, C1 and the
  session and ACK properties). Check W1 as a liveness property under fair
  scheduling.
- Cover locks, semaphores and server-owned waiting first, then singleflight.
- Hypothesis: Stateright can drive the synchronous core directly without
  changing it. Smallest confirming test: one client and one authority for
  `TryAcquire` with a lossy network, checking I1.

Implemented 2026-12-06 in `crates/model`: L1, L2, F1, F3, R1, R2, SE1, SE2, C1,
W1, W3, W5 and SM1 hold against the real core in five bounded runs (about 30
seconds, part of `./bin/just test`). Each property catches a deliberately broken
variant, and each run reaches the situations it claims to cover. One finding,
[P6-1](CORRECTNESS.md#p6-1-an-acknowledgement-racing-a-queue-grant-discarded-the-grant-fixed),
was reproduced and then fixed in the core: an acknowledgement covering a
still-pending wait is now refused after the queue drive. Bounds, state counts and gaps
are in [CORRECTNESS.md](CORRECTNESS.md#p6-model-checking). Nightly runs
(`./bin/just test-model-deep`, depth first, 1M to 25M states, under 4 minutes
and 2 GB each) combine the fault budgets and add Renew; all pass.

Gaps closed 2026-12-06: W2 (two waiters on a lock and on a capacity-2
semaphore), SE3 and session expiry (sessions opened in the run against
pre-filled capacity, the owner reopening, a clock jump to the next session
expiry, and a run that fills the request window), SF1 to SF3 (the real
singleflight authority through its fill deadline and recovery window), and Renew
in a bounded run. Each new property catches a broken variant; no new core
finding. The bounded suite now takes about 55 seconds. A scheduled workflow
(`.github/workflows/nightly-model.yml`) runs the nightly configurations. Its
first run exhausted the GitHub runner's memory with breadth-first search; the
nightly runs now search depth first. Still unmodelled: more than two waiters,
several resources, the eight-second unary hold, and session expiry between the
jump's endpoints. See [CORRECTNESS.md](CORRECTNESS.md#p6-model-checking).

**Acceptance:** a bounded configuration runs in CI and a deeper one runs nightly.
Every counterexample found becomes a deterministic regression test. Record state
counts and bounds in the P5 report. TLA+ is optional and later, as a readable
protocol spec for outside reviewers. It is not a substitute for checking the
real code.

## P7 — Shared gateway and native server

Status, 2026-12-06: `crates/gateway` holds the platform-neutral request path and
the full local suite passes on the Worker with it. `crates/server` serves locks,
semaphores and opt-in singleflight natively, with directory-synced persistence,
idle-authority eviction and sanitized metrics. `./bin/just test-native` runs 18
integration suites against it, and `./bin/just test-native-hardening` runs all 23
instrumented fault-injection suites against its `test-hooks` build. See
[ADR-025](adr/ADR-025-native-server-timers.md) for the alarm replacement and
what remains untested.

**Scope:** separate the platform-neutral request path from Cloudflare so another
deployment can reuse it.

- Move authentication, Connect unary handling, request validation, deadlines,
  error mapping and resource routing from `crates/cloudflare` into
  `crates/gateway`. The Cloudflare adapter keeps only Workers, Durable Object,
  SQLite and alarm bindings.
- Add `crates/server`, a native Rust binary that serves the same public protocol
  over a pluggable store. Its first store is in-memory or local SQLite, for tests
  and development only.
- Decide what replaces Durable Object alarms in the native server: a scheduler
  per process, a sweeper, or expiry checked when requests arrive. Record the
  choice in an ADR.

**Acceptance:** the existing Go SDK and generated-client tests pass unchanged
against both the Cloudflare Worker and the native server. The native server runs
the protocol tests without Wrangler.

## P8 — Protocol conformance suite

**Scope:** a language-neutral suite that proves an SDK, or a backend, handles
the protocol correctly. It follows the pattern of Connect's own conformance
project.

- **Harness:** a fault-injecting proxy in front of a real Pintle server. It can
  drop a reply after commit, delay or duplicate requests, return `unavailable`
  and restart the server at named points.
- **Scenarios:** data files (YAML or JSON) listing steps and the expected
  observable outcomes. Cover lost replies, same-attempt retries, conflicting
  payloads, session ACK windows, expiry, cancellation that returns a grant, and
  fencing-token precision above 2^53. Every scenario cites its P5 property.
- **SDK conformance:** each SDK supplies a small adapter program that reads
  commands on stdin and reports results. The Go SDK is the first reference
  adapter. Expect it to expose gaps in the Go SDK.
- **Backend conformance:** run the same scenarios against the Cloudflare Worker
  and the P7 native server, and later P9 and P10.

**Acceptance:** the Go SDK and both backends pass. A documented guide lets a
third party run the suite against a new SDK. A TypeScript SDK is the natural
first consumer after P8.

## P9 — FoundationDB backend

**Scope:** the native server from P7 backed by FoundationDB. Design hypotheses
are in [ADR-024](adr/ADR-024-foundationdb-backend.md) (PROPOSED). Confirm each
with its smallest test before relying on it.

- Each request is one FDB transaction. It reads the resource's whole key range,
  runs the unchanged synchronous core transition against that in-memory copy,
  and writes the buffered changes back. Reading the whole range makes any
  concurrent change to the same resource a conflict.
- Ambiguous commits (`commit_unknown_result`) are retried with the same request
  identity. Request deduplication must turn that retry into a replay, never a
  second grant.
- Server-owned waiting wakes on FDB watches. Expiry and session cleanup use the
  P7 replacement for alarms.
- Time comes from the server clock plus the stored high-water mark, as today.
  Clock behavior across several server processes needs its own analysis.

**Acceptance:** the full P8 backend suite passes. Fault tests cover conflict
retries, injected `commit_unknown_result`, server restarts and several server
processes. Measure throughput and latency on one hot lock and on many cold keys,
and record the hot-key limits honestly in the P5 report.

## P10 — PostgreSQL backend (after P9)

Most teams already run PostgreSQL, so it makes self-hosting practical for most
users. It is a second coordination store, distinct from the PostgreSQL fencing
integration in P4. Use `SERIALIZABLE` transactions or row locks per resource,
and `LISTEN/NOTIFY` as wake-up hints only. Write an ADR first. Acceptance is the
P8 backend suite. etcd and TiKV remain candidates only if users ask for them.

## Primitive priorities after P9

Before adding primitives, raise or justify the current limits: 16 waiters per
lock and 16 waiters per singleflight key are low for real contention. Then, in
order:

1. **Leader election.** A lock with automatic renewal plus "observe the current
   leader" with change notification. It is the smallest step from the existing
   lock and the most common real use of distributed locks: scheduled-job
   singletons, controllers and schedulers.
2. **Rate limiting.** The most requested coordination primitive. A GCRA
   (token-bucket variant) per key fits the authority model. Design for hot keys
   explicitly, because a busy limiter key conflicts constantly on optimistic
   stores such as FDB.
3. **Idempotency keys.** A durable "this operation already ran, here is its
   result" record for webhooks and payments. It reuses the existing receipt and
   deduplication engine.
4. **On demand only:** countdown latches and barriers, weighted semaphores and
   cooldowns.

Queues and workflow orchestration stay out of scope, as `PROJECT_SPEC.md` states.

## Handover, 2026-12-07

**Done and on master:** P5, P6 (nightly depth-first runs pass on GitHub), P7 and
the P6-1 fix. CI and the nightly model run are green. **Next phase: P8.**

**Hosted Cloudflare runs are authorized by the owner (2026-12-07)** but blocked
on setup:

- Wrangler is not logged in. The owner must run `wrangler login` in a browser
  and provide `CLOUDFLARE_ACCOUNT_ID`.
- The staging credential expired on 2026-10-28. Mint a fresh scoped, expiring
  one and upload it with `just staging-secret`. Never extend the old token.
- The deployed `pintle-staging` Worker predates ADR-023 and needs a redeploy.
- `tests/hosted` has no semaphore test. Write one so SM3 can move past Local.

Then run the bounded recipes in [staging.md](staging.md) and record the results.

**Open owner decision:** the `codex/cooldown` branch (2 commits, `15a3eeb` and
`6c7182d`, checked out in the main checkout) predates ADR-023 and the P5–P7
work. Rebase it onto master, or leave it. Cooldowns are an on-demand primitive
in the list above.

**Candidate guarantee upgrades.** Each one is PROPOSED and needs an ADR plus
model coverage before any claim changes in `CORRECTNESS.md`:

- **N3 → guarantee.** A status query that also records the attempt as aborted,
  so a delayed arrival is rejected and NotFound becomes final within the
  session window. This is the highest-value item.
- **N6 → guarantee.** A fencing epoch that rises on restore, so tokens stay
  monotonic across snapshot restores.
- **N5, on FDB only.** Atomic multi-resource acquisition through multi-key
  transactions.
- **N1, narrowed.** Ship fencing-check helpers for common destinations, such as
  a Postgres conditional update or S3 conditional writes.
- **Limits.** Page the waiter queue to raise the 16-waiter and 16-session
  limits. Revisit the documented case where a client that lost every session
  while all slots are full cannot release before TTL.

**Evidence beyond the model.** Record operation histories from the native
server and Cloudflare under injected faults and check them for linearizability
(for example with Porcupine). This is Jepsen-style evidence, and it would
naturally reuse the P8 fault proxy.

**Proposed order.** Changes to protocol behavior land before P8, because P8
locks in the behavior every SDK must match.

1. **Cloudflare staging run** (after the owner logs in). Check current master on
   the real platform and add the hosted semaphore test.
2. **Park `codex/cooldown`.** New primitives wait until P8 is done.
3. **N3: make NotFound final.** It changes what the status query means, so it
   must land before P8. Ship it with an ADR, model coverage and a mutation check.
4. **Page the waiter queue** to raise the 16-waiter and 16-session limits before
   P8 writes capacity scenarios against them.
5. **P8 conformance suite:** fault proxy, YAML scenarios, Go adapter.
6. **Linearizability checking** of recorded histories, reusing the P8 proxy.
7. **Fencing helpers (N1)**, in parallel with P8. They touch only the Go SDK.
8. **TypeScript SDK** as the first outside consumer of P8, then a v0.1 release
   against the [release checklist](release-checklist.md).
9. **P9 FoundationDB.** Start with an ADR on clocks across several servers
   (ADR-024 H6). Add N5 (multi-resource acquisition) and N6 (fencing epoch)
   here.
10. **P10 PostgreSQL.** If adoption matters more than testing the design, swap
    P9 and P10: Postgres reaches far more self-hosters.
11. **Primitives:** leader election, then rate limiting, then idempotency keys.

## Decisions needing targeted ADR or experiment

- Exact storage atomic interface and sync callback mechanism.
- DO per-resource routing / object fanout and durable request-ID retention.
- Lease-expiry clock guarantees and maximum TTL.
- Persistent waiter records versus reconstructable ephemeral subscriptions.
- Cancellation after committed grant; status lookup and clean-up protocol.
- Connect on Wasm vs fallback; wire error model and authentication.
- Snapshot/restore, authoritative handoff and fencing epoch safety (no support promised in v0.1).
- Native-server replacement for Durable Object alarms (P7).
- FoundationDB transaction mapping, waiting, expiry and clock ([ADR-024](adr/ADR-024-foundationdb-backend.md), P9).

### P3 local test consolidation

The obsolete P0/P0b runtime algorithm and JSON fixture are removed. Their useful
atomicity, precision, ordering and transport checks now exercise the current
lease/session implementation. See [coverage and verification](test-consolidation-results.md)
and [ADR-014](adr/ADR-014-retire-p0-fixture.md). This does not close hosted gates.
