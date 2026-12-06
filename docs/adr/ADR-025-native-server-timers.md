# ADR-025: Native server MVP and its replacement for Durable Object alarms

Accepted for development, 2026-12-06. Part of
[P7](../IMPLEMENTATION_PLAN.md#p7--shared-gateway-and-native-server).

## Context

P7 separates the platform-neutral request path into `crates/gateway` and adds a
native server, `crates/server`, that serves the same public Connect protocol.
On Cloudflare, each resource is one Durable Object: it serializes requests,
stores records in SQLite, and uses alarms to drive time-based transitions
(waiter deadlines, lease expiry while a queue exists, session cleanup). The
native server needs its own answer for each.

## Decision

**Serialization and atomicity.** Each resource is one in-process authority,
named exactly as on Cloudflare. A transition runs synchronously under that
authority's lock against buffered writes. If the core returns an error the
buffer is dropped, so nothing changes. Otherwise the new record map is
persisted, then becomes visible, then the reply is sent.

**Durability.** With `PINTLE_STATE_DIR` set, each authority's records are one
JSON file, written to a temporary file, synced, renamed into place, and then the
containing directory is synced so the rename itself survives a crash. When a
write creates directories for a new authority, every directory from the file's
parent up to the state root is synced too. All of this happens before the reply.
Without `PINTLE_STATE_DIR`, state is memory-only. File names are the hex-encoded
authority name split into path segments, an injective mapping, so distinct
resources never share a file.

File reads and writes run inside `tokio::task::block_in_place`, which moves the
worker's other tasks to another thread while the disk is busy. The authority's
records lock stays held across the write, so commits stay serialized per
resource and still become visible only after they are on disk.

**Eviction.** Every 60 seconds, in persistent mode, the server drops authorities
whose only reference is its own map. Requests, pending timer tasks and wait
subscriptions each hold a reference, so an evicted authority has none of them in
progress, and new references are only taken from the map under the lock the
sweep holds. Every commit is on disk before it is visible, so the next request
reloads the same state. Memory mode never evicts, because its state exists
nowhere else. A resource with live recovery sessions keeps a timer for session
expiry, so it stays resident until its sessions expire (5 to 10 minutes after
last use).

**Timers instead of alarms.** After every committed request transition and
after every timer transition, the server computes the next wake-up with the
core's `waiting::next_wakeup`, through `pintle_gateway::lease::next_wakeup_delay`,
and replaces the authority's single pending timer task. When it fires, it runs
`waiting::drive_with_tokens` in one transaction, wakes held waiters, and
schedules the next wake-up. A failed timer transition retries after one second.

Timer runs follow Durable Object alarm semantics. Replacing a timer cancels it
only while it is still sleeping; a run that has started always completes. Runs
for one authority never overlap: each holds the authority's alarm turn for its
whole duration, and a timer that fires meanwhile waits its turn. An extra run is
harmless because it only acts on work that is due. Requests never take the
alarm turn, so the timer-slot-then-records lock order is unchanged.

Scheduling is read-then-arm, and it must be atomic among schedulers. An
earlier version read the next wake-up, released the records lock, then
replaced the timer. Two requests could then interleave so that a stale read
(for example "nothing due", taken before another request queued a waiter)
replaced the newer timer, and a pending waiter or expiry stalled until the
next client request. The scheduler now holds the authority's timer slot across
both the read of committed records and the replacement. Every commit is
followed by its own scheduler, and whichever scheduler takes the slot last
reads state that includes every earlier commit, so the armed timer always
reflects the latest committed state. Lock order is timer slot, then records.
Transactions take only the records lock, and the timer task holds no lock while
it transacts, so the order cannot deadlock. A retry timer is never "nothing
due", so it cannot hide pending work.

**One server per state directory.** At startup, before scanning, the server
takes an exclusive advisory lock (`File::try_lock`, an `flock` on Unix) on
`PINTLE_STATE_DIR/.lock` and holds it for its lifetime. A second server on the
same directory refuses to start, because it would be a second deciding
authority for every resource there (CORRECTNESS.md B2). The lock is advisory:
it does not stop a process that ignores it, and it does not cover network file
systems whose `flock` is not coherent.

The Worker also arms a 60-second fallback alarm before every mutation, because
an alarm is separate durable state that a crash could lose. The native server
has no separate scheduler state: a crash loses the process, and with it every
timer. Instead, startup scans the state directory and schedules a timer for
every persisted authority, so pending waits and expiry progress after a
restart without client traffic.

**Waiting.** A blocking `Acquire` registers a subscription before its
transaction, holds the request for at most eight seconds, and rechecks its own
attempt after each notification, as on the Worker. At most 16 subscriptions
per authority, matching the Worker's per-instance bound. Rechecks do not notify
other waiters.

**Singleflight.** With `PINTLE_SINGLEFLIGHT_ENABLED=true` the native server
serves `SingleflightService` through `pintle_gateway::singleflight`, with the
same authority naming (`singleflight-v1`). Each call is one transaction that
persists the flight record, including on rejection. As on the Worker, an
authority that already has state but no flight record fails with `unavailable`
instead of reissuing generation one; natively "already has state" means the
authority has any records. Recovery windows are enforced on access, so
singleflight arms no timer. Without the flag the service is `unimplemented`.

**Metrics.** With `PINTLE_METRICS=true` the native server writes the Worker's
two event shapes to standard error: `pintle.rpc` (operation, status, duration)
for each public request, and `pintle.authority` (instance, operation, status)
for each authority request (`fetch`) and timer run (`alarm`). Operation names
come from a fixed list. The instance is a random marker per in-memory authority,
made on first use, so a restart or a reload after eviction gets a new one, as a
reconstructed Durable Object does. No identity, resource, request ID, capability
or raw error is logged.

**Fault injection.** Built with the `test-hooks` feature, the native server
implements the Worker's test controller protocol (`src/schedule.rs`, mirroring
`crates/cloudflare/src/schedule.rs`). With `PINTLE_TEST_SCHEDULER` set to a
loopback controller and an `x-pintle-test-call` header on the request, it stops
at the same named checkpoints (`gateway_start`, `before_dispatch`,
`authority_start`, `before_commit`, `after_commit`, `after_sync`,
`wait_registered`, `wait_wake`, `deadline_timer`, `before_response`,
`gateway_response`, and `alarm_start`/`alarm_done` for timer runs under the call
`alarm`). It takes logical time from each directive and injects the same faults
inside the transaction: a failing read of a named key, or a storage or callback
error after the Nth write. Write positions match the Worker's one for one,
because both run the same gateway transaction body. The gateway and the
authority keep separate schedules for one call, as the Worker's gateway and
Durable Object do. `PINTLE_TEST_REAL_ALARM=true` arms due timers after 20 ms.
A normal build contains none of this: it ignores both the variable and the
header, has no controller client, and its fault type has no values.

## Evidence

`./bin/just test-native-hardening` builds the `test-hooks` server into its own
target directory and runs all 23 instrumented suites against it with
`PINTLE_TEST_TARGET=native`: `TestMutexStorage`, `TestMutexSchedules`,
`TestLeaseDeterministic`, `TestSessionDeterministic`,
`TestSessionDeterministicAlarm`, every `TestP2*` and `TestP4*` suite,
`TestP3CredentialTimeBoundaries`, `TestSingleflightStorage` and
`TestSingleflightCacheFillProcesses`. They cover rollback after every write
position with complete record comparisons, controlled admission and response
orders, deadline edges, real timer handoffs and restarts, and counter precision
up to 2^64 − 1. Where the Wrangler path inspects or seeds SQLite, the native
path reads or rewrites the server's JSON state files offline, so no assertion is
skipped. `TestDefaultBuildIgnoresTestController` still runs against the normal
build and proves it ignores the controller.

On 2026-12-06 the full `./bin/just test` passed on top of `8683714`, with
`test-native-hardening` as its own stage: Worker runtime 107 s, native 88 s,
native instrumented 47 s, Worker instrumented 249 s.

`./bin/just test-native` runs 18 integration suites against the native server
with the race detector: `TestProtocol`, `TestLeaseSDK`, `TestSessionSDK`,
`TestP2SDK`, `TestDefaultBuildIgnoresTestController`,
`TestSecurityP2PrincipalBoundaries`, `TestSecurityConfigurationBoundaries`,
`TestP3StaticAuthAndTransport`, `TestP3StaticConfigurationFailsClosed`,
`TestSDKWithLease`, `TestSDKExamples`, `TestHostedSuiteLocally`,
`TestHostedLifecycleLocally`, `TestHostedCapacityLocally`,
`TestNativeTimerOnlyProgress`, `TestNativeStateDirectoryLock`,
`TestManagedCacheFill` and `TestSingleflightRecovery`. They cover lost
replies with process restarts, FIFO handoff across a restart, waiter and
session limits, and expiry handoff. Checks that read Wrangler's SQLite files or
debug log are skipped on the native target and say so; the metric checks in
`TestP3StaticAuthAndTransport` and `TestHostedLifecycleLocally` read the native
server's output instead and pass.

`TestNativeTimerOnlyProgress` queues a waiter behind a 3-second lease, lets
its Acquire return Pending, then sends no further request. It observes the
grant in the persisted state file, because any RPC, even a status query, would
drive the queue inside its own transaction. It passes both with the server
running and with the server replaced while the waiter is pending. With the
startup scan disabled, the restart case fails, so it does exercise the scan.
`TestNativeStateDirectoryLock` starts a second server on a held directory and
requires it to exit with the lock error while the first keeps serving.

Unit tests cover all-or-nothing transitions, the name-to-path mapping, the
exclusive lock, eviction and reload, and the timer semantics: a sleeping timer
is cancelled when replaced, and a started run completes. `stale_schedule_cannot_cancel_a_newer_timer` drives the race
through a test seam: it pauses one scheduler between its read and its arm,
commits newer state, and requires a second scheduler to stay blocked until the
first arms, then requires the newer state's timer to win. Against the earlier
read-then-release code it fails.

## Untested or unsupported

- **A slow disk still serializes one resource.** File I/O no longer blocks other
  tasks on a worker thread, but each resource's commits wait for its own disk
  write, by design.
- **Advisory directory lock only.** See above.
- **Eviction is only unit-tested.** `idle_authorities_are_evicted_and_reloaded`
  and `memory_only_authorities_are_never_evicted` cover eviction, a held
  authority staying resident, and reload from disk. No integration test waits
  out session expiry to watch a live server evict.
- **Durability is one local file.** No replication.

This is a development and test backend. It does not change any production
claim in `CORRECTNESS.md`.
