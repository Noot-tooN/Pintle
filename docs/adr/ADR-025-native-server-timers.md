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
JSON file, written to a temporary file, synced, then renamed into place before
the reply. Without it, state is memory-only. File names are the hex-encoded
authority name split into path segments, an injective mapping, so distinct
resources never share a file.

**Timers instead of alarms.** After every committed request transition and
after every timer transition, the server computes the next wake-up with the
core's `waiting::next_wakeup`, through `pintle_gateway::lease::next_wakeup_delay`,
and replaces the authority's single pending timer task. When it fires, it runs
`waiting::drive_with_tokens` in one transaction, wakes held waiters, and
schedules the next wake-up. A failed timer transition retries after one second.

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

**Not served natively yet:** singleflight (`unimplemented`), sanitized metrics,
and the test-only scheduler used by the instrumented suites.

## Evidence

`./bin/just test-native` runs 14 integration suites against the native server
with the race detector: `TestProtocol`, `TestLeaseSDK`, `TestSessionSDK`,
`TestP2SDK`, `TestDefaultBuildIgnoresTestController`,
`TestSecurityP2PrincipalBoundaries`, `TestSecurityConfigurationBoundaries`,
`TestP3StaticAuthAndTransport`, `TestP3StaticConfigurationFailsClosed`,
`TestSDKWithLease`, `TestSDKExamples`, `TestHostedSuiteLocally`,
`TestHostedLifecycleLocally` and `TestHostedCapacityLocally`. They cover lost
replies with process restarts, FIFO handoff across a restart, waiter and
session limits, and expiry handoff. Unit tests cover all-or-nothing transitions
and the name-to-path mapping. Checks that read Wrangler's SQLite files or debug
log are skipped on the native target and say so.

## Untested or unsupported

- **No deterministic test of timer-only progress.** Nothing yet checks that a
  waiter is granted, or expires, with no client traffic at all, including after
  a restart that relies on the startup scan. The hosted expiry handoff passes,
  but a client is polling in that scenario.
- **No fault injection.** The instrumented suites need the Worker's test
  scheduler. Rollback on the native server is covered only by unit tests.
- **One process per state directory.** Nothing prevents two servers from
  sharing a directory, which would create two authorities for one resource
  (CORRECTNESS.md B2). Do not do this.
- **Unbounded authority cache.** Authorities stay in memory once loaded.
- **Durability is one local file.** No replication. The rename is not followed
  by a directory sync.

This is a development and test backend. It does not change any production
claim in `CORRECTNESS.md`.
