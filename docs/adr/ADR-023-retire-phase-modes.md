# ADR-023: Retire the P1/P1.1 modes and phase feature flags

Accepted, 2026-12-05.

## Context

The Worker selected its lease behavior with `P1_ENABLED` (permanent receipt
ledger, no sessions), `P11_ENABLED` (recovery sessions, no server-owned waiting)
and `P2_ENABLED` (sessions plus waiting). Only P2 was ever deployed; staging set
`P2_ENABLED=true`. The older modes stayed after
[ADR-014](ADR-014-retire-p0-fixture.md) to run focused regression suites. As a
result, the gateway accepted lease requests without a session attempt, the Go
SDK exported sessionless constructors that the real service rejected, and an
unconfigured Worker served nothing.

Pintle is unpublished, so no client depends on the older protocol shapes.

## Decision

- The Worker always serves the lock and semaphore services in the single current
  mode: recovery sessions with server-owned waiting. `P1_ENABLED`, `P11_ENABLED`
  and `P2_ENABLED` are no longer read; an existing `P2_ENABLED` variable is ignored.
- Every `TryAcquire`, `Acquire`, `CancelPending`, `Renew`, `Release` and
  `GetRequestStatus` request must carry a `RequestAttempt`. A request without one
  fails as `invalid_argument` at the gateway. Before, it failed as `unavailable`
  inside the authority.
- Singleflight stays opt-in with `PINTLE_SINGLEFLIGHT_ENABLED=true` alone.
- The internal gateway-to-authority path `/internal/p1/` becomes
  `/internal/mutex/`. It is not public. During a deployment, a gateway on one
  version calling an authority on the other fails closed with `unavailable`, and
  clients retry the same attempt.
- The Go SDK removes the package-level `NewAcquire`, `NewRenew`, `NewRelease` and
  `Client.GetRequestStatus`. Requests are prepared with `Session` methods and
  observed with `GetAttemptStatus`, and the client rejects a request without an
  `Attempt`.
- The P1 and P1.1 runtime suites now run against the single mode:
  `TestLeaseSDK`, `TestLeaseDeterministic`, `TestSessionSDK`,
  `TestSessionDeterministic` and `TestSessionDeterministicAlarm`. `TestProtocol`
  now sends session attempts. The P1 every-write rollback matrix duplicated the
  session one and was removed. The session matrix now discovers each transition's
  write count instead of hard-coding the P1.1 counts. It covers 8 writes for
  acquire and 7 for renew and release, where the old fixed counts covered 6 and 5.

## Not changed

The portable core keeps `lease::execute` with its receipt ledger. Sessions wrap
it through a `Ledger` view that virtualizes the `request/*` and `count` keys.
Removing that indirection changes the grant transition itself, so it needs its own
change and review. Persisted Durable Object data, Durable Object migration tags
and the public Protobuf schema are unchanged.
