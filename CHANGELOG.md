# Changelog

## 0.1.0 (2026-12-14)

First release: a Clojure port of the resilience4j fault-tolerance primitives,
running on jolt and on the JVM.

- `warden.circuit-breaker`: closed / open / half-open state machine with
  disabled, forced-open and metrics-only states; count- and time-based
  sliding windows; failure-rate and slow-call-rate thresholds; exception and
  result predicates; growing open-state waits; max wait in half-open.
- `warden.retry`: max attempts, fixed or computed waits, exception and result
  predicates, fail-after-max-attempts.
- `warden.interval`: fixed, randomized, exponential and exponential-random
  backoff.
- `warden.rate-limiter`: resilience4j's atomic cycle-based limiter with
  reservations, timeouts and draining.
- `warden.bulkhead`: semaphore bulkhead with a bounded wait.
- `warden.time-limiter`: bounds a call run on a future, cancelling it on
  timeout.
- `warden.cache`: caches call results in a clojure.core.cache cache.
- `warden.rate-limiter` can be reconfigured at runtime.
- The test suite ports resilience4j's tests for each of these features.
- `warden.core`: `decorate` composes all of the above plus a fallback, and
  predicates classify warden failures.
