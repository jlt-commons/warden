# warden

Fault-tolerance primitives for Clojure: circuit breaker, retry, rate limiter,
bulkhead, time limiter and cache. A port of
[resilience4j](https://github.com/resilience4j/resilience4j)'s semantics to
plain Clojure, so it runs on [jolt](https://github.com/jolt-lang/jolt) (Clojure
on Chez Scheme, no JVM) and on the JVM alike.

## Install

```clojure
;; deps.edn
{:deps {io.github.jlt-commons/warden
        {:git/url "https://github.com/jlt-commons/warden.git"
         :git/sha "<full-sha>"}}}
```

## Quick start

```clojure
(require '[warden.core :as w]
         '[warden.circuit-breaker :as cb]
         '[warden.retry :as retry]
         '[warden.interval :as interval]
         '[warden.time-limiter :as tl])

(def breaker (cb/circuit-breaker {:name "backend"
                                  :failure-rate-threshold 50
                                  :minimum-calls 10
                                  :wait-in-open-ms 30000}))

(def fetch
  (w/decorate fetch-user!
              {:retry           (retry/retry {:max-attempts 3
                                              :interval-fn (interval/exponential 100 2.0)})
               :circuit-breaker breaker
               :time-limiter    (tl/time-limiter {:timeout-ms 2000})
               :fallback        (fn [e id] {:id id :status :unavailable})}))

(fetch 42)
(cb/state breaker)    ;=> :closed
(cb/metrics breaker)  ;=> {:calls 1 :failed 0 :failure-rate -1.0 ...}
```

Every primitive is created from a config map and offers `execute` (call a
thunk now) and `decorate` (wrap a function of any arity):

```clojure
(cb/execute breaker #(fetch-user! 42))
((cb/decorate breaker fetch-user!) 42)
```

Instances are stateful. Create one per protected resource and share it across
calls.

## Primitives

| Namespace | What it does | Failure it raises |
|-----------|--------------|-------------------|
| `warden.circuit-breaker` | stops calling a failing dependency, then probes it | `:call-not-permitted` |
| `warden.retry` | retries failures or unwanted results | the last failure, or `:max-retries-exceeded` |
| `warden.rate-limiter` | N calls per refresh period | `:request-not-permitted`, or `:acquire-permission-cancelled` when interrupted while waiting |
| `warden.bulkhead` | N calls at once | `:bulkhead-full`, or `:acquire-permission-cancelled` when interrupted while waiting |
| `warden.time-limiter` | bounds a call's duration, cancelling it on timeout | `:timeout` |
| `warden.cache` | serves repeated calls from a core.cache cache | none |
| `warden.interval` | backoff functions for retries and open circuits | none |

Failures raised by warden itself are `ex-info`s with `:warden/error` (the kind
above) and `:warden/name` in their data. `warden.core` has predicates for them:
`call-not-permitted?`, `bulkhead-full?`, `acquire-permission-cancelled?`, `request-not-permitted?`, `timeout?`,
`max-retries-exceeded?` and `error-kind`.

Each namespace docstring lists every config key and its default. The defaults
match resilience4j's, with every duration in milliseconds. The one place that
differs is the rate limiter's default refresh period: resilience4j's is 500 ns,
warden's is 500 ms, and warden can't express periods under 1 ms.

### Circuit breaker

States are `:closed`, `:open`, `:half-open`, `:disabled`, `:forced-open` and
`:metrics-only`. Outcomes are recorded in a count-based window (the last N
calls) or a time-based one (the last N seconds). The breaker opens when the
failure rate or the slow-call rate reaches its threshold, after at least
`:minimum-calls` calls. Once `:wait-in-open-ms` has passed (or
`(:wait-interval-fn attempt)`, if given instead; giving both throws), the next
call moves it to `:half-open`, where
`:permitted-calls-in-half-open` trial calls decide whether it closes or reopens.

```clojure
(cb/circuit-breaker
 {:sliding-window-type :time
  :sliding-window-size 60               ; seconds
  :minimum-calls 20
  :slow-call-duration-ms 2000
  :slow-call-rate-threshold 80
  :ignore-exception? #(= :not-found (:type (ex-data %)))
  :record-result? #(= 503 (:status %))
  :on-event #(println (:warden/event %) (:name %))})
```

To manage permissions yourself, use `try-acquire-permission!`, `on-success!`,
`on-error!`, `on-result!` and `release-permission!`. Manual transitions:
`transition-to-open!`, `transition-to-closed!`, `transition-to-half-open!`,
`transition-to-disabled!`, `transition-to-forced-open!`,
`transition-to-metrics-only!` and `reset!`. They follow resilience4j's
transition rules: `:closed` can't go straight to `:half-open`, and
`:metrics-only` can't go to `:open` or `:half-open`. An illegal transition
throws an ex-info whose `:warden/error` is `:illegal-state-transition`. In
`:disabled` and `:forced-open`, only `:state-transition` and `:reset` events are
published.

Unlike resilience4j, an open breaker never moves to half-open on a timer. It
does so when a call arrives after the wait has passed.

### Retry

`:interval-fn` takes the attempt number and returns the wait in milliseconds.
`warden.interval` builds the common ones: `fixed`, `randomized`, `exponential`,
`exponential-random`, and `backoff`, which applies your own step function to
the previous wait. An interval function that returns a negative wait stops
retrying: the call fails as if its attempts had run out.

### Rate limiter

`execute` and `wait-for-permission!` throw when no permission arrives in time.
`acquire-permission!` returns true or false instead, and `reserve-permission!`
returns the nanoseconds to wait without waiting. `change-limit-for-period!` and
`change-timeout!` reconfigure a live limiter, and `drain-permissions!` spends
what is left of the current cycle.

### Events

Every primitive takes an `:on-event` function. It receives maps with
`:warden/event` and `:name`, plus details such as `:from`/`:to` for state
transitions, `:attempts` and `:wait-ms` for retries, and `:error` for failures.
An exception thrown by a listener is swallowed.

### Composition order

`warden.core/decorate` applies its layers in resilience4j's recommended order,
outermost first:

```
fallback → cache → retry → circuit breaker → rate limiter → time limiter → bulkhead → f
```

To get a different order, call each namespace's `decorate` yourself.

## Tests

The suite includes resilience4j's own tests for every feature warden has,
ported to Clojure and asserting the same values: the circuit breaker state
machine and config, the count- and time-based sliding windows, retry,
interval functions, the atomic rate limiter, the semaphore bulkhead and the
time limiter. Tests for features warden leaves out were not ported: registries,
async and reactive decorators, the thread-pool bulkhead, and the timer-driven
open to half-open transition.

```
jolt -M:test        # on jolt
clojure -M:test     # on the JVM
```

## License

Apache License 2.0, the same as resilience4j, from which warden is derived.
See [LICENSE](LICENSE) and [NOTICE](NOTICE).
