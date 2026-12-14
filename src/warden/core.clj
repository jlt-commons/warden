;; Copyright 2026 the warden authors.
;; Modelled on resilience4j's Decorators, Copyright 2020 Robert Winkler,
;; Bohdan Storozhuk, Mahmoud Romeh, Dan Maas and others.
;; Licensed under the Apache License, Version 2.0.

(ns warden.core
  "Composes warden's primitives around one function and classifies their
   failures.

   (def guarded
     (decorate fetch!
               {:retry           (retry/retry {:max-attempts 3})
                :circuit-breaker (cb/circuit-breaker {})
                :rate-limiter    (rl/rate-limiter {})
                :time-limiter    (tl/time-limiter {:timeout-ms 500})
                :bulkhead        (bh/bulkhead {})
                :fallback        (fn [e] :unavailable)}))

   Layers apply, outermost first: fallback, cache, retry, circuit breaker,
   rate limiter, time limiter, bulkhead, then the function. Every failure a
   primitive raises itself is an ex-info whose data has :warden/error (one of
   :call-not-permitted, :bulkhead-full, :acquire-permission-cancelled,
   :request-not-permitted, :timeout, :max-retries-exceeded) and :warden/name."
  (:require [warden.bulkhead :as bh]
            [warden.cache :as cache]
            [warden.circuit-breaker :as cb]
            [warden.rate-limiter :as rl]
            [warden.retry :as retry]
            [warden.time-limiter :as tl]
            [warden.impl.util :as u]))

(defn error-kind
  "The :warden/error kind of `t` (or of an ExecutionException's cause), or
   nil when `t` was not raised by a warden primitive."
  [t]
  (some-> t u/unwrap ex-data :warden/error))

(defn call-not-permitted? [t] (= :call-not-permitted (error-kind t)))
(defn bulkhead-full? [t] (= :bulkhead-full (error-kind t)))
(defn acquire-permission-cancelled? [t] (= :acquire-permission-cancelled (error-kind t)))
(defn request-not-permitted? [t] (= :request-not-permitted (error-kind t)))
(defn timeout? [t] (= :timeout (error-kind t)))
(defn max-retries-exceeded? [t] (= :max-retries-exceeded (error-kind t)))

(defn with-fallback
  "Wraps `f` so a failure for which `handles?` (default: any Exception) is
   true is answered by `(fallback throwable & args)`."
  ([f fallback] (with-fallback f (constantly true) fallback))
  ([f handles? fallback]
   (fn [& args]
     (try
       (apply f args)
       (catch Exception e
         (if (handles? (u/unwrap e))
           (apply fallback (u/unwrap e) args)
           (throw e)))))))

(defn decorate
  "Wraps `f` with the primitives in `layers` (see the namespace doc). Keys:
   :bulkhead :time-limiter :rate-limiter :circuit-breaker :retry :cache
   :fallback, the last a (fn [throwable & args])."
  [f {:keys [bulkhead time-limiter rate-limiter circuit-breaker retry cache fallback]}]
  (cond-> f
    bulkhead        (->> (bh/decorate bulkhead))
    time-limiter    (->> (tl/decorate time-limiter))
    rate-limiter    (->> (rl/decorate rate-limiter))
    circuit-breaker (->> (cb/decorate circuit-breaker))
    retry           (->> (retry/decorate retry))
    cache           (->> (cache/decorate cache))
    fallback        (with-fallback fallback)))

(defn execute
  "Calls `f` with no arguments through `layers` (see decorate)."
  [layers f]
  ((decorate f layers)))
