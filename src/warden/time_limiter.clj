;; Copyright 2026 the warden authors.
;; Portions derived from resilience4j (TimeLimiter, TimeLimiterConfig,
;; TimeLimiterImpl), Copyright 2020 Robert Winkler, Bohdan Storozhuk,
;; Mahmoud Romeh, Dan Maas and others.
;; Licensed under the Apache License, Version 2.0.

(ns warden.time-limiter
  "Bounds how long a call may take.

   (def tl (time-limiter {:name \"backend\" :timeout-ms 1000}))
   (execute tl #(fetch!))         ; runs fetch! on a future
   (execute-future tl (future (fetch!)))

   A call that does not finish in time fails with a :timeout error and, with
   :cancel-running? set, its future is cancelled (interrupting it).

   Config:
     :name             instance name (\"time-limiter\")
     :timeout-ms       how long to wait (1000)
     :cancel-running?  cancel the future on timeout (true)
     :on-event         (fn [event]) receives :success, :error and :timeout"
  (:require [warden.impl.util :as u])
  (:import [java.util.concurrent ExecutionException]))

(def defaults
  {:name            "time-limiter"
   :timeout-ms      1000
   :cancel-running? true})

(defrecord TimeLimiter [name config])

(defn time-limiter
  "Creates a time limiter from a config map (see the namespace doc)."
  ([] (time-limiter {}))
  ([config]
   (let [config (merge defaults config)]
     (u/check! (u/non-negative? (:timeout-ms config)) "timeout-ms must not be negative")
     (->TimeLimiter (:name config) config))))

(defn- timeout-error [^TimeLimiter tl]
  (u/error :timeout (:name tl)
           (str "TimeLimiter '" (:name tl) "' recorded a timeout exception.")
           {:timeout-ms (:timeout-ms (:config tl))}))

(defn execute-future
  "Waits for `fut` (anything derefable with a timeout that future-cancel
   accepts) up to the timeout. Returns its value, rethrows its failure
   unwrapped, or throws a :timeout error.

   Only a failure of the call itself (an ExecutionException) is reported as
   an :error event. Anything else deref throws, such as a CancellationException
   for a future cancelled elsewhere or an InterruptedException for the waiting
   thread, propagates as is without an event."
  [^TimeLimiter tl fut]
  (let [config (:config tl)
        v (try
            (deref fut (:timeout-ms config) ::timeout)
            (catch ExecutionException e
              (let [cause (u/unwrap e)]
                (u/emit! config {:warden/event :error :name (:name tl) :error cause})
                (throw cause))))]
    (if (= ::timeout v)
      (do (u/emit! config {:warden/event :timeout :name (:name tl)})
          (when (:cancel-running? config)
            (future-cancel fut))
          (throw (timeout-error tl)))
      (do (u/emit! config {:warden/event :success :name (:name tl)})
          v))))

(defn execute
  "Runs `f` with no arguments on a future and waits for it up to the timeout."
  [^TimeLimiter tl f]
  (execute-future tl (future (f))))

(defn decorate
  "Wraps `f` so every call is bounded by `tl`."
  [^TimeLimiter tl f]
  (fn [& args] (execute tl #(apply f args))))
