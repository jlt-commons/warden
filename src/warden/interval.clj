;; Copyright 2026 the warden authors.
;; Portions derived from resilience4j (IntervalFunction), Copyright 2020
;; Robert Winkler, Bohdan Storozhuk, Mahmoud Romeh, Dan Maas and others.
;; Licensed under the Apache License, Version 2.0.

(ns warden.interval
  "Wait-interval functions for retries and for a circuit breaker's open state.

   An interval function takes the attempt number, starting at 1, and returns
   the number of milliseconds to wait before the next attempt."
  (:require [warden.impl.util :as u]))

(def default-interval-ms 500)
(def default-multiplier 1.5)
(def default-randomization-factor 0.5)

(defn- check-interval! [ms]
  (u/check! (and (number? ms) (>= ms 1))
            (str "Illegal argument interval: " ms " millis is less than 1")))

(defn- check-multiplier! [m]
  (u/check! (and (number? m) (>= m 1.0))
            (str "Illegal argument multiplier: " m)))

(defn- check-randomization-factor! [f]
  (u/check! (and (number? f) (<= 0.0 f 1.0))
            (str "Illegal argument randomizationFactor: " f)))

(defn- check-attempt! [attempt]
  (u/check! (and (integer? attempt) (>= attempt 1))
            (str "Illegal argument attempt: " attempt)))

(defn- ->long
  "Truncates `x` to a long, saturating at Long/MAX_VALUE like a Java cast."
  ^long [x]
  (if (>= (double x) 9.223372036854775807E18)
    Long/MAX_VALUE
    (long x)))

(defn- randomize
  "A random value in [current - delta, current + delta], delta = factor * current,
   never below 1."
  ^double [current factor]
  (let [current (double current)
        delta   (* factor current)
        lo      (- current delta)
        hi      (+ current delta)]
    (max 1.0 (+ lo (* (Math/random) (- (+ hi 1) lo))))))

(defn fixed
  "Waits the same `interval-ms` before every attempt."
  ([] (fixed default-interval-ms))
  ([interval-ms]
   (check-interval! interval-ms)
   (fn [attempt]
     (check-attempt! attempt)
     (long interval-ms))))

(defn backoff
  "Waits `interval-ms` before the first retry, then applies `backoff-fn`
   (fn [previous-ms] next-ms) once per further attempt."
  [interval-ms backoff-fn]
  (check-interval! interval-ms)
  (u/check! (ifn? backoff-fn) "backoff-fn must be a function")
  (fn [attempt]
    (check-attempt! attempt)
    (loop [ms (long interval-ms) n (dec attempt)]
      (if (pos? n)
        (recur (long (backoff-fn ms)) (dec n))
        ms))))

(defn randomized
  "Waits `interval-ms` plus or minus `randomization-factor` of it."
  ([] (randomized default-interval-ms))
  ([interval-ms] (randomized interval-ms default-randomization-factor))
  ([interval-ms randomization-factor]
   (check-interval! interval-ms)
   (check-randomization-factor! randomization-factor)
   (fn [attempt]
     (check-attempt! attempt)
     (->long (randomize interval-ms randomization-factor)))))

(defn- uncapped-exponential [initial-ms multiplier]
  (backoff initial-ms (fn [ms] (->long (* (double ms) (double multiplier))))))

(defn exponential
  "Waits `initial-ms`, then multiplies the previous wait by `multiplier`
   (truncating to whole millis) for each further attempt, capped at `max-ms`."
  ([] (exponential default-interval-ms))
  ([initial-ms] (exponential initial-ms default-multiplier))
  ([initial-ms multiplier] (exponential initial-ms multiplier Long/MAX_VALUE))
  ([initial-ms multiplier max-ms]
   (check-interval! initial-ms)
   (check-multiplier! multiplier)
   (check-interval! max-ms)
   (let [f (uncapped-exponential initial-ms multiplier)]
     (fn [attempt]
       (min (long (f attempt)) (long max-ms))))))

(defn exponential-random
  "Exponential backoff with each interval randomized by `randomization-factor`,
   then capped at `max-ms`."
  ([] (exponential-random default-interval-ms))
  ([initial-ms] (exponential-random initial-ms default-multiplier))
  ([initial-ms multiplier]
   (exponential-random initial-ms multiplier default-randomization-factor))
  ([initial-ms multiplier randomization-factor]
   (exponential-random initial-ms multiplier randomization-factor Long/MAX_VALUE))
  ([initial-ms multiplier randomization-factor max-ms]
   (check-interval! initial-ms)
   (check-multiplier! multiplier)
   (check-randomization-factor! randomization-factor)
   (check-interval! max-ms)
   (let [f (uncapped-exponential initial-ms multiplier)]
     (fn [attempt]
       (min (->long (randomize (f attempt) randomization-factor))
            (long max-ms))))))
