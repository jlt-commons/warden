;; Copyright 2026 the warden authors.
;; Portions derived from resilience4j (RateLimiter, RateLimiterConfig,
;; AtomicRateLimiter), Copyright 2020 Robert Winkler, Bohdan Storozhuk,
;; Mahmoud Romeh, Dan Maas and others.
;; Licensed under the Apache License, Version 2.0.

(ns warden.rate-limiter
  "Limits how many calls are made per period.

   (def rl (rate-limiter {:name \"api\" :limit-for-period 10
                          :limit-refresh-period-ms 1000 :timeout-ms 100}))
   (execute rl #(call-api!))

   Time is split into cycles of :limit-refresh-period-ms. Each cycle grants
   :limit-for-period permissions; unused ones do not carry over. A call that
   finds none left waits for a later cycle if it can get one within
   :timeout-ms, and otherwise fails with a :request-not-permitted error. A
   caller interrupted while it waits gets an :acquire-permission-cancelled
   error instead. Waiting calls reserve their permission, so callers are
   served in order. Waits are measured on :clock, so a fake clock also drives
   waiting callers.

   change-limit-for-period! and change-timeout! reconfigure a live limiter;
   `config` returns the current config.

   Config:
     :name                     instance name (\"rate-limiter\")
     :limit-for-period         permissions per cycle (50)
     :limit-refresh-period-ms  cycle length (500)
     :timeout-ms               how long a call may wait (5000)
     :clock                    (fn [] nanos), monotonic (System/nanoTime)
     :on-event                 (fn [event]) receives :success and :failure"
  (:require [warden.impl.util :as u]))

(def defaults
  {:name                    "rate-limiter"
   :limit-for-period        50
   :limit-refresh-period-ms 500
   :timeout-ms              5000
   :clock                   u/nano-time})

;; state: {:config {...} :limits {...} :cycle n :permissions n :nanos-to-wait n}
(defrecord RateLimiter [name config start-nanos state waiting])

(def ^:private max-ms
  "The longest duration, in milliseconds, whose nanoseconds fit in a long."
  (quot Long/MAX_VALUE 1000000))

(defn- check-limit! [limit-for-period]
  (u/check! (u/positive-int? limit-for-period)
            "limit-for-period must be a positive integer"))

(defn- check-timeout! [timeout-ms]
  (u/check! (u/non-negative? timeout-ms) "timeout-ms must not be negative")
  (u/check! (<= timeout-ms max-ms) "timeout-ms too large"))

(defn- validate! [{:keys [limit-for-period limit-refresh-period-ms timeout-ms]}]
  (check-limit! limit-for-period)
  (u/check! (and (number? limit-refresh-period-ms) (>= limit-refresh-period-ms 1))
            "limit-refresh-period-ms must be at least 1")
  (u/check! (<= limit-refresh-period-ms max-ms) "limit-refresh-period-ms too large")
  (check-timeout! timeout-ms))

(defn- limits [config]
  {:period-nanos (u/millis->nanos (:limit-refresh-period-ms config))
   :per-cycle    (long (:limit-for-period config))
   :timeout-nanos (u/millis->nanos (:timeout-ms config))})

(defn rate-limiter
  "Creates a rate limiter from a config map (see the namespace doc)."
  ([] (rate-limiter {}))
  ([config]
   (let [config (merge defaults config)]
     (validate! config)
     (->RateLimiter (:name config) config ((:clock config))
                    (atom {:config        config
                           :limits        (limits config)
                           :cycle         0
                           :permissions   (long (:limit-for-period config))
                           :nanos-to-wait 0})
                    (atom 0)))))

(defn- elapsed ^long [^RateLimiter rl]
  (- ((:clock (:config rl))) (:start-nanos rl)))

(defn- div-ceil ^long [^long x ^long y]
  (quot (+ x y -1) y))

(defn- nanos-to-wait
  [permits period-nanos per-cycle available now cycle]
  (if (>= available permits)
    0
    (let [next-cycle-nanos (* (inc cycle) period-nanos)
          to-next-cycle    (- next-cycle-nanos now)
          at-next-cycle    (+ available per-cycle)
          full-cycles      (div-ceil (- permits at-next-cycle) per-cycle)]
      (+ (* full-cycles period-nanos) to-next-cycle))))

(defn- next-state
  "The state after trying to reserve `permits`, waiting at most
   `timeout-nanos`; :nanos-to-wait says how long the caller must wait."
  [{:keys [limits] :as s} permits timeout-nanos now]
  (let [{:keys [period-nanos per-cycle]} limits
        current-cycle (quot now period-nanos)
        [cycle available] (if (= current-cycle (:cycle s))
                            [(:cycle s) (:permissions s)]
                            (let [elapsed-cycles (- current-cycle (:cycle s))]
                              [current-cycle
                               (min (+ (:permissions s) (* elapsed-cycles per-cycle))
                                    per-cycle)]))
        wait (nanos-to-wait permits period-nanos per-cycle available now cycle)]
    (assoc s
           :cycle cycle
           :permissions (if (>= timeout-nanos wait) (- available permits) available)
           :nanos-to-wait wait)))

(defn config
  "The limiter's current config, including any runtime changes."
  [^RateLimiter rl]
  (:config @(:state rl)))

(defn- reconfigure! [^RateLimiter rl k v]
  (swap! (:state rl)
         (fn [s]
           (let [cfg (assoc (:config s) k v)]
             (assoc s :config cfg :limits (limits cfg)))))
  nil)

(defn change-limit-for-period!
  "Sets the permissions granted per cycle. Takes effect from the next cycle;
   permissions already granted or reserved in this one are kept."
  [^RateLimiter rl limit-for-period]
  (check-limit! limit-for-period)
  (reconfigure! rl :limit-for-period limit-for-period))

(defn change-timeout!
  "Sets how long later calls may wait for a permission, in milliseconds."
  [^RateLimiter rl timeout-ms]
  (check-timeout! timeout-ms)
  (reconfigure! rl :timeout-ms timeout-ms))

(defn- wait-for!
  "Waits until `nanos` have passed on the limiter's clock. Returns false when
   interrupted, leaving the thread's interrupt flag set."
  [^RateLimiter rl nanos]
  (swap! (:waiting rl) inc)
  (try
    (let [deadline (+ (elapsed rl) nanos)]
      (loop []
        (let [remaining (- deadline (elapsed rl))]
          (when (pos? remaining)
            (u/sleep-nanos! remaining)
            (recur)))))
    true
    (catch InterruptedException _
      (.interrupt (Thread/currentThread))
      false)
    (finally
      (swap! (:waiting rl) dec))))

(defn acquire-permission!
  "Reserves `permits` (default 1), waiting up to `timeout-ms` (default from the
   config). Returns true when they were obtained."
  ([rl] (acquire-permission! rl 1))
  ([rl permits] (acquire-permission! rl permits (:timeout-ms (config rl))))
  ([^RateLimiter rl permits timeout-ms]
   (let [timeout (u/millis->nanos timeout-ms)
         now     (elapsed rl)
         s       (swap! (:state rl) next-state permits timeout now)
         wait    (:nanos-to-wait s)
         ok?     (cond
                   (<= wait 0) true
                   (>= timeout wait) (wait-for! rl wait)
                   :else (do (wait-for! rl timeout) false))]
     (u/emit! (:config rl) {:warden/event (if ok? :success :failure)
                            :name (:name rl) :permits permits})
     ok?)))

(defn reserve-permission!
  "Reserves `permits` (default 1) without waiting. Returns the nanoseconds the
   caller must wait before using them, or -1 when they cannot be had within
   the configured timeout."
  ([rl] (reserve-permission! rl 1))
  ([^RateLimiter rl permits]
   (let [timeout (u/millis->nanos (:timeout-ms (config rl)))
         s       (swap! (:state rl) next-state permits timeout (elapsed rl))
         wait    (:nanos-to-wait s)
         ok?     (<= wait timeout)]
     (u/emit! (:config rl) {:warden/event (if ok? :success :failure)
                            :name (:name rl) :permits permits})
     (if ok? (max wait 0) -1))))

(defn metrics
  "Available permissions (negative while callers hold reservations), the
   nanoseconds a call for one permission would wait, the current cycle and
   the number of callers waiting for one."
  [^RateLimiter rl]
  (let [s (next-state @(:state rl) 1 -1 (elapsed rl))]
    {:available-permissions (:permissions s)
     :cycle                 (:cycle s)
     :nanos-to-wait         (:nanos-to-wait s)
     :waiting-threads       @(:waiting rl)}))

(defn drain-permissions!
  "Spends every permission left in the current cycle."
  [^RateLimiter rl]
  (let [now (elapsed rl)]
    (swap! (:state rl)
           (fn [s]
             (let [s (next-state s 0 0 now)]
               (assoc s :permissions (min 0 (:permissions s)))))))
  nil)

(defn- not-permitted-error [^RateLimiter rl]
  (u/error :request-not-permitted (:name rl)
           (str "RateLimiter '" (:name rl) "' does not permit further calls")))

(defn- cancelled-error [^RateLimiter rl]
  (u/error :acquire-permission-cancelled (:name rl)
           "Thread was interrupted while waiting for a permission"))

(defn wait-for-permission!
  "Acquires `permits` (default 1) or throws: an :acquire-permission-cancelled
   error when the thread is interrupted (its interrupt flag stays set), and a
   :request-not-permitted error when none arrives within the timeout."
  ([rl] (wait-for-permission! rl 1))
  ([^RateLimiter rl permits]
   (let [ok? (acquire-permission! rl permits)]
     (when (.isInterrupted (Thread/currentThread))
       (throw (cancelled-error rl)))
     (when-not ok?
       (throw (not-permitted-error rl))))
   nil))

(defn execute
  "Calls `f` with no arguments once a permission is obtained. Throws as
   wait-for-permission! does when none is obtained."
  ([rl f] (execute rl 1 f))
  ([^RateLimiter rl permits f]
   (wait-for-permission! rl permits)
   (f)))

(defn decorate
  "Wraps `f` so every call takes a permission from `rl` first."
  [^RateLimiter rl f]
  (fn [& args] (execute rl #(apply f args))))
