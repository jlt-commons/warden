;; Copyright 2026 the warden authors.
;; Portions derived from resilience4j (CircuitBreaker, CircuitBreakerConfig,
;; CircuitBreakerStateMachine, CircuitBreakerMetrics), Copyright 2020 Robert
;; Winkler, Bohdan Storozhuk, Mahmoud Romeh, Dan Maas and others.
;; Licensed under the Apache License, Version 2.0.

(ns warden.circuit-breaker
  "A circuit breaker: stops calling a failing dependency for a while, then
   lets a few trial calls through to see whether it has recovered.

   (def cb (circuit-breaker {:name \"backend\" :failure-rate-threshold 50}))
   (execute cb #(fetch!))
   (state cb) ;=> :closed

   States:
     :closed       calls pass; outcomes are recorded in a sliding window, and
                   the breaker opens when the failure rate or slow-call rate
                   reaches its threshold
     :open         calls are rejected with a :call-not-permitted error until
                   the wait duration passes, then the next call moves the
                   breaker to :half-open
     :half-open    a limited number of trial calls pass; their outcome
                   closes or reopens the breaker
     :disabled     always permits, records nothing
     :forced-open  always rejects
     :metrics-only always permits, records outcomes, never transitions

   Config (defaults in parentheses):
     :name                          instance name (\"circuit-breaker\")
     :failure-rate-threshold        percent of failed calls that opens (50)
     :slow-call-rate-threshold      percent of slow calls that opens (100)
     :slow-call-duration-ms         calls slower than this are slow (60000)
     :sliding-window-type           :count or :time (:count)
     :sliding-window-size           calls, or seconds for :time (100)
     :minimum-calls                 calls needed before rates count (100)
     :permitted-calls-in-half-open  trial calls in :half-open (10)
     :max-wait-in-half-open-ms      move back to :open after this long in
                                    :half-open; 0 waits forever (0)
     :wait-in-open-ms               time spent in :open (60000)
     :wait-interval-fn              (fn [attempt] ms) used instead of
                                    :wait-in-open-ms; attempt counts the
                                    consecutive openings. Giving both is an
                                    IllegalStateException
     :record-exception?             (fn [t]) true records t as a failure,
                                    false as a success (always true)
     :ignore-exception?             (fn [t]) true neither records t nor
                                    counts the call (always false)
     :record-result?                (fn [result]) true records a returned
                                    value as a failure
     :clock                         (fn [] nanos), monotonic (System/nanoTime)
     :on-event                      (fn [event]) receives :success, :error,
                                    :ignored-error, :call-not-permitted,
                                    :state-transition, :failure-rate-exceeded,
                                    :slow-call-rate-exceeded and :reset.
                                    In :disabled and :forced-open only
                                    :state-transition and :reset are
                                    published. In :metrics-only each
                                    *-rate-exceeded event is published once.

   Manual transitions follow resilience4j's transition table: :closed cannot
   move to :half-open, and :metrics-only cannot move to :open or :half-open.
   An illegal transition throws an :illegal-state-transition error."
  (:refer-clojure :exclude [reset!])
  (:require [warden.impl.util :as u]
            [warden.impl.window :as window]))

(def defaults
  {:name                         "circuit-breaker"
   :failure-rate-threshold       50
   :slow-call-rate-threshold     100
   :slow-call-duration-ms        60000
   :sliding-window-type          :count
   :sliding-window-size          100
   :minimum-calls                100
   :permitted-calls-in-half-open 10
   :max-wait-in-half-open-ms     0
   :wait-in-open-ms              60000
   :record-exception?            (constantly true)
   :ignore-exception?            (constantly false)
   :record-result?               nil
   :clock                        u/nano-time})

(defrecord CircuitBreaker [name config state])

(defn- validate! [{:keys [failure-rate-threshold slow-call-rate-threshold
                          slow-call-duration-ms sliding-window-type
                          sliding-window-size minimum-calls
                          permitted-calls-in-half-open max-wait-in-half-open-ms
                          wait-in-open-ms wait-interval-fn]}]
  (u/check! (and (number? failure-rate-threshold)
                 (< 0 failure-rate-threshold) (<= failure-rate-threshold 100))
            "failure-rate-threshold must be between 1 and 100")
  (u/check! (and (number? slow-call-rate-threshold)
                 (< 0 slow-call-rate-threshold) (<= slow-call-rate-threshold 100))
            "slow-call-rate-threshold must be between 1 and 100")
  (u/check! (and (number? slow-call-duration-ms) (>= slow-call-duration-ms 1))
            "slow-call-duration-ms must be at least 1")
  (u/check! (#{:count :time} sliding-window-type)
            "sliding-window-type must be :count or :time")
  (u/check! (u/positive-int? sliding-window-size)
            "sliding-window-size must be a positive integer")
  (u/check! (u/positive-int? minimum-calls)
            "minimum-calls must be a positive integer")
  (u/check! (u/positive-int? permitted-calls-in-half-open)
            "permitted-calls-in-half-open must be a positive integer")
  (u/check! (u/non-negative? max-wait-in-half-open-ms)
            "max-wait-in-half-open-ms must not be negative")
  (when-not wait-interval-fn
    (u/check! (and (number? wait-in-open-ms) (>= wait-in-open-ms 1))
              "wait-in-open-ms must be at least 1")))

;; ---------------------------------------------------------------------------
;; The state machine, as pure functions over a state map:
;;   {:state kw :window w :min-calls n :attempts n :not-permitted n
;;    :open-until nanos :half-open-permits n :half-open-until nanos
;;    :events [...]}
;; Each operation starts with an empty :events vector and appends what it
;; publishes, so a swap-vals! result carries exactly that operation's events.

(defn- closed-window [config]
  (let [{:keys [sliding-window-type sliding-window-size minimum-calls]} config]
    (if (= :count sliding-window-type)
      {:window (window/count-window sliding-window-size)
       :min-calls (min minimum-calls sliding-window-size)}
      {:window (window/time-window sliding-window-size)
       :min-calls minimum-calls})))

(defn- add-event [s event] (update s :events conj event))

(def ^:private legal-transitions
  "From state -> the states it may move to (resilience4j's StateTransition)."
  {:closed       #{:closed :open :disabled :metrics-only :forced-open}
   :half-open    #{:half-open :closed :open :disabled :metrics-only :forced-open}
   :open         #{:open :closed :half-open :disabled :metrics-only :forced-open}
   :forced-open  #{:forced-open :closed :open :disabled :metrics-only :half-open}
   :disabled     #{:disabled :closed :open :forced-open :half-open :metrics-only}
   :metrics-only #{:metrics-only :closed :forced-open :disabled}})

(defn- state-name [st] (.replace (.toUpperCase (name st)) "-" "_"))

(defn- transition [s config to now]
  (let [from (:state s)
        _    (when-not (contains? (legal-transitions from) to)
               (throw (u/error :illegal-state-transition (:name config)
                               (str "CircuitBreaker '" (:name config)
                                    "' tried an illegal state transition from "
                                    (state-name from) " to " (state-name to))
                               {:from from :to to})))
        ;; Every state starts with fresh metrics, except :open, which keeps
        ;; the metrics (and not-permitted count) of the state it came from.
        base {:state to
              :not-permitted (if (= :open to) (:not-permitted s 0) 0)
              :events (:events s)}
        s'   (case to
               (:closed :metrics-only)
               (merge base (closed-window config) {:attempts 0})

               :open
               (let [attempts (inc (:attempts s 0))
                     wait-ms  (if-let [f (:wait-interval-fn config)]
                                (f attempts)
                                (:wait-in-open-ms config))]
                 (merge base {:window     (:window s)
                              :min-calls  (:min-calls s)
                              :attempts   attempts
                              :open-until (+ now (u/millis->nanos wait-ms))}))

               :half-open
               (let [permitted (:permitted-calls-in-half-open config)
                     max-wait  (:max-wait-in-half-open-ms config)]
                 (merge base {:window            (window/count-window permitted)
                              :min-calls         (min (:minimum-calls config) permitted)
                              :attempts          (:attempts s 0)
                              :half-open-permits permitted
                              :half-open-until   (when (pos? max-wait)
                                                   (+ now (u/millis->nanos max-wait)))}))

               (:disabled :forced-open)
               (merge base {:window    (window/count-window 0)
                            :min-calls 0
                            :attempts  (if (= :forced-open to) (inc (:attempts s 0)) 0)}))]
    (if (= from to)
      s'
      (add-event s' {:warden/event :state-transition :from from :to to}))))

(defn- initial-state [config]
  (merge {:state :closed :attempts 0 :not-permitted 0 :events []}
         (closed-window config)))

(defn- not-permitted [s]
  (-> s
      (update :not-permitted inc)
      (assoc :permitted? false)
      (add-event {:warden/event :call-not-permitted})))

(defn- acquire* [s config now]
  (let [s (assoc s :permitted? true)]
    (case (:state s)
      (:closed :disabled :metrics-only) s
      :forced-open (not-permitted s)
      :open (if (> now (:open-until s))
              (recur (transition s config :half-open now) config now)
              (not-permitted s))
      :half-open (cond
                   (and (:half-open-until s) (>= now (:half-open-until s)))
                   (not-permitted (transition s config :open now))

                   (pos? (:half-open-permits s))
                   (update s :half-open-permits dec)

                   :else (not-permitted s)))))

(defn- acquire [s config now]
  (acquire* (assoc s :events []) config now))

(defn- release [s]
  (cond-> (assoc s :events [])
    (= :half-open (:state s)) (update :half-open-permits inc)))

(defn- threshold-check
  "One of :below-minimum-calls, :below-thresholds, or a set of what was
   exceeded (:failure-rate and/or :slow-call-rate)."
  [snap min-calls config]
  (if (or (zero? (:calls snap)) (< (:calls snap) min-calls))
    :below-minimum-calls
    (let [exceeded (cond-> #{}
                     (>= (:failure-rate snap) (:failure-rate-threshold config))
                     (conj :failure-rate)
                     (>= (:slow-call-rate snap) (:slow-call-rate-threshold config))
                     (conj :slow-call-rate))]
      (if (seq exceeded) exceeded :below-thresholds))))

(defn- exceeded-events [s exceeded snap]
  (cond-> s
    (exceeded :failure-rate)
    (add-event {:warden/event :failure-rate-exceeded :failure-rate (:failure-rate snap)})
    (exceeded :slow-call-rate)
    (add-event {:warden/event :slow-call-rate-exceeded :slow-call-rate (:slow-call-rate snap)})))

(defn- record [s config outcome duration now]
  (let [s (assoc s :events [])]
    (if (#{:disabled :forced-open} (:state s))
      s
      (let [s      (update s :window window/record outcome duration now)
            snap   (window/snapshot (:window s) now)
            result (threshold-check snap (:min-calls s) config)]
        (case (:state s)
          :closed (if (set? result)
                    (-> s (exceeded-events result snap) (transition config :open now))
                    s)
          :half-open (cond
                       (set? result) (transition s config :open now)
                       (= :below-thresholds result) (transition s config :closed now)
                       :else s)
          :metrics-only (if (set? result)
                          ;; published once per stay in :metrics-only
                          (let [fresh (reduce disj result (:exceeded s #{}))]
                            (-> s
                                (exceeded-events fresh snap)
                                (update :exceeded (fnil into #{}) fresh)))
                          s)
          :open s)))))

;; ---------------------------------------------------------------------------
;; Public API

(defn circuit-breaker
  "Creates a circuit breaker from a config map (see the namespace doc)."
  ([] (circuit-breaker {}))
  ([config]
   (when (and (contains? config :wait-in-open-ms) (contains? config :wait-interval-fn))
     (throw (IllegalStateException.
             (str ":wait-interval-fn and :wait-in-open-ms were both given; "
                  "use only one of them"))))
   (let [config (merge defaults config)]
     (validate! config)
     (->CircuitBreaker (:name config) config (atom (initial-state config))))))

(defn- now [^CircuitBreaker cb] ((:clock (:config cb))))

(def ^:private silent-states
  "States that publish only :state-transition and :reset events."
  #{:disabled :forced-open})

(def ^:private forced-events #{:state-transition :reset})

(defn- publish! [^CircuitBreaker cb s]
  (doseq [e (:events s)]
    (when (or (forced-events (:warden/event e)) (not (silent-states (:state s))))
      (u/emit! (:config cb) (assoc e :name (:name cb) :state (:state s))))))

(defn- update-state! [^CircuitBreaker cb f & args]
  (let [[_ s] (apply swap-vals! (:state cb) f args)]
    (publish! cb s)
    s))

(defn state
  "The breaker's current state keyword."
  [^CircuitBreaker cb]
  (:state @(:state cb)))

(defn metrics
  "A snapshot of the breaker's metrics. :failure-rate and :slow-call-rate are
   -1.0 until :minimum-calls calls are recorded."
  [^CircuitBreaker cb]
  (let [s    @(:state cb)
        snap (window/snapshot (:window s) (now cb))
        below? (or (zero? (:calls snap)) (< (:calls snap) (:min-calls s)))]
    (-> snap
        (dissoc :duration-nanos :average-duration-nanos)
        (assoc :state (:state s)
               :not-permitted (:not-permitted s))
        (cond-> below? (assoc :failure-rate -1.0 :slow-call-rate -1.0)))))

(defn- not-permitted-error [^CircuitBreaker cb st]
  (u/error :call-not-permitted (:name cb)
           (str "CircuitBreaker '" (:name cb) "' is "
                (state-name st) " and does not permit further calls")
           {:state st}))

(defn try-acquire-permission!
  "Asks for permission to make a call. Returns true when granted; a granted
   permission must be followed by on-success!, on-error!, on-result! or
   release-permission!."
  [^CircuitBreaker cb]
  (:permitted? (update-state! cb acquire (:config cb) (now cb))))

(defn acquire-permission!
  "Like try-acquire-permission!, but throws a :call-not-permitted error."
  [^CircuitBreaker cb]
  (let [s (update-state! cb acquire (:config cb) (now cb))]
    (when-not (:permitted? s)
      (throw (not-permitted-error cb (:state s))))
    nil))

(defn release-permission!
  "Gives back a permission without recording an outcome."
  [^CircuitBreaker cb]
  (update-state! cb release)
  nil)

(defn- outcome [^CircuitBreaker cb failed? duration-nanos]
  (let [slow? (> duration-nanos (u/millis->nanos (:slow-call-duration-ms (:config cb))))]
    (case [failed? slow?]
      [false false] :success
      [false true]  :slow-success
      [true false]  :error
      [true true]   :slow-error)))

(defn- record! [^CircuitBreaker cb failed? duration-nanos]
  (update-state! cb record (:config cb) (outcome cb failed? duration-nanos)
                 duration-nanos (now cb)))

(defn- emit-call-event!
  "Publishes a per-call event unless the breaker is in a silent state."
  [^CircuitBreaker cb event]
  (when-not (silent-states (state cb))
    (u/emit! (:config cb) (assoc event :name (:name cb)))))

(defn on-success!
  "Records a successful call that took `duration-nanos`."
  [^CircuitBreaker cb duration-nanos]
  (emit-call-event! cb {:warden/event :success :duration-nanos duration-nanos})
  (record! cb false duration-nanos)
  nil)

(defn on-error!
  "Records a call that threw `t` after `duration-nanos`, honouring
   :ignore-exception? and :record-exception?."
  [^CircuitBreaker cb duration-nanos t]
  (let [{:keys [ignore-exception? record-exception?] :as config} (:config cb)
        cause (u/unwrap t)]
    (cond
      (ignore-exception? cause)
      (do (release-permission! cb)
          (emit-call-event! cb {:warden/event :ignored-error
                                :duration-nanos duration-nanos :error t}))

      (record-exception? cause)
      (do (emit-call-event! cb {:warden/event :error
                                :duration-nanos duration-nanos :error t})
          (record! cb true duration-nanos))

      :else (on-success! cb duration-nanos))
    nil))

(defn on-result!
  "Records a call that returned `result` after `duration-nanos`, honouring
   :record-result?."
  [^CircuitBreaker cb duration-nanos result]
  (let [{:keys [record-result?] :as config} (:config cb)]
    (if (and (some? result) record-result? (record-result? result))
      (do (emit-call-event! cb {:warden/event :error
                                :duration-nanos duration-nanos :result result})
          (record! cb true duration-nanos))
      (on-success! cb duration-nanos))
    nil))

(defn execute
  "Calls `f` with no arguments if the breaker permits it, recording the outcome.
   Throws a :call-not-permitted error when the breaker rejects the call."
  [^CircuitBreaker cb f]
  (acquire-permission! cb)
  (let [clock (:clock (:config cb))
        start (clock)
        result (try
                 (f)
                 (catch Exception e
                   (on-error! cb (- (clock) start) e)
                   (throw e)))]
    (on-result! cb (- (clock) start) result)
    result))

(defn decorate
  "Wraps `f` so every call goes through `cb`."
  [^CircuitBreaker cb f]
  (fn [& args] (execute cb #(apply f args))))

(defn- transition-to! [^CircuitBreaker cb to]
  (update-state! cb (fn [s] (transition (assoc s :events []) (:config cb) to (now cb))))
  nil)

(defn transition-to-closed!       [cb] (transition-to! cb :closed))
(defn transition-to-open!         [cb] (transition-to! cb :open))
(defn transition-to-half-open!    [cb] (transition-to! cb :half-open))
(defn transition-to-disabled!     [cb] (transition-to! cb :disabled))
(defn transition-to-forced-open!  [cb] (transition-to! cb :forced-open))
(defn transition-to-metrics-only! [cb] (transition-to! cb :metrics-only))

(defn reset!
  "Returns the breaker to :closed with empty metrics."
  [^CircuitBreaker cb]
  (let [[old _] (reset-vals! (:state cb) (initial-state (:config cb)))]
    (when (not= :closed (:state old))
      (u/emit! (:config cb) {:warden/event :state-transition :name (:name cb)
                             :from (:state old) :to :closed :state :closed}))
    (u/emit! (:config cb) {:warden/event :reset :name (:name cb) :state :closed})
    nil))
