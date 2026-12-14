(ns warden.circuit-breaker-test
  (:require [clojure.test :refer [deftest is testing]]
            [warden.circuit-breaker :as cb]
            [warden.core :as w]
            [warden.interval :as interval]))

(defn- fake-clock []
  (let [t (atom 0)]
    {:clock (fn [] @t)
     :advance! (fn [ms] (swap! t + (* ms 1000000)))}))

(defn- fail! [c]
  (try (cb/execute c #(throw (ex-info "boom" {}))) (catch Exception e e)))

(defn- succeed! [c] (cb/execute c (constantly :ok)))

(defn- events [] (let [a (atom [])] [a #(swap! a conj %)]))

(deftest closed-by-default-and-passes-results
  (let [c (cb/circuit-breaker)]
    (is (= :closed (cb/state c)))
    (is (= :ok (succeed! c)))
    (is (= 1 (:calls (cb/metrics c))))))

(deftest opens-when-failure-rate-reaches-threshold
  (let [c (cb/circuit-breaker {:minimum-calls 4 :sliding-window-size 4
                               :failure-rate-threshold 50})]
    (succeed! c)
    (succeed! c)
    (fail! c)
    (is (= :closed (cb/state c)) "below minimum calls")
    (is (= -1.0 (:failure-rate (cb/metrics c))))
    (fail! c)
    (is (= :open (cb/state c)))
    (is (= 50.0 (:failure-rate (cb/metrics c))))))

(deftest open-rejects-without-calling
  (let [c (cb/circuit-breaker {:minimum-calls 1 :sliding-window-size 1})
        calls (atom 0)]
    (fail! c)
    (let [e (try (cb/execute c #(swap! calls inc)) (catch Exception e e))]
      (is (w/call-not-permitted? e))
      (is (= :open (:state (ex-data e))))
      (is (zero? @calls))
      (is (= 1 (:not-permitted (cb/metrics c)))))))

(deftest half-open-after-wait-and-closes-on-success
  (let [{:keys [clock advance!]} (fake-clock)
        [evs on-event] (events)
        c (cb/circuit-breaker {:minimum-calls 2 :sliding-window-size 2
                               :wait-in-open-ms 1000
                               :permitted-calls-in-half-open 2
                               :clock clock :on-event on-event})]
    (fail! c) (fail! c)
    (is (= :open (cb/state c)))
    (advance! 999)
    (is (w/call-not-permitted? (fail! c)))
    (advance! 1)
    (is (w/call-not-permitted? (fail! c)) "the wait must have passed, not just been reached")
    (advance! 1)
    (succeed! c)
    (is (= :half-open (cb/state c)))
    (succeed! c)
    (is (= :closed (cb/state c)))
    (is (= [[:closed :open] [:open :half-open] [:half-open :closed]]
           (->> @evs
                (filter #(= :state-transition (:warden/event %)))
                (map (juxt :from :to)))))))

(deftest half-open-reopens-on-failure-and-limits-trial-calls
  (let [{:keys [clock advance!]} (fake-clock)
        c (cb/circuit-breaker {:minimum-calls 1 :sliding-window-size 1
                               :wait-in-open-ms 10
                               :permitted-calls-in-half-open 2
                               :clock clock})]
    (fail! c)
    (advance! 11)
    (is (cb/try-acquire-permission! c))
    (is (cb/try-acquire-permission! c))
    (is (not (cb/try-acquire-permission! c)) "only two trial calls")
    (cb/release-permission! c)
    (is (cb/try-acquire-permission! c))
    (cb/on-error! c 0 (ex-info "x" {}))
    (cb/on-error! c 0 (ex-info "x" {}))
    (is (= :open (cb/state c)))))

(deftest wait-interval-fn-grows-open-duration
  (let [{:keys [clock advance!]} (fake-clock)
        c (cb/circuit-breaker {:minimum-calls 1 :sliding-window-size 1
                               :permitted-calls-in-half-open 1
                               :wait-interval-fn (interval/exponential 100 2.0)
                               :clock clock})]
    (fail! c)
    (advance! 101)
    (fail! c)                           ; half-open trial fails, reopens
    (is (= :open (cb/state c)))
    (advance! 100)
    (is (w/call-not-permitted? (fail! c)) "second opening waits 200ms")
    (advance! 101)
    (is (= :ok (succeed! c)))
    (is (= :closed (cb/state c)))))

(deftest max-wait-in-half-open-reopens
  (let [{:keys [clock advance!]} (fake-clock)
        c (cb/circuit-breaker {:minimum-calls 1 :sliding-window-size 1
                               :wait-in-open-ms 10
                               :permitted-calls-in-half-open 5
                               :max-wait-in-half-open-ms 50
                               :clock clock})]
    (fail! c)
    (cb/transition-to-half-open! c)
    (advance! 50)
    (is (not (cb/try-acquire-permission! c)))
    (is (= :open (cb/state c)))))

(deftest slow-calls-open-the-breaker
  (let [{:keys [clock advance!]} (fake-clock)
        c (cb/circuit-breaker {:minimum-calls 2 :sliding-window-size 2
                               :slow-call-duration-ms 100
                               :slow-call-rate-threshold 100
                               :clock clock})]
    (cb/execute c #(advance! 150))
    (cb/execute c #(advance! 150))
    (is (= :open (cb/state c)))
    (is (= 100.0 (:slow-call-rate (cb/metrics c))))
    (is (zero? (:failed (cb/metrics c))))))

(deftest exception-predicates
  (testing "ignored exceptions are not recorded"
    (let [c (cb/circuit-breaker {:minimum-calls 1 :sliding-window-size 1
                                 :ignore-exception? #(:ignore (ex-data %))})]
      (try (cb/execute c #(throw (ex-info "x" {:ignore true}))) (catch Exception _))
      (is (zero? (:calls (cb/metrics c))))
      (is (= :closed (cb/state c)))))
  (testing "exceptions not recorded as failures count as successes"
    (let [c (cb/circuit-breaker {:minimum-calls 1 :sliding-window-size 1
                                 :record-exception? (constantly false)})]
      (fail! c)
      (is (= {:calls 1 :successful 1} (select-keys (cb/metrics c) [:calls :successful])))
      (is (= :closed (cb/state c)))))
  (testing "results can be recorded as failures"
    (let [c (cb/circuit-breaker {:minimum-calls 1 :sliding-window-size 1
                                 :record-result? #{:bad}})]
      (is (= :bad (cb/execute c (constantly :bad))))
      (is (= :open (cb/state c))))))

(deftest count-window-slides
  (let [c (cb/circuit-breaker {:minimum-calls 3 :sliding-window-size 3
                               :failure-rate-threshold 100})]
    (fail! c) (succeed! c) (succeed! c)
    (succeed! c)
    (is (= {:calls 3 :failed 0} (select-keys (cb/metrics c) [:calls :failed])))))

(deftest time-window-expires-old-buckets
  (let [{:keys [clock advance!]} (fake-clock)
        c (cb/circuit-breaker {:sliding-window-type :time :sliding-window-size 2
                               :minimum-calls 3 :clock clock})]
    (fail! c)
    (advance! 1000)
    (fail! c)
    (is (= 2 (:calls (cb/metrics c))))
    (advance! 1000)
    (is (= 1 (:calls (cb/metrics c))))
    (succeed! c)
    (succeed! c)
    (is (= :closed (cb/state c)) "only one failure in the last two seconds")))

(deftest special-states
  (let [c (cb/circuit-breaker {:minimum-calls 1 :sliding-window-size 1})]
    (cb/transition-to-disabled! c)
    (fail! c)
    (is (= :closed (do (cb/transition-to-closed! c) (cb/state c))))
    (cb/transition-to-forced-open! c)
    (is (w/call-not-permitted? (try (succeed! c) (catch Exception e e))))
    (cb/transition-to-metrics-only! c)
    (fail! c)
    (is (= :metrics-only (cb/state c)))
    (is (= 1 (:failed (cb/metrics c))))
    (cb/reset! c)
    (is (= :closed (cb/state c)))
    (is (zero? (:calls (cb/metrics c))))))

(deftest concurrent-calls-are-all-recorded
  (let [c (cb/circuit-breaker {:minimum-calls 1000 :sliding-window-size 1000})
        fs (doall (for [_ (range 8)]
                    (future (dotimes [_ 50] (succeed! c)))))]
    (run! deref fs)
    (is (= 400 (:calls (cb/metrics c))))))

(deftest rejects-bad-config
  (is (thrown? IllegalArgumentException (cb/circuit-breaker {:failure-rate-threshold 0})))
  (is (thrown? IllegalArgumentException (cb/circuit-breaker {:sliding-window-type :nope})))
  (is (thrown? IllegalArgumentException (cb/circuit-breaker {:minimum-calls 0}))))

;; ===========================================================================
;; Cases ported from resilience4j's circuit breaker test suite
;; (CircuitBreakerStateMachineTest, CircuitBreakerTest, CircuitBreakerConfigTest).
;; Each deftest is named after the Java test it ports. Durations given to
;; on-success!/on-error! are nanoseconds; the fake clock advances in millis.

(def ^:private sec 1000000000)

(defn- nfe
  "Stands in for java.lang.NumberFormatException, the ignored exception."
  []
  (ex-info "number format" {:nfe true}))

(defn- rte [] (ex-info "runtime" {}))

(defn- event-log []
  (let [a (atom [])]
    {:log a
     :on-event #(swap! a conj %)
     :count (fn [kind] (count (filter #(= kind (:warden/event %)) @a)))}))

(defn- sm
  "The breaker every state-machine case starts from: time-based window of 20
   seconds, 5 minimum calls, 4 trial calls, 5s open, 1s max in half-open,
   slow calls above 4s, NFEs ignored."
  ([] (sm {}))
  ([overrides]
   (let [{:keys [clock advance!]} (fake-clock)
         evs (event-log)
         ;; an override of nil removes that key
         c (cb/circuit-breaker
            (into {} (remove (comp nil? val))
             (merge {:name "testName"
                    :failure-rate-threshold 50
                    :permitted-calls-in-half-open 4
                    :slow-call-duration-ms 4000
                    :slow-call-rate-threshold 50
                    :max-wait-in-half-open-ms 1000
                    :sliding-window-type :time
                    :sliding-window-size 20
                    :minimum-calls 5
                    :wait-in-open-ms 5000
                    :ignore-exception? #(boolean (:nfe (ex-data %)))
                    :clock clock
                    :on-event (:on-event evs)}
                   overrides)))]
     (assoc evs :cb c :advance! advance!))))

(defn- metrics-are?
  "Mirrors assertCircuitBreakerMetricsEqualTo: failure rate, successful,
   buffered, failed and not-permitted calls."
  [c failure-rate successful buffered failed not-permitted]
  (let [m (cb/metrics c)]
    (and (== failure-rate (:failure-rate m))
         (= successful (:successful m))
         (= buffered (:calls m))
         (= failed (:failed m))
         (= not-permitted (:not-permitted m)))))

(defn- reset-metrics? [c] (metrics-are? c -1 0 0 0 0))

(defn- not-permitted-thrown? [c]
  (try (cb/acquire-permission! c) false
       (catch Exception e (w/call-not-permitted? e))))

(defn- open-half-open! [c]
  (cb/transition-to-open! c)
  (cb/transition-to-half-open! c))

;; --- CircuitBreakerStateMachineTest -----------------------------------------

(deftest should-return-the-correct-name
  (is (= "testName" (:name (:cb (sm))))))

(deftest should-throw-call-not-permitted-when-state-is-open
  (let [{c :cb} (sm)]
    (cb/transition-to-open! c)
    (is (not-permitted-thrown? c))
    (is (= 1 (:not-permitted (cb/metrics c))))))

(deftest should-throw-call-not-permitted-when-state-is-forced-open
  (let [{c :cb} (sm)]
    (cb/transition-to-forced-open! c)
    (is (not-permitted-thrown? c))
    (is (= 1 (:not-permitted (cb/metrics c))))))

(deftest should-increase-counter-on-release-permission
  (let [{c :cb} (sm)]
    (open-half-open! c)
    (is (= [true true true true false false]
           (repeatedly 6 #(cb/try-acquire-permission! c))))
    (cb/release-permission! c)
    (is (true? (cb/try-acquire-permission! c)))))

(deftest should-throw-call-not-permitted-when-no-further-test-calls-are-permitted
  (let [{c :cb} (sm)]
    (open-half-open! c)
    (is (= [true true true true] (repeatedly 4 #(cb/try-acquire-permission! c))))
    (is (not-permitted-thrown? c))
    (is (= 1 (:not-permitted (cb/metrics c))))))

(deftest should-only-permit-four-calls-in-half-open-state
  (let [{c :cb} (sm)]
    (is (reset-metrics? c))
    (open-half-open! c)
    (is (= :half-open (cb/state c)))
    (is (= [true true true true false false]
           (repeatedly 6 #(cb/try-acquire-permission! c))))
    (open-half-open! c)
    (is (= [true true true true false false]
           (repeatedly 6 #(cb/try-acquire-permission! c))))))

(deftest should-open-after-failure-rate-threshold-exceeded-2
  (let [{c :cb advance! :advance!} (sm)]
    (cb/on-success! c 0) (advance! 1000)
    (cb/on-success! c 0) (advance! 1000)
    (cb/on-success! c 0) (advance! 1000)
    (cb/on-error! c 0 (rte)) (advance! 1000)
    (cb/on-error! c 0 (rte))
    (is (= :closed (cb/state c)))
    (advance! 1000)
    (is (= :closed (cb/state c)))
    (cb/on-error! c 0 (rte))
    (is (= :open (cb/state c)))))

(deftest should-open-after-failure-rate-threshold-exceeded
  (let [{c :cb cnt :count} (sm)]
    (is (cb/try-acquire-permission! c))
    (is (= :closed (cb/state c)))
    (is (reset-metrics? c))
    (is (cb/try-acquire-permission! c))
    (cb/on-error! c 0 (rte))
    (is (= :closed (cb/state c)))
    (is (metrics-are? c -1 0 1 1 0))
    (is (cb/try-acquire-permission! c))
    (cb/on-error! c 0 (rte))
    (is (= :closed (cb/state c)))
    (is (metrics-are? c -1 0 2 2 0))
    (is (cb/try-acquire-permission! c))
    (cb/on-error! c 0 (rte))
    (is (= :closed (cb/state c)))
    (is (metrics-are? c -1 0 3 3 0))
    (is (cb/try-acquire-permission! c))
    (cb/on-success! c 0)
    (is (= :closed (cb/state c)))
    (is (metrics-are? c -1 1 4 3 0))
    (cb/on-success! c 0)
    (is (= :open (cb/state c)))
    (is (= 5 (:calls (cb/metrics c))))
    (is (= 3 (:failed (cb/metrics c))))
    (is (== 60.0 (:failure-rate (cb/metrics c))))
    (is (metrics-are? c 60.0 2 5 3 0))
    (is (= 1 (cnt :failure-rate-exceeded)))
    (is (false? (cb/try-acquire-permission! c)))
    (is (metrics-are? c 60.0 2 5 3 1))))

(deftest should-open-after-slow-call-rate-threshold-exceeded
  (let [{c :cb} (sm)]
    (is (= :closed (cb/state c)))
    (is (reset-metrics? c))
    (is (cb/try-acquire-permission! c))
    (cb/on-error! c (* 5 sec) (rte))
    (is (= :closed (cb/state c)))
    (is (cb/try-acquire-permission! c))
    (cb/on-success! c (* 5 sec))
    (is (= :closed (cb/state c)))
    (is (cb/try-acquire-permission! c))
    (cb/on-error! c 100000000 (rte))
    (is (= :closed (cb/state c)))
    (is (cb/try-acquire-permission! c))
    (cb/on-success! c 100000000)
    (is (= :closed (cb/state c)))
    (cb/on-success! c (* 5 sec))
    (is (= :open (cb/state c)))
    (is (= 5 (:calls (cb/metrics c))))
    (is (= 3 (:slow (cb/metrics c))))
    (is (== 60.0 (:slow-call-rate (cb/metrics c))))))

(deftest should-open-after-slow-call-rate-threshold-exceeded-using-mock-clock
  (let [{c :cb advance! :advance!} (sm)
        consumer (cb/decorate c (fn [secs] (advance! (* 1000 secs))))
        check (fn [calls slow st]
                (is (= calls (:calls (cb/metrics c))))
                (is (= slow (:slow (cb/metrics c))))
                (is (= st (cb/state c))))]
    (is (= :closed (cb/state c)))
    (is (reset-metrics? c))
    (consumer 5) (check 1 1 :closed)
    (consumer 5) (check 2 2 :closed)
    (consumer 1) (check 3 2 :closed)
    (consumer 1) (check 4 2 :closed)
    (consumer 5) (check 5 3 :open)
    (is (== 60.0 (:slow-call-rate (cb/metrics c))))))

(deftest should-transition-to-half-open-after-wait-duration
  (let [{c :cb advance! :advance!} (sm)]
    (cb/transition-to-open! c)
    (is (reset-metrics? c))
    (is (= :open (cb/state c)))
    (is (false? (cb/try-acquire-permission! c)))
    (advance! 3000)
    (is (= :open (cb/state c)))
    (is (false? (cb/try-acquire-permission! c)))
    (is (metrics-are? c -1 0 0 0 2))
    (advance! 3000)
    (is (true? (cb/try-acquire-permission! c)))
    (is (= :half-open (cb/state c)))
    (is (reset-metrics? c) "half-open starts with fresh metrics")))

(deftest should-transition-to-half-open-after-wait-interval
  (let [{c :cb advance! :advance!}
        (sm {:sliding-window-type :count :sliding-window-size 5
             :wait-in-open-ms nil
             :wait-interval-fn (interval/exponential 5000)
             :ignore-exception? (constantly false)
             :record-exception? #(not (:nfe (ex-data %)))})]
    (cb/transition-to-open! c)
    (is (reset-metrics? c))
    (is (= :open (cb/state c)))
    (is (false? (cb/try-acquire-permission! c)))
    (advance! 3000)
    (is (= :open (cb/state c)))
    (is (false? (cb/try-acquire-permission! c)))
    (is (metrics-are? c -1 0 0 0 2))
    (advance! 3000)
    (is (true? (cb/try-acquire-permission! c)))
    (is (= :half-open (cb/state c)))
    (is (reset-metrics? c))
    (cb/transition-to-open! c)
    (advance! 6000)
    (is (= :open (cb/state c)) "second opening waits 7.5s")
    (is (false? (cb/try-acquire-permission! c)))
    (advance! 5000)
    (is (true? (cb/try-acquire-permission! c)))
    (is (= :half-open (cb/state c)))
    (is (reset-metrics? c))))

(deftest should-transition-back-to-open-state-when-failure-rate-is-above-threshold
  (let [{c :cb} (sm)]
    (open-half-open! c)
    (is (= :half-open (cb/state c)))
    (is (reset-metrics? c))
    (is (cb/try-acquire-permission! c)) (cb/on-error! c 0 (rte))
    (is (cb/try-acquire-permission! c)) (cb/on-error! c 0 (rte))
    (is (cb/try-acquire-permission! c)) (cb/on-success! c 0)
    (is (cb/try-acquire-permission! c)) (cb/on-error! c 0 (rte))
    (is (= :open (cb/state c)))
    (is (metrics-are? c 75.0 1 4 3 0))))

(deftest should-transition-back-to-open-state-when-slow-call-rate-is-above-threshold
  (let [{c :cb} (sm)]
    (open-half-open! c)
    (is (= :half-open (cb/state c)))
    (dotimes [_ 3]
      (is (cb/try-acquire-permission! c))
      (cb/on-success! c (* 5 sec)))
    (is (cb/try-acquire-permission! c))
    (cb/on-success! c sec)
    (is (= :open (cb/state c)))
    (is (= 3 (:slow (cb/metrics c))))
    (is (== 75.0 (:slow-call-rate (cb/metrics c))))
    (is (zero? (:failure-rate (cb/metrics c))))))

(deftest should-transition-back-to-closed-state-when-failure-is-below-threshold
  (let [{c :cb} (sm)]
    (open-half-open! c)
    (is (= :half-open (cb/state c)))
    (is (reset-metrics? c))
    (is (cb/try-acquire-permission! c)) (cb/on-error! c 0 (rte))
    (dotimes [_ 3]
      (is (cb/try-acquire-permission! c)) (cb/on-success! c 0))
    (is (cb/try-acquire-permission! c))
    (is (= :closed (cb/state c)))
    (is (reset-metrics? c))
    (is (cb/try-acquire-permission! c))
    (cb/on-success! c 0)
    (is (metrics-are? c -1 1 1 0 0))))

(deftest should-reset-metrics
  (let [{c :cb cnt :count} (sm)]
    (is (= :closed (cb/state c)))
    (is (reset-metrics? c))
    (cb/on-success! c 0)
    (cb/on-error! c 0 (rte))
    (is (metrics-are? c -1 1 2 1 0))
    (cb/reset! c)
    (is (= 1 (cnt :reset)))
    (is (reset-metrics? c))))

(deftest should-disable-circuit-breaker
  (let [{c :cb cnt :count} (sm)]
    (cb/transition-to-disabled! c)
    (is (= :disabled (cb/state c)))
    (is (reset-metrics? c))
    (is (cb/try-acquire-permission! c))
    (cb/on-success! c 0)
    (dotimes [_ 3]
      (is (cb/try-acquire-permission! c))
      (cb/on-error! c 0 (rte)))
    (cb/acquire-permission! c)
    (cb/on-error! c 0 (rte))
    (is (reset-metrics? c))
    (testing "a disabled breaker publishes no success or error events"
      (is (zero? (cnt :success)))
      (is (zero? (cnt :error)))
      (is (= 1 (cnt :state-transition))))))

(deftest should-force-open-circuit-breaker
  (let [{c :cb advance! :advance! cnt :count} (sm)]
    (cb/transition-to-forced-open! c)
    (is (= :forced-open (cb/state c)))
    (is (false? (cb/try-acquire-permission! c)))
    (advance! 6000)
    (is (false? (cb/try-acquire-permission! c)))
    (is (= :forced-open (cb/state c)))
    (is (metrics-are? c -1 0 0 0 2))
    (is (zero? (cnt :call-not-permitted)) "forced-open publishes no call events")))

(deftest should-release-permission-when-exception-ignored
  (let [{c :cb} (sm)]
    (open-half-open! c)
    (is (= :half-open (cb/state c)))
    (doseq [n [1 2 3]]
      (is (cb/try-acquire-permission! c))
      (cb/on-success! c 0)
      (is (= :half-open (cb/state c)))
      (is (metrics-are? c -1 n n 0 0)))
    (is (cb/try-acquire-permission! c))
    (cb/on-error! c 0 (nfe))
    (is (= :half-open (cb/state c)))
    (is (metrics-are? c -1 3 3 0 0))
    (is (cb/try-acquire-permission! c))
    (cb/on-error! c 0 (rte))
    (is (= :closed (cb/state c)))
    (is (reset-metrics? c))))

(deftest should-ignore-exceptions-and-then-transition-to-closed
  (let [{c :cb} (sm)]
    (open-half-open! c)
    (is (= :half-open (cb/state c)))
    (dotimes [_ 4]
      (is (cb/try-acquire-permission! c))
      (cb/on-error! c 0 (nfe))
      (is (= :half-open (cb/state c))))
    (is (reset-metrics? c))
    (dotimes [_ 3]
      (is (cb/try-acquire-permission! c))
      (cb/on-success! c 0)
      (is (= :half-open (cb/state c))))
    (is (metrics-are? c -1 3 3 0 0))
    (is (cb/try-acquire-permission! c))
    (cb/on-success! c 0)
    (is (= :closed (cb/state c)))
    (is (reset-metrics? c))))

(deftest should-not-allow-transition-from-closed-to-half-open
  (let [{c :cb} (sm)
        e (try (cb/transition-to-half-open! c) nil (catch Exception e e))]
    (is (= :illegal-state-transition (w/error-kind e)))
    (is (= "CircuitBreaker 'testName' tried an illegal state transition from CLOSED to HALF_OPEN"
           (ex-message e)))
    (is (= :closed (cb/state c)))))

(deftest should-reset-to-closed-state
  (let [{c :cb} (sm)]
    (cb/transition-to-open! c)
    (cb/reset! c)
    (is (= :closed (cb/state c)))))

(deftest should-reset-closed-state
  (let [{c :cb} (sm)]
    (cb/on-success! c 0)
    (cb/on-success! c 0)
    (is (= 2 (:successful (cb/metrics c))))
    (cb/reset! c)
    (is (= :closed (cb/state c)))
    (is (zero? (:successful (cb/metrics c))))))

(deftest should-reset-metrics-after-metrics-only-state-transition
  (let [{c :cb} (sm)]
    (cb/on-success! c 0)
    (cb/on-success! c 0)
    (is (= 2 (:successful (cb/metrics c))))
    (cb/transition-to-metrics-only! c)
    (is (= :metrics-only (cb/state c)))
    (is (zero? (:successful (cb/metrics c))))))

(deftest should-record-metrics-in-metrics-only-state
  (let [{c :cb log :log cnt :count} (sm)]
    (cb/transition-to-metrics-only! c)
    (is (cb/try-acquire-permission! c))
    (is (= :metrics-only (cb/state c)))
    (is (reset-metrics? c))
    (clojure.core/reset! log [])
    (doseq [n [1 2 3]]
      (is (cb/try-acquire-permission! c))
      (cb/on-error! c 0 (rte))
      (is (= n (cnt :error)))
      (is (= :metrics-only (cb/state c)))
      (is (metrics-are? c -1 0 n n 0)))
    (is (cb/try-acquire-permission! c))
    (cb/on-success! c 0)
    (is (= 1 (cnt :success)))
    (is (= :metrics-only (cb/state c)))
    (is (metrics-are? c -1 1 4 3 0))
    (cb/on-success! c 0)
    (is (= 2 (cnt :success)))
    (is (= :metrics-only (cb/state c)))
    (is (zero? (cnt :state-transition)))
    (is (= 1 (cnt :failure-rate-exceeded)))
    (is (= 5 (:calls (cb/metrics c))))
    (is (= 3 (:failed (cb/metrics c))))
    (is (== 60.0 (:failure-rate (cb/metrics c))))
    (is (metrics-are? c 60.0 2 5 3 0))
    (cb/on-error! c 0 (rte))
    (is (= 1 (cnt :failure-rate-exceeded)) "published once per stay in :metrics-only")
    (is (= 4 (cnt :error)))
    (is (= :metrics-only (cb/state c)))))

(deftest should-publish-each-event-once-in-metric-only-state
  (let [{c :cb cnt :count} (sm)]
    (cb/transition-to-metrics-only! c)
    (dotimes [_ 5] (cb/on-error! c (* 5 sec) (rte)))
    (is (= 1 (cnt :failure-rate-exceeded)))
    (is (= 1 (cnt :slow-call-rate-exceeded)))))

(defn- breaker-in
  "A fresh state-machine breaker moved into `st`."
  [st]
  (let [{c :cb} (sm)]
    (case st
      :closed nil
      :open (cb/transition-to-open! c)
      :half-open (open-half-open! c)
      :disabled (cb/transition-to-disabled! c)
      :forced-open (cb/transition-to-forced-open! c)
      :metrics-only (cb/transition-to-metrics-only! c))
    c))

(def ^:private all-states [:disabled :metrics-only :closed :open :forced-open :half-open])

(def ^:private transition-fns
  {:closed cb/transition-to-closed! :open cb/transition-to-open!
   :half-open cb/transition-to-half-open! :disabled cb/transition-to-disabled!
   :forced-open cb/transition-to-forced-open! :metrics-only cb/transition-to-metrics-only!})

(deftest all-circuit-breaker-states-allow-transition-to-metrics-only-mode
  (doseq [st all-states]
    (let [c (breaker-in st)]
      (cb/transition-to-metrics-only! c)
      (is (= :metrics-only (cb/state c)) (str "from " st)))))

(deftest all-circuit-breaker-states-allow-transition-to-its-own-state
  (doseq [st all-states]
    (let [c (breaker-in st)]
      ((transition-fns st) c)
      (is (= st (cb/state c))))))

(deftest circuit-breaker-does-not-publish-state-transition-events-for-internal-transitions
  (let [{c :cb cnt :count} (sm)]
    (doseq [[st expected] [[:open 1] [:half-open 2] [:disabled 3]
                           [:metrics-only 4] [:closed 5]]]
      ((transition-fns st) c)
      (is (= expected (cnt :state-transition)))
      ((transition-fns st) c)
      (is (= expected (cnt :state-transition)) (str st " -> " st " is internal")))))

(deftest circuit-breaker-transitions-to-open-after-wait-duration-in-half-open-state
  ;; resilience4j moves to OPEN on a timer; warden does so on the next call.
  (let [{c :cb advance! :advance!} (sm)]
    (open-half-open! c)
    (is (= :half-open (cb/state c)))
    (advance! 2000)
    (is (false? (cb/try-acquire-permission! c)))
    (is (= :open (cb/state c)))))

(deftest circuit-breaker-initialize-in-closed-state
  (let [{c :cb} (sm {:sliding-window-type :count :sliding-window-size 5
                     :wait-in-open-ms nil
                     :wait-interval-fn (interval/exponential 5000)})]
    (is (= :closed (cb/state c)))
    (cb/transition-to-open! c)
    (is (= :open (cb/state c)))))

;; --- CircuitBreakerTest ---------------------------------------------------

(defn- calls-are? [c buffered failed successful]
  (let [m (cb/metrics c)]
    (and (= buffered (:calls m)) (= failed (:failed m)) (= successful (:successful m)))))

(defn- bam! [& _] (throw (ex-info "BAM!" {})))

(defn- thrown-bam? [f]
  (= "BAM!" (try (f) nil (catch Exception e (ex-message e)))))

(defn- default-breaker [] (cb/circuit-breaker {:name "testName"}))

(defn- success-case
  "Decorates or executes a successful call, as the many resilience4j
   decorate*/execute* success cases do."
  [call]
  (let [c (default-breaker)
        calls (atom 0)]
    (is (zero? (:calls (cb/metrics c))))
    (is (= "Hello world" (call c (fn [& _] (swap! calls inc) "Hello world"))))
    (is (calls-are? c 1 0 1))
    (is (= 1 @calls))))

(defn- failure-case [call]
  (let [c (default-breaker)]
    (is (zero? (:calls (cb/metrics c))))
    (is (thrown-bam? #(call c bam!)))
    (is (calls-are? c 1 1 0))))

(defn- via-execute [c f] (cb/execute c f))
(defn- via-decorate [c f] ((cb/decorate c f)))
(defn- via-decorate-1 [c f] ((cb/decorate c f) "Tom"))

(deftest should-decorate-supplier-and-return-with-success (success-case via-decorate))
(deftest should-execute-supplier-and-return-with-success (success-case via-execute))
(deftest should-decorate-supplier-and-return-with-exception (failure-case via-decorate))
(deftest should-decorate-checked-supplier-and-return-with-success (success-case via-decorate))
(deftest should-decorate-checked-supplier-and-return-with-exception (failure-case via-decorate))
(deftest should-decorate-callable-and-return-with-success (success-case via-decorate))
(deftest should-execute-callable-and-return-with-success (success-case via-execute))
(deftest should-decorate-callable-and-return-with-exception (failure-case via-decorate))
(deftest should-decorate-checked-runnable-and-return-with-success (success-case via-decorate))
(deftest should-decorate-checked-runnable-and-return-with-exception (failure-case via-decorate))
(deftest should-decorate-runnable-and-return-with-success (success-case via-decorate))
(deftest should-execute-runnable-and-return-with-success (success-case via-execute))
(deftest should-decorate-runnable-and-return-with-exception (failure-case via-decorate))
(deftest should-decorate-consumer-and-return-with-success (success-case via-decorate-1))
(deftest should-decorate-consumer-and-return-with-exception (failure-case via-decorate-1))
(deftest should-decorate-checked-consumer-and-return-with-success (success-case via-decorate-1))
(deftest should-decorate-checked-consumer-and-return-with-exception (failure-case via-decorate-1))
(deftest should-decorate-checked-function-and-return-with-success (success-case via-decorate-1))
(deftest should-decorate-checked-function-and-return-with-exception (failure-case via-decorate-1))

(deftest should-decorate-function-and-return-with-success
  (let [c (default-breaker)
        f (cb/decorate c (fn [n] (str "Hello world " n)))]
    (is (= "Hello world Tom" (f "Tom")))
    (is (calls-are? c 1 0 1))))

(deftest should-decorate-function-and-return-with-exception (failure-case via-decorate-1))

(deftest should-return-failure-with-circuit-breaker-open-exception
  (let [c (cb/circuit-breaker {:name "testName" :sliding-window-size 2
                               :permitted-calls-in-half-open 2
                               :failure-rate-threshold 50 :wait-in-open-ms 1000})]
    (cb/on-error! c 0 (rte))
    (cb/on-error! c 0 (rte))
    (is (= :open (cb/state c)))
    (is (= 2 (:calls (cb/metrics c))))
    (is (= 2 (:failed (cb/metrics c))))
    (is (w/call-not-permitted? (try (cb/execute c bam!) (catch Exception e e))))))

(deftest should-return-failure-with-runtime-exception
  (let [c (default-breaker)]
    (is (= :closed (cb/state c)))
    (is (calls-are? c 0 0 0))
    (is (thrown-bam? #(cb/execute c bam!)))
    (is (= 1 (:calls (cb/metrics c))))
    (is (= 1 (:failed (cb/metrics c))))))

(defn- io-exception [] (ex-info "BAM!" {:io true}))

(defn- io-ignoring-breaker []
  (cb/circuit-breaker {:name "testName" :sliding-window-size 2
                       :permitted-calls-in-half-open 2 :wait-in-open-ms 1000
                       :ignore-exception? #(boolean (:io (ex-data %)))}))

(deftest should-not-record-io-exception-as-a-failure
  (let [c (io-ignoring-breaker)]
    (cb/on-error! c 0 (ex-info "hello world" {}))
    (is (= :closed (cb/state c)))
    (is (thrown-bam? #(cb/execute c (fn [] (throw (io-exception))))))
    (is (= :closed (cb/state c)))
    (is (= 1 (:calls (cb/metrics c))))
    (is (= 1 (:failed (cb/metrics c))))))

(deftest should-not-record-io-exception-as-a-failure-with-future
  ;; Adapted: no Future decorator; checks that an ExecutionException wrapping
  ;; an ignored exception is unwrapped before the predicates run.
  (let [c (io-ignoring-breaker)]
    (cb/on-error! c 0 (ex-info "hello world" {}))
    (is (= :closed (cb/state c)))
    (let [e (try (cb/execute c #(throw (java.util.concurrent.ExecutionException.
                                        (io-exception))))
                 (catch Exception e e))]
      (is (instance? java.util.concurrent.ExecutionException e)))
    (is (= :closed (cb/state c)))
    (is (= 1 (:calls (cb/metrics c))))
    (is (= 1 (:failed (cb/metrics c))))))

(deftest should-throw-circuit-breaker-open-exception
  (let [c (cb/circuit-breaker {:name "testName" :sliding-window-size 2
                               :wait-in-open-ms 1000})]
    (cb/on-error! c 0 (rte))
    (is (= :closed (cb/state c)))
    (cb/on-error! c 0 (rte))
    (is (= :open (cb/state c)))
    (is (w/call-not-permitted?
         (try ((cb/decorate c (constantly "Hello"))) (catch Exception e e))))
    (is (= 2 (:calls (cb/metrics c))))
    (is (= 2 (:failed (cb/metrics c))))))

(deftest should-invoke-async-apply
  (let [c (cb/circuit-breaker {:name "backendName"})
        supplier (cb/decorate c (constantly "This can be any method which returns: 'Hello"))]
    (is (= :closed (cb/state c)))
    (is (= "This can be any method which returns: 'Hello world'"
           (str @(future (supplier)) " world'")))
    (is (= 1 (:calls (cb/metrics c))))
    (is (zero? (:failed (cb/metrics c))))))

(deftest should-chain-decorated-functions
  (let [c (cb/circuit-breaker {:name "testName"})
        c2 (cb/circuit-breaker {:name "anotherTestName"})
        supplier (cb/decorate c (constantly "Hello"))
        function (cb/decorate c2 (fn [input] (str input " world")))]
    (is (= "Hello world" (function (supplier))))
    (is (calls-are? c 1 0 1))
    (is (calls-are? c2 1 0 1))))

(deftest should-not-measure-errors-as-failures
  (let [c (default-breaker)
        e (try (cb/execute c #(throw (Error. "BAM!"))) nil (catch Throwable t t))]
    (is (instance? Error e))
    (is (calls-are? c 0 0 0))))

;; --- CircuitBreakerConfigTest (cases that map to warden config keys) -------

(defn- rejects? [config]
  (try (cb/circuit-breaker config) false
       (catch IllegalArgumentException _ true)))

(deftest zero-max-failures-should-fail (is (rejects? {:failure-rate-threshold 0})))
(deftest zero-wait-interval-should-fail (is (rejects? {:wait-in-open-ms 0})))
(deftest zero-slow-call-duration-threshold-should-fail (is (rejects? {:slow-call-duration-ms 0})))
(deftest zero-permitted-number-of-calls-in-half-open-state-should-fail
  (is (rejects? {:permitted-calls-in-half-open 0})))
(deftest zero-sliding-window-size-should-fail
  (is (rejects? {:sliding-window-size 0 :minimum-calls 0 :sliding-window-type :count})))
(deftest zero-sliding-window-size-should-fail-2 (is (rejects? {:sliding-window-size 0})))
(deftest zero-minimum-number-of-calls-should-fail
  (is (rejects? {:sliding-window-size 2 :minimum-calls 0 :sliding-window-type :count})))
(deftest zero-minimum-number-of-calls-should-fail-2 (is (rejects? {:minimum-calls 0})))
(deftest zero-failure-rate-threshold-should-fail (is (rejects? {:failure-rate-threshold 0})))
(deftest zero-slow-call-rate-threshold-should-fail (is (rejects? {:slow-call-rate-threshold 0})))
(deftest failure-rate-threshold-above-hundred-should-fail
  (is (rejects? {:failure-rate-threshold 101})))
(deftest slow-call-rate-threshold-above-hundred-should-fail
  (is (rejects? {:slow-call-rate-threshold 101})))
(deftest max-wait-duration-in-half-open-state-less-than-second-should-fail
  (is (rejects? {:max-wait-in-half-open-ms -1})))

(defn- config-of [m] (:config (cb/circuit-breaker m)))

(deftest should-set-default-settings
  (let [c (config-of {})]
    (is (= 50 (:failure-rate-threshold c)))
    (is (= 10 (:permitted-calls-in-half-open c)))
    (is (= 100 (:sliding-window-size c)))
    (is (= :count (:sliding-window-type c)))
    (is (= 100 (:minimum-calls c)))
    (is (= 60000 (:wait-in-open-ms c)))
    (is (some? (:record-exception? c)))
    (is (= 100 (:slow-call-rate-threshold c)))
    (is (= 60000 (:slow-call-duration-ms c)))
    (is (= 0 (:max-wait-in-half-open-ms c)))))

(deftest should-set-failure-rate-threshold
  (is (= 25 (:failure-rate-threshold (config-of {:failure-rate-threshold 25})))))
(deftest should-set-failure-rate-threshold-as-a-float-greater-than-zero
  (is (= 0.5 (:failure-rate-threshold (config-of {:failure-rate-threshold 0.5})))))
(deftest should-set-wait-duration-in-half-open-state
  (is (= 1000 (:max-wait-in-half-open-ms (config-of {:max-wait-in-half-open-ms 1000})))))
(deftest should-set-slow-call-rate-threshold
  (is (= 25 (:slow-call-rate-threshold (config-of {:slow-call-rate-threshold 25})))))
(deftest should-set-slow-call-rate-threshold-as-float-greater-than-zero
  (is (= 0.5 (:slow-call-rate-threshold (config-of {:slow-call-rate-threshold 0.5})))))
(deftest should-set-slow-call-duration-threshold
  (is (= 1000 (:slow-call-duration-ms (config-of {:slow-call-duration-ms 1000})))))
(deftest should-set-low-failure-rate-threshold
  (is (= 0.001 (:failure-rate-threshold (config-of {:failure-rate-threshold 0.001})))))
(deftest should-set-count-based-sliding-window-size
  (is (= 1000 (:sliding-window-size (config-of {:sliding-window-size 1000 :minimum-calls 1000
                                                :sliding-window-type :count})))))
(deftest should-set-permitted-number-of-calls-in-half-open-state
  (is (= 100 (:permitted-calls-in-half-open (config-of {:permitted-calls-in-half-open 100})))))

(defn- calls-to-open
  "How many consecutive failures open a fresh breaker built from `config`:
   the effective minimum number of calls."
  [config]
  (let [c (cb/circuit-breaker config)]
    (loop [n 1]
      (cb/on-error! c 0 (rte))
      (if (= :open (cb/state c)) n (recur (inc n))))))

(deftest should-reduce-minimum-number-of-calls-to-sliding-window-size
  ;; resilience4j rewrites the config value; warden keeps :minimum-calls as
  ;; given and caps it at the window size when the window is built.
  (is (= 5 (calls-to-open {:sliding-window-size 5 :minimum-calls 6
                           :sliding-window-type :count}))))

(deftest should-set-sliding-window-to-count-based
  (let [config {:sliding-window-size 5 :minimum-calls 3 :sliding-window-type :count}]
    (is (= {:minimum-calls 3 :sliding-window-size 5 :sliding-window-type :count}
           (select-keys (config-of config) (keys config))))
    (is (= 3 (calls-to-open config)))))

(deftest should-set-sliding-window-to-time-based
  (is (= :time (:sliding-window-type (config-of {:sliding-window-type :time})))))
(deftest should-set-sliding-window-size
  (is (= 1000 (:sliding-window-size (config-of {:sliding-window-size 1000})))))
(deftest should-set-minimum-number-of-calls
  (is (= 1000 (:minimum-calls (config-of {:minimum-calls 1000})))))
(deftest max-wait-duration-in-half-open-state-equal-zero-should-pass
  (is (zero? (:max-wait-in-half-open-ms (config-of {:max-wait-in-half-open-ms 0})))))

(deftest should-allow-high-minimum-number-of-calls-when-sliding-window-is-time-based
  (let [config {:sliding-window-size 10 :minimum-calls 100 :sliding-window-type :time}]
    (is (= config (select-keys (config-of config) (keys config))))
    (is (= 100 (calls-to-open config)) "not capped at the window size")))

(deftest should-set-wait-interval
  (let [{:keys [clock advance!]} (fake-clock)
        c (cb/circuit-breaker {:wait-in-open-ms 1000 :clock clock})]
    (is (= 1000 (:wait-in-open-ms (:config c))))
    (cb/transition-to-open! c)
    (advance! 1000)
    (is (false? (cb/try-acquire-permission! c)))
    (advance! 1)
    (is (true? (cb/try-acquire-permission! c)))))

(deftest should-use-custom-record-exception-predicate
  (let [c (cb/circuit-breaker {:record-exception? #(= "test" (ex-message %))})]
    (cb/on-error! c 0 (Error. "test"))
    (cb/on-error! c 0 (Error. "fail"))
    (cb/on-error! c 0 (ex-info "test" {}))
    (cb/on-error! c 0 (Error.))
    (cb/on-error! c 0 (ex-info "" {}))
    (is (calls-are? c 5 2 3))))

(deftest should-use-custom-ignore-exception-predicate
  (let [c (cb/circuit-breaker {:ignore-exception? #(= "ignore" (ex-message %))})]
    (cb/on-error! c 0 (Error. "ignore"))
    (cb/on-error! c 0 (Error. "fail"))
    (cb/on-error! c 0 (ex-info "ignore" {}))
    (cb/on-error! c 0 (Error.))
    (cb/on-error! c 0 (ex-info "" {}))
    (is (calls-are? c 3 3 0))))

(deftest should-create-wait-interval-predicate
  (let [{:keys [clock advance!]} (fake-clock)
        c (cb/circuit-breaker {:wait-interval-fn identity :clock clock})]
    (is (= (range 10) (map (:wait-interval-fn (:config c)) (range 10))))
    (cb/transition-to-open! c)          ; attempt 1: 1ms
    (is (false? (cb/try-acquire-permission! c)))
    (advance! 2)
    (is (true? (cb/try-acquire-permission! c)))))

(deftest should-not-use-wait-interval-function-and-wait-duration-in-open-state-together
  (is (thrown? IllegalStateException
               (cb/circuit-breaker {:wait-in-open-ms 3333
                                    :wait-interval-fn (constantly 1234)}))))

(deftest override-interval-function
  (is (some? (cb/circuit-breaker {:wait-interval-fn (constantly 1234)})))
  (is (some? (cb/circuit-breaker {:wait-in-open-ms 3333}))))
