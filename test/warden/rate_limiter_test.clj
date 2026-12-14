(ns warden.rate-limiter-test
  "Rate limiter cases ported from resilience4j's AtomicRateLimiterTest,
   RateLimiterTest, RateLimiterConfigTest and RateLimiterEventPublisherTest.
   Where resilience4j mocks nanoTime, these use a fake :clock; the numbers
   asserted are resilience4j's."
  (:require [clojure.test :refer [deftest is testing]]
            [warden.core :as w]
            [warden.rate-limiter :as rl]))

;; ------------------------------------------------------------ helpers

(def ^:private cycle-ms 250)
(def ^:private cycle-nanos (* cycle-ms 1000000))

(defn- limiter
  "A limiter named \"test\" on a fake clock that starts at 0. Returns
   {:rl limiter :now clock-atom}."
  ([timeout-ms] (limiter cycle-ms timeout-ms 1))
  ([period-ms timeout-ms per-cycle]
   (let [now (atom 0)]
     {:now now
      :rl  (rl/rate-limiter {:name "test"
                             :limit-for-period per-cycle
                             :limit-refresh-period-ms period-ms
                             :timeout-ms timeout-ms
                             :clock (fn [] @now)})})))

(defn- raw-limiter
  "A limiter on the real clock, as resilience4j's unmocked tests use."
  [name]
  (rl/rate-limiter {:name name :limit-for-period 1
                    :limit-refresh-period-ms cycle-ms :timeout-ms 0}))

(defn- available [r] (:available-permissions (rl/metrics r)))
(defn- nanos-to-wait [r] (:nanos-to-wait (rl/metrics r)))
(defn- waiting [r] (:waiting-threads (rl/metrics r)))
(defn- cycle-of [r] (:cycle (rl/metrics r)))

(defn- await-until
  "Polls `pred` every 2ms for up to `ms` (default 5000). Returns true once it
   holds, false on timeout."
  ([pred] (await-until 5000 pred))
  ([ms pred]
   (let [deadline (+ (System/currentTimeMillis) ms)]
     (loop []
       (cond
         (pred) true
         (> (System/currentTimeMillis) deadline) false
         :else (do (Thread/sleep 2) (recur)))))))

(defn- spawn
  "Runs `f` on a daemon thread. Returns [thread result-atom]; the atom holds
   ::pending until `f` returns."
  [f]
  (let [result (atom ::pending)
        t (Thread. ^Runnable (fn [] (reset! result (f))))]
    (.setDaemon t true)
    (.start t)
    [t result]))

(defn- error-kind [f]
  (try (f) nil (catch Exception e (:warden/error (ex-data e)))))

;; ------------------------------------------------------------ AtomicRateLimiterTest

(deftest not-spy-raw-test
  (let [r (raw-limiter "rawLimiter")
        first-cycle (cycle-of r)]
    (is (await-until 1000 #(not= first-cycle (cycle-of r))))
    (is (true? (rl/acquire-permission! r)))
    (is (await-until 1000 #(zero? (nanos-to-wait r))))
    (is (true? (rl/acquire-permission! r)))
    (is (false? (rl/acquire-permission! r)))
    (let [second-cycle (cycle-of r)]
      (rl/change-limit-for-period! r 2)
      (is (await-until 1000 #(zero? (nanos-to-wait r))))
      (is (true? (rl/acquire-permission! r)))
      (is (true? (rl/acquire-permission! r)))
      (is (false? (rl/acquire-permission! r)))
      (let [third-cycle (cycle-of r)]
        (is (= 2 (- second-cycle first-cycle)))
        (is (= 1 (- third-cycle second-cycle)))))))

(deftest first-iteration-atomic-rate-limit-nano-time
  (let [r1 (raw-limiter "rawLimiter")]
    (rl/acquire-permission! r1)
    (rl/acquire-permission! r1)
    (is (false? (rl/acquire-permission! r1)))
    (let [r2 (raw-limiter "rawLimiter")]
      (rl/acquire-permission! r2)
      (rl/acquire-permission! r2)
      (is (false? (rl/acquire-permission! r2)))
      (is (not= (:start-nanos r1) (:start-nanos r2))))))

(deftest not-spy-raw-non-blocking-test
  (let [r (raw-limiter "rawLimiter")
        first-cycle (cycle-of r)
        _ (is (await-until 1000 #(not= first-cycle (cycle-of r))))
        first-permission (rl/reserve-permission! r)
        _ (is (await-until 1000 #(zero? (nanos-to-wait r))))
        second-permission (rl/reserve-permission! r)
        first-no-permission (rl/reserve-permission! r)
        second-cycle (cycle-of r)
        _ (rl/change-limit-for-period! r 2)
        _ (is (await-until 1000 #(zero? (nanos-to-wait r))))
        third-permission (rl/reserve-permission! r)
        fourth-permission (rl/reserve-permission! r)
        second-no-permission (rl/reserve-permission! r)
        third-cycle (cycle-of r)]
    (is (= 2 (- second-cycle first-cycle)))
    (is (= 1 (- third-cycle second-cycle)))
    (is (zero? first-permission))
    (is (zero? second-permission))
    (is (zero? third-permission))
    (is (zero? fourth-permission))
    (is (neg? first-no-permission))
    (is (neg? second-no-permission))))

(deftest permissions-in-first-cycle
  (let [{r :rl now :now} (limiter 0)]
    (reset! now (- cycle-nanos 10))
    (is (= 1 (available r)))))

(deftest acquire-and-refresh-with-event-publishing
  (let [{r :rl now :now} (limiter 0)]
    (reset! now cycle-nanos)
    (is (true? (rl/acquire-permission! r)))
    (is (zero? (available r)))
    (is (= cycle-nanos (nanos-to-wait r)))
    (is (false? (rl/acquire-permission! r)))
    (is (zero? (available r)))
    (is (= cycle-nanos (nanos-to-wait r)))

    (reset! now (* 2 cycle-nanos))
    (is (true? (rl/acquire-permission! r)))
    (is (zero? (available r)))
    (is (= cycle-nanos (nanos-to-wait r)))
    (is (false? (rl/acquire-permission! r)))
    (is (zero? (available r)))
    (is (= cycle-nanos (nanos-to-wait r)))))

(deftest reserve-and-refresh
  (let [{r :rl now :now} (limiter cycle-ms)]
    (reset! now cycle-nanos)
    (is (true? (rl/acquire-permission! r)))
    (is (zero? (available r)))
    (is (= cycle-nanos (nanos-to-wait r)))

    (let [[_ result] (spawn #(rl/acquire-permission! r))]
      (is (await-until #(= 1 (waiting r))))
      (is (= -1 (available r)))
      (is (= (* 2 cycle-nanos) (nanos-to-wait r)))
      (is (= 1 (waiting r)))

      (reset! now (+ (* 2 cycle-nanos) 10))
      (is (await-until #(true? @result)))
      (is (zero? (available r)))
      (is (= (- cycle-nanos 10) (nanos-to-wait r)))
      (is (await-until #(zero? (waiting r)))))))

(deftest reserve-few-then-skip-cycles-before-refresh-non-blocking
  (let [{r :rl now :now} (limiter cycle-ms)]
    (reset! now cycle-nanos)
    (is (zero? (rl/reserve-permission! r)))
    (is (zero? (available r)))
    (is (= cycle-nanos (nanos-to-wait r)))
    (is (zero? (waiting r)))

    (let [reservation (rl/reserve-permission! r)]
      (is (pos? reservation))
      (is (<= reservation cycle-nanos)))
    (is (= -1 (available r)))
    (is (= (* 2 cycle-nanos) (nanos-to-wait r)))
    (is (zero? (waiting r)))

    (is (= -1 (rl/reserve-permission! r)))
    (is (= -1 (available r)))
    (is (= (* 2 cycle-nanos) (nanos-to-wait r)))
    (is (zero? (waiting r)))

    (reset! now (+ (* 6 cycle-nanos) 10))
    (is (= 1 (available r)))
    (is (zero? (nanos-to-wait r)))
    (is (zero? (waiting r)))))

(deftest reserve-few-then-skip-cycles-before-refresh
  (let [{r :rl now :now} (limiter cycle-ms)]
    (reset! now cycle-nanos)
    (is (true? (rl/acquire-permission! r)))
    (is (zero? (available r)))
    (is (= cycle-nanos (nanos-to-wait r)))
    (is (zero? (waiting r)))

    (let [[_ first-result] (spawn #(rl/acquire-permission! r))]
      (is (await-until #(= 1 (waiting r))))
      (is (= -1 (available r)))
      (is (= (* 2 cycle-nanos) (nanos-to-wait r)))
      (is (= 1 (waiting r)))

      (let [[_ second-result] (spawn #(rl/acquire-permission! r))]
        (is (await-until #(= 2 (waiting r))))
        (is (= -1 (available r)))
        (is (= (* 2 cycle-nanos) (nanos-to-wait r)))
        (is (= 2 (waiting r)))

        (reset! now (+ (* 6 cycle-nanos) 10))
        (is (await-until #(true? @first-result)))
        (is (await-until #(false? @second-result)))
        (is (= 1 (available r)))
        (is (zero? (nanos-to-wait r)))
        (is (await-until #(zero? (waiting r))))))))

(deftest reserve-many-cycles-if-weight-greater-than-limit-per-period
  (let [{r :rl now :now} (limiter (* 5 cycle-ms))]
    (reset! now cycle-nanos)
    (is (> (rl/reserve-permission! r 3) cycle-nanos))))

(deftest rejected-by-timeout-non-blocking
  (let [{r :rl now :now} (limiter 0)]
    (reset! now cycle-nanos)
    (is (zero? (rl/reserve-permission! r)))
    (is (zero? (available r)))
    (is (= cycle-nanos (nanos-to-wait r)))
    (is (zero? (waiting r)))

    (is (neg? (rl/reserve-permission! r)))
    (is (zero? (available r)))
    (is (= cycle-nanos (nanos-to-wait r)))
    (is (zero? (waiting r)))

    (reset! now (dec (* 2 cycle-nanos)))
    (is (zero? (available r)))
    (is (= 1 (nanos-to-wait r)))
    (is (zero? (waiting r)))))

(deftest waiting-thread-is-interrupted
  (let [{r :rl now :now} (limiter cycle-ms)]
    (reset! now cycle-nanos)
    (is (true? (rl/acquire-permission! r)))
    (is (zero? (available r)))
    (is (= cycle-nanos (nanos-to-wait r)))
    (is (zero? (waiting r)))

    (let [[t result] (spawn (fn []
                              [(rl/acquire-permission! r)
                               (.isInterrupted (Thread/currentThread))]))]
      (is (await-until #(= 1 (waiting r))))
      (is (= -1 (available r)))
      (is (= (* 2 cycle-nanos) (nanos-to-wait r)))
      (is (= 1 (waiting r)))

      (.interrupt ^Thread t)
      (is (await-until #(not= ::pending @result)))
      (is (= [false true] @result) "no permission, interrupt flag kept")
      (is (= -1 (available r)))
      (is (= (* 2 cycle-nanos) (nanos-to-wait r)))
      (is (zero? (waiting r))))))

(deftest change-permissions-limit-between-cycles
  (let [{r :rl now :now} (limiter cycle-ms)]
    (reset! now cycle-nanos)
    (is (true? (rl/acquire-permission! r)))
    (is (zero? (available r)))
    (is (= cycle-nanos (nanos-to-wait r)))

    (let [[_ result] (spawn #(rl/acquire-permission! r))]
      (is (await-until #(= 1 (waiting r))))
      (is (= -1 (available r)))
      (is (= (* 2 cycle-nanos) (nanos-to-wait r)))
      (is (= 1 (waiting r)))

      (rl/change-limit-for-period! r 2)
      (is (= 2 (:limit-for-period (rl/config r))))
      (is (= -1 (available r)))
      (is (= cycle-nanos (nanos-to-wait r)))
      (is (= 1 (waiting r)))

      (reset! now (+ (* 2 cycle-nanos) 10))
      (is (await-until #(true? @result)))
      (is (= 1 (available r)))
      (is (zero? (nanos-to-wait r)))
      (is (await-until #(zero? (waiting r)))))))

(deftest reserve-permissions-upfront
  (let [period-ms 10
        period-nanos (* period-ms 1000000)
        {r :rl now :now} (limiter period-ms 12 3)
        times (vec (for [i (range 9)]
                     (do (reset! now (+ period-nanos i 1))
                         (rl/reserve-permission! r 1))))]
    (is (= [0 0 0
            (- period-nanos 4) (- period-nanos 5) (- period-nanos 6)
            -1 -1 -1]
           times))))

(deftest change-default-timeout-duration
  (let [{r :rl} (limiter 0)
        before (rl/config r)]
    (is (= 0 (:timeout-ms before)))
    (is (= 1 (:limit-for-period before)))
    (is (= cycle-ms (:limit-refresh-period-ms before)))

    (rl/change-timeout! r 1000)
    (let [after (rl/config r)]
      (is (not= before after))
      (is (= 1000 (:timeout-ms after)))
      (is (= 1 (:limit-for-period after)))
      (is (= cycle-ms (:limit-refresh-period-ms after))))))

(deftest change-limit-for-period
  (let [{r :rl} (limiter 0)
        before (rl/config r)]
    (is (= 0 (:timeout-ms before)))
    (is (= 1 (:limit-for-period before)))
    (is (= cycle-ms (:limit-refresh-period-ms before)))

    (rl/change-limit-for-period! r 35)
    (let [after (rl/config r)]
      (is (not= before after))
      (is (= 0 (:timeout-ms after)))
      (is (= 35 (:limit-for-period after)))
      (is (= cycle-ms (:limit-refresh-period-ms after))))))

(deftest metrics-test
  (let [r (raw-limiter "rawLimiterMetric")]
    (is (zero? (waiting r)))
    (is (= 1 (available r)))
    (is (zero? (nanos-to-wait r)))
    (rl/acquire-permission! r)
    (is (await-until 1000 #(zero? (nanos-to-wait r))))
    (rl/acquire-permission! r)
    (is (false? (rl/acquire-permission! r)))
    (is (pos? (cycle-of r)))))

(deftest name-propagation
  (is (= "test" (:name (:rl (limiter 0))))))

(deftest metrics
  (is (zero? (waiting (:rl (limiter 0))))))

;; ------------------------------------------------------------ RateLimiterTest

(def ^:private refresh-ms 500)

(defn- switchable
  "A limiter that is denying calls (drained, no timeout) plus a fn that lets
   the next call through by moving the fake clock into the next cycle."
  []
  (let [now (atom 0)
        r (rl/rate-limiter {:limit-for-period 1 :limit-refresh-period-ms refresh-ms
                            :timeout-ms 0 :clock (fn [] @now)})]
    (rl/drain-permissions! r)
    [r #(swap! now + (* refresh-ms 1000000))]))

(deftest decorate-supplier
  (testing "decorateSupplier and decorateCheckedSupplier"
    (let [[r allow!] (switchable)
          calls (atom 0)
          supplier #(do (swap! calls inc) :value)]
      (is (w/request-not-permitted? (try (rl/execute r supplier) (catch Exception e e))))
      (is (zero? @calls))
      (allow!)
      (is (= :value (rl/execute r supplier)))
      (is (= 1 @calls)))))

(deftest decorate-runnable
  (testing "decorateRunnable and decorateCheckedRunnable"
    (let [[r allow!] (switchable)
          calls (atom 0)
          runnable (rl/decorate r #(do (swap! calls inc) nil))]
      (is (w/request-not-permitted? (try (runnable) (catch Exception e e))))
      (is (zero? @calls))
      (allow!)
      (is (nil? (runnable)))
      (is (= 1 @calls)))))

(deftest decorate-function
  (testing "decorateFunction and decorateCheckedFunction"
    (let [[r allow!] (switchable)
          args (atom [])
          f (rl/decorate r (fn [x] (swap! args conj x) (str x)))]
      (is (w/request-not-permitted? (try (f 1) (catch Exception e e))))
      (is (empty? @args))
      (allow!)
      (is (= "1" (f 1)))
      (is (= [1] @args)))))

(deftest decorate-consumer
  (let [[r allow!] (switchable)
        args (atom [])
        consumer (rl/decorate r (fn [x] (swap! args conj x) nil))]
    (is (w/request-not-permitted? (try (consumer 1) (catch Exception e e))))
    (is (empty? @args))
    (allow!)
    (is (nil? (consumer 1)))
    (is (= [1] @args))))

(deftest wait-for-permission-with-one
  (let [{r :rl} (limiter 0)]
    (is (nil? (rl/wait-for-permission! r)))
    (is (zero? (available r)) "one permission taken")))

(deftest wait-for-permission-without-one
  (let [{r :rl} (limiter 0)]
    (rl/drain-permissions! r)
    (is (= :request-not-permitted (error-kind #(rl/wait-for-permission! r))))))

(deftest wait-for-permission-with-interruption
  (let [{r :rl} (limiter 5000)
        _ (rl/drain-permissions! r)
        [t result] (spawn (fn []
                            (try (rl/wait-for-permission! r)
                                 :acquired
                                 (catch Exception e
                                   [(:warden/error (ex-data e))
                                    (.isInterrupted (Thread/currentThread))]))))]
    (is (await-until #(= 1 (waiting r))))
    (.interrupt ^Thread t)
    (is (await-until #(not= ::pending @result)))
    (is (= [:acquire-permission-cancelled true] @result))))

(deftest construction
  (is (some? (rl/rate-limiter {:name "test" :timeout-ms 5000
                               :limit-refresh-period-ms 500 :limit-for-period 50}))))

;; ------------------------------------------------------------ RateLimiterConfigTest

(deftest builder-positive
  (let [c (rl/config (rl/rate-limiter {:timeout-ms 5000
                                       :limit-refresh-period-ms 500
                                       :limit-for-period 50}))]
    (is (= 50 (:limit-for-period c)))
    (is (= 500 (:limit-refresh-period-ms c)))
    (is (= 5000 (:timeout-ms c))))
  (testing "defaults"
    (let [c (rl/config (rl/rate-limiter))]
      (is (= 50 (:limit-for-period c)))
      (is (= 5000 (:timeout-ms c))))))

(deftest builder-timeout-is-nil
  (is (thrown? IllegalArgumentException (rl/rate-limiter {:timeout-ms nil}))))

(deftest builder-timeout-is-negative
  (is (thrown-with-msg? IllegalArgumentException #"timeout-ms must not be negative"
                        (rl/rate-limiter {:timeout-ms -1}))))

(deftest builder-refresh-period-is-nil
  (is (thrown? IllegalArgumentException
               (rl/rate-limiter {:limit-refresh-period-ms nil}))))

(deftest builder-refresh-period-too-short
  (is (thrown-with-msg? IllegalArgumentException #"limit-refresh-period-ms must be at least 1"
                        (rl/rate-limiter {:timeout-ms 5000 :limit-for-period 50
                                          :limit-refresh-period-ms 0}))))

(deftest builder-refresh-period-negative
  (is (thrown-with-msg? IllegalArgumentException #"limit-refresh-period-ms must be at least 1"
                        (rl/rate-limiter {:timeout-ms 5000 :limit-for-period 50
                                          :limit-refresh-period-ms -1}))))

(deftest builder-limit-is-less-than-one
  (is (thrown-with-msg? IllegalArgumentException #"limit-for-period must be a positive integer"
                        (rl/rate-limiter {:limit-for-period 0}))))

(deftest build-timeout-duration-is-not-within-limits
  (is (thrown-with-msg? IllegalArgumentException #"timeout-ms too large"
                        (rl/rate-limiter {:timeout-ms Long/MAX_VALUE}))))

(deftest build-limit-refresh-period-is-not-within-limits
  (is (thrown-with-msg? IllegalArgumentException #"limit-refresh-period-ms too large"
                        (rl/rate-limiter {:limit-refresh-period-ms Long/MAX_VALUE}))))

;; ------------------------------------------------------------ RateLimiterEventPublisherTest

(defn- recording-limiter []
  (let [events (atom [])]
    [(rl/rate-limiter {:name "test" :limit-for-period 1
                       :limit-refresh-period-ms 5000 :timeout-ms 0
                       :on-event #(swap! events conj %)})
     events]))

(defn- of-kind [events kind]
  (filter #(= kind (:warden/event %)) @events))

(deftest should-consume-on-success-event
  (let [[r events] (recording-limiter)]
    (is (= "Hello world" (rl/execute r (constantly "Hello world"))))
    (is (= 1 (count (of-kind events :success))))
    (is (= {:warden/event :success :name "test" :permits 1}
           (first (of-kind events :success))))))

(deftest should-consume-on-failure-event
  (let [[r events] (recording-limiter)]
    (rl/execute r (constantly "Hello world"))
    (try ((rl/decorate r (constantly "Hello world"))) (catch Exception _ nil))
    (is (= 1 (count (of-kind events :failure))))))

;; ---------------------------------------------------------------------------
;; warden's own cases

(defn- fake-clock []
  (let [t (atom 0)]
    {:clock (fn [] @t)
     :advance! (fn [ms] (swap! t + (* ms 1000000)))}))

(deftest rate-limiter-grants-limit-per-cycle
  (let [{:keys [clock advance!]} (fake-clock)
        r (rl/rate-limiter {:limit-for-period 2 :limit-refresh-period-ms 100
                            :timeout-ms 0 :clock clock})]
    (is (rl/acquire-permission! r))
    (is (rl/acquire-permission! r))
    (is (not (rl/acquire-permission! r)))
    (is (w/request-not-permitted? (try (rl/execute r (constantly 1)) (catch Exception e e))))
    (advance! 100)
    (is (= 2 (:available-permissions (rl/metrics r))))
    (advance! 1000)
    (is (= 2 (:available-permissions (rl/metrics r))) "permissions do not pile up")
    (is (= :ok (rl/execute r (constantly :ok))))))

(deftest rate-limiter-reservations
  (let [{:keys [clock advance!]} (fake-clock)
        r (rl/rate-limiter {:limit-for-period 1 :limit-refresh-period-ms 100
                            :timeout-ms 250 :clock clock})]
    (advance! 10)
    (is (zero? (rl/reserve-permission! r)))
    (is (= 90000000 (rl/reserve-permission! r)) "wait for the next cycle")
    (is (= 190000000 (rl/reserve-permission! r)) "and the one after")
    (is (= -1 (rl/reserve-permission! r)) "beyond the timeout")))

(deftest rate-limiter-waits-in-real-time
  (let [r (rl/rate-limiter {:limit-for-period 1 :limit-refresh-period-ms 50
                            :timeout-ms 500})
        start (System/nanoTime)]
    (dotimes [_ 3] (rl/execute r (constantly nil)))
    (is (>= (/ (- (System/nanoTime) start) 1e6) 50))))

(deftest rate-limiter-drain
  (let [r (rl/rate-limiter {:limit-for-period 5 :limit-refresh-period-ms 60000
                            :timeout-ms 0})]
    (rl/drain-permissions! r)
    (is (not (rl/acquire-permission! r)))))
