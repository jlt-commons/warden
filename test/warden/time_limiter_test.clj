(ns warden.time-limiter-test
  "Time limiter behaviour, ported from resilience4j's TimeLimiterTest,
   TimeLimiterImplTest, TimeLimiterConfigTest and
   TimeLimiterEventPublisherTest."
  (:require [clojure.test :refer [deftest is testing]]
            [warden.core :as w]
            [warden.time-limiter :as tl]))

(defn- caught [f]
  (try (f) nil (catch Throwable t t)))

(defn- recording-limiter
  "A time limiter whose events are collected, in order, into the returned atom."
  [config]
  (let [events (atom [])]
    [(tl/time-limiter (assoc config :on-event #(swap! events conj %)))
     events]))

(defn- blocked-future
  "A future that waits on `gate` (up to 10s), delivering `interrupted` if
   it is interrupted while it waits."
  [gate interrupted]
  (future
    (try (deref gate 10000 nil) :completed
         (catch InterruptedException e
           (deliver interrupted true)
           (throw e)))))

;; ---------------------------------------------------------- TimeLimiterTest

(deftest should-return-correct-timeout-duration
  (let [t (tl/time-limiter {:timeout-ms 1000})]
    (is (some? t))
    (is (= 1000 (:timeout-ms (:config t))))))

(deftest should-throw-timeout-exception-and-invoke-cancel
  (let [t (tl/time-limiter {:name "TestTimeLimiter" :timeout-ms 50})
        gate (promise)
        fut (blocked-future gate (promise))
        e (caught #(tl/execute-future t fut))]
    (is (w/timeout? e))
    (is (= "TimeLimiter 'TestTimeLimiter' recorded a timeout exception." (ex-message e)))
    (is (= "TestTimeLimiter" (:warden/name (ex-data e))))
    (is (future-cancelled? fut) "the future was cancelled")
    (deliver gate true)))

(deftest should-throw-timeout-exception-and-not-invoke-cancel
  (let [t (tl/time-limiter {:timeout-ms 50 :cancel-running? false})
        gate (promise)
        fut (blocked-future gate (promise))]
    (is (w/timeout? (caught #(tl/execute-future t fut))))
    (is (not (future-cancelled? fut)) "the future was left running")
    (deliver gate true)
    (is (= :completed (deref fut 5000 ::timeout)) "and still completes")))

(deftest should-return-result
  (let [t (tl/time-limiter {:timeout-ms 1000})
        p (doto (promise) (deliver 42))]
    (testing "executeFutureSupplier"
      (is (= 42 (tl/execute-future t p)))
      (is (= 42 (tl/execute-future t (future 42)))))
    (testing "decorated supplier"
      (is (= 42 ((tl/decorate t (constantly 42))))))))

(deftest unwrap-execution-exception
  (let [t (tl/time-limiter)
        boom (RuntimeException. "boom")
        e (caught #(tl/execute-future t (future (throw boom))))]
    (is (identical? boom e) "the cause itself is rethrown, not an ExecutionException")))

(deftest should-set-given-name
  (is (= "TEST" (:name (tl/time-limiter {:name "TEST"})))))

(deftest should-timeout-and-cancel-running-task
  (let [t (tl/time-limiter {:timeout-ms 50 :cancel-running? true})
        gate (promise)
        interrupted (promise)
        fut (blocked-future gate interrupted)]
    (is (w/timeout? (caught #(tl/execute-future t fut))))
    (is (true? (deref interrupted 5000 false)) "the task was interrupted")
    (is (future-cancelled? fut))))

;; ------------------------------------------------------ TimeLimiterImplTest

(deftest config-and-name-propagation
  (let [t (tl/time-limiter {:name "name" :timeout-ms 0})]
    (is (= 0 (:timeout-ms (:config t))))
    (is (true? (:cancel-running? (:config t))))
    (is (= "name" (:name t)))))

;; ---------------------------------------------------- TimeLimiterConfigTest

(deftest builder-positive
  (let [t (tl/time-limiter {:timeout-ms 5000 :cancel-running? false})]
    (is (= 5000 (:timeout-ms (:config t))))
    (is (false? (:cancel-running? (:config t))))))

(deftest default-construction
  (let [t (tl/time-limiter)]
    (is (= 1000 (:timeout-ms (:config t))))
    (is (true? (:cancel-running? (:config t))))))

(deftest builder-timeout-is-nil
  (is (thrown? IllegalArgumentException (tl/time-limiter {:timeout-ms nil}))))

(deftest builder-timeout-is-negative
  (is (thrown? IllegalArgumentException (tl/time-limiter {:timeout-ms -1}))))

(deftest should-use-base-config-and-overwrite-properties
  (let [base {:timeout-ms 5000 :cancel-running? false}
        t (tl/time-limiter (assoc base :timeout-ms 20000))]
    (is (= 20000 (:timeout-ms (:config t))))
    (is (false? (:cancel-running? (:config t))))))

;; -------------------------------------------- TimeLimiterEventPublisherTest

(deftest should-consume-on-success-event
  (let [[t events] (recording-limiter {:timeout-ms 0})
        done (doto (promise) (deliver "Hello world"))]
    (is (= "Hello world" (tl/execute-future t done))
        "an already completed call succeeds even with a zero timeout")
    (is (= [:success] (map :warden/event @events)))))

(deftest should-consume-on-timeout-event
  (let [[t events] (recording-limiter {:timeout-ms 0})
        gate (promise)]
    (is (w/timeout? (caught #(tl/execute-future t (blocked-future gate (promise))))))
    (is (= [:timeout] (map :warden/event @events)))
    (deliver gate true)))

(deftest should-consume-on-error-event
  (let [[t events] (recording-limiter {:timeout-ms 1000})
        e (caught #(tl/execute t (fn [] (throw (RuntimeException.)))))]
    (is (instance? RuntimeException e))
    (is (= [:error] (map :warden/event @events)))
    (is (instance? RuntimeException (:error (first @events))))
    (is (identical? e (:error (first @events))))))

(deftest cancellation-and-interrupts-are-not-reported-as-errors
  (testing "a future cancelled elsewhere propagates as is, without an event"
    (let [[t events] (recording-limiter {:timeout-ms 1000})
          fut (future (Thread/sleep 10000))]
      (future-cancel fut)
      (is (instance? java.util.concurrent.CancellationException
                     (caught #(tl/execute-future t fut))))
      (is (empty? @events)))))

;; ---------------------------------------------------------------------------
;; warden's own cases

(deftest time-limiter-times-out-and-cancels
  (let [t (tl/time-limiter {:timeout-ms 50})
        interrupted (promise)
        e (try (tl/execute t (fn []
                               (try (Thread/sleep 2000)
                                    (catch InterruptedException _
                                      (deliver interrupted true)))))
               (catch Exception e e))]
    (is (w/timeout? e))
    (is (true? (deref interrupted 1000 false)))))

(deftest time-limiter-passes-results-and-failures
  (let [t (tl/time-limiter {:timeout-ms 1000})]
    (is (= 3 ((tl/decorate t +) 1 2)))
    (testing "the cause is rethrown, not an ExecutionException"
      (let [e (try (tl/execute t #(throw (ex-info "boom" {:k 1}))) (catch Exception e e))]
        (is (= {:k 1} (ex-data e)))))))
