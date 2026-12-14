(ns warden.bulkhead-test
  "Semaphore bulkhead behaviour, ported from resilience4j's
   SemaphoreBulkheadTest, BulkheadTest, BulkheadConfigTest and
   BulkheadEventPublisherTest."
  (:require [clojure.test :refer [deftest is testing]]
            [warden.bulkhead :as bh]
            [warden.core :as w])
  (:import [java.util.concurrent Semaphore]))

;; ----------------------------------------------------------------- helpers

(defn- available [b] (:available-concurrent-calls (bh/metrics b)))

(defn- recording-bulkhead
  "A bulkhead whose events are collected, in order, into the returned atom."
  [config]
  (let [events (atom [])]
    [(bh/bulkhead (assoc config :on-event #(swap! events conj (:warden/event %))))
     events]))

(defn- caught [f]
  (try (f) nil (catch Throwable t t)))

(defn- await-until
  "Polls `pred` until it is truthy or `ms` elapse. Returns the last value."
  [ms pred]
  (let [deadline (+ (System/currentTimeMillis) ms)]
    (loop []
      (let [v (pred)]
        (if (or v (> (System/currentTimeMillis) deadline))
          v
          (do (Thread/sleep 5) (recur)))))))

(defn- start-daemon
  "Runs `f` on a new daemon thread and returns the thread."
  [f]
  (doto (Thread. ^Runnable f)
    (.setDaemon true)
    (.start)))

(defn- elapsed-ms [start] (/ (- (System/nanoTime) start) 1e6))

;; ------------------------------------------------- SemaphoreBulkheadTest

(defn- default-bulkhead [name]
  (bh/bulkhead {:name name :max-concurrent-calls 2 :max-wait-ms 0}))

(deftest should-return-the-correct-name
  (is (= "test-x" (:name (default-bulkhead "test-x")))))

(deftest should-handle-basic-bulkhead-operations
  (let [[b events] (recording-bulkhead {:name "basic" :max-concurrent-calls 2 :max-wait-ms 0})]
    (is (true? (bh/try-acquire-permission! b)) "first permission")
    (is (true? (bh/try-acquire-permission! b)) "second permission")
    (is (zero? (available b)))
    (is (false? (bh/try-acquire-permission! b)) "third is rejected")
    (bh/on-complete! b)
    (is (= 1 (available b)))
    (bh/on-complete! b)
    (is (= 2 (available b)))
    (is (true? (bh/try-acquire-permission! b)) "fourth after releases")
    (is (= [:call-permitted :call-permitted :call-rejected
            :call-finished :call-finished :call-permitted]
           @events))))

(deftest create-with-defaults
  (let [b (bh/bulkhead {:name "test"})]
    (is (some? b))
    (is (= 25 (:max-concurrent-calls (:config b))))
    (is (= 0 (:max-wait-ms (:config b))))
    (is (true? (:fair? (:config b))))
    (is (= 25 (available b)))))

(deftest should-handle-timeout-behavior
  (let [wait-ms 50
        b (bh/bulkhead {:name "timeoutTest" :max-concurrent-calls 1 :max-wait-ms wait-ms})
        entered (bh/try-acquire-permission! b)
        result (promise)
        t (start-daemon
           (fn []
             (let [start (System/nanoTime)
                   acquired (bh/try-acquire-permission! b)]
               (deliver result {:acquired acquired
                                :waited (elapsed-ms start)
                                :interrupted (.isInterrupted (Thread/currentThread))}))))]
    (is (true? entered))
    (let [{:keys [acquired waited interrupted] :as r} (deref result 5000 nil)]
      (is (some? r) "the waiter finished")
      (is (false? acquired) "rejected after the max wait")
      (is (>= waited (- wait-ms 1)) "waited for the max wait")
      (is (< waited 2000) "but not much longer")
      (is (false? interrupted)))
    (.join t 5000)
    (is (not (.isAlive t)))))

(defn- interrupt-while-waiting
  "Takes the only slot, starts a thread that runs `acquire` against a 2s max
   wait, interrupts it once it is queued on the semaphore, and returns what
   the thread delivered."
  [acquire]
  (let [wait-ms 2000
        b (bh/bulkhead {:name "test" :max-concurrent-calls 1 :max-wait-ms wait-ms})
        entered (bh/try-acquire-permission! b)
        result (promise)
        t (start-daemon
           (fn []
             (let [start (System/nanoTime)
                   outcome (try {:value (acquire b)}
                                (catch Throwable e {:error e}))]
               (deliver result (assoc outcome
                                      :waited (elapsed-ms start)
                                      :interrupted (.isInterrupted (Thread/currentThread)))))))]
    ;; Interrupting before the thread queues is harmless too: a timed
    ;; tryAcquire on an interrupted thread throws straight away.
    (await-until 1000 #(.hasQueuedThreads ^Semaphore (:semaphore b)))
    (.interrupt t)
    (let [r (deref result 5000 nil)]
      (.join t 5000)
      (assoc r :entered entered :alive (.isAlive t) :wait-ms wait-ms))))

(deftest try-enter-with-interrupt-during-timeout
  (let [{:keys [entered value waited interrupted alive wait-ms]}
        (interrupt-while-waiting bh/try-acquire-permission!)]
    (is (true? entered))
    (is (false? value) "an interrupted wait is not permitted")
    (is (< waited wait-ms) "the interrupt cut the wait short")
    (is (true? interrupted) "the interrupt flag is restored")
    (is (false? alive))))

(deftest acquire-with-interrupt-during-timeout
  (let [{:keys [entered error waited interrupted alive wait-ms]}
        (interrupt-while-waiting bh/acquire-permission!)]
    (is (true? entered))
    (is (some? error) "acquire-permission! throws")
    (is (= :acquire-permission-cancelled (:warden/error (ex-data error)))
        "a cancellation, not a full bulkhead")
    (is (not (w/bulkhead-full? error)))
    (is (re-find #"interrupted while waiting for a permission" (ex-message error)))
    (is (< waited wait-ms))
    (is (true? interrupted))
    (is (false? alive))))

(deftest zero-max-concurrent-calls
  (let [b (bh/bulkhead {:name "test" :max-concurrent-calls 0 :max-wait-ms 0})]
    (is (false? (bh/try-acquire-permission! b)))))

(deftest entry-timeout
  (let [b (bh/bulkhead {:name "test" :max-concurrent-calls 1 :max-wait-ms 10})]
    (bh/try-acquire-permission! b)
    (is (false? (bh/try-acquire-permission! b)))))

;; ----------------------------------------------------------- BulkheadTest

(def ^:private config {:name "test" :max-concurrent-calls 1})

(defn- counting
  "A function that counts its calls in `calls` and then applies `f`."
  [calls f]
  (fn [& args] (swap! calls inc) (apply f args)))

(deftest decorate-supplier
  (testing "success (decorateSupplier, decorateCheckedSupplier, decorateCallable)"
    (let [b (bh/bulkhead config)
          calls (atom 0)
          supplier (bh/decorate b (counting calls (constantly "Hello world")))]
      (is (= "Hello world" (supplier)))
      (is (= 1 (available b)))
      (is (= 1 @calls))))
  (testing "failure (decorateSupplier, decorateCheckedSupplier, decorateCallable)"
    (let [b (bh/bulkhead config)
          calls (atom 0)
          supplier (bh/decorate b (counting calls #(throw (RuntimeException. "BAM!"))))]
      (is (thrown? RuntimeException (supplier)))
      (is (= 1 (available b)))
      (is (= 1 @calls)))))

(deftest execute-supplier
  (testing "executeSupplier and executeCallable"
    (let [b (bh/bulkhead config)
          calls (atom 0)]
      (is (= "Hello world" (bh/execute b (counting calls (constantly "Hello world")))))
      (is (= 1 (available b)))
      (is (= 1 @calls)))))

(deftest decorate-runnable
  (testing "success (decorateRunnable, decorateCheckedRunnable, executeRunnable)"
    (let [b (bh/bulkhead config)
          calls (atom 0)]
      ((bh/decorate b (counting calls (constantly nil))))
      (bh/execute b (counting calls (constantly nil)))
      (is (= 1 (available b)))
      (is (= 2 @calls))))
  (testing "failure (decorateRunnable, decorateCheckedRunnable)"
    (let [b (bh/bulkhead config)]
      (is (thrown? RuntimeException ((bh/decorate b #(throw (RuntimeException. "BAM!"))))))
      (is (= 1 (available b))))))

(deftest decorate-consumer-and-function
  (testing "success (decorateConsumer, decorateCheckedConsumer)"
    (let [b (bh/bulkhead config)
          seen (atom [])]
      ((bh/decorate b #(swap! seen conj %)) "Tom")
      (is (= ["Tom"] @seen))
      (is (= 1 (available b)))))
  (testing "success (decorateFunction, decorateCheckedFunction)"
    (let [b (bh/bulkhead config)
          calls (atom 0)
          f (bh/decorate b (counting calls #(str "Hello world " %)))]
      (is (= "Hello world Tom" (f "Tom")))
      (is (= 1 (available b)))
      (is (= 1 @calls))))
  (testing "failure (decorateConsumer, decorateCheckedConsumer, decorateFunction, decorateCheckedFunction)"
    (let [b (bh/bulkhead config)
          f (bh/decorate b (fn [_] (throw (RuntimeException. "BAM!"))))]
      (is (thrown? RuntimeException (f "Tom")))
      (is (= 1 (available b))))))

(deftest should-return-failure-with-bulkhead-full-exception
  (let [b (bh/bulkhead {:name "test" :max-concurrent-calls 2})
        calls (atom 0)]
    (bh/try-acquire-permission! b)
    (bh/try-acquire-permission! b)
    (let [e (caught (bh/decorate b (counting calls #(throw (RuntimeException. "BAM!")))))]
      (is (w/bulkhead-full? e))
      (is (= (:name b) (:warden/name (ex-data e))))
      (is (= "Bulkhead 'test' is full and does not permit further calls" (ex-message e)))
      (is (zero? @calls) "the call never ran"))))

(deftest should-return-failure-with-runtime-exception
  (let [b (bh/bulkhead {:name "test" :max-concurrent-calls 2})]
    (bh/try-acquire-permission! b)
    (is (thrown? RuntimeException
                 ((bh/decorate b #(throw (RuntimeException. "BAM!"))))))
    (is (= 1 (available b)))))

(deftest should-invoke-async-apply
  (let [b (bh/bulkhead config)
        supplier (bh/decorate b (constantly "This can be any method which returns: 'Hello"))
        result (deref (future (str (supplier) " world'")) 5000 ::timeout)]
    (is (= "This can be any method which returns: 'Hello world'" result))
    (is (= 1 (available b)))))

(deftest should-chain-decorated-functions
  (let [b (bh/bulkhead config)
        another (bh/bulkhead (assoc config :name "testAnother"))
        supplier (bh/decorate b (constantly "Hello"))
        f (bh/decorate another #(str % " world"))]
    (is (= "Hello world" (f (supplier))))
    (is (= 1 (available b)))
    (is (= 1 (available another)))))

;; ----------------------------------------------------- BulkheadConfigTest

(deftest build-custom
  (let [b (bh/bulkhead {:max-concurrent-calls 66 :max-wait-ms 555})]
    (is (= 66 (:max-concurrent-calls (:config b))))
    (is (= 555 (:max-wait-ms (:config b))))
    (is (true? (:fair? (:config b))) "fair by default")))

(deftest build-custom-with-fair-strategy-disabled
  (let [b (bh/bulkhead {:fair? false})]
    (is (false? (:fair? (:config b))))
    (is (false? (.isFair ^Semaphore (:semaphore b))))))

(deftest build-with-zero-max-concurrent-calls
  (let [b (bh/bulkhead {:max-concurrent-calls 0})]
    (is (= 0 (:max-concurrent-calls (:config b))))))

(deftest build-with-illegal-values
  (testing "max-concurrent-calls of -1"
    (is (thrown? IllegalArgumentException (bh/bulkhead {:max-concurrent-calls -1}))))
  (testing "max wait of -1 ms"
    (is (thrown? IllegalArgumentException (bh/bulkhead {:max-wait-ms -1}))))
  (testing "max wait of -1 s"
    (is (thrown? IllegalArgumentException (bh/bulkhead {:max-wait-ms -1000})))))

;; --------------------------------------------- BulkheadEventPublisherTest

(deftest should-consume-on-call-permitted-event
  (let [[b events] (recording-bulkhead config)]
    (is (= "Hello world" (bh/execute b (constantly "Hello world"))))
    (is (= 1 (count (filter #{:call-permitted} @events))))))

(deftest should-consume-on-call-rejected-event
  (let [[b events] (recording-bulkhead config)]
    (bh/try-acquire-permission! b)
    (is (w/bulkhead-full? (caught (bh/decorate b (constantly "Hello world")))))
    (is (= 1 (count (filter #{:call-rejected} @events))))))

(deftest should-consume-on-call-finished-event-when-execution-is-finished
  (let [[b events] (recording-bulkhead config)]
    ((bh/decorate b (constantly nil)))
    (is (= 1 (count (filter #{:call-finished} @events))))))

(deftest should-consume-on-call-finished-event-on-complete
  (let [[b events] (recording-bulkhead config)]
    (bh/on-complete! b)
    (is (= [:call-finished] @events))))

(deftest events-carry-the-bulkhead-name
  (let [seen (atom [])
        b (bh/bulkhead {:name "named" :max-concurrent-calls 1 :on-event #(swap! seen conj %)})]
    (bh/execute b (constantly nil))
    (is (= #{"named"} (set (map :name @seen))))))

;; ---------------------------------------------------------------------------
;; warden's own cases

(deftest bulkhead-limits-concurrency
  (let [b (bh/bulkhead {:max-concurrent-calls 1 :max-wait-ms 0})
        started (promise)
        release (promise)
        running (future (bh/execute b (fn [] (deliver started true) @release :first)))]
    @started
    (let [e (try (bh/execute b (constantly :second)) (catch Exception e e))]
      (is (w/bulkhead-full? e)))
    (is (zero? (:available-concurrent-calls (bh/metrics b))))
    (deliver release true)
    (is (= :first @running))
    (is (= :third (bh/execute b (constantly :third))))
    (is (= 1 (:available-concurrent-calls (bh/metrics b))))))

(deftest bulkhead-waits-for-a-slot
  (let [b (bh/bulkhead {:max-concurrent-calls 1 :max-wait-ms 2000})
        started (promise)
        running (future (bh/execute b (fn [] (deliver started true) (Thread/sleep 50) :first)))]
    @started
    (is (= :second (bh/execute b (constantly :second))))
    @running))

(deftest bulkhead-releases-on-failure
  (let [b (bh/bulkhead {:max-concurrent-calls 1})]
    (is (thrown? Exception (bh/execute b #(throw (ex-info "x" {})))))
    (is (= 1 (:available-concurrent-calls (bh/metrics b))))))
