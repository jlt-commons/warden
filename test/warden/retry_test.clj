(ns warden.retry-test
  (:require [clojure.test :refer [deftest is testing]]
            [warden.core :as w]
            [warden.interval :as interval]
            [warden.retry :as retry]))

(defn- flaky
  "A fn that throws until it has been called `n` times."
  [n]
  (let [calls (atom 0)]
    [calls (fn [] (if (< (swap! calls inc) n) (throw (ex-info "transient" {})) :ok))]))

(defn- recording-sleep []
  (let [waits (atom [])] [waits #(swap! waits conj %)]))

(deftest recovers-from-transient-failures
  (let [[calls f] (flaky 3)
        [waits sleep] (recording-sleep)
        r (retry/retry {:max-attempts 5 :wait-ms 10 :sleep-fn sleep})]
    (is (= :ok (retry/execute r f)))
    (is (= 3 @calls))
    (is (= [10 10] @waits))
    (is (= 1 (:successful-with-retry (retry/metrics r))))))

(deftest rethrows-last-failure-when-exhausted
  (let [[calls f] (flaky 10)
        r (retry/retry {:max-attempts 3 :wait-ms 0})]
    (is (thrown-with-msg? Exception #"transient" (retry/execute r f)))
    (is (= 3 @calls))
    (is (= 1 (:failed-with-retry (retry/metrics r))))))

(deftest predicates-control-what-is-retried
  (testing "retry-on-exception? false rethrows at once"
    (let [[calls f] (flaky 10)
          r (retry/retry {:max-attempts 3 :wait-ms 0
                          :retry-on-exception? (constantly false)})]
      (is (thrown? Exception (retry/execute r f)))
      (is (= 1 @calls))
      (is (= 1 (:failed-without-retry (retry/metrics r))))))
  (testing "ignore-exception? wins over retry-on-exception?"
    (let [[calls f] (flaky 10)
          r (retry/retry {:max-attempts 3 :wait-ms 0
                          :ignore-exception? (constantly true)})]
      (is (thrown? Exception (retry/execute r f)))
      (is (= 1 @calls)))))

(deftest retries-on-results
  (let [n (atom 0)
        f #(swap! n inc)]
    (testing "returns the first acceptable result"
      (is (= 3 (retry/execute (retry/retry {:max-attempts 5 :wait-ms 0
                                            :retry-on-result? #(< % 3)})
                              f))))
    (testing "returns the last result when attempts run out"
      (reset! n 0)
      (is (= 2 (retry/execute (retry/retry {:max-attempts 2 :wait-ms 0
                                            :retry-on-result? (constantly true)})
                              f))))
    (testing "or throws when fail-after-max-attempts? is set"
      (let [e (try (retry/execute (retry/retry {:max-attempts 2 :wait-ms 0
                                                :retry-on-result? (constantly true)
                                                :fail-after-max-attempts? true})
                                  f)
                   (catch Exception e e))]
        (is (w/max-retries-exceeded? e))))))

(deftest waits-follow-the-interval-function
  (let [[_ f] (flaky 4)
        [waits sleep] (recording-sleep)
        r (retry/retry {:max-attempts 4 :interval-fn (interval/exponential 100 2.0)
                        :sleep-fn sleep})]
    (retry/execute r f)
    (is (= [100 200 400] @waits))))

(deftest events-are-published
  (let [evs (atom [])
        [_ f] (flaky 2)
        r (retry/retry {:max-attempts 3 :wait-ms 0
                        :on-event #(swap! evs conj (:warden/event %))})]
    (retry/execute r f)
    (is (= [:retry :success] @evs))))

(deftest decorate-passes-arguments
  (let [r (retry/retry {:max-attempts 2 :wait-ms 0})]
    (is (= 6 ((retry/decorate r +) 1 2 3)))))

;; ---------------------------------------------------------------------------
;; Cases ported from resilience4j's SupplierRetryTest, CallableTest,
;; RunnableRetryTest, EventPublisherTest and RetryConfigBuilderTest.
;; Java's supplier/callable/runnable/checked variants all map to a plain
;; Clojure fn, so variants that only differ by interface are folded together.

(def ^:private default-wait interval/default-interval-ms)

(defn- service
  "A fn that plays back `outcomes` (values, or Throwables to throw), repeating
   the last one, like a Mockito stub. Returns [calls f]."
  [& outcomes]
  (let [calls (atom 0)]
    [calls (fn []
             (let [n (swap! calls inc)
                   o (nth outcomes (min (dec n) (dec (count outcomes))))]
               (if (instance? Throwable o) (throw o) o)))]))

(defn- hello-error [] (ex-info "HelloWorldException" {:type :hello-world}))

(defn- slept
  "A sleep-fn summing the waits it is given. Returns [total sleep-fn]."
  []
  (let [total (atom 0)] [total #(swap! total + %)]))

(defn- outcome [f]
  (try {:result (f)} (catch Throwable t {:error t})))

(defn- events-of [config]
  (let [evs (atom [])]
    [evs (assoc config :on-event #(swap! evs conj (:warden/event %)))]))

;; SupplierRetryTest

(deftest supplier-should-not-retry
  (let [[calls f] (service "Hello world")
        [total sleep] (slept)
        r (retry/retry {:name "id" :sleep-fn sleep})]
    (is (= "Hello world" ((retry/decorate r f))))
    (is (= 1 @calls))
    (is (zero? @total))))

(deftest supplier-should-not-retry-with-result
  (let [[calls f] (service "Hello world")
        [total sleep] (slept)
        r (retry/retry {:retry-on-result? #(.contains ^String % "tryAgain")
                        :max-attempts 2 :sleep-fn sleep})]
    (is (= "Hello world" ((retry/decorate r f))))
    (is (= 1 @calls))
    (is (zero? @total))))

(deftest supplier-should-retry-with-result
  (let [[calls f] (service "Hello world")
        [_ sleep] (slept)
        r (retry/retry {:retry-on-result? #(.contains ^String % "Hello world")
                        :max-attempts 2 :sleep-fn sleep})]
    (is (= "Hello world" ((retry/decorate r f))))
    (is (= 2 @calls))))

(deftest supplier-decorate
  (let [[calls f] (service (hello-error) "Hello world")
        [total sleep] (slept)
        r (retry/retry {:sleep-fn sleep})]
    (is (= "Hello world" ((retry/decorate r f))))
    (is (= 2 @calls))
    (is (= default-wait @total))))

(deftest supplier-decorate-and-invoke-twice
  (let [[calls f] (service (hello-error) "Hello world" (hello-error) "Hello world")
        [total sleep] (slept)
        r (retry/retry {:sleep-fn sleep})
        g (retry/decorate r f)]
    (is (= "Hello world" (g)))
    (is (= "Hello world" (g)))
    (is (= 4 @calls))
    (is (= (* 2 default-wait) @total))
    (is (= 2 (:successful-with-retry (retry/metrics r))))))

(deftest callable-decorate-retries-checked-exceptions
  (let [[calls f] (service (java.io.IOException. "checked") "Hello world")
        [total sleep] (slept)
        r (retry/retry {:sleep-fn sleep})]
    (is (= "Hello world" ((retry/decorate r f))))
    (is (= 2 @calls))
    (is (= default-wait @total))))

(deftest callable-decorate-with-retry-result
  (let [[calls f] (service (hello-error) "Hello world")
        [total sleep] (slept)
        r (retry/retry {:retry-on-result? #(.contains ^String % "Hello world")
                        :max-attempts 2 :sleep-fn sleep})]
    (is (= "Hello world" ((retry/decorate r f))))
    (is (= 2 @calls))
    (is (= default-wait @total))))

(deftest callable-execute
  (let [[calls f] (service (java.io.IOException. "checked") "Hello world")
        [total sleep] (slept)
        r (retry/retry {:sleep-fn sleep})]
    (is (= "Hello world" (retry/execute r f)))
    (is (= 2 @calls))
    (is (= default-wait @total))))

(deftest supplier-execute
  (let [[calls f] (service (hello-error) "Hello world")
        [total sleep] (slept)
        r (retry/retry {:sleep-fn sleep})]
    (is (= "Hello world" (retry/execute r f)))
    (is (= 2 @calls))
    (is (= default-wait @total))))

(deftest supplier-execute-with-result
  (let [[calls f] (service (hello-error) "Hello world")
        [total sleep] (slept)
        r (retry/retry {:retry-on-result? #(.contains ^String % "Hello world")
                        :max-attempts 2 :sleep-fn sleep})]
    (is (= "Hello world" (retry/execute r f)))
    (is (= 2 @calls))
    (is (= default-wait @total))))

(deftest supplier-returns-successfully-after-second-attempt
  (let [[calls f] (service (hello-error) "Hello world")
        [total sleep] (slept)
        r (retry/retry {:sleep-fn sleep})]
    (is (= {:result "Hello world"} (outcome (retry/decorate r f))))
    (is (= 2 @calls))
    (is (= default-wait @total))))

(deftest supplier-returns-after-three-attempts
  (let [e (hello-error)
        [calls f] (service e)
        [total sleep] (slept)
        r (retry/retry {:sleep-fn sleep})]
    (is (identical? e (:error (outcome (retry/decorate r f)))))
    (is (= 3 @calls))
    (is (= (* 2 default-wait) @total))))

(deftest supplier-returns-after-one-attempt
  (let [e (hello-error)
        [calls f] (service e)
        [total sleep] (slept)
        r (retry/retry {:max-attempts 1 :sleep-fn sleep})]
    (is (identical? e (:error (outcome (retry/decorate r f)))))
    (is (= 1 @calls))
    (is (zero? @total))))

(deftest supplier-returns-after-one-attempt-and-ignores-exception
  (let [e (hello-error)
        [calls f] (service e)
        [total sleep] (slept)
        r (retry/retry {:retry-on-exception? #(not= :hello-world (:type (ex-data %)))
                        :sleep-fn sleep})]
    (is (identical? e (:error (outcome (retry/decorate r f)))))
    (is (= 1 @calls))
    (is (zero? @total))))

(deftest supplier-returns-after-three-attempts-and-recovers
  (let [[calls f] (service (hello-error))
        [total sleep] (slept)
        r (retry/retry {:sleep-fn sleep})
        result (try ((retry/decorate r f))
                    (catch Exception _ "Hello world from recovery function"))]
    (is (= 1 (:failed-with-retry (retry/metrics r))))
    (is (= 3 @calls))
    (is (= "Hello world from recovery function" result))
    (is (= (* 2 default-wait) @total))))

(deftest supplier-marks-thread-interrupted-when-interrupted-during-retry
  (try
    (let [e (hello-error)
          [_ f] (service e)
          r (retry/retry {:sleep-fn (fn [_] (throw (InterruptedException. "Interrupted!")))})]
      (let [o (outcome (retry/decorate r f))
            interrupted? (Thread/interrupted)]
        (is (identical? e (:error o)))
        (is interrupted?)))
    (finally (Thread/interrupted))))

(deftest supplier-throws-cancellation-when-interrupted-during-retry-on-result
  (try
    (let [r (retry/retry {:retry-on-result? (constantly true) :max-attempts 3
                          :sleep-fn (fn [_] (throw (InterruptedException. "Interrupted!")))})
          o (outcome (retry/decorate r (constantly "any")))
          interrupted? (Thread/interrupted)
          e (:error o)]
      (is (instance? java.util.concurrent.CancellationException e))
      (is (= "Thread was interrupted during retry wait interval" (ex-message e)))
      (is interrupted?))
    (finally (Thread/interrupted))))

(deftest supplier-returns-after-three-attempts-and-recovers-with-result
  (let [[calls f] (service (hello-error) "Hello world" (hello-error))
        [total sleep] (slept)
        r (retry/retry {:retry-on-result? #(.contains ^String % "Hello world")
                        :max-attempts 3 :sleep-fn sleep})
        result (try ((retry/decorate r f))
                    (catch Exception _ "Hello world from recovery function"))]
    (is (= 3 @calls))
    (is (= "Hello world from recovery function" result))
    (is (= (* 2 default-wait) @total))))

(deftest supplier-takes-into-account-backoff-function
  (let [[calls f] (service (hello-error))
        [total sleep] (slept)
        r (retry/retry {:interval-fn (interval/exponential 500 2.0) :sleep-fn sleep})]
    (outcome (retry/decorate r f))
    (is (= 3 @calls))
    (is (= (+ default-wait (* 2 default-wait)) @total))))

(deftest supplier-throws-max-retries-exceeded-if-configured
  (let [[calls f] (service "retryable response")
        [_ sleep] (slept)
        r (retry/retry {:name "test" :retry-on-result? #(= "retryable response" %)
                        :max-attempts 3 :fail-after-max-attempts? true :sleep-fn sleep})
        e (:error (outcome (retry/decorate r f)))]
    (is (w/max-retries-exceeded? e))
    (is (= "Retry 'test' has exhausted all attempts (3)" (ex-message e)))
    (is (= 3 @calls))))

(deftest supplier-does-not-throw-max-retries-exceeded-if-completed-exceptionally
  (let [e (hello-error)
        [calls f] (service e)
        [_ sleep] (slept)
        r (retry/retry {:name "test" :max-attempts 3 :fail-after-max-attempts? true
                        :sleep-fn sleep})]
    (is (identical? e (:error (outcome (retry/decorate r f)))))
    (is (= 3 @calls))))

;; CallableTest

(deftest callable-propagates-last-exception-when-interval-is-negative
  (let [e (hello-error)
        [calls f] (service e)
        r (retry/retry {:interval-fn (constantly -1)})]
    (is (identical? e (:error (outcome (retry/decorate r f)))))
    (is (= 1 @calls))))

(deftest callable-stops-retrying-and-emits-error-when-interval-is-negative
  (let [[calls f] (service (ex-info "Exceptional!" {}))
        interval-calls (atom 0)
        [evs config] (events-of {:name "retry" :max-attempts 3 :sleep-fn (fn [_])
                                 :interval-fn (fn [_] (if (> (swap! interval-calls inc) 1) -1 0))})
        r (retry/retry config)]
    (is (= "Exceptional!" (ex-message (:error (outcome (retry/decorate r f))))))
    (is (= 1 (count (filter #{:retry} @evs))))
    (is (some #{:error} @evs))
    (is (= 2 @calls))))

(deftest callable-keeps-retrying-and-emits-events-when-interval-is-zero-or-more
  (let [[calls f] (service (ex-info "Exceptional!" {}))
        interval-calls (atom 0)
        [evs config] (events-of {:name "retry" :max-attempts 3 :sleep-fn (fn [_])
                                 :interval-fn (fn [_] (dec (swap! interval-calls inc)))})
        r (retry/retry config)]
    (is (= "Exceptional!" (ex-message (:error (outcome (retry/decorate r f))))))
    (is (= 2 (count (filter #{:retry} @evs))))
    (is (some #{:error} @evs))
    (is (= 3 @calls))))

;; RunnableRetryTest (cases the supplier ones do not already cover)

(deftest runnable-takes-into-account-backoff-function
  (let [[calls f] (service (hello-error))
        [total sleep] (slept)
        r (retry/retry {:interval-fn (interval/backoff 500 #(* % %)) :sleep-fn sleep})]
    (outcome (retry/decorate r f))
    (is (= 3 @calls))
    (is (= (+ default-wait (* default-wait default-wait)) @total))))

(deftest runnable-takes-into-account-retry-on-result
  (let [value (atom 0)
        calls (atom 0)
        [total sleep] (slept)
        r (retry/retry {:name "shouldTakeIntoAccountRetryOnResult"
                        :retry-on-result? (fn [_] (not= 2 @value))
                        :sleep-fn sleep})]
    (outcome (retry/decorate r (fn [] (swap! calls inc) (swap! value inc) nil)))
    (is (= 2 @calls))
    (is (= default-wait @total))))

;; EventPublisherTest

(deftest events-after-three-attempts
  (let [e (hello-error)
        [calls f] (service e)
        [total sleep] (slept)
        [evs config] (events-of {:name "id" :sleep-fn sleep})
        r (retry/retry config)]
    (is (identical? e (:error (outcome (retry/decorate r f)))))
    (is (= 3 @calls))
    (is (= (* 2 default-wait) @total))
    (is (= [:retry :retry :error] @evs))))

(deftest events-after-three-result-attempts-with-fail-after-max-attempts
  ;; resilience4j runs this one through executeCompletionStage; warden has no
  ;; async retry, so it checks the same events synchronously.
  (let [[calls f] (service "hello world")
        [_ sleep] (slept)
        [evs config] (events-of {:name "hello world retry"
                                 :retry-on-result? #(= "hello world" %)
                                 :wait-ms 1 :fail-after-max-attempts? true
                                 :sleep-fn sleep})
        r (retry/retry config)]
    (is (w/max-retries-exceeded? (:error (outcome (retry/decorate r f)))))
    (is (= 3 @calls))
    (is (= [:retry :retry :error] @evs))))

(deftest events-after-two-attempts
  (let [[calls f] (service (hello-error) nil)
        [total sleep] (slept)
        [evs config] (events-of {:name "id" :sleep-fn sleep})
        r (retry/retry config)]
    (is (= {:result nil} (outcome (retry/decorate r f))))
    (is (= 2 @calls))
    (is (= default-wait @total))
    (is (= [:retry :success] @evs))))

(deftest events-ignore-error
  (let [[calls f] (service (hello-error) nil)
        [total sleep] (slept)
        [evs config] (events-of {:name "id" :max-attempts 3 :sleep-fn sleep
                                 :retry-on-exception? #(instance? java.io.IOException %)})
        r (retry/retry config)]
    (is (:error (outcome (retry/decorate r f))))
    (is (= 1 @calls))
    (is (zero? @total))
    (is (= [:ignored-error] @evs))))

;; RetryConfigBuilderTest

(defn- first-wait
  "The wait `r` uses after a first failed attempt."
  [r]
  (let [[_ f] (service (hello-error) :ok)
        waits (atom [])
        r (retry/retry (assoc (:config r) :sleep-fn #(swap! waits conj %)))]
    (retry/execute r f)
    (first @waits)))

(defn- retried?
  "Whether a retry built from `config` retries a call that throws `e` once."
  [config e]
  (let [[_ f] (service e :ok)
        r (retry/retry (merge {:max-attempts 2 :wait-ms 0} config))]
    (= {:result :ok} (outcome #(retry/execute r f)))))

(deftest config-zero-max-attempts-should-fail
  (is (thrown? IllegalArgumentException (retry/retry {:max-attempts 0}))))

(deftest config-zero-wait-interval
  (is (zero? (first-wait (retry/retry {:wait-ms 0})))))

(deftest config-wait-interval-under-ten-millis-should-succeed
  (is (= 5 (first-wait (retry/retry {:wait-ms 5})))))

(deftest config-wait-interval-under-zero-should-fail
  (is (thrown? IllegalArgumentException (retry/retry {:wait-ms -1}))))

(deftest config-wait-interval-of-ten-millis-should-succeed
  (is (some? (retry/retry {:wait-ms 10}))))

(deftest config-wait-interval-over-ten-millis-should-succeed
  (is (some? (retry/retry {:wait-ms 10000}))))

(deftest config-copied-keeps-exception-predicate
  (let [base   {:retry-on-exception? #(instance? IllegalArgumentException %)}
        config (merge base {})]
    (is (retried? config (IllegalArgumentException.)))
    (is (not (retried? config (IllegalStateException.))))))

(deftest config-copied-keeps-interval-function
  (is (= 100 (first-wait (retry/retry (merge {} {:interval-fn (interval/fixed 100)}))))))

(deftest config-default-with-interval-function
  (is (= 100 (first-wait (retry/retry (merge retry/defaults
                                             {:interval-fn (interval/fixed 100)}))))))

;; resilience4j's ignoreExceptions/retryExceptions take class lists; warden
;; takes predicates, so these build the same predicates with instance?. The
;; class hierarchy maps ExtendsException -> IOException, ExtendsExtendsException
;; -> FileNotFoundException, ExtendsRuntimeException -> IllegalStateException
;; and ExtendsException2 -> TimeoutException.

(defn- instance-of? [& classes]
  (fn [t] (boolean (some #(instance? % t) classes))))

(deftest config-ignore-exceptions
  (let [config {:ignore-exception? (instance-of? RuntimeException java.io.FileNotFoundException)}]
    (is (retried? config (Exception.)))
    (is (retried? config (java.io.IOException.)))
    (is (retried? config (java.util.concurrent.TimeoutException.)))
    (is (not (retried? config (RuntimeException.))))
    (is (not (retried? config (IllegalStateException.))))
    (is (not (retried? config (java.io.FileNotFoundException.))))))

(deftest config-retry-exceptions
  (let [config {:retry-on-exception? (instance-of? RuntimeException java.io.FileNotFoundException)}]
    (is (not (retried? config (Exception.))))
    (is (not (retried? config (java.io.IOException.))))
    (is (not (retried? config (java.util.concurrent.TimeoutException.))))
    (is (retried? config (RuntimeException.)))
    (is (retried? config (IllegalStateException.)))
    (is (retried? config (java.io.FileNotFoundException.)))))

(deftest config-ignore-exceptions-win-over-retry-exceptions
  (let [config {:retry-on-exception? (instance-of? RuntimeException java.io.FileNotFoundException)
                :ignore-exception?   (instance-of? java.io.IOException IllegalStateException)}]
    (is (not (retried? config (Exception.))))
    (is (not (retried? config (java.io.IOException.))))
    (is (not (retried? config (java.util.concurrent.TimeoutException.))))
    (is (retried? config (RuntimeException.)))
    (is (not (retried? config (IllegalStateException.))))
    (is (not (retried? config (java.io.FileNotFoundException.))))))

(deftest config-retry-predicate-and-exceptions-with-ignore
  (let [retry-classes (instance-of? RuntimeException java.io.FileNotFoundException)
        config {:retry-on-exception? #(or (= "test" (ex-message %)) (retry-classes %))
                :ignore-exception?   (instance-of? java.io.IOException IllegalStateException)}]
    (is (not (retried? config (Exception.))))
    (is (retried? config (Exception. "test")))
    (is (not (retried? config (java.io.IOException.))))
    (is (not (retried? config (java.io.IOException. "test"))))
    (is (not (retried? config (java.util.concurrent.TimeoutException.))))
    (is (retried? config (RuntimeException.)))
    (is (not (retried? config (IllegalStateException.))))
    (is (not (retried? config (java.io.FileNotFoundException.))))))

(deftest config-each-build-is-independent
  (let [config  {:max-attempts 5}
        config1 (retry/retry config)
        config2 (retry/retry (assoc config :max-attempts 3))]
    (is (= 3 (get-in config2 [:config :max-attempts])))
    (is (= 5 (get-in config1 [:config :max-attempts])))))

(deftest config-default-interval-function
  (is (= ((interval/fixed) 1) (first-wait (retry/retry)))))

(deftest config-set-interval-function
  (is (= 100 (first-wait (retry/retry {:interval-fn (interval/fixed 100)})))))
