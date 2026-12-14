(ns warden.core-test
  (:require [clojure.core.cache :as cc]
            [clojure.test :refer [deftest is testing]]
            [warden.bulkhead :as bh]
            [warden.cache :as cache]
            [warden.circuit-breaker :as cb]
            [warden.core :as w]
            [warden.rate-limiter :as rl]
            [warden.retry :as retry]
            [warden.time-limiter :as tl]))

(deftest cache-serves-repeat-calls
  (let [c (cache/cache {:cache (cc/lru-cache-factory {} :threshold 2)})
        calls (atom 0)
        f (cache/decorate c (fn [x] (swap! calls inc) (* x 10)))]
    (is (= 10 (f 1)))
    (is (= 10 (f 1)))
    (is (= 20 (f 2)))
    (is (= 2 @calls))
    (is (= {:hits 1 :misses 2} (cache/metrics c)))
    (cache/evict! c [1])
    (f 1)
    (is (= 3 @calls))))

(deftest cache-does-not-store-failures
  (let [c (cache/cache)
        calls (atom 0)]
    (is (thrown? Exception (cache/execute c :k #(do (swap! calls inc) (throw (ex-info "x" {}))))))
    (is (= :v (cache/execute c :k #(do (swap! calls inc) :v))))
    (is (= 2 @calls))))

(deftest decorate-composes-layers
  (let [calls (atom 0)
        f (fn [x] (if (< (swap! calls inc) 3) (throw (ex-info "transient" {})) (inc x)))
        g (w/decorate f {:retry           (retry/retry {:max-attempts 5 :wait-ms 0})
                         :circuit-breaker (cb/circuit-breaker {})
                         :rate-limiter    (rl/rate-limiter {})
                         :time-limiter    (tl/time-limiter {:timeout-ms 1000})
                         :bulkhead        (bh/bulkhead {})})]
    (is (= 2 (g 1)))
    (is (= 3 @calls))))

(deftest fallback-answers-failures
  (let [breaker (cb/circuit-breaker {:minimum-calls 1 :sliding-window-size 1})
        g (w/decorate (fn [_] (throw (ex-info "down" {})))
                      {:circuit-breaker breaker
                       :fallback (fn [e x] [:fallback x (w/error-kind e)])})]
    (is (= [:fallback 1 nil] (g 1)))
    (is (= [:fallback 2 :call-not-permitted] (g 2))))
  (testing "a fallback can choose what it handles"
    (let [g (w/with-fallback #(throw (ex-info "x" {})) w/timeout? (constantly :late))]
      (is (thrown? Exception (g))))))

(deftest execute-is-decorate-and-call
  (is (= :ok (w/execute {:retry (retry/retry)} (constantly :ok)))))
