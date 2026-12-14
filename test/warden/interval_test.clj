(ns warden.interval-test
  "Interval function behaviour, including cases ported from resilience4j's
   IntervalFunctionTest. Duration overloads collapse onto the millisecond
   ones: warden takes plain numbers."
  (:require [clojure.test :refer [deftest is testing]]
            [warden.interval :as interval]))

(defn- rejects? [f]
  (try (f) false (catch IllegalArgumentException _ true)))

(deftest rejects-non-positive-intervals
  (is (rejects? #(interval/fixed -1)))
  (is (rejects? #(interval/fixed 0)))
  (is (rejects? #(interval/exponential 100 1 -1)))
  (is (rejects? #(interval/exponential 100 1 0)))
  (is (rejects? #(interval/exponential-random 100 1 interval/default-randomization-factor -1)))
  (is (rejects? #(interval/exponential-random 100 1 interval/default-randomization-factor 0))))

(deftest accepts-positive-intervals
  (doseq [ms [10 99 981]]
    (is (fn? (interval/fixed ms)))
    (is (fn? (interval/randomized ms)))
    (is (fn? (interval/exponential ms)))
    (is (fn? (interval/exponential-random ms)))
    (is (fn? (interval/exponential ms 1 ms)))
    (is (fn? (interval/exponential-random ms 1 interval/default-randomization-factor ms)))))

(deftest rejects-attempts-below-one
  (doseq [f [(interval/fixed) (interval/randomized)
             (interval/exponential) (interval/exponential-random)]]
    (is (rejects? #(f 0)))))

(deftest accepts-attempts-above-zero
  (doseq [f [(interval/fixed) (interval/randomized)
             (interval/exponential) (interval/exponential-random)]]
    (is (number? (f 1)))
    (is (number? (f 2)))))

(deftest rejects-out-of-bounds-randomization-factor
  (is (rejects? #(interval/randomized 100 -0.0001)))
  (is (rejects? #(interval/randomized 100 1.0001))))

(deftest accepts-randomization-factors-from-zero-to-one
  (doseq [factor [0.0 0.1 0.25 0.5 0.75 1.0]]
    (is (fn? (interval/randomized 100 factor)))
    (is (fn? (interval/exponential-random 100 1.5 factor)))))

(deftest accepts-multipliers-of-one-or-more
  (is (fn? (interval/exponential 100 1.0001)))
  (is (fn? (interval/exponential-random 100 1.0001))))

(deftest generates-randomized-intervals
  (let [f (interval/randomized 100 0.5)]
    (doseq [i (range 1 50)]
      (is (<= 50 (f i) 150)))))

(deftest generates-exponential-intervals
  (let [f (interval/exponential 100 1.5)]
    (doseq [[prev v] (partition 2 1 (map f (range 1 50)))]
      (is (> v prev)))))

(deftest generates-capped-exponential-intervals
  (let [f (interval/exponential 100 2 100000)]
    (doseq [[prev v] (partition 2 1 (map f (range 1 12)))]
      (is (> v prev)))
    (is (= 100000 (f 12)))
    (is (= 100000 (f 13)))))

(deftest generates-exponential-random-intervals
  (let [f (interval/exponential-random 100 1.5 0.5)]
    (loop [i 1 expected 100]
      (when (< i 50)
        (let [v (f i)]
          (is (<= (dec (long (* expected 0.5))) v (inc (long (* expected 1.5))))))
        (recur (inc i) (long (* expected 1.5)))))))

(deftest generates-capped-exponential-random-intervals
  (let [f (interval/exponential-random 100 1.5 0.5 100000)]
    (loop [i 1 expected 100]
      (when (< i 50)
        (let [v (f i)]
          (is (or (= 100000 v) (>= v (dec (long (* expected 0.5))))))
          (is (or (= 100000 v) (<= v (inc (long (* expected 1.5)))))))
        (recur (inc i) (long (* expected 1.5)))))))

(deftest exponential-truncates-each-step
  (testing "each wait is the previous one times the multiplier, truncated"
    (is (= [100 150 225 337 505] (map (interval/exponential 100 1.5) (range 1 6))))))

(deftest backoff-applies-a-function-per-attempt
  (let [f (interval/backoff 500 #(* % %))]
    (is (= [500 250000] (map f [1 2])))
    (is (rejects? #(interval/backoff 0 inc)))
    (is (rejects? #(f 0)))))

(deftest fixed-capped-and-checked-intervals
  (is (= 300 ((interval/exponential 100 2.0 300) 5)))
  (is (= 50 ((interval/fixed 50) 7)))
  (dotimes [_ 50]
    (is (<= 50 ((interval/randomized 100 0.5) 1) 151))
    (is (<= 100 ((interval/exponential-random 100 2.0 0.5 1000) 2) 301)))
  (is (rejects? #(interval/exponential 100 0.5))))

(deftest huge-attempts-saturate-instead-of-overflowing
  (is (= Long/MAX_VALUE ((interval/exponential 100 2.0) 200)))
  (is (= 1000 ((interval/exponential-random 100 2.0 0.5 1000) 200))))
