(ns warden.window-test
  "Sliding window metrics, ported from resilience4j's
   FixedSizeSlidingWindowMetricsTest and SlidingTimeWindowMetricsTest.
   Durations are recorded in nanoseconds; `ms` converts."
  (:require [clojure.test :refer [deftest is testing]]
            [warden.impl.window :as window]))

(defn- ms [n] (* n 1000000))

(defn- approx= [a b] (< (Math/abs (- (double a) (double b))) 1e-4))

(defn- snapshot-is?
  "Compares the snapshot keys present in `expected`; :duration-ms and
   :average-ms are compared in whole millis, rates approximately (resilience4j
   computes them as floats)."
  [snap expected]
  (every? (fn [[k v]]
            (case k
              :duration-ms (= v (quot (:duration-nanos snap) 1000000))
              :average-ms (= v (quot (:average-duration-nanos snap) 1000000))
              (:failure-rate :slow-call-rate) (approx= v (k snap))
              (= v (k snap))))
          expected))

(def ^:private empty-snapshot
  {:calls 0 :successful 0 :failed 0 :slow 0 :slow-successful 0 :slow-failed 0
   :duration-ms 0 :average-ms 0 :failure-rate 0})

(def ^:private one-success
  {:calls 1 :successful 1 :failed 0 :slow 0 :slow-successful 0 :slow-failed 0
   :duration-ms 100 :average-ms 100 :failure-rate 0})

(def ^:private one-error
  {:calls 1 :successful 0 :failed 1 :slow 0 :slow-successful 0 :slow-failed 0
   :duration-ms 100 :average-ms 100 :failure-rate 100})

(def ^:private one-slow-success
  {:calls 1 :successful 1 :failed 0 :slow 1 :slow-successful 1 :slow-failed 0
   :duration-ms 100 :average-ms 100 :failure-rate 0})

(defn- recorder
  "A mutable handle over an immutable window, so the ported cases read like
   the originals: (rec! outcome millis) records and returns the snapshot."
  [w]
  (let [state (atom w)
        now (atom 0)]
    {:rec! (fn [outcome millis]
             (window/snapshot (swap! state window/record outcome (ms millis) @now) @now))
     :snap (fn [] (window/snapshot @state @now))
     :advance! (fn [millis] (swap! now + (ms millis)))
     :window state}))

(defn- slow-calls-percentage [w]
  (let [{:keys [rec! snap]} (recorder w)]
    (rec! :slow-success 10000)
    (rec! :slow-error 10000)
    (rec! :success 100)
    (rec! :success 100)
    (rec! :success 100)
    (is (snapshot-is? (snap) {:calls 5 :successful 4 :slow 2 :slow-successful 1
                              :slow-failed 1 :duration-ms 20300 :average-ms 4060
                              :slow-call-rate 40}))))

;; --- FixedSizeSlidingWindowMetricsTest ------------------------------------

(deftest fixed-check-initial-bucket-creation
  (is (snapshot-is? (window/snapshot (window/count-window 5) 0) empty-snapshot)))

(deftest fixed-record-success
  (is (snapshot-is? ((:rec! (recorder (window/count-window 5))) :success 100) one-success)))

(deftest fixed-record-error
  (is (snapshot-is? ((:rec! (recorder (window/count-window 5))) :error 100) one-error)))

(deftest fixed-record-slow-success
  (is (snapshot-is? ((:rec! (recorder (window/count-window 5))) :slow-success 100)
                    one-slow-success)))

(deftest fixed-slow-calls-percentage
  (slow-calls-percentage (window/count-window 5)))

(deftest fixed-move-head-index-by-one
  (let [{:keys [rec! window]} (recorder (window/count-window 3))]
    (is (zero? (:head @window)))
    (is (= [1 2 0 1]
           (for [_ (range 4)] (do (rec! :success 0) (:head @window)))))))

(deftest fixed-sliding-window-metrics
  (let [{:keys [rec!]} (recorder (window/count-window 4))]
    (is (snapshot-is? (rec! :error 100)
                      {:calls 1 :successful 0 :failed 1 :duration-ms 100
                       :average-ms 100 :failure-rate 100}))
    (is (snapshot-is? (rec! :success 100)
                      {:calls 2 :successful 1 :failed 1 :duration-ms 200
                       :average-ms 100 :failure-rate 50}))
    (is (snapshot-is? (rec! :success 100)
                      {:calls 3 :successful 2 :failed 1 :duration-ms 300
                       :average-ms 100 :failure-rate 33.333332}))
    (is (snapshot-is? (rec! :success 100)
                      {:calls 4 :successful 3 :failed 1 :duration-ms 400
                       :average-ms 100 :failure-rate 25}))
    (is (snapshot-is? (rec! :success 100)
                      {:calls 4 :successful 4 :failed 0 :duration-ms 400
                       :average-ms 100 :failure-rate 0}))))

(deftest fixed-sliding-window-metrics-with-slow-calls
  (let [{:keys [rec!]} (recorder (window/count-window 2))]
    (is (snapshot-is? (rec! :slow-error 100)
                      {:calls 1 :slow 1 :successful 0 :failed 1 :slow-successful 0
                       :slow-failed 1 :duration-ms 100 :average-ms 100 :failure-rate 100}))
    (is (snapshot-is? (rec! :slow-success 100)
                      {:calls 2 :slow 2 :successful 1 :failed 1 :slow-successful 1
                       :slow-failed 1 :duration-ms 200 :average-ms 100 :failure-rate 50}))
    (is (snapshot-is? (rec! :success 100)
                      {:calls 2 :slow 1 :successful 2 :failed 0 :slow-successful 1
                       :slow-failed 0 :duration-ms 200 :average-ms 100 :failure-rate 0}))
    (dotimes [_ 2]
      (is (snapshot-is? (rec! :success 100)
                        {:calls 2 :slow 0 :successful 2 :failed 0 :slow-successful 0
                         :slow-failed 0 :duration-ms 200 :average-ms 100 :failure-rate 0})))))

;; --- SlidingTimeWindowMetricsTest -------------------------------------------

(deftest time-check-initial-bucket-creation
  ;; warden keeps buckets in a sorted map created on demand, so only the
  ;; empty snapshot is checked, not the pre-allocated bucket seconds.
  (is (snapshot-is? (window/snapshot (window/time-window 5) 0) empty-snapshot)))

(deftest time-record-success
  (is (snapshot-is? ((:rec! (recorder (window/time-window 5))) :success 100) one-success)))

(deftest time-record-error
  (is (snapshot-is? ((:rec! (recorder (window/time-window 5))) :error 100) one-error)))

(deftest time-record-slow-success
  (is (snapshot-is? ((:rec! (recorder (window/time-window 5))) :slow-success 100)
                    one-slow-success)))

(deftest time-slow-calls-percentage
  (slow-calls-percentage (window/time-window 5)))

(deftest time-should-clear-sliding-time-window-metrics
  (let [{:keys [rec! snap advance!]} (recorder (window/time-window 5))]
    (is (snapshot-is? (rec! :error 100)
                      {:calls 1 :successful 0 :failed 1 :duration-ms 100
                       :average-ms 100 :failure-rate 100}))
    (advance! 100)
    (is (snapshot-is? (rec! :success 100)
                      {:calls 2 :successful 1 :failed 1 :duration-ms 200
                       :average-ms 100 :failure-rate 50}))
    (advance! 700)
    (is (snapshot-is? (rec! :slow-error 1000)
                      {:calls 3 :successful 1 :failed 2 :slow-failed 1
                       :duration-ms 1200 :average-ms 400}))
    (advance! 4000)
    (is (snapshot-is? (snap)
                      {:calls 3 :successful 1 :failed 2 :slow-failed 1
                       :duration-ms 1200 :average-ms 400}))
    (advance! 1000)
    (is (snapshot-is? (snap)
                      {:calls 0 :successful 0 :failed 0 :slow-failed 0
                       :duration-ms 0 :average-ms 0 :failure-rate 0}))
    (advance! 100)
    (is (snapshot-is? (rec! :success 100)
                      {:calls 1 :successful 1 :failed 0 :slow-failed 0
                       :duration-ms 100 :average-ms 100 :failure-rate 0}))
    (advance! 5000)
    (is (snapshot-is? (rec! :success 100)
                      {:calls 1 :successful 1 :failed 0 :slow-failed 0
                       :duration-ms 100 :average-ms 100 :failure-rate 0}))))

(deftest time-sliding-time-window-metrics
  (let [{:keys [rec! advance!]} (recorder (window/time-window 5))
        step (fn [advance-ms outcome calls successful failed duration-ms]
               (advance! advance-ms)
               (is (snapshot-is? (rec! outcome 100)
                                 {:calls calls :successful successful :failed failed
                                  :duration-ms duration-ms})))]
    (step 0 :error 1 0 1 100)
    (step 100 :success 2 1 1 200)
    (step 100 :success 3 2 1 300)
    (step 1000 :success 4 3 1 400)
    (step 1000 :success 5 4 1 500)
    (step 1000 :error 6 4 2 600)
    (step 1000 :success 7 5 2 700)
    (testing "the first second's three calls slide out"
      (step 1000 :success 5 4 1 500))
    (step 1000 :success 5 4 1 500)
    (step 5000 :success 1 1 0 100)))
