;; Copyright 2026 the warden authors.
;; Portions derived from resilience4j (FixedSizeSlidingWindowMetrics,
;; SlidingTimeWindowMetrics), Copyright 2020 Robert Winkler, Bohdan
;; Storozhuk, Mahmoud Romeh, Dan Maas and others.
;; Licensed under the Apache License, Version 2.0.

(ns warden.impl.window
  "Sliding windows of call outcomes, as immutable values.

   A count-based window keeps the outcomes of the last N calls. A time-based
   window keeps per-second buckets for the last N seconds. Outcomes are
   :success, :error, :slow-success and :slow-error.")

(def ^:private empty-agg
  {:calls 0 :failed 0 :slow 0 :slow-failed 0 :duration-nanos 0})

(defn- add-outcome [agg outcome duration-nanos sign]
  (let [f (if (pos? sign) + -)]
    (cond-> (-> agg
                (update :calls f 1)
                (update :duration-nanos f duration-nanos))
      (#{:error :slow-error} outcome)        (update :failed f 1)
      (#{:slow-success :slow-error} outcome) (update :slow f 1)
      (= :slow-error outcome)                (update :slow-failed f 1))))

(defn count-window
  "A window over the last `size` calls."
  [size]
  {:type  :count
   :size  size
   :slots (vec (repeat size nil))
   :head  0
   :agg   empty-agg})

(defn time-window
  "A window over the calls of the last `size` seconds."
  [size]
  {:type    :time
   :size    size
   :buckets (sorted-map)})

(defn- prune [{:keys [size] :as w} now-sec]
  (let [oldest (- now-sec (dec size))]
    (update w :buckets
            (fn [buckets]
              (if (and (seq buckets) (< (key (first buckets)) oldest))
                (into (sorted-map) (subseq buckets >= oldest))
                buckets)))))

(defn record
  "Returns the window with one more call recorded. `now-nanos` is the monotonic
   time of the call's completion (used by time-based windows)."
  [w outcome duration-nanos now-nanos]
  (case (:type w)
    :count
    (if (zero? (:size w))
      w
      (let [{:keys [slots head size agg]} w
            evicted (nth slots head)
            agg     (cond-> agg
                      evicted (add-outcome (:outcome evicted) (:duration-nanos evicted) -1))]
        (assoc w
               :slots (assoc slots head {:outcome outcome :duration-nanos duration-nanos})
               :head  (mod (inc head) size)
               :agg   (add-outcome agg outcome duration-nanos 1))))

    :time
    (let [sec (quot now-nanos 1000000000)]
      (-> (prune w sec)
          (update-in [:buckets sec] #(add-outcome (or % empty-agg) outcome duration-nanos 1))))))

(defn- totals [w now-nanos]
  (case (:type w)
    :count (:agg w)
    :time  (let [w (prune w (quot now-nanos 1000000000))]
             (reduce (fn [acc b] (merge-with + acc b)) empty-agg (vals (:buckets w))))))

(defn snapshot
  "Aggregate view of the window: call counts and failure/slow-call rates in
   percent (0.0 when the window is empty)."
  [w now-nanos]
  (let [{:keys [calls failed slow slow-failed duration-nanos]} (totals w now-nanos)]
    {:calls          calls
     :failed         failed
     :successful     (- calls failed)
     :slow           slow
     :slow-failed    slow-failed
     :slow-successful (- slow slow-failed)
     :duration-nanos duration-nanos
     :average-duration-nanos (if (pos? calls) (quot duration-nanos calls) 0)
     :failure-rate   (if (pos? calls) (* 100.0 (/ (double failed) calls)) 0.0)
     :slow-call-rate (if (pos? calls) (* 100.0 (/ (double slow) calls)) 0.0)}))
