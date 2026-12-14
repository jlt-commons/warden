;; Copyright 2026 the warden authors.
;; Portions derived from resilience4j (Retry, RetryConfig, RetryImpl),
;; Copyright 2020 Robert Winkler, Bohdan Storozhuk, Mahmoud Romeh, Dan Maas
;; and others. Licensed under the Apache License, Version 2.0.

(ns warden.retry
  "Retries a call that fails or returns an unwanted result.

   (def r (retry {:name \"backend\" :max-attempts 3 :wait-ms 100}))
   (execute r #(fetch!))          ; call now, retrying
   (def fetch* (decorate r fetch!)) ; wrap a function of any arity

   Config:
     :name                     instance name, used in errors and events
     :max-attempts             total attempts including the first (default 3)
     :wait-ms                  fixed wait between attempts (default 500)
     :interval-fn              (fn [attempt] ms), overrides :wait-ms; see
                               warden.interval for backoff builders. A
                               negative wait stops retrying
     :retry-on-exception?      (fn [throwable]) true to retry (default: always)
     :ignore-exception?        (fn [throwable]) true to rethrow at once
                               without retrying; wins over retry-on-exception?
     :retry-on-result?         (fn [result]) true to retry on that result
     :fail-after-max-attempts? when results keep matching retry-on-result?,
                               throw :max-retries-exceeded instead of
                               returning the last result (default false)
     :sleep-fn                 (fn [ms]) how to wait (default Thread/sleep)
     :on-event                 (fn [event]) receives :retry, :success,
                               :error and :ignored-error events"
  (:require [warden.impl.util :as u]
            [warden.interval :as interval]))

(def defaults
  {:name                     "retry"
   :max-attempts             3
   :wait-ms                  interval/default-interval-ms
   :retry-on-exception?      (constantly true)
   :ignore-exception?        (constantly false)
   :retry-on-result?         nil
   :fail-after-max-attempts? false
   :sleep-fn                 (fn [ms] (when (pos? ms) (Thread/sleep (long ms))))})

(defrecord Retry [name config counters])

(defn- validate! [{:keys [max-attempts wait-ms interval-fn]}]
  (u/check! (u/positive-int? max-attempts)
            (str "max-attempts must be a positive integer, got " max-attempts))
  (when-not interval-fn
    (u/check! (u/non-negative? wait-ms)
              (str "wait-ms must be a non-negative number, got " wait-ms))))

(defn retry
  "Creates a retry from a config map (see the namespace doc)."
  ([] (retry {}))
  ([config]
   (let [config (merge defaults config)
         _      (validate! config)
         config (cond-> config
                  (not (:interval-fn config))
                  (assoc :interval-fn (let [ms (long (:wait-ms config))]
                                        (fn [_] ms))))]
     (->Retry (:name config) config
              (atom {:successful-without-retry 0
                     :successful-with-retry    0
                     :failed-without-retry     0
                     :failed-with-retry        0})))))

(defn metrics
  "Call counters: successful/failed calls with and without retries."
  [^Retry r]
  @(:counters r))

(defn- count! [^Retry r k]
  (swap! (:counters r) update k inc))

(defn- event [^Retry r type attempts & {:as more}]
  (merge {:warden/event type :name (:name r) :attempts attempts} more))

(defn- retry-exception? [config t]
  (and (not ((:ignore-exception? config) t))
       (boolean ((:retry-on-exception? config) t))))

(defn- wait-after-error!
  "Sleeps before retrying a failed attempt. If the sleep fails, the attempt's
   failure `e` is rethrown; an interrupt also re-marks the thread."
  [sleep-fn wait e]
  (try
    (sleep-fn wait)
    (catch InterruptedException _
      (.interrupt (Thread/currentThread))
      (throw e))
    (catch Throwable _
      (throw e))))

(defn- wait-after-result!
  "Sleeps before retrying an unwanted result. If the sleep fails, rethrows
   the last failure of an earlier attempt if there was one; otherwise an
   interrupt becomes a CancellationException and anything else an
   IllegalStateException."
  [sleep-fn wait last-error]
  (try
    (sleep-fn wait)
    (catch InterruptedException ie
      (.interrupt (Thread/currentThread))
      (throw (or last-error
                 (doto (java.util.concurrent.CancellationException.
                        "Thread was interrupted during retry wait interval")
                   (.initCause ie)))))
    (catch Throwable t
      (throw (or last-error
                 (IllegalStateException.
                  "Unexpected exception during retry wait interval" t))))))

(defn execute
  "Calls `f` with no arguments, retrying according to `r`. Returns its result,
   or throws the last failure once attempts run out. An interval function
   that returns a negative wait stops retrying: the call fails as if its
   attempts had run out."
  [^Retry r f]
  (let [{:keys [max-attempts interval-fn retry-on-result? fail-after-max-attempts?
                sleep-fn]
         :as config} (:config r)
        exhausted-result
        (fn [attempt result]
          (count! r :failed-with-retry)
          (u/emit! config (event r :error attempt :result result))
          (if fail-after-max-attempts?
            (throw (u/error :max-retries-exceeded (:name r)
                            (str "Retry '" (:name r) "' has exhausted all attempts ("
                                 max-attempts ")")
                            {:attempts attempt :result result}))
            result))]
    (loop [attempt 1 last-error nil]
      (let [outcome (try
                      {:result (f)}
                      (catch Exception e
                        {:error e}))]
        (if-let [e (:error outcome)]
          (let [t (u/unwrap e)]
            (cond
              (not (retry-exception? config t))
              (do (count! r :failed-without-retry)
                  (u/emit! config (event r :ignored-error attempt :error e))
                  (throw e))

              (>= attempt max-attempts)
              (do (count! r :failed-with-retry)
                  (u/emit! config (event r :error attempt :error e))
                  (throw e))

              :else
              (let [wait (interval-fn attempt)]
                (if (neg? wait)
                  (do (count! r (if (> attempt 1) :failed-with-retry :failed-without-retry))
                      (u/emit! config (event r :error attempt :error e :wait-ms wait))
                      (throw e))
                  (do (u/emit! config (event r :retry attempt :error e :wait-ms wait))
                      (wait-after-error! sleep-fn wait e)
                      (recur (inc attempt) e))))))
          (let [result (:result outcome)]
            (if (and retry-on-result? (retry-on-result? result))
              (if (>= attempt max-attempts)
                (exhausted-result attempt result)
                (let [wait (interval-fn attempt)]
                  (if (neg? wait)
                    (exhausted-result attempt result)
                    (do (u/emit! config (event r :retry attempt :result result :wait-ms wait))
                        (wait-after-result! sleep-fn wait last-error)
                        (recur (inc attempt) last-error)))))
              (do (if (> attempt 1)
                    (do (count! r :successful-with-retry)
                        (u/emit! config (event r :success (dec attempt))))
                    (count! r :successful-without-retry))
                  result))))))))

(defn decorate
  "Wraps `f` so every call is retried according to `r`."
  [^Retry r f]
  (fn [& args] (execute r #(apply f args))))
