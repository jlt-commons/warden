;; Copyright 2026 the warden authors.
;; Portions derived from resilience4j (Bulkhead, BulkheadConfig,
;; SemaphoreBulkhead), Copyright 2020 Robert Winkler, Bohdan Storozhuk,
;; Mahmoud Romeh, Dan Maas and others.
;; Licensed under the Apache License, Version 2.0.

(ns warden.bulkhead
  "Limits how many calls run at once.

   (def bh (bulkhead {:name \"db\" :max-concurrent-calls 10 :max-wait-ms 50}))
   (execute bh #(query!))

   A call that cannot get a slot within :max-wait-ms fails with a
   :bulkhead-full error; one whose thread is interrupted while it waits fails
   with an :acquire-permission-cancelled error (the interrupt flag stays set).

   Config:
     :name                  instance name (\"bulkhead\")
     :max-concurrent-calls  slots (25)
     :max-wait-ms           how long a call waits for a slot (0)
     :fair?                 hand out slots in arrival order (true)
     :on-event              (fn [event]) receives :call-permitted,
                            :call-rejected and :call-finished"
  (:require [warden.impl.util :as u])
  (:import [java.util.concurrent Semaphore TimeUnit]))

(def defaults
  {:name                 "bulkhead"
   :max-concurrent-calls 25
   :max-wait-ms          0
   :fair?                true})

(defrecord Bulkhead [name config ^Semaphore semaphore])

(defn bulkhead
  "Creates a semaphore bulkhead from a config map (see the namespace doc)."
  ([] (bulkhead {}))
  ([config]
   (let [{:keys [max-concurrent-calls max-wait-ms fair?] :as config} (merge defaults config)]
     (u/check! (and (integer? max-concurrent-calls) (not (neg? max-concurrent-calls)))
               "max-concurrent-calls must be a non-negative integer")
     (u/check! (u/non-negative? max-wait-ms) "max-wait-ms must not be negative")
     (->Bulkhead (:name config) config (Semaphore. (int max-concurrent-calls) (boolean fair?))))))

(defn metrics
  "Available and maximum slots."
  [^Bulkhead bh]
  {:available-concurrent-calls (.availablePermits ^Semaphore (:semaphore bh))
   :max-concurrent-calls       (:max-concurrent-calls (:config bh))})

(defn- event [^Bulkhead bh type]
  (u/emit! (:config bh) {:warden/event type :name (:name bh)}))

(defn try-acquire-permission!
  "Takes a slot, waiting up to :max-wait-ms. Returns true when one was taken;
   it must be given back with on-complete!. Returns false, leaving the
   interrupt flag set, when the thread is interrupted while it waits.

   Always uses the timed tryAcquire, even for a zero wait: the untimed one
   would barge past queued waiters of a fair semaphore and ignore an interrupt."
  [^Bulkhead bh]
  (let [^Semaphore sem (:semaphore bh)
        wait (long (:max-wait-ms (:config bh)))
        ok?  (try
               (.tryAcquire sem wait TimeUnit/MILLISECONDS)
               (catch InterruptedException _
                 (.interrupt (Thread/currentThread))
                 false))]
    (event bh (if ok? :call-permitted :call-rejected))
    ok?))

(defn acquire-permission!
  "Like try-acquire-permission!, but throws a :bulkhead-full error, or an
   :acquire-permission-cancelled error when the thread was interrupted."
  [^Bulkhead bh]
  (when-not (try-acquire-permission! bh)
    (when (.isInterrupted (Thread/currentThread))
      (throw (u/error :acquire-permission-cancelled (:name bh)
                      "Thread was interrupted while waiting for a permission")))
    (throw (u/error :bulkhead-full (:name bh)
                    (str "Bulkhead '" (:name bh) "' is full and does not permit further calls")
                    {:max-concurrent-calls (:max-concurrent-calls (:config bh))})))
  nil)

(defn on-complete!
  "Gives back a slot taken by a permitted call."
  [^Bulkhead bh]
  (.release ^Semaphore (:semaphore bh))
  (event bh :call-finished)
  nil)

(defn release-permission!
  "Gives back a slot without reporting a finished call."
  [^Bulkhead bh]
  (.release ^Semaphore (:semaphore bh))
  nil)

(defn execute
  "Calls `f` with no arguments inside a slot. Throws a :bulkhead-full error
   when none frees up in time."
  [^Bulkhead bh f]
  (acquire-permission! bh)
  (try
    (f)
    (finally
      (on-complete! bh))))

(defn decorate
  "Wraps `f` so every call goes through `bh`."
  [^Bulkhead bh f]
  (fn [& args] (execute bh #(apply f args))))
