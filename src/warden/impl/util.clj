;; Copyright 2026 the warden authors.
;; Portions derived from resilience4j, Copyright 2020 Robert Winkler,
;; Bohdan Storozhuk, Mahmoud Romeh, Dan Maas and others.
;; Licensed under the Apache License, Version 2.0.

(ns warden.impl.util
  "Helpers shared by the warden primitives: errors, events, clocks and
   argument checks."
  (:import [java.util.concurrent ExecutionException]))

(defn nano-time
  "Monotonic clock in nanoseconds."
  ^long []
  (System/nanoTime))

(defn millis->nanos ^long [ms] (* (long ms) 1000000))

(defn nanos->millis ^long [ns] (quot (long ns) 1000000))

(defn sleep-nanos!
  "Sleeps for `ns` nanoseconds. Lets InterruptedException propagate."
  [ns]
  (when (pos? ns)
    (Thread/sleep (long (Math/ceil (/ (double ns) 1e6))))))

(defn error
  "Builds a warden failure: an ex-info whose data carries :warden/error, the
   kind of failure, and :warden/name, the instance that produced it."
  ([kind instance-name msg]
   (error kind instance-name msg {} nil))
  ([kind instance-name msg data]
   (error kind instance-name msg data nil))
  ([kind instance-name msg data cause]
   (ex-info msg (assoc data :warden/error kind :warden/name instance-name) cause)))

(defn unwrap
  "Strips ExecutionException wrappers, returning the cause a caller cares about."
  [^Throwable t]
  (loop [t t]
    (if (and (instance? ExecutionException t) (ex-cause t))
      (recur (ex-cause t))
      t)))

(defn emit!
  "Calls the :on-event listener of `config` with `event`, if one is set.
   A failing listener never breaks the call it observes."
  [config event]
  (when-let [listener (:on-event config)]
    (try
      (listener event)
      (catch Throwable _ nil)))
  nil)

(defn check!
  "Throws IllegalArgumentException with `msg` unless `ok?`."
  [ok? msg]
  (when-not ok?
    (throw (IllegalArgumentException. ^String msg))))

(defn positive-int? [x] (and (integer? x) (pos? x)))

(defn non-negative? [x] (and (number? x) (not (neg? x))))
