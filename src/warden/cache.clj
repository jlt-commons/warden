;; Copyright 2026 the warden authors.
;; Modelled on resilience4j-cache (Cache, CacheImpl), Copyright 2020 Robert
;; Winkler, Bohdan Storozhuk, Mahmoud Romeh, Dan Maas and others.
;; Licensed under the Apache License, Version 2.0.

(ns warden.cache
  "Serves repeated calls from a cache, backed by clojure.core.cache.

   (require '[clojure.core.cache :as cc])
   (def c (cache {:name \"users\" :cache (cc/ttl-cache-factory {} :ttl 60000)}))
   (execute c user-id #(load-user! user-id))
   (def load-user* (decorate c load-user!))  ; keyed on the argument list

   Failed calls are not cached. A cache that fails to read or write never
   fails the call: it is treated as a miss.

   Config:
     :name      instance name (\"cache\")
     :cache     an immutable clojure.core.cache cache (default: a basic cache)
     :key-fn    (fn [args]) the cache key decorate uses (default: args vector)
     :on-event  (fn [event]) receives :cache-hit, :cache-miss and :error"
  (:require [clojure.core.cache :as cc]
            [clojure.core.cache.wrapped :as cw]
            [warden.impl.util :as u]))

(defrecord Cache [name config store counters])

(defn cache
  "Creates a cache from a config map (see the namespace doc)."
  ([] (cache {}))
  ([config]
   (let [config (merge {:name "cache" :key-fn vec} config)]
     (->Cache (:name config) config
              (atom (or (:cache config) (cc/basic-cache-factory {})))
              (atom {:hits 0 :misses 0})))))

(defn metrics
  "Hit and miss counts."
  [^Cache c]
  @(:counters c))

(defn- event [^Cache c type k & {:as more}]
  (u/emit! (:config c) (merge {:warden/event type :name (:name c) :key k} more)))

(def ^:private miss (Object.))

(defn- lookup [^Cache c k]
  (try
    (cw/lookup (:store c) k miss)
    (catch Exception e
      (event c :error k :error e)
      miss)))

(defn execute
  "Returns the cached value for `k`, or calls `f` with no arguments and caches
   what it returns."
  [^Cache c k f]
  (let [v (lookup c k)]
    (if (identical? miss v)
      (do (swap! (:counters c) update :misses inc)
          (event c :cache-miss k)
          (let [result (f)]
            (try
              (swap! (:store c) cc/through-cache k (constantly result))
              (catch Exception e
                (event c :error k :error e)))
            result))
      (do (swap! (:counters c) update :hits inc)
          (event c :cache-hit k)
          v))))

(defn evict!
  "Drops `k` from the cache."
  [^Cache c k]
  (cw/evict (:store c) k)
  nil)

(defn decorate
  "Wraps `f` so calls are cached on `(key-fn args)`."
  [^Cache c f]
  (let [key-fn (:key-fn (:config c))]
    (fn [& args] (execute c (key-fn args) #(apply f args)))))
