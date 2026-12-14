(ns warden.test-runner
  (:require [clojure.test :as t]
            [warden.bulkhead-test]
            [warden.circuit-breaker-test]
            [warden.core-test]
            [warden.interval-test]
            [warden.rate-limiter-test]
            [warden.retry-test]
            [warden.time-limiter-test]
            [warden.window-test]))

(defn -main [& _]
  (let [{:keys [fail error]} (t/run-tests 'warden.circuit-breaker-test
                                          'warden.retry-test
                                          'warden.interval-test
                                          'warden.rate-limiter-test
                                          'warden.core-test
                                          'warden.bulkhead-test
                                          'warden.time-limiter-test
                                          'warden.window-test)]
    (shutdown-agents)
    (System/exit (if (zero? (+ fail error)) 0 1))))
