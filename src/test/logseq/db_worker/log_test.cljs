(ns logseq.db-worker.log-test
  "Log files of a long-running db-worker-node process."
  (:require ["fs" :as fs]
            ["path" :as node-path]
            [cljs.test :refer [deftest is]]
            [clojure.string :as string]
            [frontend.test.node-helper :as node-helper]
            [lambdaisland.glogi :as log]
            [logseq.common.graph-dir :as graph-dir]
            [logseq.common.util :as common-util]
            [logseq.db-worker.log :as db-worker-log]))

(def ^:private repo "logseq_db_log_rotation")

(defn- with-log
  "Calls `f` with the graph dir and an atom holding the current time."
  [f]
  (let [graphs-dir (node-helper/create-tmp-dir "db-worker-log-rotation")
        graph-dir-path (node-path/join graphs-dir (graph-dir/repo->encoded-graph-dir-name repo))
        *now (atom (.getTime (js/Date. 2024 0 1 23 59)))]
    (with-redefs [common-util/time-ms (fn [] @*now)]
      (db-worker-log/install! {:storage #js {:graphsDir graphs-dir} :repo repo})
      (try
        (f graph-dir-path *now)
        (finally
          (db-worker-log/uninstall!))))))

(defn- log-names [dir]
  (sort (js->clj (fs/readdirSync dir))))

(defn- read-log [dir name]
  (fs/readFileSync (node-path/join dir name) "utf8"))

(defn- fill! [dir name]
  (fs/truncateSync (node-path/join dir name) db-worker-log/max-file-size))

(deftest a-running-process-starts-a-new-log-each-day
  (with-log
    (fn [dir *now]
      (log/info :event "first-day")
      (reset! *now (.getTime (js/Date. 2024 0 2 0 1)))
      (log/info :event "second-day")
      (js/console.error "second-day-console")
      (is (= ["db-worker-node-20240101.log" "db-worker-node-20240102.log"] (log-names dir)))
      (is (string/includes? (read-log dir "db-worker-node-20240101.log") "first-day"))
      (is (not (string/includes? (read-log dir "db-worker-node-20240101.log") "second-day")))
      (is (string/includes? (read-log dir "db-worker-node-20240102.log") "second-day-console"))
      (doseq [day (range 3 10)]
        (reset! *now (.getTime (js/Date. 2024 0 day)))
        (log/info :event "later"))
      (is (= (map #(str "db-worker-node-2024010" % ".log") (range 3 10)) (log-names dir))
          "Old days are removed without a restart"))))

(deftest a-full-log-is-moved-aside-once
  (with-log
    (fn [dir *now]
      (let [current "db-worker-node-20240101.log"
            rotated "db-worker-node-20240101.1.log"]
        (doseq [event ["after-first" "after-second"]]
          (fill! dir current)
          (log/info :event event)
          (is (= [rotated current] (log-names dir)))
          (is (= db-worker-log/max-file-size (.-size (fs/statSync (node-path/join dir rotated)))))
          (is (string/includes? (read-log dir current) event)))
        (is (not (string/includes? (read-log dir current) "after-first")))
        (doseq [day (range 2 9)]
          (reset! *now (.getTime (js/Date. 2024 0 day)))
          (log/info :event "later"))
        (is (= (map #(str "db-worker-node-2024010" % ".log") (range 2 9)) (log-names dir))
            "Both files of an old day are removed")))))
