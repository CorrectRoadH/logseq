(ns frontend.worker.tail-replay-test
  "The worker doesn't open a graph whose logged transactions can't be replayed.
  logseq.db.sqlite.storage-test covers opening it again once they can."
  (:require ["@logseq/graph-lifecycle" :as lifecycle]
            ["fs" :as fs]
            ["node:sqlite" :as node-sqlite]
            ["path" :as node-path]
            [cljs.test :refer [async deftest is]]
            [clojure.string :as string]
            [datascript.core :as d]
            [frontend.test.node-helper :as node-helper]
            [frontend.worker.db-core :as db-core]
            [frontend.worker.db-worker-node :as db-worker-node]
            [frontend.worker.state :as worker-state]
            [logseq.common.graph-dir :as graph-dir]
            [logseq.db :as ldb]
            [logseq.db-worker.log :as db-worker-log]
            [logseq.db.sqlite.util :as sqlite-util]
            [promesa.core :as p]))

(defn- with-file
  [path f]
  (let [^js db (new (.-DatabaseSync node-sqlite) path)]
    (try (f db) (finally (.close db)))))

(defn- log-rows [^js db]
  (mapv (fn [^js row] [(.-seq row) (.-content row)])
        (.all (.prepare db "select seq, content from kvs_tail order by seq"))))

(deftest worker-refuses-to-open-and-keeps-the-log
  (async done
    (let [root-dir (node-helper/create-tmp-dir "tail-replay")
          repo "logseq_db_tail_replay"
          graphs-dir (node-path/join root-dir "graphs")
          path (node-path/join graphs-dir (graph-dir/repo->encoded-graph-dir-name repo) "db.sqlite")
          start! #(db-worker-node/start-daemon!
                   {:root-dir root-dir :repo repo :log-level "error" :owner-source :cli})
          original-exit (.-exit js/process)
          *exit-codes (atom [])]
      (-> (p/let [_ (lifecycle/createGraph (lifecycle/resolveStorage root-dir graphs-dir) repo)
                  {:keys [stop!]} (start!)
                  conn (worker-state/get-datascript-conn repo)
                  _ (ldb/store-conn! conn)
                  _ (doseq [title ["first" "second"]]
                      (ldb/transact! conn [(sqlite-util/build-new-page title)]))
                  _ (stop!)
                  rows (with-file path
                         (fn [^js db]
                           (.run (.prepare db "update kvs_tail set content = ? where seq = 0")
                                 (sqlite-util/write-transit-str
                                  [[1 :block/title nil (inc d/tx0)]]))
                           (log-rows db)))
                  ;; A new process has no service for the graph yet, and exits
                  ;; when the graph fails to open
                  _ (reset! db-core/*service [])
                  _ (set! (.-exit js/process) #(swap! *exit-codes conj %))
                  error-data (-> (start!)
                                 (p/then (constantly nil))
                                 (p/catch ex-data))
                  _ (db-core/close-db! repo)]
            (is (= 2 (count rows)))
            (is (= :db/tail-replay-failed (:type error-data)))
            (is (= [1] @*exit-codes))
            (is (string/includes? (fs/readFileSync (db-worker-log/log-path root-dir repo) "utf8")
                                  "could not be replayed"))
            (is (= rows (with-file path log-rows))))
          (p/catch (fn [e] (is false (str "unexpected error: " e))))
          (p/finally (fn []
                       (set! (.-exit js/process) original-exit)
                       (db-worker-log/uninstall!)
                       (reset! db-core/*service [])
                       (done)))))))
