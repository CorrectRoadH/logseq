(ns ^:node-only logseq.db.sqlite.storage-test
  "The tail is an append-only log that reopens to the same db"
  (:require ["fs" :as fs]
            ["os" :as os]
            ["path" :as node-path]
            [cljs.test :refer [deftest is]]
            [datascript.core :as d]
            [datascript.storage :as ds-storage]
            [logseq.db :as ldb]
            [logseq.db.common.sqlite :as common-sqlite]
            [logseq.db.common.sqlite-cli :as sqlite-cli]
            [logseq.db.sqlite.storage :as sqlite-storage]
            [logseq.db.sqlite.util :as sqlite-util]))

(def ^:private schema {:name {:db/index true} :tags {:db/cardinality :db.cardinality/many}})

(defn- open!
  [path]
  (let [sqlite (new sqlite-cli/sqlite path nil)
        _ (common-sqlite/create-kvs-table! sqlite)
        storage (sqlite-cli/new-sqlite-storage sqlite)]
    {:path path
     :sqlite sqlite
     :storage storage
     :conn (common-sqlite/get-storage-conn storage schema)}))

(defn- new-graph! []
  (open! (node-path/join (fs/mkdtempSync (node-path/join (os/tmpdir) "logseq-db-storage-"))
                         "db.sqlite")))

(defn- rows [sqlite sql] (js->clj (.all ^object (.raw ^object (.prepare ^js sqlite sql)))))
(defn- run-sql! [sqlite sql & params]
  (.run ^object (.prepare ^js sqlite sql) (to-array params)))
(defn- log-rows [sqlite] (rows sqlite "select seq, content from kvs_tail order by seq"))
(defn- addr-1 [sqlite] (ffirst (rows sqlite "select content from kvs where addr = 1")))
(defn- datoms [db] (mapv (juxt :e :a :v :tx) (d/datoms db :eavt)))

(defn- reopen! [{:keys [path sqlite]}]
  (.close ^js sqlite)
  (open! path))

(deftest commits-append-to-the-log
  (let [{:keys [sqlite conn] :as graph} (new-graph!)]
    (ldb/transact! conn [{:db/id 1 :name "a" :tags ["x" "y"]}])
    (let [before (log-rows sqlite)
          _ (ldb/transact! conn [{:db/id 1 :name "b"} [:db/retract 1 :tags "x"]])
          after (log-rows sqlite)
          expected (datoms @conn)
          max-tx (:max-tx @conn)
          {sqlite' :sqlite conn' :conn :as graph'} (reopen! graph)]
      (is (= 1 (count before)))
      (is (= before (butlast after)) "Logged transactions are not rewritten")
      (is (= expected (datoms @conn')))
      (is (= max-tx (:max-tx @conn')))
      (ldb/transact! conn' [{:db/id 2 :name "c"}])
      (is (= after (butlast (log-rows sqlite'))) "A reopened graph continues the log")
      (let [expected (datoms @conn')
            {sqlite'' :sqlite conn'' :conn} (reopen! graph')]
        (is (= expected (datoms @conn'')))
        (.close ^js sqlite'')))))

(deftest storing-a-root-empties-the-log
  (let [{:keys [sqlite conn] :as graph} (new-graph!)]
    (doseq [i (range (inc sqlite-storage/tail-compaction-threshold))]
      (ldb/transact! conn [[:db/add (inc i) :name (str i)]]))
    (is (= [] (log-rows sqlite)))
    (is (= [] (:tx-tail @(:atom conn))))
    (is (= [] (sqlite-util/read-transit-str (addr-1 sqlite)))
        "Versions without the log can open the graph")
    (let [expected (datoms @conn)
          {sqlite' :sqlite conn' :conn} (reopen! graph)]
      (is (= expected (datoms @conn')))
      (.close ^js sqlite'))))

(deftest store-conn-does-not-log-covered-transactions-again
  (let [{:keys [sqlite conn]} (new-graph!)]
    (ldb/transact! conn [{:db/id 1 :name "a"}])
    (ldb/store-conn! conn)
    (ldb/transact! conn [{:db/id 1 :name "b"}])
    (is (= 1 (count (log-rows sqlite))))
    (.close ^js sqlite)))

(deftest tail-written-without-the-log-is-kept
  (let [{:keys [sqlite conn] :as graph} (new-graph!)
        tx (inc (:max-tx @conn))]
    (run-sql! sqlite "update kvs set content = ? where addr = 1"
              (sqlite-util/write-transit-str [[[1 :name "old" tx]]]))
    (let [{sqlite' :sqlite conn' :conn :as graph'} (reopen! graph)]
      (is (= "old" (:name (d/entity @conn' 1))))
      (ldb/transact! conn' [{:db/id 2 :name "new"}])
      (is (= 2 (count (log-rows sqlite'))))
      (let [{sqlite'' :sqlite conn'' :conn} (reopen! graph')]
        (is (= ["old" "new"] (map #(:name (d/entity @conn'' %)) [1 2])))
        (.close ^js sqlite'')))))

(deftest log-of-an-earlier-tail-is-replaced
  (let [{:keys [sqlite storage]} (new-graph!)
        tail-a [[[1 :name "a" 10]] [[2 :name "b" 11]]]
        tail-b [[[3 :name "c" 12]] [[4 :name "d" 13]]]]
    (ds-storage/-store storage [[1 tail-a]] nil)
    (doseq [tail [tail-b (subvec tail-b 0 1) (into tail-b [[] [[5 :name "e" 14]]])]]
      (ds-storage/-store storage [[1 tail]] nil)
      (is (= (filterv seq tail) (ds-storage/-restore storage 1))))
    (ds-storage/-store storage [[1 []]] nil)
    (is (= [] (ds-storage/-restore storage 1)))
    (.close ^js sqlite)))

(deftest unreadable-logs-fail-to-open
  (let [{:keys [sqlite conn storage] :as graph} (new-graph!)]
    (ldb/transact! conn [{:db/id 1 :name "a"}])
    (ldb/transact! conn [{:db/id 1 :name "b"}])
    (is (thrown? js/Error
                 (mapv #(mapv (fn [[e a v tx]] (d/datom e a v tx)) %)
                       (sqlite-util/read-transit-str (addr-1 sqlite))))
        "Versions without the log fail instead of dropping its transactions")
    (run-sql! sqlite "delete from kvs_tail where seq = 0")
    (is (thrown-with-msg? js/Error #"transaction log is incomplete"
                          (ds-storage/-restore storage 1)))
    (is (thrown-with-msg? js/Error #"transaction log is incomplete" (reopen! graph)))))

(deftest logs-that-cannot-be-replayed-fail-to-open-and-stay-on-disk
  (let [{:keys [sqlite conn] :as graph} (new-graph!)]
    (doseq [value ["a" "b" "c"]]
      (ldb/transact! conn [{:db/id 1 :name value} {:db/id 2 :tags [value]}]))
    (let [expected (datoms @conn)
          [seq-id content] (second (log-rows sqlite))
          [[_ _ _ signed-tx]] (sqlite-util/read-transit-str content)
          tx (abs signed-tx)
          write-row! (fn [sqlite content]
                       (run-sql! sqlite "update kvs_tail set content = ? where seq = ?" content seq-id))
          _ (write-row! sqlite (sqlite-util/write-transit-str [[1 :name nil tx]]))
          all-rows (fn [sqlite] [(rows sqlite "select * from kvs order by addr") (log-rows sqlite)])
          before (all-rows sqlite)
          error (try (reopen! graph) nil (catch :default e e))
          sqlite' (new sqlite-cli/sqlite (:path graph) nil)]
      (is (= {:type :db/tail-replay-failed :tx tx :error :transact/syntax} (ex-data error)))
      (is (= before (all-rows sqlite')))
      (write-row! sqlite' content)
      (.close ^js sqlite')
      (let [{sqlite'' :sqlite conn'' :conn} (open! (:path graph))]
        (is (= expected (datoms @conn'')) "The later transactions are still there")
        (.close ^js sqlite'')))))
