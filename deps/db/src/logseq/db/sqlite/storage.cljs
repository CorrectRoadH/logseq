(ns logseq.db.sqlite.storage
  "Rows behind a local graph's datascript storage.

  Index nodes and the root live in `kvs`. The tail, i.e. the transactions since
  the last stored root, is a log in `kvs_tail` with one row per transaction, so
  a commit appends its own datoms instead of rewriting the whole tail.

  Datascript keeps the tail at addr 1. While the log holds rows, addr 1 holds
  `tail-log-marker`. Versions that predate the log can't destructure it and fail
  to open the graph instead of dropping the logged transactions. Storing a root
  empties the log and puts the empty tail back at addr 1.

  Functions take a `sql` map:
  :exec! (fn [sql params]) executes a statement
  :query (fn [sql params]) returns a seq of row arrays"
  (:require [logseq.db.sqlite.util :as sqlite-util]))

(def tail-compaction-threshold
  "Number of tail datoms after which the next transaction stores a new root.
  Datascript's default is its branching factor (32), which rewrites index nodes
  every few edits. A larger tail absorbs repeated edits of the same nodes and
  costs replay time when the graph opens."
  512)

(def kvs-table-sql
  "create table if not exists kvs (addr INTEGER primary key, content TEXT, addresses JSON)")

(def tail-table-sql
  "create table if not exists kvs_tail (seq INTEGER primary key, content TEXT not null)")

(def ^:private tail-addr 1)

(def ^:private tail-log-marker
  (sqlite-util/write-transit-str {:tail-log 1}))

(def ^:private upsert-sql
  "INSERT INTO kvs (addr, content, addresses) values (?, ?, ?) on conflict(addr) do update set content = excluded.content, addresses = excluded.addresses")

(defn- select-value
  [{:keys [query]} statement params]
  (some-> (first (query statement params)) (aget 0)))

(defn- tail-logged?
  [sql]
  (= tail-log-marker
     (select-value sql "select content from kvs where addr = ?" #js [tail-addr])))

(defn- upsert-row!
  [{:keys [exec!]} addr data]
  (let [addresses (when (map? data) (:addresses data))]
    (exec! upsert-sql
          #js [addr
               (sqlite-util/write-transit-str (if (map? data) (dissoc data :addresses) data))
               (when addresses (js/JSON.stringify (to-array addresses)))])))

(defn- logged-count
  "How many leading transactions of `tail` the log already holds. The tail only
  grows until a root is stored. A log whose last row isn't the transaction at
  that position belongs to an earlier tail and counts as 0."
  [sql tail]
  (let [n (if (tail-logged? sql)
            (select-value sql "select count(*) from kvs_tail" #js [])
            0)]
    (if (and (pos? n)
             (<= n (count tail))
             (= (sqlite-util/write-transit-str (nth tail (dec n)))
                (select-value sql "select content from kvs_tail where seq = ?" #js [(dec n)])))
      n
      0)))

(defn- store-tail!
  [{:keys [exec!] :as sql} tail]
  ;; A transaction without datoms replays as a no-op. Without it every row holds
  ;; its own tx id, which makes the last row identify the whole log.
  (let [tail (into [] (remove empty?) tail)
        n (if (seq tail) (logged-count sql tail) 0)]
    (when (zero? n)
      (exec! "delete from kvs_tail" #js [])
      (exec! upsert-sql #js [tail-addr
                            (if (seq tail) tail-log-marker (sqlite-util/write-transit-str []))
                            nil]))
    (doseq [seq-id (range n (count tail))]
      (exec! "insert into kvs_tail (seq, content) values (?, ?)"
            #js [seq-id (sqlite-util/write-transit-str (nth tail seq-id))]))))

(defn store-rows!
  "Stores datascript's `addr+data-seq`. Call inside a sqlite transaction."
  [sql addr+data-seq]
  (doseq [[addr data] addr+data-seq]
    (if (= tail-addr addr)
      (store-tail! sql data)
      (upsert-row! sql addr data))))

(defn- restore-tail-log
  [{:keys [query]}]
  (let [rows (vec (query "select seq, content from kvs_tail order by seq" #js []))]
    (when-not (and (seq rows)
                   (= (range (count rows)) (map #(aget % 0) rows)))
      (throw (ex-info "The graph's transaction log is incomplete"
                      {:type :db/tail-log-incomplete
                       :row-count (count rows)})))
    (mapv #(sqlite-util/read-transit-str (aget % 1)) rows)))

(defn restore-addr
  "Reads back the data stored at `addr`, or nil when there is none."
  [{:keys [query] :as sql} addr]
  (when-let [row (first (query "select content, addresses from kvs where addr = ?" #js [addr]))]
    (let [content (aget row 0)
          addresses (aget row 1)]
      (if (and (= tail-addr addr) (= tail-log-marker content))
        (restore-tail-log sql)
        (let [data (sqlite-util/read-transit-str content)]
          (if (and addresses (map? data))
            (assoc data :addresses (js/JSON.parse addresses))
            data))))))
