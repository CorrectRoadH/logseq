(ns ^:node-only logseq.db.common.sqlite-cli
  "Primary ns to interact with DB files with node.js based CLIs"
  (:require ["better-sqlite3" :as sqlite3]
            ["path" :as node-path]
            [clojure.string :as string]
            [datascript.storage :refer [IStorage]]
            [logseq.common.graph :as common-graph]
            [logseq.db.common.sqlite :as common-sqlite]
            [logseq.db.frontend.schema :as db-schema]
            [logseq.db.sqlite.storage :as sqlite-storage]))

;; Reference same sqlite default class in cljs + nbb without needing .cljc
(def sqlite (if (find-ns 'nbb.core) (aget sqlite3 "default") sqlite3))

(defn query
  "Run a sql query against the given better-sqlite3 db"
  [^js db sql]
  (let [stmt (.prepare db sql)]
    (.all ^object stmt)))

(def store-profile-state
  "Optional map. When set, each sqlite -store records {:ms :n :nodes :series}."
  (atom nil))

(defn- sql-fns
  [^js db]
  (let [statements (js/Map.)
        prepare (fn [statement]
                  (or (.get statements statement)
                      (let [stmt (.prepare db statement)]
                        (.set statements statement stmt)
                        stmt)))]
    {:exec! (fn [statement params]
             (.run ^object (prepare statement) params))
     :query (fn [statement params]
              (.all ^object (.raw ^object (prepare statement)) params))}))

(defn- store-addr-content!
  [^js db sql addr+data-seq]
  ((.transaction db #(sqlite-storage/store-rows! sql addr+data-seq))))

(defn new-sqlite-storage
  "Creates a datascript storage for sqlite"
  [db]
  (let [sql (sql-fns db)]
    (reify IStorage
      (-store [_ addr+data-seq _delete-addrs]
        (if @store-profile-state
          (let [start (js/Date.now)
                n (count addr+data-seq)]
            (store-addr-content! db sql addr+data-seq)
            (let [ms (- (js/Date.now) start)]
              (swap! store-profile-state
                     (fn [s]
                       (-> s
                           (update :ms (fnil + 0) ms)
                           (update :n (fnil inc 0))
                           (update :nodes (fnil + 0) n)
                           (update :series (fnil conj []) ms))))))
          (store-addr-content! db sql addr+data-seq)))
      (-restore [_ addr]
        (sqlite-storage/restore-addr sql addr)))))

(defn open-sqlite-datascript!
  "Returns a map including `conn` for datascript connection and `sqlite` for sqlite connection"
  ([db-full-path]
   (open-sqlite-datascript! nil db-full-path))
  ([graphs-dir db-name]
   (let [db-full-path
         (if (nil? graphs-dir)
           db-name
           (second (common-sqlite/get-db-full-path graphs-dir db-name)))
         db (new sqlite db-full-path nil)]
     (common-sqlite/create-kvs-table! db)
     (let [storage (new-sqlite-storage db)
           conn (common-sqlite/get-storage-conn storage db-schema/schema)]
       {:sqlite db
        :conn conn}))))

(defn open-db!
  "For a given database name, opens a sqlite db connection for it, creates
  needed sqlite tables if not created and returns a datascript connection that's
  connected to the sqlite db"
  ([db-full-path]
   (open-db! nil db-full-path))
  ([graphs-dir db-name]
   (:conn (open-sqlite-datascript! graphs-dir db-name))))

(defn ->open-db-args
  "Creates args for open-db from a graph arg. Works for relative and absolute paths and
   defaults to ~/logseq/graphs/ when no '/' present in name"
  [graph-dir-or-path]
  ;; Pass full path directly to allow for paths that don't have standard graph naming convention
  (if (node-path/isAbsolute graph-dir-or-path)
    [graph-dir-or-path]
    (if (string/includes? graph-dir-or-path "/")
      (let [resolve-path' #(if (node-path/isAbsolute %) %
                             ;; $ORIGINAL_PWD used by bb tasks to correct current dir
                               (node-path/join (or js/process.env.ORIGINAL_PWD ".") %))]
        ((juxt node-path/dirname node-path/basename) (resolve-path' graph-dir-or-path)))
      [(common-graph/expand-home (common-graph/get-default-graphs-dir)) graph-dir-or-path])))
