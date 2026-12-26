(ns logseq.db.common.sqlite
  "Provides common sqlite util fns that work on browser and node"
  (:require ["path" :as node-path]
            [clojure.string :as string]
            [datascript.core :as d]
            [logseq.common.graph-dir :as graph-dir]
            [logseq.common.path :as path]
            [logseq.db :as ldb]
            [logseq.db.sqlite.storage :as sqlite-storage]
            [logseq.db.sqlite.util :as sqlite-util]))

(defn create-kvs-table!
  "Creates the sqlite tables for use with datascript.storage if they don't exist"
  [sqlite-db]
  (.exec sqlite-db sqlite-storage/kvs-table-sql)
  (.exec sqlite-db sqlite-storage/tail-table-sql))

(defn get-storage-conn
  "Given a datascript storage that appends its tail (see
  logseq.db.sqlite.storage), returns a datascript connection for it."
  [storage schema]
  (let [conn (or (ldb/restore-storage-conn storage)
                 (d/create-conn schema {:storage storage}))]
    (swap! (:atom conn) assoc
           :tail-compaction-threshold sqlite-storage/tail-compaction-threshold)
    conn))

(defn sanitize-db-name
  [db-name]
  (-> db-name
      (string/replace sqlite-util/db-version-prefix "")
      (string/replace "/" "_")
      (string/replace "\\" "_")
      (string/replace ":" "_")));; windows

(defn get-db-full-path
  [graphs-dir db-name]
  (let [graph-dir-name (graph-dir/repo->encoded-graph-dir-name db-name)
        graph-dir (node-path/join graphs-dir graph-dir-name)]
    [graph-dir-name (path/path-join graph-dir "db.sqlite")]))

(defn get-db-backups-path
  [graphs-dir db-name]
  (let [graph-dir-name (graph-dir/repo->encoded-graph-dir-name db-name)]
    (path/path-join graphs-dir graph-dir-name "backups")))
