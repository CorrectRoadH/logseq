(ns logseq.outliner.datascript-report
  "Datascript fns related to getting data from a connection listener's tx-report"
  (:require [clojure.set :as set]
            [datascript.core :as d]))

(def ^:private keys-of-deleted-entity 1)

(defn- get-entity-from-db-after-or-before
  "Get the entity from db after if possible; otherwise get entity from db before
   Useful for fetching deleted elements"
  [db-before db-after db-id]
  (let [r (d/pull db-after '[*] db-id)]
    (if (= keys-of-deleted-entity (count r))
      ;; block has been deleted
      (d/pull db-before '[*] db-id)
      r)))

(defn get-blocks-and-pages
  "Calculate updated blocks and pages based on the db-before and db-after from tx-report"
  [{:keys [db-before db-after tx-data tx-meta]}]
  (let [updated-db-ids (-> (mapv first tx-data) (set))
        get-entity (partial get-entity-from-db-after-or-before db-before db-after)
        blocks (into #{} (keep get-entity) updated-db-ids)
        ;; Many blocks share a page, so read each page once
        page-ids (into #{} (keep #(-> % :block/page :db/id)) blocks)
        result {:blocks blocks
                :pages (into #{} (keep get-entity) page-ids)}
        ;; updated pages logged in tx-meta (usually from move op)
        tx-meta-pages (->> [(:from-page tx-meta) (:target-page tx-meta)]
                           (remove nil?)
                           (map get-entity)
                           (set))]
    (if (seq tx-meta-pages)
      (update result :pages set/union tx-meta-pages)
      result)))