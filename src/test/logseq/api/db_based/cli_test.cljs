(ns logseq.api.db-based.cli-test
  (:require [cljs.test :refer [async deftest is use-fixtures]]
            [datascript.core :as d]
            [frontend.db.conn :as conn]
            [frontend.state :as state]
            [frontend.test.helper :as test-helper]
            [logseq.api :as api]
            [logseq.api.db-based :as db-based-api]
            [logseq.api.db-based.cli :as cli-api]
            [logseq.api.test-helper :as api-test]
            [logseq.db :as ldb]
            [logseq.db.frontend.validate :as db-validate]
            [promesa.core :as p]))

(use-fixtures :each {:before api-test/start-plugin-api-db!
                     :after api-test/destroy-plugin-api-db!})

(defn- js-block-by-title
  [blocks title]
  (first (filter #(= title (:title %)) blocks)))

(deftest list-endpoints-return-graph-entities
  (async done
    (test-helper/load-test-files
     [{:page {:block/title "Cli Page"}
       :blocks [{:block/title "cli block"}]}])
    (-> (api-test/with-plugin-api
          (fn []
            (p/let [_ (db-based-api/create-tag "CliTag" nil)
                    _ (db-based-api/upsert-property "cli-prop" nil nil)
                    tags (cli-api/list-tags #js {:expand true})
                    properties (cli-api/list-properties #js {})
                    pages (cli-api/list-pages #js {})
                    page-data (cli-api/get-page-data "Cli Page")
                    missing (cli-api/get-page-data "Missing Page")
                    tag-titles (set (keep :title (js->clj tags :keywordize-keys true)))
                    property-titles (set (keep :title (js->clj properties :keywordize-keys true)))
                    page-titles (set (keep :title (js->clj pages :keywordize-keys true)))]
              (is (contains? tag-titles "CliTag"))
              (is (contains? property-titles "cli-prop"))
              (is (contains? page-titles "Cli Page"))
              (is (= "Cli Page" (api-test/api-title (aget page-data "entity"))))
              (is (pos? (count (aget page-data "blocks"))))
              (is (some? (aget missing "error"))))))
        (p/catch (fn [error]
                   (is false (str error))))
        (p/finally done))))

(deftest get-page-data-returns-nested-blocks
  (async done
    (test-helper/load-test-files
     [{:page {:block/title "Nested Cli Page"}
       :blocks [{:block/title "A top"
                 :build/children [{:block/title "A child 1"
                                   :build/children [{:block/title "A grandchild"}]}
                                  {:block/title "A child 2"}]}
                {:block/title "D top"}]}])
    (-> (api-test/with-plugin-api
          (fn []
            (p/let [page-data (cli-api/get-page-data "Nested Cli Page")
                    blocks (js->clj (aget page-data "blocks") :keywordize-keys true)
                    a-top (js-block-by-title blocks "A top")
                    a-child-1 (js-block-by-title (:children a-top) "A child 1")
                    grandchild (js-block-by-title (:children a-child-1) "A grandchild")]
              (is (= #{"A top" "D top"} (set (map :title blocks))))
              (is (= #{"A child 1" "A child 2"} (set (map :title (:children a-top)))))
              (is (= "A grandchild" (:title grandchild)))
              (is (string? (:uuid grandchild))))))
        (p/catch (fn [error]
                   (is false (str error))))
        (p/finally done))))

(deftest upsert-nodes-dry-run-summarizes-operations
  (async done
    (-> (api-test/with-plugin-api
          (fn []
            (p/let [summary (cli-api/upsert-nodes
                             #js [#js {:operation "add"
                                       :entityType "page"
                                       :id "p1"
                                       :data #js {:title "Upserted Page"}}
                                  #js {:operation "add"
                                       :entityType "block"
                                       :data #js {:title "Upserted Block"
                                                  :page-id "p1"}}]
                             #js {:dry-run true})]
              (is (re-find #"Dry run" summary))
              (is (re-find #"Added" summary)))))
        (p/catch (fn [error]
                   (is false (str error))))
        (p/finally done))))

(deftest import-and-export-require-db-graph
  (with-redefs [state/get-current-repo (constantly "file://notes")]
    (is (thrown-with-msg?
         js/Error
         #"This endpoint must be called on a DB graph"
         (api/import_edn "{}")))
    (is (thrown-with-msg?
         js/Error
         #"This endpoint must be called on a DB graph"
         (api/export_edn #js {})))))

(deftest export-edn-surfaces-worker-error
  (async done
    (-> (api-test/with-plugin-api
          (fn []
            (-> (cli-api/export-edn #js {})
                (p/then (fn [_]
                          (is false "export-edn should fail in unit tests")))
                (p/catch (fn [error]
                           (is (re-find #"Export EDN Error" (str error))))))))
        (p/catch (fn [error]
                   (is false (str error))))
        (p/finally done))))

(deftest upsert-nodes-imports-page
  (async done
    (-> (api-test/with-plugin-api
          (fn []
            (p/let [summary (cli-api/upsert-nodes
                             #js [#js {:operation "add"
                                       :entityType "page"
                                       :id "p1"
                                       :data #js {:title "Imported Cli Page"}}
                                  #js {:operation "add"
                                       :entityType "block"
                                       :data #js {:title "Imported Cli Block"
                                                  :page-id "p1"}}]
                             #js {})
                    page-data (cli-api/get-page-data "Imported Cli Page")
                    titles (set (keep :title (js->clj (aget page-data "blocks") :keywordize-keys true)))]
              (is (re-find #"Added" summary))
              (is (= "Imported Cli Page" (api-test/api-title (aget page-data "entity"))))
              (is (contains? titles "Imported Cli Block")))))
        (p/catch (fn [error]
                   (is false (str error))))
        (p/finally done))))

(deftest upsert-nodes-imports-tag
  (async done
    (-> (api-test/with-plugin-api
          (fn []
            (p/let [summary (cli-api/upsert-nodes
                             #js [#js {:operation "add"
                                       :entityType "tag"
                                       :id "tag-test"
                                       :data #js {:title "Imported Cli Tag"}}]
                             #js {})
                    tags (cli-api/list-tags #js {})
                    titles (set (keep :title (js->clj tags :keywordize-keys true)))]
              (is (re-find #"Added" summary))
              (is (contains? titles "Imported Cli Tag")))))
        (p/catch (fn [error]
                   (is false (str error))))
        (p/finally done))))

(deftest upsert-nodes-sets-property-values-in-one-transaction
  (async done
    (test-helper/load-test-files
     {:properties {:text {:logseq.property/type :default}
                   :num {:logseq.property/type :number :db/cardinality :db.cardinality/many}
                   :done {:logseq.property/type :checkbox}
                   :at {:logseq.property/type :datetime}
                   :day {:logseq.property/type :date}
                   :related {:logseq.property/type :node :db/cardinality :db.cardinality/many}}
      :classes {:Movie {} :Fav {}}
      :pages-and-blocks [{:page {:block/title "Existing Ref"}}
                         {:page {:block/title "Existing Target"}}]})
    (-> (api-test/with-plugin-api
          (fn []
            (let [db (conn/get-db)
                  tags (mapv #(str (:block/uuid (d/entity db %))) [:user.class/Movie :user.class/Fav])
                  txs (atom 0)
                  graph-conn (conn/get-db (state/get-current-repo) false)]
              (d/listen! graph-conn ::count-txs (fn [_] (swap! txs inc)))
              (p/let [_ (cli-api/upsert-nodes
                         (clj->js
                          [{:operation "add" :entityType "page" :id "m1"
                            :data {:title "Movie 1" :tags tags
                                   :properties {"text" "hello" "num" [1 2.5] "done" false
                                                "at" 1766000000000 "day" "2026-01-31"
                                                "related" ["m2" "Existing Ref" "target"]}}}
                           {:operation "add" :entityType "page" :id "m2"
                            :data {:title "Movie 2" :properties {"related" "m1"}}}
                           {:operation "add" :entityType "page" :id "target"
                            :data {:title "Existing Target" :properties {"text" "added"}}}
                           {:operation "add" :entityType "page" :id "journal"
                            :data {:title "2026-02-01" :tags [(first tags)] :properties {"num" 7}}}
                           {:operation "add" :entityType "block"
                            :data {:title "movie block" :page-id "m1" :properties {"num" 3}}}])
                         #js {})
                      _ (d/unlisten! graph-conn ::count-txs)
                      db (conn/get-db)
                      m1 (test-helper/find-page-by-title "Movie 1")
                      m2 (test-helper/find-page-by-title "Movie 2")
                      target (test-helper/find-page-by-title "Existing Target")
                      journal (ldb/get-journal-page-by-day db 20260201)
                      block (test-helper/find-block-by-content "movie block")
                      numbers #(set (map :logseq.property/value (:user.property/num %)))]
                (is (= 1 @txs))
                (is (= #{:user.class/Movie :user.class/Fav :logseq.class/Page}
                       (set (map :db/ident (:block/tags m1)))))
                (is (= "hello" (:block/title (:user.property/text m1))))
                (is (= #{1 2.5} (numbers m1)))
                (is (false? (:user.property/done m1)))
                (is (= 1766000000000 (:user.property/at m1)))
                (is (= 20260131 (:block/journal-day (:user.property/day m1))))
                (is (= #{"Movie 2" "Existing Ref" "Existing Target"}
                       (set (map :block/title (:user.property/related m1)))))
                (is (= #{(:db/id m1)} (set (map :db/id (:user.property/related m2)))))
                (is (= 1 (count (filter ldb/page? (map #(d/entity db (:e %))
                                                       (d/datoms db :avet :block/title "Existing Target"))))))
                (is (= "added" (:block/title (:user.property/text target))))
                (is (= #{:logseq.class/Journal :user.class/Movie}
                       (set (map :db/ident (:block/tags journal)))))
                (is (= #{7} (numbers journal)))
                (is (= #{3} (numbers block)))
                (is (empty? (:errors (db-validate/validate-local-db! db))))))))
        (p/catch (fn [error]
                   (is false (str error (.-stack error)))))
        (p/finally done))))

(deftest upsert-nodes-uses-tx-scoped-import-validation
  (async done
    (let [calls (atom [])]
      (-> (api-test/with-plugin-api
            (fn []
              (p/with-redefs [db-validate/validate-local-db!
                              (fn [_db & {:as opts}]
                                (swap! calls conj opts)
                                nil)]
                (p/let [summary (cli-api/upsert-nodes
                                 #js [#js {:operation "add"
                                           :entityType "page"
                                           :id "p1"
                                           :data #js {:title "Scoped Page"}}
                                      #js {:operation "add"
                                           :entityType "block"
                                           :data #js {:title "Scoped Block"
                                                      :page-id "p1"}}]
                                 #js {})]
                  (is (re-find #"Added" summary))
                  (is (seq @calls))
                  (is (every? #(seq (:entity-ids %)) @calls))))))
          (p/catch (fn [error]
                     (is false (str error))))
          (p/finally done)))))

(defn- load-block-tools-page!
  []
  (test-helper/load-test-files
   [{:page {:block/title "Tree Page"}
     :blocks [{:block/title "a"
               :build/children [{:block/title "a1"}]}
              {:block/title "b"}]}
    {:page {:block/title "Existing Ref Page"}}]))

(defn- child-titles
  [entity]
  (->> (:block/_parent (d/entity (conn/get-db) (:db/id entity)))
       ldb/sort-by-order
       (mapv :block/title)))

(defn- uuid-str
  [entity]
  (str (:block/uuid entity)))

(deftest insert-block-tree-places-nested-blocks
  (async done
    (load-block-tools-page!)
    (-> (api-test/with-plugin-api
          (fn []
            (p/let [page (test-helper/find-page-by-title "Tree Page")
                    a (test-helper/find-block-by-content "a")
                    b (test-helper/find-block-by-content "b")
                    result (cli-api/insert-block-tree
                            (clj->js {:targetId (uuid-str a)
                                      :position "after"
                                      :blocks [{:title "new"
                                                :children [{:title "new child"
                                                            :children [{:title "new grandchild"}]}]}]})
                            nil)
                    _ (cli-api/insert-block-tree
                       (clj->js {:targetId (uuid-str b) :position "before" :blocks [{:title "before b"}]}) nil)
                    _ (cli-api/insert-block-tree
                       (clj->js {:targetId (uuid-str page) :blocks [{:title "appended"}]}) nil)
                    _ (cli-api/insert-block-tree
                       (clj->js {:targetId (uuid-str page) :position "prepend" :blocks [{:title "prepended"}]}) nil)
                    _ (cli-api/insert-block-tree
                       (clj->js {:targetId (uuid-str a) :blocks [{:title "a2"}]}) nil)
                    tree (js->clj (aget result "blocks") :keywordize-keys true)
                    new-block (test-helper/find-block-by-content "new")
                    new-child (test-helper/find-block-by-content "new child")]
              (is (= ["prepended" "a" "new" "before b" "b" "appended"] (child-titles page)))
              (is (= ["a1" "a2"] (child-titles a)))
              (is (= ["new child"] (child-titles new-block)))
              (is (= ["new grandchild"] (child-titles new-child)))
              (is (= "new" (:title (first tree))))
              (is (= (uuid-str new-block) (:uuid (first tree))))
              (is (= (uuid-str new-child) (get-in tree [0 :children 0 :uuid]))))))
        (p/catch (fn [error]
                   (is false (str error))))
        (p/finally done))))

(deftest insert-block-tree-resolves-refs-like-upsert-nodes
  (async done
    (load-block-tools-page!)
    (-> (api-test/with-plugin-api
          (fn []
            (p/let [page (test-helper/find-page-by-title "Tree Page")
                    existing (test-helper/find-page-by-title "Existing Ref Page")
                    _ (cli-api/insert-block-tree
                       (clj->js {:targetId (uuid-str page)
                                 :blocks [{:title "see [[Existing Ref Page]] and [[Brand New Page]] #plain"
                                           :children [{:title "again [[ Brand New Page ]][[Brand New Page]][[Brand New Page]] #[[Brand New Page]]"}]}]})
                       nil)
                    db (conn/get-db)
                    block (test-helper/find-block-by-content #"^see \[\[")
                    child (test-helper/find-block-by-content #"^again \[\[")
                    new-pages (d/q '[:find [?e ...] :where [?e :block/name "brand new page"]] db)
                    new-page (d/entity db (first new-pages))]
              (is (= 1 (count new-pages)) "a page named twice in one call is created once")
              (is (= #{(:db/id existing) (:db/id new-page)} (set (map :db/id (:block/refs block)))))
              (is (= #{(:db/id new-page)} (set (map :db/id (:block/refs child)))))
              (is (= (str "again " (apply str (repeat 3 (str "[[" (:block/uuid new-page) "]]"))) " #[[Brand New Page]]")
                     (:block/raw-title child)))
              (is (= (str "see [[" (:block/uuid existing) "]] and [[" (:block/uuid new-page) "]] #plain")
                     (:block/raw-title block)))
              (is (nil? (ldb/get-page db "plain")) "#tags stay text, as in upsertNodes"))))
        (p/catch (fn [error]
                   (is false (str error))))
        (p/finally done))))

(deftest concurrent-appends-stay-on-the-requested-page
  (async done
    (load-block-tools-page!)
    (-> (api-test/with-plugin-api
          (fn []
            (let [page (test-helper/find-page-by-title "Tree Page")
                  a (test-helper/find-block-by-content "a")
                  move (fn [title target]
                         (cli-api/move-blocks
                          (clj->js {:blockIds [(uuid-str (test-helper/find-block-by-content title))]
                                    :targetId (uuid-str target) :position "last-child"}) nil))]
              (p/let [_ (p/all [(move "b" a)
                                (move "a1" page)
                                (cli-api/insert-block-tree
                                 (clj->js {:targetId (uuid-str page) :blocks [{:title "added"}]}) nil)])]
                (is (= ["a" "a1" "added"] (child-titles page)))
                (is (= ["b"] (child-titles a)))))))
        (p/catch (fn [error] (is false (str error))))
        (p/finally done))))

(deftest insert-block-tree-dry-run-writes-nothing
  (async done
    (load-block-tools-page!)
    (-> (api-test/with-plugin-api
          (fn []
            (p/let [page (test-helper/find-page-by-title "Tree Page")
                    result (cli-api/insert-block-tree
                            (clj->js {:targetId (uuid-str page) :blocks [{:title "dry"}]})
                            #js {:dry-run true})]
              (is (true? (aget result "dry-run")))
              (is (= ["a" "b"] (child-titles page))))))
        (p/catch (fn [error]
                   (is false (str error))))
        (p/finally done))))

(deftest move-blocks-places-blocks-in-order
  (async done
    (load-block-tools-page!)
    (-> (api-test/with-plugin-api
          (fn []
            (p/let [page (test-helper/find-page-by-title "Tree Page")
                    a (test-helper/find-block-by-content "a")
                    a1 (test-helper/find-block-by-content "a1")
                    b (test-helper/find-block-by-content "b")
                    result (cli-api/move-blocks
                            (clj->js {:blockIds [(uuid-str b) (uuid-str a1)]
                                      :targetId (uuid-str a)
                                      :position "before"})
                            nil)
                    after-before (child-titles page)
                    _ (cli-api/move-blocks
                       (clj->js {:blockIds [(uuid-str b)] :targetId (uuid-str a) :position "last-child"}) nil)
                    after-last-child (child-titles a)
                    rejected (-> (cli-api/move-blocks
                                  (clj->js {:blockIds [(uuid-str a)] :targetId (uuid-str b) :position "after"}) nil)
                                 (p/then (constantly nil))
                                 (p/catch ex-message))]
              (is (= [(uuid-str b) (uuid-str a1)] (js->clj (aget result "uuids"))))
              (is (= ["a1" "b" "a"] after-before) "moved blocks keep their outline order")
              (is (= ["b"] after-last-child))
              (is (re-find #"into its own children" (str rejected))))))
        (p/catch (fn [error]
                   (is false (str error))))
        (p/finally done))))

(deftest insert-block-tree-creates-namespaced-ref-pages
  (async done
    (load-block-tools-page!)
    (-> (api-test/with-plugin-api
          (fn []
            (p/let [page (test-helper/find-page-by-title "Tree Page")
                    _ (cli-api/insert-block-tree
                       (clj->js {:targetId (uuid-str page)
                                 :blocks [{:title "see [[Area/Sub]]"}]})
                       nil)
                    db (conn/get-db)
                    block (test-helper/find-block-by-content #"^see \[\[")
                    sub (first (filter #(= "sub" (:block/name %)) (:block/refs block)))]
              (is (some? sub) "the block links the namespace leaf page")
              (is (= "area" (:block/name (:block/parent sub))))
              (is (= (str "see [[" (:block/uuid sub) "]]") (:block/raw-title block)))
              (is (some? (ldb/get-page db "Area"))))))
        (p/catch (fn [error]
                   (is false (str error))))
        (p/finally done))))

(deftest insert-block-tree-links-new-namespace-parents
  (async done
    (load-block-tools-page!)
    (-> (api-test/with-plugin-api
          (fn []
            (p/let [page (test-helper/find-page-by-title "Tree Page")
                    _ (cli-api/insert-block-tree
                       (clj->js {:targetId (uuid-str page)
                                 :blocks [{:title "see [[Area/Sub/Leaf]] and [[Area/Sub]]"
                                           :children [{:title "root [[Area]]"}]}]})
                       nil)
                    block (test-helper/find-block-by-content #"^see \[\[")
                    child (test-helper/find-block-by-content #"^root \[\[")
                    refs (into {} (map (juxt :block/name identity)) (:block/refs block))
                    {:strs [leaf sub]} refs
                    area (first (:block/refs child))]
              (is (= #{"leaf" "sub"} (set (keys refs))))
              (is (= (:db/id sub) (:db/id (:block/parent leaf))))
              (is (= "area" (:block/name area)))
              (is (= (:db/id area) (:db/id (:block/parent sub))))
              (is (= (str "see [[" (:block/uuid leaf) "]] and [[" (:block/uuid sub) "]]")
                     (:block/raw-title block))
                  "a parent linked after its descendant points at the created page")
              (is (= (str "root [[" (:block/uuid area) "]]") (:block/raw-title child))))))
        (p/catch (fn [error]
                   (is false (str error))))
        (p/finally done))))

(deftest move-blocks-to-last-child-with-current-last-child
  (async done
    (load-block-tools-page!)
    (-> (api-test/with-plugin-api
          (fn []
            (p/let [page (test-helper/find-page-by-title "Tree Page")
                    a (test-helper/find-block-by-content "a")
                    _ (cli-api/insert-block-tree
                       (clj->js {:targetId (uuid-str page) :blocks [{:title "c"}]}) nil)
                    c (test-helper/find-block-by-content "c")
                    _ (cli-api/move-blocks
                       (clj->js {:blockIds [(uuid-str a) (uuid-str c)]
                                 :targetId (uuid-str page)
                                 :position "last-child"})
                       nil)]
              (is (= ["b" "a" "c"] (child-titles page))))))
        (p/catch (fn [error]
                   (is false (str error))))
        (p/finally done))))
