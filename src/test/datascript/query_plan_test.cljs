(ns datascript.query-plan-test
  "Covers how patterns are looked up and ordered in deps/datascript"
  (:require [cljs.test :refer [deftest is testing]]
            [datascript.core :as d]))

(def ^:private schema
  {:db/ident {:db/unique :db.unique/identity}
   :tag      {:db/valueType :db.type/ref :db/cardinality :db.cardinality/many}
   :value    {:db/valueType :db.type/ref}
   :title    {:db/index true}})

(defn- build-db
  "1000 nodes with a value entity each. Nodes 1-5 have tag 9001, all have 9000."
  []
  (d/db-with (d/empty-db schema)
             (concat
              [{:db/id 9000 :db/ident :all} {:db/id 9001 :db/ident :few}
               {:db/id 9002 :db/ident :value :title "Value"}]
              (mapcat (fn [i]
                        [{:db/id (+ 2000 i) :title (str "value " i)}
                         {:db/id i :title (str "node " i) :value (+ 2000 i)
                          :tag (if (<= i 5) [9000 9001] [9000])}])
                      (range 1 1001)))))

(defn- q+reads
  "Returns the query's result and how many datoms it read"
  [query db & inputs]
  (let [*reads (volatile! 0)
        db'    (d/filter db (fn [_ _] (vswap! *reads inc) true))]
    [(apply d/q query db' inputs) @*reads]))

(deftest reads-only-what-is-bound
  (let [db       (build-db)
        expected (set (map #(vector % (str "value " %)) (range 1 6)))]
    (testing "attribute bound outside of or-join"
      (let [[result reads] (q+reads '[:find ?n ?title
                                      :in $ ?t
                                      :where
                                      [?n :tag ?t]
                                      [?p :title "Value"]
                                      [?p :db/ident ?a]
                                      (or-join [?n ?a ?title]
                                               (and [?n ?a ?v] [?v :title ?title])
                                               (and [(missing? $ ?n :value)] [?n :title ?title]))]
                                    db 9001)]
        (is (= expected result))
        (is (< reads 600))))
    (testing "selective pattern written last"
      (let [[result reads] (q+reads '[:find ?n ?title
                                      :where
                                      [?v :title ?title]
                                      [?n :value ?v]
                                      [?n :tag :few]]
                                    db)]
        (is (= expected result))
        (is (< reads 600))))
    (testing "several attributes"
      (is (= #{[1 :title "node 1"] [1 :value 2001] [2001 :title "value 1"]}
             (d/q '[:find ?e ?a ?v :in $ [?e ...] [?a ...] :where [?e ?a ?v]]
                  db [1 2001] [:title :value]))))))

(deftest order-does-not-change-results
  (let [db (build-db)]
    (testing "a variable used twice in a pattern is only joined on its last position"
      (let [db (d/db-with db [[:db/add 1 :value 1] [:db/add 2 :value 1]])]
        (is (= #{[1]} (d/q '[:find ?e :in $ [?e ...] :where [?e :value ?e]] db [1 2 3])))))
    (testing "variable holding both strings and entities"
      (is (= #{}
             (d/q '[:find ?x ?y :where [?x :tag _] [9001 :missing _] [?n :title ?x] [?x :title ?y]] db))))
    (testing "lookup refs bound to an entity variable"
      (is (= #{[1] [2] [3] [4] [5]}
             (d/q '[:find ?n :in $ [?t ...] :where [?n :tag ?t]]
                  db [[:db/ident :few] [:db/ident :value]]))))))

(deftest branch-without-matches
  (let [db (build-db)]
    (doseq [[c1 c2] '[[[9001 :missing _] [?n :title ?x]]
                      [[?n :title ?x] [9001 :missing _]]]]
      (is (= 5 (count (d/q [:find '?n :where '[?n :tag :few] (list 'not-join '[?n] c1 c2)] db)))
          "not-join removes nothing")
      (is (= #{} (d/q [:find '?n :where '[?n :tag :few] (list 'or-join '[?n] (list 'and c1 c2))] db))
          "or-join adds nothing"))))

(deftest join-clauses-do-not-multiply-equal-bindings
  (testing "2000 nodes share one agent, which would make 8 billion rows"
    (let [n      2000
          db     (d/db-with (d/empty-db {:agent {:db/valueType :db.type/ref}})
                            (into [{:db/id 1 :title "Agent"} {:db/id 2 :title "Other"}]
                                  (map (fn [i] {:db/id (+ 10 i) :agent 1 :fee i}))
                                  (range n)))]
      (is (= [["unregistered" 1 n]]
             (d/q '[:find ?kind (count-distinct ?a) (count ?e)
                    :where
                    [?e :fee _]
                    [?e :agent ?a]
                    (or-join [?a ?kind]
                             (and [?a :registered true] [(ground "registered") ?kind])
                             (and [?x :agent ?a]
                                  (not-join [?a] [?y :agent ?a] [?y :registered true])
                                  [(ground "unregistered") ?kind]))]
                  db))))))
