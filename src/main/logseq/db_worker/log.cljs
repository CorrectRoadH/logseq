(ns logseq.db-worker.log
  "Unified db-worker-node logging."
  (:require ["@logseq/graph-lifecycle" :as lifecycle]
            ["fs" :as fs]
            ["path" :as node-path]
            [clojure.string :as string]
            [datascript.core :as d]
            [goog.log :as glog]
            [lambdaisland.glogi :as log]
            [logseq.cli.root-dir :as root-dir]
            [logseq.common.graph-dir :as graph-dir]
            [logseq.common.util :as common-util]))

(defonce ^:private *installed (atom nil))
(defonce ^:private *writing? (atom false))
(defonce ^:private *forwarding? (atom false))

(defn- pad2
  [value]
  (if (< value 10)
    (str "0" value)
    (str value)))

(defn- yyyymmdd
  [^js date]
  (str (.getFullYear date)
       (pad2 (inc (.getMonth date)))
       (pad2 (.getDate date))))

(def max-file-size
  "A day's log that reaches this many bytes is moved aside, replacing the part
  that was moved aside before. A day keeps at most two files of this size."
  (* 10 1024 1024))

(def ^:private retention-days 7)

(defn- log-day
  []
  (yyyymmdd (js/Date. (common-util/time-ms))))

(defn- log-file-name
  [day]
  (str "db-worker-node-" day ".log"))

(defn- rotated-file-name
  [day]
  (str "db-worker-node-" day ".1.log"))

(defn resolve-root-dir
  [root-dir]
  (root-dir/normalize-root-dir root-dir))

(defn graphs-dir
  [root-dir]
  (root-dir/graphs-dir (resolve-root-dir root-dir)))

(defn repo-dir
  [root-dir repo]
  (when-not (seq repo)
    (throw (ex-info "repo is required" {:code :missing-repo})))
  (node-path/join (graphs-dir root-dir)
                  (graph-dir/repo->encoded-graph-dir-name repo)))

(defn log-path
  [root-dir repo]
  (node-path/join (repo-dir root-dir repo)
                  (log-file-name (log-day))))

(defn enforce-retention!
  [graph-dir-path]
  (let [day->names (->> (fs/readdirSync graph-dir-path)
                        (group-by #(second (re-matches #"db-worker-node-(\d{8})(?:\.1)?\.log" %))))
        days (sort (remove nil? (keys day->names)))]
    (doseq [day (drop-last retention-days days)
            name (day->names day)]
      (fs/unlinkSync (node-path/join graph-dir-path name)))))

(defn- append!
  "Appends to today's log. A new day starts a new file and removes old ones."
  [graph-dir-path text]
  (let [day (log-day)
        file-path (node-path/join graph-dir-path (log-file-name day))
        ^js stat (fs/statSync file-path #js {:throwIfNoEntry false})]
    (when (and stat (<= max-file-size (.-size stat)))
      (fs/renameSync file-path (node-path/join graph-dir-path (rotated-file-name day))))
    (fs/appendFileSync file-path text)
    (when-not stat
      (enforce-retention! graph-dir-path))))

(defn- ensure-log-file!
  [{:keys [storage repo]}]
  (let [graph-dir-path (node-path/join (.-graphsDir ^js storage) (graph-dir/repo->encoded-graph-dir-name repo))]
    (fs/mkdirSync graph-dir-path #js {:recursive true})
    (append! graph-dir-path "")
    (enforce-retention! graph-dir-path)
    graph-dir-path))

(def ^:private max-value-length 20000)

(defn- print-value
  "Prints `value` without the contents of dbs. Errors from datascript carry the
  db they were given, which would write the user's whole graph to the log."
  [value]
  (let [print-impl (fn [obj writer opts]
                     (if (d/db? obj)
                       (-write writer "#<db>")
                       ((:fallback-impl opts) obj writer opts)))
        text (pr-str-with-opts [value] {:flush-on-newline true
                                        :readably true
                                        :meta false
                                        :dup false
                                        :print-length nil
                                        :alt-impl print-impl})]
    (if (< max-value-length (count text))
      (str (subs text 0 max-value-length) "... (" (count text) " characters)")
      text)))

(defn- format-glogi-line
  [{:keys [time level message logger-name exception]}]
  (let [ts (.toISOString (js/Date. time))
        base (str ts
                  " ["
                  (name level)
                  "] ["
                  logger-name
                  "] "
                  (print-value message))]
    (str base (when exception (str " " (print-value exception))) "\n")))

(defn- goog-get-level
  [^js logger]
  (if (exists? glog/getLevel)
    (^:cljs.analyzer/no-resolve glog/getLevel logger)
    (.getLevel logger)))

(defn- current-root-level
  []
  (let [level (goog-get-level log/root-logger)]
    (some (fn [[k v]]
            (when (= v level)
              k))
          log/levels)))

(defn- value->text
  ([value] (value->text value nil))
  ([value encoding]
   (cond
     (nil? value)
     ""

     (string? value)
     value

     (instance? js/Error value)
     (or (.-stack value) (.-message value) (str value))

     (and encoding
          (exists? js/Buffer)
          (.isBuffer js/Buffer value))
     (.toString value encoding)

     (and value (fn? (.-toString value)))
     (.toString value)

     :else
     (str value))))

(defn- args->text
  [args]
  (->> args
       (map value->text)
       (string/join " ")))

(defn- chunk-args->text
  [args]
  (let [payload (first args)
        encoding (when (string? (second args))
                   (second args))]
    (value->text payload encoding)))

(defn- append-lines!
  [graph-dir-path source text]
  (when-not (or @*writing? @*forwarding?)
    (reset! *writing? true)
    (try
      (let [text (string/replace (str text) #"\r\n?" "\n")
            ;; A db printed by other code ends the text: its extent is unknown
            text (string/replace text #"#datascript/DB[\s\S]*" "#<db>")
            text (string/replace text #"\n$" "")
            lines (if (string/blank? text)
                    [""]
                    (string/split text #"\n"))]
        (doseq [line lines]
          (append! graph-dir-path
                   (str (.toISOString (js/Date.))
                        " [stdio] ["
                        source
                        "] "
                        line
                        "\n"))))
      (finally
        (reset! *writing? false)))))

(defn- call-original
  [f this args]
  (reset! *forwarding? true)
  (try
    (.apply f this (to-array args))
    (finally
      (reset! *forwarding? false))))

(defn- call-print-original
  [f value]
  (reset! *forwarding? true)
  (try
    (f value)
    (finally
      (reset! *forwarding? false))))

(defn- wrap-print!
  [{:keys [graph-dir-path] :as state}]
  (let [original-print-fn *print-fn*
        original-print-err-fn *print-err-fn*]
    (set-print-fn!
     (fn [value]
       (append-lines! graph-dir-path "stdout" value)
       (call-print-original original-print-fn value)))
    (set-print-err-fn!
     (fn [value]
       (append-lines! graph-dir-path "stderr" value)
       (call-print-original original-print-err-fn value)))
    (assoc state
           :original-print-fn original-print-fn
           :original-print-err-fn original-print-err-fn)))

(defn- wrap-console!
  [{:keys [graph-dir-path] :as state}]
  (let [original-log (.-log js/console)
        original-warn (.-warn js/console)
        original-error (.-error js/console)]
    (set! (.-log js/console)
          (fn [& args]
            (append-lines! graph-dir-path "console.log" (args->text args))
            (call-original original-log js/console args)))
    (set! (.-warn js/console)
          (fn [& args]
            (append-lines! graph-dir-path "console.warn" (args->text args))
            (call-original original-warn js/console args)))
    (set! (.-error js/console)
          (fn [& args]
            (append-lines! graph-dir-path "console.error" (args->text args))
            (call-original original-error js/console args)))
    (assoc state
           :original-console-log original-log
           :original-console-warn original-warn
           :original-console-error original-error)))

(defn- wrap-stream!
  [stream source graph-dir-path]
  (let [original-write (.-write stream)]
    (set! (.-write stream)
          (fn [& args]
            (append-lines! graph-dir-path source (chunk-args->text args))
            (call-original original-write stream args)))
    original-write))

(defn- wrap-streams!
  [{:keys [graph-dir-path] :as state}]
  (assoc state
         :original-stdout-write (wrap-stream! (.-stdout js/process) "stdout" graph-dir-path)
         :original-stderr-write (wrap-stream! (.-stderr js/process) "stderr" graph-dir-path)))

(defn uninstall!
  []
  (when-let [{:keys [handler
                     original-print-fn
                     original-print-err-fn
                     original-console-log
                     original-console-warn
                     original-console-error
                     original-stdout-write
                     original-stderr-write
                     original-root-level]} @*installed]
    (when handler
      (log/remove-handler handler))
    (when original-print-fn
      (set-print-fn! original-print-fn))
    (when original-print-err-fn
      (set-print-err-fn! original-print-err-fn))
    (when original-console-log
      (set! (.-log js/console) original-console-log))
    (when original-console-warn
      (set! (.-warn js/console) original-console-warn))
    (when original-console-error
      (set! (.-error js/console) original-console-error))
    (when original-stdout-write
      (set! (.-write (.-stdout js/process)) original-stdout-write))
    (when original-stderr-write
      (set! (.-write (.-stderr js/process)) original-stderr-write))
    (when original-root-level
      (log/set-level :glogi/root original-root-level))
    (reset! *installed nil)))

(defn install!
  [{:keys [root-dir storage repo log-level]}]
  (uninstall!)
  (let [storage (or storage (lifecycle/resolveStorage root-dir (graphs-dir root-dir)))
        graph-dir-path (ensure-log-file! {:storage storage :repo repo})
        original-root-level (current-root-level)
        handler (fn [record]
                  (when-not @*forwarding?
                    (append! graph-dir-path (format-glogi-line record))))
        state (-> {:graph-dir-path graph-dir-path
                   :handler handler
                   :original-root-level original-root-level}
                  wrap-print!
                  wrap-console!
                  wrap-streams!)]
    (log/add-handler handler)
    (log/set-levels {:glogi/root (or log-level :info)})
    (reset! *installed state)
    nil))
