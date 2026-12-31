(ns org.replikativ.persistent-sorted-set.test.salt
  "A storage can keep a value with each node it stores, `impl.nodes/with-salt`. For one whose
   addresses are a hash of the node together with a random value: the value has to be in the
   blob, on the node read back, and on no node made from it."
  (:require [clojure.test :refer [deftest is testing]]
            [clojure.test.check :as tc]
            [clojure.test.check.generators :as gen]
            [clojure.test.check.properties :as prop]
            [org.replikativ.persistent-sorted-set :as set]
            [org.replikativ.persistent-sorted-set.cbor :as pss-cbor]
            [org.replikativ.persistent-sorted-set.impl.nodes :as nodes]
            [boring.core :as boring]
            #?@(:cljs [[org.replikativ.persistent-sorted-set.impl.storage :refer [IStorage]]]))
  #?(:clj (:import [org.replikativ.persistent_sorted_set IStorage])))

(def ^:private registry
  (-> (boring/tag-registry)
      pss-cbor/install-node-writers
      (pss-cbor/install-node-readers {:default-bf 8})))

(defn- store-salted
  "What such a storage does: salt a copy, write it, and keep it in its cache."
  [{:keys [*disk *cache *seen]} node]
  (let [addr   (random-uuid)
        salt   (random-uuid)
        salted (nodes/with-salt node salt)]
    (swap! *seen conj {:before (nodes/salt node) :salt salt :addr addr :node node})
    (swap! *disk assoc addr (boring/encode salted {:registry registry}))
    (swap! *cache assoc addr salted)
    addr))

(defn- load-node [{:keys [*disk *cache]} addr]
  (or (@*cache addr)
      (let [node (boring/decode (@*disk addr) {:registry registry})]
        (swap! *cache assoc addr node)
        node)))

(defrecord SaltedStorage [*disk *cache *seen]
  IStorage
  (store    [this node #?(:cljs _opts)] (store-salted this node))
  (accessed [_ _addr] nil)
  #?(:cljs (delete [_ _addrs] nil))
  (restore  [this addr #?(:cljs _opts)] (load-node this addr))
  (markFreed [_ _addr] nil) (isFreed [_ _addr] false) (freedInfo [_ _addr] nil))

(defn- storage [] (->SaltedStorage (atom {}) (atom {}) (atom [])))

(defn- cold! [st] (reset! (:*cache st) {}))

(defn- empty-set [st dbs]
  (set/sorted-set* {:storage st :branching-factor 8 :diff-buf-size dbs}))

(defn- restored [addr st dbs]
  (set/restore addr st {:branching-factor 8 :diff-buf-size dbs}))

(deftest a-salt-survives-the-codec
  (doseq [dbs [0 16]]
    (let [st   (storage)
          addr (set/store (into (empty-set st dbs) (range 500)) st)]
      (cold! st)
      (is (= (range 500) (seq (restored addr st dbs))))
      (doseq [{:keys [addr salt]} @(:*seen st)]
        (let [node (load-node st addr)]
          (is (= salt (nodes/salt node)))
          (is (= salt (:salt (nodes/node->blob node)))))))))

(deftest a-salt-is-not-content
  (let [st   (storage)
        _    (set/store (into (empty-set st 0) (range 100)) st)]
    (doseq [{:keys [node]} @(:*seen st)
            :let [salted (nodes/with-salt node :s)]]
      (testing "the node it was given is unchanged, and its blob as it always was"
        (is (nil? (nodes/salt node)))
        (is (not (contains? (nodes/node->blob node) :salt))))
      (is (= :s (nodes/salt salted)))
      (is (= (nodes/branch? node) (nodes/branch? salted)))
      (is (= (nodes/node->map node) (nodes/node->map salted)))
      (is (= (nodes/node->identity node) (nodes/node->identity salted))))))

(deftest a-root-in-two-versions-is-stored-twice
  (testing "each copy keeps its own salt"
    (let [st (storage)
          s  (into (empty-set st 0) (range 5))
          t  (with-meta s {:other true})
          a  (set/store s st)
          b  (set/store t st)
          salts (into {} (map (juxt :addr :salt)) @(:*seen st))]
      (is (not= a b))
      (is (= (salts a) (nodes/salt (load-node st a))))
      (is (= (salts b) (nodes/salt (load-node st b)))))))

(def ^:private gen-ops
  (gen/vector (gen/tuple (gen/elements [:conj :disj :transient :store :cold]) (gen/choose 0 400))
              1 60))

(defn- run-ops
  "The set after `ops`, the model, and the storage. Every version is stored by a storage that
   caches salted nodes, so later operations start from salted nodes."
  [dbs ops]
  (let [st    (storage)
        start (range 0 400 3)]
    (loop [s     (restored (set/store (into (empty-set st dbs) start) st) st dbs)
           model (into (sorted-set) start)
           [[op x] & more] ops]
      (case op
        nil        (let [addr (set/store s st)]
                     (cold! st)
                     {:result (vec (restored addr st dbs)) :model (vec model) :st st})
        :conj      (recur (conj s x) (conj model x) more)
        :disj      (recur (disj s x) (disj model x) more)
        :transient (let [xs (range x (+ x 20))]
                     (recur (into s xs) (into model xs) more))
        :store     (do (set/store s st) (recur s model more))
        :cold      (let [addr (set/store s st)]
                     (cold! st)
                     (recur (restored addr st dbs) model more))))))

(deftest no-derived-node-has-a-salt
  (doseq [dbs [0 16]]
    (let [r (tc/quick-check
             150
             (prop/for-all [ops gen-ops]
                           (let [{:keys [result model st]} (run-ops dbs ops)]
                             (and (= model result)
                                  (every? (comp nil? :before) @(:*seen st))))))]
      (is (:pass? r) (pr-str dbs (:shrunk r))))))
