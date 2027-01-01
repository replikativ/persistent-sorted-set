(ns org.replikativ.persistent-sorted-set.test.root-buffer
  "`store` with `:root-buffer` holds every buffered change in the root, and `unbuffer` lets a
   stored set be stored again without any. For a storage that writes the root as a difference
   to an earlier one."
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

(defrecord Disk [*disk]
  IStorage
  (store    [_ node #?(:cljs _opts)]
    (let [addr (random-uuid)]
      (swap! *disk assoc addr (boring/encode node {:registry registry}))
      addr))
  (accessed [_ _addr] nil)
  #?(:cljs (delete [_ _addrs] nil))
  (restore  [_ addr #?(:cljs _opts)] (boring/decode (@*disk addr) {:registry registry}))
  (markFreed [_ _addr] nil) (isFreed [_ _addr] false) (freedInfo [_ _addr] nil))

(defn- disk [] (->Disk (atom {})))

(defn- empty-set [st dbs]
  (set/sorted-set* {:storage st :branching-factor 8 :diff-buf-size dbs}))

(defn- cold [addr st dbs]
  (set/restore addr st {:branching-factor 8 :diff-buf-size dbs}))

(defn- blobs
  "The blob of every node of the tree at `addr`, the root's first."
  [st addr]
  (let [blob (nodes/node->blob (boring/decode (@(:*disk st) addr) {:registry registry}))]
    (cons blob (mapcat #(blobs st %) (:addresses blob)))))

(defn- change [s ops]
  (reduce (fn [s [op x]] (if (= :+ op) (conj s x) (disj s x))) s ops))

(deftest only-the-root-holds-changes
  (let [st   (disk)
        base (into (empty-set st 16) (range 0 4000 2))
        _    (set/store base st)
        n    (count @(:*disk st))
        ;; one per leaf-parent and more: 16 would not hold them, and no leaf splits
        s    (reduce conj base (range 1 4000 100))
        addr (set/store s st {:root-buffer 1000})]
    (testing "nothing but the root is written"
      (is (= (inc n) (count @(:*disk st)))))
    (is (seq (:slots (first (blobs st addr)))))
    (is (not-any? :slots (rest (blobs st addr))))
    (is (= (vec s) (vec (cold addr st 16))))))

(deftest a-stored-set-can-be-stored-without-buffered-changes
  (doseq [reopen? [false true]]
    (testing (str "reopen? " reopen?)
      (let [st    (disk)
            base  (into (empty-set st 16) (range 0 4000 2))
            _     (set/store base st)
            s     (reduce conj base (range 1 4000 100))
            addr  (set/store s st {:root-buffer 1000})
            s     (if reopen? (cold addr st 16) s)
            root  (nodes/node->blob (boring/decode (@(:*disk st) addr) {:registry registry}))
            again (set/unbuffer s)
            addr' (set/store again st {:root-buffer 0})]
        (is (not= addr addr'))
        (is (not-any? :slots (blobs st addr')))
        (is (= (vec s) (vec again) (vec (cold addr' st 16))))
        (testing "the set it was made from is as it was"
          (is (= addr (set/store s st {:root-buffer 0})))
          (is (= root (nodes/node->blob #?(:clj (.root ^org.replikativ.persistent_sorted_set.PersistentSortedSet s)
                                           :cljs (.-root s)))))
          (is (= (vec s) (vec (cold addr st 16)))))
        (testing "there is nothing left to do"
          (is (identical? again (set/unbuffer again))))))))

;; The branches below a root that holds their changes are still as they were before the store.
;; Sets that share them can each be stored, and one may turn out not to be kept.
(deftest storing-a-set-leaves-the-nodes-it-shares-as-they-are
  (doseq [reopen? [false true]
          [kind other] {"without its buffered changes" set/unbuffer
                        "with one more element"        #(conj % 3999)}]
    (testing (str kind ", reopen? " reopen?)
      (let [st    (disk)
            base  (into (empty-set st 16) (range 0 4000 2))
            _     (set/store base st)
            s     (reduce conj base (range 1 4000 100))
            addr  (set/store s st {:root-buffer 1000})
            s     (if reopen? (cold addr st 16) s)
            _     (vec s)
            kept  @(:*disk st)
            _     (set/store (other s) st {:root-buffer 0})]
        (reset! (:*disk st) kept)
        (let [s' (conj s 5)]
          (is (= (vec s') (vec (cold (set/store s' st {:root-buffer 0}) st 16)))))
        (is (= (vec s) (vec (cold (set/store (set/unbuffer s) st {:root-buffer 0}) st 16))))))))

(deftest a-set-with-nothing-buffered-is-itself
  (let [st (disk)]
    (doseq [s [(empty-set st 16) (into (empty-set st 16) (range 5)) (into (empty-set st 16) (range 500))]]
      (is (identical? s (set/unbuffer s)))
      (set/store s st)
      (is (identical? s (set/unbuffer s))))))

(def ^:private gen-rounds
  "Rounds of changes, each stored: with the changes in the root, or without any."
  (gen/vector (gen/tuple (gen/vector (gen/tuple (gen/elements [:+ :+ :-]) (gen/choose 0 1500)) 0 60)
                         (gen/elements [0 5 40 100000])
                         (gen/elements [:keep :keep :unbuffer])
                         gen/boolean)
              1 12))

(def ^:private rounds-hold
  (prop/for-all [start (gen/vector (gen/choose 0 1500) 0 800)
                 rounds gen-rounds]
                (let [st (disk)]
                  (loop [s (into (empty-set st 16) start), model (into (sorted-set) start), older []
                         [[ops buffer mode reopen?] & rounds'] rounds]
                    (let [s      (change s ops)
                          model  (change model ops)
                          buffer (if (= :unbuffer mode) 0 buffer)
                          addr   (set/store s st {:root-buffer buffer})
                          s      (if (= :unbuffer mode) (set/unbuffer s) s)
                          addr   (if (= :unbuffer mode) (set/store s st {:root-buffer 0}) addr)
                          [root & below] (blobs st addr)
                          ok?    (and (= (seq model) (seq s) (seq (cold addr st 16)))
                                      (= (count model) (count (cold addr st 16)))
                                      (not-any? :slots below)
                                      (or (= :keep mode) (nil? (:slots root)))
                                      (every? (fn [[a m]] (= (seq m) (seq (cold a st 16)))) older))]
                      (cond (not ok?) false
                            (seq rounds') (recur (if reopen? (cold addr st 16) s) model (conj older [addr model]) rounds')
                            :else true))))))

(deftest rounds-of-both-keep-every-version
  (let [r (tc/quick-check #?(:clj 300 :cljs 60) rounds-hold)]
    (is (:pass? r) (pr-str (select-keys r [:shrunk :seed])))))

(def ^:private gen-forks
  "Each stores a change of some version stored before, in one of the ways, and may be dropped."
  (gen/vector (gen/tuple gen/nat
                         (gen/vector (gen/tuple (gen/elements [:+ :+ :-]) (gen/choose 0 1500)) 0 30)
                         (gen/elements [nil 0 5 40 100000 100000 :unbuffer])
                         (gen/elements [:keep :keep :drop])
                         ;; one made from it before it is stored, and stored after it
                         (gen/one-of [(gen/return nil)
                                      (gen/tuple (gen/vector (gen/tuple (gen/elements [:+ :+ :-]) (gen/choose 0 1500)) 0 8)
                                                 (gen/elements [nil 0 5 40])
                                                 (gen/elements [:keep :drop]))]))
              1 15))

(def ^:private forks-hold
  (prop/for-all [start (gen/vector (gen/choose 0 1500) 0 800)
                 forks gen-forks]
                (let [st    (disk)
                      model (into (sorted-set) start)
                      s     (into (empty-set st 16) start)]
                  (loop [versions [[s model (set/store s st)]], [[n ops mode fate [ops' mode' fate' :as ahead?]] & more] forks]
                    (let [[s model] (nth versions (mod n (count versions)))
                          before    @(:*disk st)
                          s         (if (= :unbuffer mode) (set/unbuffer s) (change s ops))
                          model     (if (= :unbuffer mode) model (change model ops))
                          ahead     (when ahead? (change s ops'))
                          addr      (case mode
                                      nil       (set/store s st)
                                      :unbuffer (set/store s st {:root-buffer 0})
                                      (set/store s st {:root-buffer mode}))
                          kept      (conj versions [s model addr])
                          between   @(:*disk st)
                          ahead     (when ahead? [ahead (change model ops')
                                                  (if mode' (set/store ahead st {:root-buffer mode'}) (set/store ahead st))])
                          _         (when (= :drop fate') (reset! (:*disk st) between))
                          kept      (if (= :keep fate') (conj kept ahead) kept)
                          reads?    (fn [[s m a]] (= (seq m) (seq s) (seq (cold a st 16))))]
                      (cond (not (every? reads? kept)) false
                            (= :drop fate) (do (reset! (:*disk st) before)
                                               (if (every? reads? versions)
                                                 (if (seq more) (recur versions more) true)
                                                 false))
                            (seq more) (recur kept more)
                            :else true))))))

(deftest versions-that-share-nodes-do-not-depend-on-each-other
  (let [r (tc/quick-check #?(:clj 300 :cljs 60) forks-hold)]
    (is (:pass? r) (pr-str (select-keys r [:shrunk :seed])))))

;; A writer can go on from a version before that is stored. Both then share branches that hold the
;; changes of the first, and whichever is stored second finds them stored already.
(deftest a-version-made-before-the-store-leaves-the-stored-one-as-it-is
  (doseq [buffer [nil 0 16]]
    (testing (str "the second is stored with " buffer)
      (let [st    (disk)
            base  (into (empty-set st 16) (range 0 4000 2))
            _     (set/store base st)
            ;; too many for the root: a branch below is written and keeps some of them
            s     (reduce conj base (range 1 200 10))
            ahead (conj s 3999)
            _     (set/store s st)
            kept  @(:*disk st)
            _     (if buffer (set/store ahead st {:root-buffer buffer}) (set/store ahead st))]
        (reset! (:*disk st) kept)
        (let [s' (conj s 53)]
          (is (= (vec s') (vec (cold (set/store s' st {:root-buffer 0}) st 16)))))))))

(deftest without-buffering-the-option-changes-nothing
  (let [st (disk)
        s  (into (empty-set st 0) (range 1000))
        a  (set/store s st {:root-buffer 100})]
    (is (identical? s (set/unbuffer s)))
    (is (not-any? :slots (blobs st a)))
    (is (= (range 1000) (vec (cold a st 0))))))

;; A set with other metadata is another version with the same root.
(deftest two-sets-with-one-root-are-stored-on-their-own
  (let [st    (disk)
        base  (into (empty-set st 16) (range 0 4000 2))
        _     (set/store base st)
        s     (reduce conj base (range 1 30 2))
        other (with-meta s {:a 1})
        _     (set/store s st)
        kept  @(:*disk st)
        _     (set/store other st {:root-buffer 0})]
    (reset! (:*disk st) kept)
    (is (= (vec (conj s 2001)) (vec (cold (set/store (conj s 2001) st {:root-buffer 0}) st 16))))))
