(ns org.replikativ.persistent-sorted-set.test.stacked-buffers
  "`store` with `:root-buffer` and `:branch-buffer`: every branch holds changes of its own, and
   what a parent holds for a branch comes on top of them."
  (:require [clojure.test :refer [deftest is #?(:cljs async)]]
            [clojure.test.check :as tc]
            [clojure.test.check.generators :as gen]
            [clojure.test.check.properties :as prop]
            [org.replikativ.persistent-sorted-set :as set]
            [org.replikativ.persistent-sorted-set.cbor :as pss-cbor]
            [org.replikativ.persistent-sorted-set.impl.nodes :as nodes]
            [boring.core :as boring]
            #?@(:cljs [[is.simm.partial-cps.async :as pcps :refer [await] :include-macros true]
                       [org.replikativ.persistent-sorted-set.btset :refer [BTSet]]
                       [org.replikativ.persistent-sorted-set.impl.measure :as measure]
                       [org.replikativ.persistent-sorted-set.impl.storage :refer [IStorage]]]))
  #?(:clj (:import [org.replikativ.persistent_sorted_set IMeasure IStorage PersistentSortedSet])))

;; Values that differ although they are equal, like two datoms with different transactions. A
;; buffer that takes an equal element for the same one keeps an old one.
#?(:clj  (deftype Revision [n]
           Object
           (equals [_ other] (instance? Revision other))
           (hashCode [_] 1))
   :cljs (deftype Revision [n]
           IEquiv (-equiv [_ other] (instance? Revision other))
           IHash (-hash [_] 1)))

(def ^:dynamic *revisions* "Whether values are revisions. Nodes are then stored as maps, not as bytes." false)

(defn- value [n] (if *revisions* (Revision. n) n))
(defn- number [v] (if (instance? Revision v) #?(:clj (.-n ^Revision v) :cljs (.-n v)) v))
(defn- plain [[k v]] [k (number v)])

;; The sum of all keys and values: wrong as soon as an element is missing, old or there twice.
(defn- weigh [[k v]] (+ (* 31 k) (number v)))

(def ^:private total
  #?(:clj  (reify IMeasure
             (identity [_] 0)
             (extract [_ e] (weigh e))
             (merge [_ a b] (+ a b))
             (remove [_ current e _] (- current (weigh e))))
     :cljs (reify measure/IMeasure
             (identity-measure [_] 0)
             (extract [_ e] (weigh e))
             (merge-measure [_ a b] (+ a b))
             (remove-measure [_ current e _] (- current (weigh e)))
             (weight [_ _] 1))))

(def ^:private registry
  (-> (boring/tag-registry)
      pss-cbor/install-node-writers
      (pss-cbor/install-node-readers {:default-bf 8 :measure-ops total})))

(def ^:private context (nodes/reader-context {:default-bf 8 :measure-ops total}))

(defn- encode [node] (if *revisions* (nodes/node->blob node) (boring/encode node {:registry registry})))

(defn- decode [stored]
  (cond (not (map? stored)) (boring/decode stored {:registry registry})
        (:level stored)     (nodes/blob->branch context stored)
        :else               (nodes/blob->leaf context stored)))

(def ^:dynamic *freed* "An atom that collects the addresses the library gives up, or nil." nil)

;; `cache`: the nodes written and read, shared by address as Datahike does it
(defrecord Disk [*disk cache]
  IStorage
  (store [_ node #?(:cljs opts)]
    (let [addr (random-uuid)]
      (swap! *disk assoc addr (encode node))
      (when cache (swap! cache assoc addr node))
      #?(:clj addr :cljs (if (false? (:sync? opts)) (pcps/async addr) addr))))
  (accessed [_ _addr] nil)
  #?(:cljs (delete [_ _addrs] nil))
  (restore [_ addr #?(:cljs opts)]
    (assert (@*disk addr) "a node that is not stored")
    (let [node (or (when cache (@cache addr)) (decode (@*disk addr)))]
      (when cache (swap! cache assoc addr node))
      #?(:clj node :cljs (if (false? (:sync? opts)) (pcps/async node) node))))
  (markFreed [_ addr] (when *freed* (swap! *freed* conj addr)) nil) (isFreed [_ _addr] false) (freedInfo [_ _addr] nil))

(def ^:private cases #?(:clj 400 :cljs 50))

(def ^:private dbs 16)
(def ^:dynamic *bf* 8)   ; 4 makes trees of five levels and more

;; An element is a key with a value the order does not see: one can take the place of another
;; that compares as equal, as a datom with a new transaction does.
(defn- by-key [a b] (compare (first a) (first b)))

(defn- empty-set [st] (set/sorted-set* {:comparator by-key :storage st :branching-factor *bf* :diff-buf-size dbs :measure total}))

(defn- elements [ks] (map #(vector % (value 0)) ks))

(defn- warm [addr st]
  (let [opts {:comparator by-key :branching-factor *bf* :diff-buf-size dbs :measure total}]
    #?(:clj (set/restore-by by-key addr st opts) :cljs (set/restore addr st opts))))

(defn- cold "Reopened from the bytes." [addr st] (warm addr (->Disk (:*disk st) nil)))

(defn- stored? [s] (some? #?(:clj (.-_address ^PersistentSortedSet s) :cljs (.-address ^BTSet s))))

(defn- blobs [st addr]
  (let [blob (nodes/node->blob (decode (@(:*disk st) addr)))]
    (cons blob (mapcat #(blobs st %) (:addresses blob)))))

(defn- held "Changes a blob holds." [{:keys [level slots]}]
  (letfn [(size [diff lvl] (if (zero? lvl)
                             (+ (count (:absent diff)) (count (:present diff)))
                             (reduce + (map #(size (:diff %) (dec lvl)) (vals diff)))))]
    (reduce + (map #(size (:diff %) (dec level)) (vals slots)))))

(defn- change [s ops]
  (reduce (fn [s [op k v]]
            (if (= :+ op)
              (if-let [old (set/lookup s [k])] (set/replace s old [k (value v)]) (conj s [k (value v)]))
              (disj s [k])))
          s ops))

(defn- change-model [m ops]
  ;; `dissoc` first: a map keeps the value it has if the new one is equal
  (reduce (fn [m [op k v]] (cond-> (dissoc m k) (= :+ op) (assoc k (value v)))) m ops))

(defn- same? [model s]
  (and (= (map plain model) (map plain s))
       (= (count model) (count s))
       (every? #(= (plain %) (plain (set/lookup s [(first %)]))) (take 20 model))
       (let [within (filter #(<= 300 (first %) 900) model)
             sum    #(reduce + 0 (map weigh %))]
         (and (= (count within) (set/count-slice s [300] [900]))
              (= (sum model) (or (set/measure s) 0))
              (= (sum within) (or (set/measure-slice s [300] [900]) 0))
              (= (map plain within) (map plain (set/slice s [300] [900])))
              (= (reverse (map plain within)) (map plain (set/rslice s [900] [300])))))))

(defn- freed-in-use? "Whether the tree at `addr` has a node that was given up." [st addr]
  (boolean (some @*freed* (cons addr (mapcat :addresses (blobs st addr))))))

(deftest a-commit-states-only-its-own-change
  (doseq [reopened? [true false]]
    (let [st    (->Disk (atom {}) nil)
          base  (into (empty-set st) (elements (range 0 4000 2)))
          _     (set/store base st {:root-buffer 0})
          ;; the root passes its changes on to the branches below
          s     (into base (elements (range 1 4000 100)))
          a1    (set/store s st {:root-buffer 0 :branch-buffer 1000})
          n     (count @(:*disk st))
          s2    (conj (if reopened? (warm a1 st) s) [1003 1])
          a2    (set/store s2 st {:root-buffer 1000 :branch-buffer 1000})
          [root & below] (blobs st a2)]
      (is (pos? (reduce + (map held below))))
      (is (= 1 (held root)) "and not what the branch holds already")
      (is (= (inc n) (count @(:*disk st))) "only the root is written")
      (is (= (vec s2) (vec (cold a2 st)))))))

(defn- recent "The first versions and the last ones." [vs] (if (< (count vs) 7) vs (into (subvec vs 0 2) (subvec vs (- (count vs) 4)))))

(def ^:private gen-ops
  "Some keys are changed again and again, so that one goes back to what an older node says."
  (fn [n] (gen/vector (gen/tuple (gen/elements [:+ :+ :-])
                                 (gen/one-of [(gen/choose 0 1500) (gen/elements (range 0 1500 90))])
                                 (gen/choose 1 9))
                      0 n)))

(def ^:private gen-buffers (gen/tuple (gen/elements [0 3 10 40 100000]) (gen/elements [0 1 4 20 100000])))

(def ^:private rounds-hold
  (prop/for-all
   [bf     (gen/elements [4 8])
    start  (gen/vector (gen/choose 0 1500) 0 1200)
    cached gen/boolean
    revisions? gen/boolean
    rounds (gen/vector (gen/tuple (gen-ops 60) gen-buffers (gen/elements [:keep :warm :cold]) gen/boolean) 1 20)]
   (binding [*bf* bf, *revisions* revisions?, *freed* (atom #{})]
     (let [st (->Disk (atom {}) (when cached (atom {})))]
       (loop [s (into (empty-set st) (elements start)), model (into (sorted-map) (elements start)), older []
              [[ops [rb bb] then transient?] & more] rounds]
         (let [s     (if transient? (persistent! (reduce (fn [s [op k]] (if (= :+ op) (conj! s [k (value 0)]) (disj! s [k]))) (transient s) ops))
                         (change s ops))
               model (if transient?
                       (reduce (fn [m [op k]] (if (= :+ op) (cond-> m (not (m k)) (assoc k (value 0))) (dissoc m k))) model ops)
                       (change-model model ops))
               fresh? (not (stored? s))
               addr  (set/store s st {:root-buffer rb :branch-buffer bb})
               kept  (conj older [addr model])]
           (cond (not (same? model s)) false
                 (not (every? (fn [[a m]] (same? m (cold a st))) (recent kept))) false
                 (and fresh? (> (held (first (blobs st addr))) rb)) false
                 (freed-in-use? st addr) false
                 (seq more) (recur (case then :keep s :warm (warm addr st) :cold (cold addr st))
                                   model kept more)
                 :else true)))))))

;; Both the branch below and the root hold a replacement of the same element.
(deftest the-latest-of-equal-elements-stays
  (binding [*revisions* true]
    (doseq [reopen? [false true], down [{:root-buffer 0 :branch-buffer 1000} {:root-buffer 1000 :branch-buffer 1000}]]
      (let [st   (->Disk (atom {}) nil)
            base (into (empty-set st) (elements (range 0 4000 2)))
            _    (set/store base st {:root-buffer 0})
            step (fn [s n buffers] (let [s (change s [[:+ 1000 n]]), a (set/store s st buffers)] (if reopen? (cold a st) s)))
            s    (-> base (step 1 down) (step 2 {:root-buffer 1000 :branch-buffer 1000}) (change [[:+ 1000 3] [:+ 1000 4]]))
            a    (set/store s st {:root-buffer 1000 :branch-buffer 1000})]
        (is (= [1000 4] (plain (set/lookup s [1000])) (plain (set/lookup (cold a st) [1000]))))))))

;; A branch holds the removal of a key, the root that it came back, and then it goes again.
(deftest a-key-can-return-to-what-the-stored-branch-says
  (doseq [reopen? [false true], back [[:- 1000 1] [:+ 1000 5]]]
    (let [st   (->Disk (atom {}) nil)
          step (fn [s ops buffers] (let [s (change s ops), a (set/store s st buffers)] [(if reopen? (cold a st) s) a]))
          base (into (empty-set st) (elements (range 0 4000 2)))
          _    (set/store base st {:root-buffer 0})
          deep {:root-buffer 0 :branch-buffer 1000}
          [s _] (step base [back [:+ 7 1]] deep)               ; in the level below the root
          [s _] (step s [(if (= :- (first back)) [:+ 1000 7] [:- 1000 7])] {:root-buffer 1000 :branch-buffer 1000})
          [s a] (step s [back] {:root-buffer 1000 :branch-buffer 1000})]
      (is (= (if (= :- (first back)) nil [1000 5]) (set/lookup (cold a st) [1000])))
      (is (= (vec s) (vec (cold a st)))))))

(deftest every-version-reads-as-it-was-written
  (let [r (tc/quick-check cases rounds-hold)]
    (is (:pass? r) (pr-str (select-keys r [:shrunk :seed])))))

(def ^:private forks-hold
  "Each step makes a few versions, one from the other, before it stores any: they share nodes
   that are not stored. It stores them in some order, and may drop what that wrote, or only
   what the last one did, as if a commit had failed after others that were made with it."
  (prop/for-all
   [bf     (gen/elements [4 8])
    start  (gen/vector (gen/choose 0 1500) 0 1200)
    cached gen/boolean
    revisions? gen/boolean
    steps  (gen/vector (gen/tuple gen/nat
                                  (gen/not-empty (gen/vector (gen/tuple (gen-ops 30) (gen/one-of [(gen/return nil) gen-buffers gen-buffers gen-buffers])) 1 4))
                                  (gen/elements [:in-order :reversed :reversed :last-only])
                                  (gen/elements [:keep :keep :drop :drop-last :drop-last]))
                       1 15)]
   (binding [*bf* bf, *revisions* revisions?]
     (let [st     (->Disk (atom {}) (when cached (atom {})))
           model  (into (sorted-map) (elements start))
           s      (into (empty-set st) (elements start))
           put    (fn [s b] (if b (set/store s st {:root-buffer (first b) :branch-buffer (second b)}) (set/store s st)))
           reads? (fn [[s m a]] (and (same? m s) (same? m (cold a st))))]
       (loop [versions [[s model (set/store s st)]], [[n makes order fate] & more] steps]
         (let [[s model] (nth versions (mod n (count versions)))
               before    @(:*disk st)
               made      (rest (reductions (fn [[s m] [ops b]] [(change s ops) (change-model m ops) b]) [s model] makes))
               todo      (case order :in-order made :reversed (reverse made) :last-only [(last made)])
               store     (fn [vs] (mapv (fn [[s m b]] [s m (put s b)]) vs))
               kept      (into versions (store (butlast todo)))
               between   @(:*disk st)
               kept      (into kept (store [(last todo)]))]
           (cond (not (every? reads? (recent kept))) false
                 (= :drop fate) (do (reset! (:*disk st) before)
                                    (when cached (reset! (:cache st) {}))
                                    (cond (not (every? reads? (recent versions))) false
                                        ;; the ones dropped are still in memory and share nodes with these
                                          (seq more) (recur versions more)
                                          :else true))
                 (= :drop-last fate) (let [kept (pop kept)]
                                       (reset! (:*disk st) between)
                                       (when cached (reset! (:cache st) {}))
                                       (cond (not (every? reads? (recent kept))) false
                                             (seq more) (recur kept more)
                                             :else true))
                 (seq more) (recur kept more)
                 :else true)))))))

(deftest versions-that-share-nodes-do-not-depend-on-each-other
  (let [r (tc/quick-check cases forks-hold)]
    (is (:pass? r) (pr-str (select-keys r [:shrunk :seed])))))

;; `diff` and `walk-delta` leave out a leaf that both sides have at the same address, if the same
;; changes are buffered for it.

(defn- addresses [st addr] (into #{addr} (mapcat :addresses) (blobs st addr)))

(defn- keys-of [d] (-> d (update :added #(map first %)) (update :removed #(map first %))))

(def ^:private differences-hold
  "Of every two versions, as they are in memory and as they are read."
  (prop/for-all
   [bf     (gen/elements [4 8])
    start  (gen/vector (gen/choose 0 1500) 0 1200)
    revisions? gen/boolean
    rounds (gen/vector (gen/tuple (gen-ops 12) gen-buffers (gen/elements [:keep :warm :cold]) gen/nat) 1 8)]
   (binding [*bf* bf, *revisions* revisions?]
     (let [st (->Disk (atom {}) nil)
           versions
           (loop [versions [[(into (empty-set st) (elements start)) (into (sorted-map) (elements start)) nil]]
                  [[ops [rb bb] then from] & more] rounds]
             (let [[s model] (nth versions (- (count versions) 1 (mod from (min 3 (count versions)))))
                   s     (change s ops)
                   addr  (set/store s st {:root-buffer rb :branch-buffer bb})
                   s     (case then :keep s :warm (warm addr st) :cold (cold addr st))
                   versions (conj versions [s (change-model model ops) addr])]
               (if more (recur versions more) (subvec versions 1))))]
       (every? (fn [[[s m a] [s' m' a']]]
                 (let [expected {:added (remove m (keys m')) :removed (remove m' (keys m))}
                       visited  (atom #{})]
                   (set/walk-delta (cold a st) (cold a' st) st #(swap! visited conj %))
                   (and (= expected (keys-of (set/diff s s' st)))
                        (= expected (keys-of (set/diff (cold a st) (cold a' st) st)))
                        (every? (addresses st a') @visited)
                        (every? (into @visited (addresses st a)) (addresses st a')))))
               (for [x versions, y versions] [x y]))))))

(deftest differences-of-versions-with-buffered-changes
  (let [r (tc/quick-check (quot cases 4) differences-hold)]
    (is (:pass? r) (pr-str (select-keys r [:shrunk :seed])))))

(deftest a-difference-does-not-read-leaves-with-the-same-buffered-changes
  (doseq [buffers [{:root-buffer 100000} {:root-buffer 0 :branch-buffer 100000} {:root-buffer 30 :branch-buffer 100000}]]
    (let [st    (->Disk (atom {}) nil)
          base  (into (empty-set st) (elements (range 0 4000 2)))
          _     (set/store base st {:root-buffer 0})
          s     (into base (elements (range 1 4000 20)))
          a     (set/store s st buffers)
          b     (set/store (change s [[:+ 1003 1] [:- 2000 1]]) st buffers)
          read  (->Disk (:*disk st) (atom {}))
          leaves #(count (remove :addresses (map nodes/node->blob (vals @(:cache read)))))]
      (is (< 150 (reduce + (map held (blobs st a)))))
      (is (= {:added [1003] :removed [2000]} (keys-of (set/diff (warm a read) (warm b read) read))))
      (is (<= (leaves) 2) "of two hundred that have buffered changes")
      (reset! (:cache read) {})
      (set/walk-delta (warm a read) (warm b read) read identity)
      (is (<= (leaves) 2)))))

(defn- mentioned "Every key that a node says anything about: elements, separators, buffered changes." [st addr]
  (into #{} (comp (mapcat #(tree-seq coll? seq (select-keys % [:keys :slots])))
                  (filter #(and (vector? %) (= 2 (count %)) (int? (first %)) (int? (number (second %)))))
                  (map first))
        (blobs st addr)))

(defn- erase [s ks] (reduce #(set/erase %1 [%2] by-key) s ks))

(def ^:private erased-keys-are-gone
  "Keys are changed and removed in rounds as above, and some are erased: of what is in the set,
   of what went before, and of what never was there."
  (prop/for-all
   [bf     (gen/elements [4 8])
    start  (gen/vector (gen/choose 0 1500) 0 1200)
    cached gen/boolean
    revisions? gen/boolean
    rounds (gen/vector (gen/tuple (gen-ops 60) gen-buffers (gen/elements [:keep :warm :cold]) gen/boolean
                                  (gen/vector gen/nat 0 4))
                       1 20)]
   (binding [*bf* bf, *revisions* revisions?]
     (let [st (->Disk (atom {}) (when cached (atom {})))]
       (loop [s (into (empty-set st) (elements start)), model (into (sorted-map) (elements start)), was (set start), gone #{}
              [[ops [rb bb] then transient? picks] & more] rounds]
         (let [s     (change s ops)
               model (change-model model ops)
               added (into #{} (keep (fn [[op k]] (when (= :+ op) k))) ops)
               was   (into was added)
               ks    (when (seq was) (let [v (vec was)] (map #(nth v (mod (* 7919 %) (count v))) picks)))
               s     (if transient? (persistent! (erase (transient s) ks)) (erase s ks))
               model (reduce dissoc model ks)
               gone  (into (reduce disj gone added) ks)
               addr  (set/store s st {:root-buffer rb :branch-buffer bb})]
           (cond (not (same? model s)) false
                 (not (same? model (cold addr st))) false
                 (some gone (mentioned st addr)) false
                 (seq more) (recur (case then :keep s :warm (warm addr st) :cold (cold addr st)) model was gone more)
                 :else true)))))))

(deftest an-erased-key-is-in-no-node
  (let [r (tc/quick-check cases erased-keys-are-gone)]
    (is (:pass? r) (pr-str (select-keys r [:shrunk :seed])))))

(deftest a-key-that-was-removed-before-can-be-erased
  ;; Also one that was the largest of its leaf. If that removal were buffered, a search for the
  ;; key would end in the next leaf.
  (let [st   (->Disk (atom {}) nil)
        base (into (empty-set st) (elements (range 200)))
        a    (set/store base st {:root-buffer 0})
        all  {:root-buffer 1000 :branch-buffer 1000}
        left (for [k (range 200)
                   :let [removed (set/store (disj (cold a st) [k]) st all)
                         erased  (set/store (set/erase (cold removed st) [k] by-key) st all)]
                   :when ((mentioned st erased) k)]
               k)]
    (is (= [] (vec left)))))

(deftest erasing-leaves-other-buffered-changes-where-they-are
  (let [st    (->Disk (atom {}) nil)
        base  (into (empty-set st) (elements (range 0 4000 2)))
        _     (set/store base st {:root-buffer 0})
        s     (into base (elements (range 1 4000 20)))
        a     (set/store s st {:root-buffer 1000 :branch-buffer 1000})
        n     (count @(:*disk st))
        s     (set/erase (disj (cold a st) [1000]) [1000] by-key)
        a     (set/store s st {:root-buffer 1000 :branch-buffer 1000})
        level (:level (first (blobs st a)))]
    (is (= (+ n level 1) (count @(:*disk st))) "one path")
    (is (< 150 (reduce + (map held (blobs st a)))))
    (is (not ((mentioned st a) 1000)))))

#?(:cljs
   (deftest the-async-path-holds-too
     (async done
            ((pcps/async
              (let [st   (->Disk (atom {}) nil)
                    a    {:sync? false}
                    base (into (empty-set st) (elements (range 0 4000 2)))
                    _    (set/store base st {:root-buffer 0})]
                (loop [s base, model (into (sorted-map) (elements (range 0 4000 2))), i 0, gone #{}]
                  (let [k    (* 2 (mod (* 677 i) 2000))
                        s    (await (set/conj s [(inc k) i] by-key a))
                        s    (await (set/disj s [(mod (* 4 k) 4000)] by-key a))
                        e    (mod (+ k 50) 4000)
                        s    (if (zero? (mod i 5)) (await (set/erase s [e] by-key a)) s)
                        gone (cond-> (disj gone (inc k)) (zero? (mod i 5)) (conj e))
                        model (cond-> (dissoc (if (model (inc k)) model (assoc model (inc k) i)) (mod (* 4 k) 4000))
                                (zero? (mod i 5)) (dissoc e))]
                    (if (pos? (mod i 10))
                      (recur s model (inc i) gone)
                      (let [addr (await (set/store s st (merge a {:root-buffer 12 :branch-buffer 30})))
                            s    (cold addr st)]
                        (is (= (seq model) (seq s)) (str "after " i))
                        (is (not-any? gone (mentioned st addr)))
                        (when (< i 300) (recur s model (inc i) gone))))))))
             (fn [_] (done))
             (fn [e] (is (nil? e)) (done))))))
