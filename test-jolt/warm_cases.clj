(ns warm-cases
  "The breadth-first warm on Jolt, with the JVM test's oracle: the storage
  counts reads that miss its cache, a warm must report exactly those reads,
  and the scan it warmed for must then read nothing. Every cold copy gets a
  fresh cache over the same disk, so a warm cannot look free by reusing the
  cache the tree was written through."
  (:require [clojure.test :refer [deftest is testing]]
            [org.replikativ.persistent-sorted-set :as s]
            [org.replikativ.persistent-sorted-set.impl.storage :as storage]
            [org.replikativ.persistent-sorted-set.test.portable-storage :refer [backend]]
            [org.replikativ.persistent-sorted-set.warm :as warm]))

(defn- cached
  "`backend` over `disk` behind a memory cache; `misses` counts restores that
  reach the disk."
  [disk misses]
  (let [inner (backend disk (atom []))
        memory (atom {})]
    (reify storage/IStorage
      (store [_ n opts] (storage/store inner n opts))
      (restore [_ address opts]
        (or (@memory address)
            (let [n (storage/restore inner address opts)]
              (swap! misses inc)
              (swap! memory assoc address n)
              n)))
      (accessed [_ _])
      (markFreed [_ _]))))

(defn- stored
  "The keys 0..n-1 stored at branching factor 8: [disk address]."
  [n]
  (let [disk (atom {})
        st (cached disk (atom 0))]
    [disk (s/store (reduce s/conj (s/sorted-set* {:branching-factor 8 :storage st}) (range n)))]))

(defn- cold
  "A cold copy over `disk`: [set misses]."
  [[disk address]]
  (let [misses (atom 0)]
    [(s/restore address (cached disk misses)) misses]))

(deftest a-full-warm-makes-the-following-scan-free
  (let [[t misses] (cold (stored 2000))
        r (warm/warm! t {:depth :with-leaves :budget 100000})
        after-warm @misses]
    (is (pos? (:fetched r)))
    (is (= (:fetched r) (dec after-warm)) "the report counts the storage's reads, the root restore aside")
    (is (= (range 2000) (seq t)))
    (is (= after-warm @misses) "the scan reads nothing")))

(deftest interior-stops-at-the-leaf-boundary
  (let [tree (stored 2000)
        [t misses] (cold tree)
        r (warm/warm! t {:depth :interior :budget 100000})
        before @misses
        _ (doall (seq t))
        leaf-reads (- @misses before)
        [t2 _] (cold tree)
        full (warm/warm! t2 {:depth :with-leaves :budget 100000})]
    (is (pos? (:fetched r)))
    (is (false? (:budget-exhausted? r)))
    (is (pos? leaf-reads) "an interior warm leaves the leaves cold")
    (is (= (:fetched full) (+ (:fetched r) leaf-reads)) "interior and leaves make the whole tree")))

(deftest the-budget-is-a-hard-ceiling
  (let [[t misses] (cold (stored 2000))
        r (warm/warm! t {:depth :with-leaves :budget 7})]
    (is (= 7 (:fetched r)))
    (is (true? (:budget-exhausted? r)))
    (is (zero? (:budget-left r)))
    (is (= 8 @misses) "the budget and the root restore")))

(deftest a-range-warm-covers-its-scan
  (let [tree (stored 4000)
        [narrow-set _] (cold tree)
        narrow (warm/warm! narrow-set {:depth :with-leaves :budget 100000 :from 100 :to 140})
        [full-set _] (cold tree)
        full (warm/warm! full-set {:depth :with-leaves :budget 100000})
        [t misses] (cold tree)
        _ (warm/warm! t {:depth :with-leaves :budget 100000 :from 100 :to 140})
        before @misses]
    (is (< (:fetched narrow) (/ (:fetched full) 10)) "a 1% range warms a small part of the tree")
    (is (= (range 100 141) (seq (s/slice t 100 140))))
    (is (= before @misses) "the slice reads nothing")))

(deftest a-cold-slice-reads-only-its-path
  ;; A slice restores children one at a time, so it reads what a warm of the
  ;; same range fetches plus the root, not the siblings after its range.
  (let [tree (stored 4000)
        [w _] (cold tree)
        warmed (warm/warm! w {:depth :with-leaves :budget 100000 :from 100 :to 140})
        [t misses] (cold tree)]
    (is (= (range 100 141) (seq (s/slice t 100 140))))
    (is (= (inc (:fetched warmed)) @misses))))

(deftest keys-and-comparators-cover-their-scans
  (let [tree (stored 2000)
        tens (fn [a b] (compare (quot a 10) (quot b 10)))
        covered (fn [opts scan]
                  (let [[t misses] (cold tree)]
                    (warm/warm! t (merge {:depth :with-leaves :budget 100000} opts))
                    (let [before @misses] (scan t) (is (= before @misses) (pr-str opts)))))
        far [1999 3 500 77 501 5000]]
    ;; for some of these the range ends with its leaf, and the slice looks into the next one
    (doseq [to (range 100 140)]
      (covered {:from 100 :to to} #(dorun (s/slice % 100 to))))
    (covered {:from 500 :to 500 :cmp tens} #(is (= (range 500 510) (seq (s/slice % 500 500 tens)))))
    (covered {:keys far} #(doseq [k far] (dorun (s/slice % k k))))
    (is (zero? (:fetched (warm/warm! (first (cold tree)) {:keys []}))))))

(deftest several-trees-share-one-budget
  (let [[a _] (cold (stored 2000))
        [b _] (cold (stored 2000))
        r (warm/warm-trees! [{:key :a :set a} {:key :b :set b}] {:depth :with-leaves :budget 40})
        {fa :a fb :b} (:by-index r)]
    (is (= 40 (:fetched r)))
    (is (true? (:budget-exhausted? r)))
    (is (and (pos? fa) (pos? fb)))
    (is (<= (abs (- fa fb)) 2) (str "round robin, got " fa " and " fb))))

(deftest the-clamp-and-the-empty-cases
  (let [[t _] (cold (stored 500))
        r (warm/warm! t {:depth :with-leaves :budget 1000 :cache-size 100})]
    (is (true? (:budget-clamped? r)))
    (is (<= (:fetched r) 80)))
  (testing "no trees"
    (is (zero? (:fetched (warm/warm-trees! [] {})))))
  (testing "a set that was never stored has nothing to warm"
    (is (zero? (:fetched (warm/warm! (reduce s/conj (s/sorted-set* {:branching-factor 8}) (range 100)) {})))))
  (testing ":sync? false is refused, not emulated"
    (let [[t _] (cold (stored 10))]
      (is (thrown? IllegalArgumentException (warm/warm! t {:sync? false}))))))

(deftest root-address-and-storage
  (let [disk (atom {})
        st (cached disk (atom 0))
        t (reduce s/conj (s/sorted-set* {:branching-factor 8 :storage st}) (range 100))]
    (is (nil? (s/root-address t)) "unstored")
    (is (identical? st (s/storage t)))
    (let [address (s/store t)]
      (is (= address (s/root-address t)))
      (is (= address (s/root-address (s/restore address st))))
      (is (nil? (s/root-address (s/conj t 1000))) "a change is unstored")
      (is (nil? (s/storage (s/sorted-set* {:branching-factor 8})))))))
