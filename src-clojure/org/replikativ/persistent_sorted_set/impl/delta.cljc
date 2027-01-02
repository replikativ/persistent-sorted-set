(ns org.replikativ.persistent-sorted-set.impl.delta
  (:refer-clojure :exclude [await])
  #?(:cljs (:require-macros [org.replikativ.persistent-sorted-set.impl.tree-macros :refer [read-field]]
                            [org.replikativ.persistent-sorted-set.macros :refer [async+sync]]))
  (:require #?(:clj [org.replikativ.persistent-sorted-set.impl.tree-macros :refer [read-field]])
            #?(:clj [org.replikativ.persistent-sorted-set.macros :refer [async+sync]])
            [is.simm.partial-cps.async #?@(:cljs [:refer [await] :refer-macros [async]]
                                           :clj [:refer [async await]])]
            [org.replikativ.persistent-sorted-set.arrays :as arrays]
            [org.replikativ.persistent-sorted-set.branch :as branch]
            [org.replikativ.persistent-sorted-set.impl.node :as node]))

(defn- buffered-changes
  "What `slot` of a branch at `level` says about its child: `:none` if the stored
   node is the child as it is, the changes if the child is a leaf, and nil if the
   slot does not tell. The latter holds for a branch, whose changes are below it."
  [level slot]
  (cond (nil? slot)  :none
        (== 1 level) (:diff slot)))

(defn child-refs
  "Frontier entries for every child of `branches` (already materialized). Pure."
  [branches]
  (into []
        (mapcat (fn [[b]]
                  (let [level (node/level b)
                        addrs (read-field b :addresses)
                        ;; diff-buf: a branch buffers a child's changes in its OWN
                        ;; slots and leaves the child's ADDRESS untouched, so for a
                        ;; buffered child an address match does not prove that the
                        ;; subtrees are equal. It takes the changes as well.
                        slots (read-field b :_slots)]
                    (map (fn [i]
                           [nil b i
                            (when addrs (arrays/aget addrs i))
                            (buffered-changes level (when slots (arrays/aget slots i)))])
                         (range (node/len b))))))
        branches))

(defn- changed-elements
  "`[removed present]` of a leaf's buffered changes, each in the order of the set.
   They are a sorted map from element to element or to the mark of a removed one,
   or `{:absent [...] :present [...]}` as it is stored."
  [changes]
  (if (sorted? changes)
    (reduce-kv (fn [[removed present] k v]
                 (if (= branch/ABSENT v)
                   [(conj removed k) present]
                   [removed (conj present v)]))
               [[] []] changes)
    [(:absent changes) (:present changes)]))

(defn- same-changes?
  "Whether two entries at the same address have the same elements under `cmp`:
   nothing is buffered for either, or the same changes are."
  [cmp x y]
  (or (and (some? x) (identical? x y))
      (and (map? x) (map? y)
           (let [same?  (fn [xs ys]
                          (and (== (count xs) (count ys))
                               (every? true? (map #(zero? (cmp %1 %2)) xs ys))))
                 [rx px] (changed-elements x)
                 [ry py] (changed-elements y)]
             (and (same? rx ry) (same? px py))))))

(defn prune
  "Drop from each frontier the entries the other side holds at the same address with
   the same buffered changes: identical subtrees, which cannot contain a
   difference. Pure, no IO."
  [cmp fa fb]
  (let [by-addr (fn [f] (into {} (keep (fn [[_ _ _ addr changes]]
                                         (when (some? addr) [addr changes])))
                              f))
        in-a    (by-addr fa)
        shared  (into #{} (keep (fn [[addr changes]]
                                  (when (same-changes? cmp (get in-a addr) changes) addr)))
                      (by-addr fb))
        keep-changed (fn [f] (into [] (remove (fn [[_ _ _ addr]] (contains? shared addr))) f))]
    [(keep-changed fa) (keep-changed fb)]))

;; ---- diff -------------------------------------------------------------------
;; Mirrors the JVM frontier walk in persistent_sorted_set.clj: same pruning rule,
;; same candidate differencing, so a diff computed here agrees with one computed
;; there on the same pair of trees.
;;
;; A frontier entry names a node WITHOUT loading it:
;;
;;     [node parent idx addr changes]
;;
;; `node` is nil until materialized, `addr` is the stored address (nil for a node
;; never stored), and `changes` is what the parent holds for the node on top of
;; what is stored at `addr`, see `buffered-changes`.
;;
;; Each round intersects the two frontiers' addresses, drops what both sides
;; hold, and loads only the remainder. The addresses come from the parents, which
;; are already loaded, so pruning itself costs no IO. That shape matters more
;; here than on the JVM: every load is an async round trip, so the count of them
;; is what the caller feels, and it is bounded by the CHANGE rather than by the
;; tree — measured on the JVM at 3-4 node reads for a two-element delta whether
;; the set holds a thousand elements or a hundred thousand.

(defn- diff-sorted
  "Elements of `xs` absent from `ys`. Both ascending under `cmp`; O(n+m), no IO."
  [cmp xs ys]
  (loop [xs (seq xs) ys (seq ys) out (transient [])]
    (cond
      (nil? xs) (persistent! out)
      (nil? ys) (persistent! (reduce conj! out xs))
      :else     (let [c (cmp (first xs) (first ys))]
                  (cond
                    (neg? c) (recur (next xs) ys (conj! out (first xs)))
                    (pos? c) (recur xs (next ys) out)
                    :else    (recur (next xs) (next ys) out))))))

(defn- diff-descend
  "One level down. At level 0 the entries are leaves and contribute their keys to
   `cand`; above it they contribute their children to the next frontier.

   Loads are sequential rather than overlapped: a frontier holds only the nodes
   that actually changed, so there is little to overlap, and issuing a whole
   frontier at once would make fan-out unbounded on a large delta."
  [storage refs level cand {:keys [sync?] :or {sync? true} :as opts}]
  (async+sync sync?
              (async
               (let [n (count refs)]
                 (loop [i 0 nodes []]
                   (if (< i n)
                     (let [[node parent idx :as ref] (nth refs i)]
                       (if (some? node)
                         (recur (inc i) (conj nodes ref))
                         (recur (inc i)
                                (conj nodes (assoc ref 0 (await (branch/child parent storage idx opts)))))))
                     (if (zero? level)
                       [[] (reduce (fn [c [nd]] (reduce conj c (.-keys nd))) cand nodes)]
                       [(child-refs nodes) cand])))))))

(defn diff
  "Keys added and removed between two sets that SHARE STRUCTURE. See the JVM
   `org.replikativ.persistent-sorted-set/diff` for the full contract; this is the
   same algorithm with the loads awaited.

   Returns `{:added [...] :removed [...]}`, or a continuation yielding it when
   `{:sync? false}`."
  [root-of a b storage {:keys [sync?] :or {sync? true} :as opts}]
  (async+sync sync?
              (async
               (let [addr-a (.-address a)
                     addr-b (.-address b)]
                 (if (and (some? addr-a) (= addr-a addr-b))
                   {:added [] :removed []}          ; same root: zero reads
                   (let [cmp    (.-comparator b)
                         ;; roots go through root-of, which stamps the projection
                         ;; comparator that diff-buf needs on descent
                         root-a (await (root-of a opts))
                         root-b (await (root-of b opts))]
                     (loop [fa [[root-a nil nil addr-a :none]] la (node/level root-a)
                            fb [[root-b nil nil addr-b :none]] lb (node/level root-b)
                            ca [] cb []]
                       (let [la (if (seq fa) la -1)
                             lb (if (seq fb) lb -1)]
                         (if (and (neg? la) (neg? lb))
                           {:added (diff-sorted cmp cb ca) :removed (diff-sorted cmp ca cb)}
                           ;; addresses only mean the same thing at the same level,
                           ;; and a shared node keeps its level, so pruning across
                           ;; unequal levels would find nothing. Walk the deeper
                           ;; side down until they meet.
                           (let [[fa fb]   (if (== la lb) (prune cmp fa fb) [fa fb])
                                 la        (if (seq fa) la -1)
                                 lb        (if (seq fb) lb -1)
                                 down-a?   (and (>= la 0) (>= la lb))
                                 down-b?   (and (>= lb 0) (>= lb la))
                                 [fa' ca'] (if down-a?
                                             (await (diff-descend storage fa la ca opts))
                                             [fa ca])
                                 [fb' cb'] (if down-b?
                                             (await (diff-descend storage fb lb cb opts))
                                             [fb cb])]
                             (recur fa' (if down-a? (dec la) la)
                                    fb' (if down-b? (dec lb) lb)
                                    ca' cb')))))))))))

(defn- walk-delta-descend
  "Materialize one frontier and return its children without retaining keys.
   `on-address` is nil on the old side and observational on the new side."
  [storage refs level on-address {:keys [sync?] :or {sync? true} :as opts}]
  (async+sync sync?
              (async
               (let [n (count refs)
                     nodes
                     (loop [i 0 nodes []]
                       (if (< i n)
                         (let [[nd parent idx :as ref] (nth refs i)]
                           (if (some? nd)
                             (recur (inc i) (conj nodes ref))
                             (recur (inc i)
                                    (conj nodes
                                          (assoc ref 0
                                                 (await (branch/child parent storage idx opts)))))))
                         nodes))]
                 (when on-address
                   (doseq [[_ _ _ address] nodes]
                     (when (some? address)
                       (on-address address))))
                 (if (zero? level) [] (child-refs nodes))))))

(defn walk-delta
  "Restore and visit the stored nodes in `b` that cannot be pruned as subtrees
   shared with `a`.

   Uses the same paired-frontier and diff-buffer-aware pruning rules as `diff`,
   but does not retain or compare elements. `on-address` observes successfully
   materialized new-side addresses; its return value is ignored so callback return
   values cannot accidentally prune an incomplete hydration. Old-side restores
   are not reported.

   Returns nil when synchronous, or a continuation yielding nil under
   `{:sync? false}`."
  [root-of a b storage on-address {:keys [sync?] :or {sync? true} :as opts}]
  (async+sync sync?
              (async
               (let [addr-a (.-address a)
                     addr-b (.-address b)]
                 (when-not (and (some? addr-a) (= addr-a addr-b))
                   (let [cmp    (.-comparator b)
                         root-a (await (root-of a opts))
                         root-b (await (root-of b opts))]
                     (loop [fa [[root-a nil nil addr-a :none]] la (node/level root-a)
                            fb [[root-b nil nil addr-b :none]] lb (node/level root-b)]
                       (let [la (if (seq fa) la -1)
                             lb (if (seq fb) lb -1)]
                         (when-not (and (neg? la) (neg? lb))
                           (let [[fa fb] (if (== la lb) (prune cmp fa fb) [fa fb])
                                 la      (if (seq fa) la -1)
                                 lb      (if (seq fb) lb -1)
                                 down-a? (and (>= la 0) (>= la lb))
                                 down-b? (and (>= lb 0) (>= lb la))
                                 fa'     (if down-a?
                                           (await (walk-delta-descend storage fa la nil opts))
                                           fa)
                                 fb'     (if down-b?
                                           (await (walk-delta-descend storage fb lb on-address opts))
                                           fb)]
                             (recur fa' (if down-a? (dec la) la)
                                    fb' (if down-b? (dec lb) lb))))))))))))
