(ns org.replikativ.persistent-sorted-set.impl.nodes
  "Format-AGNOSTIC core of PSS node/root serialization.

   Every wire format PSS supports — Fressian, boring (CBOR), transit — encodes
   exactly the same thing: a node projected to a plain Clojure map, and a root
   projected to a plain Clojure map. Only the tag plumbing differs. This
   namespace owns the projections and the reconstruction; the format modules
   own nothing but `write this map under this tag`.

   That split is deliberate. `fressian.cljc` set out to be \"one place that
   fixes the JVM/cljs drift\"; three copies of the same settings/slots logic
   would reintroduce exactly the drift it was written to prevent, and a codec
   that drifts between formats loses data silently. So this is the one place,
   and adding a fourth format must not add a fourth copy.

   WHAT TRAVELS vs WHAT IS RESOLVED (unchanged from the Fressian contract):

     SERIALIZED (in the blob):  keys / addresses / level / subtree-count /
                                measure-VALUE / slots, the node's own
                                `:branching-factor` + `:diff-buf-size`,
                                (non-SOFT) `:ref-type`, and the `:salt` a storage
                                gave the node.
     RESOLVED AT READ (runtime): the IStorage (live), the comparator (fn), the
                                measure-OPS (fn), the leaf-processor (fn).

   A node is therefore SELF-DESCRIBING: its `Settings` are reconstructed per
   node from the blob plus the consumer's measure-ops. See `fressian.cljc`'s
   docstring for the full rationale — it is the reference explanation and is
   not repeated here."
  #?(:cljs (:require-macros [org.replikativ.persistent-sorted-set.impl.tree-macros :refer [if-java-tree]]))
  (:require [org.replikativ.persistent-sorted-set.impl.boundary :as bnd]
            #?(:clj [org.replikativ.persistent-sorted-set.impl.tree-macros :refer [if-java-tree]])
            #?@(:jolt [[org.replikativ.persistent-sorted-set :as pss]
                       [org.replikativ.persistent-sorted-set.impl.node :as node]
                       [org.replikativ.persistent-sorted-set.leaf :as leaf]
                       [org.replikativ.persistent-sorted-set.branch :as branch]]
                :cljs [[org.replikativ.persistent-sorted-set.impl.node :as node]
                       [org.replikativ.persistent-sorted-set.leaf :as leaf :refer [Leaf]]
                       [org.replikativ.persistent-sorted-set.branch :refer [Branch] :as branch]
                       [org.replikativ.persistent-sorted-set.btset :refer [BTSet]]]))
  #?@(:jolt [] :clj [(:import [org.replikativ.persistent_sorted_set ANode Leaf Branch Settings Slot
                               IMeasure IBoundary RefType PersistentSortedSet]
                              [java.util List])]))

;; Tag NAMES, shared across formats. Fressian and transit use them literally;
;; boring uses them as tag-27 type names. Keeping one set of names means a
;; consumer's mental model does not change with the format.
(def ^:const leaf-tag "pss/leaf")
(def ^:const branch-tag "pss/branch")
(def ^:const set-tag "pss/set")

(def leaf-type #?(:jolt org.replikativ.persistent_sorted_set.leaf.Leaf :default Leaf))
(def branch-type #?(:jolt org.replikativ.persistent_sorted_set.branch.Branch :default Branch))
(def root-type #?(:jolt org.replikativ.persistent_sorted_set.BTSet :cljs BTSet :clj PersistentSortedSet))

;; ---------------------------------------------------------------------------
;; Settings (de)construction. A Settings splits into DATA and FUNCTIONS:
;;   DATA (serialized):    branching-factor, diff-buf-size, ref-type (an enum).
;;   FUNCTIONS (never):    measure-ops (IMeasure), leaf-processor, comparator.
;; ---------------------------------------------------------------------------

#?(:jolt nil :clj (defn ref-type->kw [^RefType rt] (when rt (keyword (.toLowerCase (.name rt))))))
#?(:jolt nil :clj (defn kw->ref-type ^RefType [kw]
                    (case kw :strong RefType/STRONG :soft RefType/SOFT :weak RefType/WEAK nil)))

(if-java-tree
 (defn settings-for ^Settings [bf dbs ^IMeasure measure ref-type bdesc]
     ;; ref-type nil ⇒ Settings normalizes to SOFT. `measure` is the IMeasure OPS the consumer
     ;; supplied (never serialized); leaf-processor stays nil — it's the operating root's, threaded.
     ;; bdesc (a serialized boundary descriptor, nil for count) is resolved INTERNALLY.
   (let [s (Settings. (int bf) (kw->ref-type ref-type) measure nil (int dbs))]
     (if bdesc (.withBoundary s ^IBoundary (bnd/resolve-boundary bdesc)) s)))

 (defn settings-for [bf dbs measure ref-type bdesc]
     ;; cljs has no soft/weak refs, so ref-type is inert here — but CARRY it so it round-trips
     ;; losslessly through a cljs relay (deserialize → re-serialize) back to a JVM reader.
   (cond-> {:branching-factor bf :diff-buf-size dbs :measure measure}
     ref-type (assoc :ref-type ref-type)
     bdesc    (assoc :boundary (bnd/resolve-boundary bdesc)))))

(defn node-config
  "A node's SERIALIZABLE settings — branching-factor + diff-buf-size + (non-default) ref-type. These
   ride in the blob (self-describing) but NOT in `node->map` (the content hash), so addresses are
   unchanged. ref-type is omitted when SOFT (the default), so common-case blobs are byte-unchanged."
  [node]
  (if-java-tree
   (let [^Settings s (.-_settings ^ANode node)
         rt (.refType s)
         bdesc (.descriptor (.boundary s))]   ; nil for count, {:type :mst :lzpl n} for MST
     (cond-> {:branching-factor (.branchingFactor s) :diff-buf-size (.diffBufSize s)}
       (and rt (not= rt RefType/SOFT)) (assoc :ref-type (ref-type->kw rt))
       bdesc (assoc :boundary bdesc)))
   (let [s (.-settings node)
         bdesc (when-let [bd (:boundary s)] (bnd/-descriptor bd))]
             ;; `(or … 0)`: the cljs settings map simply lacks the key when no diff-buf was
             ;; configured, so this emitted nil where the JVM -- whose Settings.diffBufSize is
             ;; an int -- emits 0. Same logical node, two different blobs, and a decode+encode
             ;; on cljs was not idempotent (nil in, 0 back out, because the reader defaults it).
     (cond-> {:branching-factor (:branching-factor s) :diff-buf-size (or (:diff-buf-size s) 0)}
       (:ref-type s) (assoc :ref-type (:ref-type s))
       bdesc (assoc :boundary bdesc)))))

;; ---------------------------------------------------------------------------
;; node->map — the CONTENT projection (for content-addressing). Branching-factor/diff-buf are
;; deliberately absent here (config, not content); `node->blob` appends them.
;; ---------------------------------------------------------------------------

(defn node->map
  "Project a PSS node to the map that gets STORED. Leaf → {:keys … (:measure)}; Branch →
   {:level :keys :addresses :subtree-count (:measure) (:child-measures) (:slots)}.
   `:child-measures` is a vector with the measure of each child, parallel to `:keys`; a
   reader that drops it gets a correct tree whose branches read their children to rebuild it. Comparator/storage/settings-free;
   element values stay raw. `node->blob` appends :branching-factor/:diff-buf-size/:ref-type so a
   read self-describes.

   DO NOT HASH THIS MAP FOR A CONTENT ADDRESS — use `node->identity` instead.

   An earlier version of this docstring said \"for content-addressing (hash this map)\", and that
   is wrong: two of these keys are CACHES, not content, so the same logical node projects
   differently depending on what happened to it earlier.

     :measure        null until something forces it, and `forceComputeMeasure` ASSIGNS — so a
                     read-only aggregate query changes what the node later serializes as. Two
                     structurally identical leaves, one warm and one cold, produce
                     {:keys [...] :measure ...} and {:keys [...]}.
     :subtree-count  written raw from `Branch.subtreeCount()`, which is -1 (\"unknown\") whenever
                     a child's count was unavailable. Measured: 2 of the branches on a second
                     commit over 200 elements at bf 8 wrote -1. Read-back normalises it, so it
                     is not corruption — but it is an address change.

   Hashing this map therefore gives an address that is not a function of the node's content:
   measured, the same set under the same operation produced 0 of 4 addresses in common between
   two stores that differed only in which caches happened to be populated. Dedup and cross-peer
   sharing are lost exactly where they are wanted.

   Both real consumers already avoid this, independently, which is the strongest evidence the
   old advice was the bug: datahike leaves the measures out of what it hashes, stratum hashes
   the address vector and the leaf's chunk keys. `node->identity` is that subset, named."
  [node]
  (if-java-tree
     ;; `vec` the keys/addresses: the raw trimmed Java List isn't hash-coercible (hasch) and differs
     ;; from the cljs vector form — a Clojure vector is both, and every format reads either back as a vector.
   (if (instance? Branch node)
     (let [^Branch b node
           slots (.slotsForStorage b)]
       (cond-> {:level         (.level b)
                :keys          (vec (.keys b))
                :addresses     (vec (.addresses b))
                :subtree-count (.subtreeCount b)}
         (some? (.-_measure b)) (assoc :measure (.-_measure b))
         (some? (.-_childMeasures b)) (assoc :child-measures (vec (.-_childMeasures b)))
         slots                  (assoc :slots slots)))
     (cond-> {:keys (vec (.keys ^ANode node))}
       (some? (.-_measure ^ANode node)) (assoc :measure (.-_measure ^ANode node))))

   (if (instance? branch-type node)
     (let [slots (branch/slots-for-storage node)]
       (cond-> {:level         (node/level node)
                :keys          (vec (.-keys node))
                :addresses     (vec (.-addresses node))
                :subtree-count (.-subtree-count node)}
         (some? (.-_measure node)) (assoc :measure (.-_measure node))
         (some? (.-_childMeasures node)) (assoc :child-measures (vec (.-_childMeasures node)))
         slots                     (assoc :slots slots)))
     (cond-> {:keys (vec (.-keys node))}
       (some? (.-_measure node)) (assoc :measure (.-_measure node))))))

(defn- nested-slot-map?
  "Is this `:diff` a NESTED slot map (index -> entry) rather than a leaf diff?

   `Branch.assembleNested` writes `{idx {:count _ :measure _ :diff _ :max-key _}}` for a
   branch child, where the inner `:diff` is either another such map or — at level 1 — a
   leaf diff in the comparator-agnostic storage form `{:absent [...] :present [...]}`.
   The two are told apart by their VALUES: a nested entry is a map carrying `:max-key`,
   which a leaf diff's `[el ...]` vectors never are."
  [d]
  (and (map? d)
       (seq d)
       (every? (fn [[_ v]] (and (map? v) (contains? v :max-key))) d)))

(defn- strip-slot-caches
  "Drop the null-until-forced caches from a slot entry AT EVERY DEPTH.

   Stripping only the top level re-admitted them one level down: for a branch at level >= 2,
   `assembleNested` writes `:count` and `:measure` per GRANDCHILD inside `slot.diff`, and
   `:diff` is deliberately kept because a buffered diff is content. So `slot.measure` —
   `child.measure()`, precisely the cache this projection exists to exclude — sat inside the
   identity from depth 2 down.

   Measured on two cold restores off the SAME disk, differing only in whether a READ-ONLY
   `set/measure` ran before an otherwise identical `conj` and `store`:

       n=200  root level 2   keys equal, addresses equal, slots DIFFER
                             nested :measure  cold [false]       warm [true]
                             identity equal? false   hash equal? false
       n=600  root level 3   nested :measure  cold [false false]  warm [true true]
       n=40   root level 1   identity equal? true    (the case the old test pinned)

   So a node's content address depended on warmth, which is the same defect already fixed
   once at the top level. `test/node_identity.cljc` asserted \"At level 2 the slot is a
   branch marker with no measure and nothing here can vary\" — that claim was false, and its
   companion test only inspected top-level entry KEYS, so neither could see it."
  [entry]
  (let [e (select-keys entry [:diff :max-key])
        d (:diff e)]
    (if (nested-slot-map? d)
      (assoc e :diff (reduce-kv (fn [acc k v] (assoc acc k (strip-slot-caches v)))
                                (empty d) d))
      e)))

(defn node->identity
  "The CONTENT of a node, for a content address: hash THIS, not `node->map`.

   Leaf → {:keys …}; Branch → {:level :keys :addresses (:slots)}.

   Deliberately excludes `:measure` and `:subtree-count`: both are caches that can be present or
   absent for the same logical node (see `node->map`), and both are recomputable — a leaf's
   measure from its own keys, a branch's count from its children. Including them makes the
   address depend on warmth rather than on content.

   Deliberately INCLUDES `:slots`. Buffered diffs are content, not cache: a buffered child is
   stored as `anchor + diff`, so two trees can share every child address and differ only in
   their diffs. A hash that omits slots collides on logically different trees, and a tampered
   diff would be invisible to a merkle audit. (datahike folds slots in for exactly this reason;
   stratum does not, which is safe only while it leaves diff-buf off.)

   Deliberately excludes :branching-factor/:diff-buf-size/:ref-type — configuration, not content
   — which `node->blob` carries separately so a read self-describes."
  [node]
  (let [m (select-keys (node->map node) [:level :keys :addresses :slots])]
    (cond-> m
      (:slots m)
      ;; STRIP the per-slot caches. `slotsForStorage` writes `:count` and `:measure` into
      ;; every slot entry, and that `:measure` is `child.measure()` captured at deposit time
      ;; — exactly the null-until-forced cache this projection excludes at the top level. An
      ;; earlier version kept the slot map whole and so re-admitted them one level down:
      ;; measured, two sets with identical content and identical operations, differing only
      ;; in whether a READ-ONLY `set/measure` query ran first, gave
      ;;     cold slot measures [[0 nil]]
      ;;     warm slot measures [[0 NumericStats{count=13, sum=665.0, ...}]]
      ;; and hashed to 1979634333 vs 1940705680.
      ;;
      ;; `:diff` and `:max-key` STAY — the buffered diff is content (a buffered child is
      ;; stored as anchor + diff, so omitting it collides logically different trees) and the
      ;; separator is what the diff is keyed against.
      (update :slots
              (fn [slots]
                (reduce-kv (fn [acc k entry]
                             (assoc acc k (strip-slot-caches entry)))
                           (empty slots) slots))))))

(defn salt
  "The value the storage keeps with this stored node, or nil. See `with-salt`."
  [node]
  #?(:jolt nil
     :default (if-java-tree (.-_salt ^ANode node) (.-_salt node))))

(defn with-salt
  "`node` carrying `salt`, as a new node that shares the content.

   For a storage whose addresses are a hash of the node together with a random value: it
   makes the value in `store`, keeps this node instead of the one it was given, and finds
   the value again on a restored node. `salt` travels in the blob, so the codec in use has to
   be able to write it. It is not content: neither `node->map` nor `node->identity` has it,
   and a node made from this one by `conj` or `disj` does not either.

   A copy, because the node `store` is given can be reachable from two versions of a set, each
   of which stores it. It shares the arrays of the original, so of a transient's node it is
   as short-lived as that: like any stored node, it stands once no transient edits it.

   Not on Jolt."
  [node salt]
  #?(:jolt (throw (ex-info "Node salts are not supported on Jolt." {:type ::salt-unsupported}))
     :default
     (if-java-tree
      (.withSalt ^ANode node salt)
      (let [copy (js/Object.assign (js/Object.create (js/Object.getPrototypeOf node)) node)]
        (set! (.-_salt copy) salt)
        copy))))

(defn node->blob
  "What every format actually writes for a node: the content projection PLUS the node's own
   branching-factor/diff-buf-size/ref-type, so a read self-describes, and its `salt` if it has
   one."
  [node]
  (let [s (salt node)]
    (cond-> (merge (node->map node) (node-config node))
      (some? s) (assoc :salt s))))

(defn- restore-salt [node blob]
  (if (some? (:salt blob)) (with-salt node (:salt blob)) node))

(defn branch?
  "Does this node serialize as a branch? Format modules need this to pick a tag."
  [node]
  (instance? branch-type node))

;; ---------------------------------------------------------------------------
;; Reconstruction: blob → Leaf / Branch / root.
;; ---------------------------------------------------------------------------

(if-java-tree
 (defn- attach-slots!
   "Rebuild a restored Branch's slots from the stored {idx -> entry} map.
      anchor = addresses[idx] (re-derived, not stored — matches the reference codec).
      Installed via Branch.installSlots — ONE volatile publish of the {slots, entries}
      snapshot (entries BUF_LAZY: derived from the slots on first read)."
   [^Branch b ^List addresses slots]
   (let [arr (object-array (alength (.-_keys b)))]
     (doseq [[idx entry] slots]
       (aset arr (int idx)
             (Slot. (:diff entry) (long (:count entry)) (:measure entry)
                    (nth addresses (int idx)))))
     (.installSlots b arr Branch/BUF_LAZY)))

 (defn- attach-slots!
   [node addresses slots]
   (let [arr (#?(:jolt object-array :default make-array) (count addresses))
         av  (vec addresses)]
     (doseq [[idx entry] slots]
       (aset arr (int idx) {:diff    (:diff entry)
                            :count   (:count entry)
                            :measure (:measure entry)
                            :anchor  (nth av (int idx))}))
       ;; via install-slots!, not a direct field write: it carries the incoherent-budget
       ;; refusal (slots handed to a node whose settings say buffering is off), which the
       ;; JVM has always had at Branch.installSlots and cljs silently accepted.
     (branch/install-slots! node arr))))

(defn reader-context
  "Bundle the read-side knobs once, so each format module builds it in one call and the
   per-node functions stay pure of option parsing.

   `:measure-ops` is the node-level IMeasure (nil for most consumers); `:default-bf` is the
   fallback branching-factor for pre-bf blobs; `:ref-type` overrides the blob's serialized
   ref-type. `:resolve-storage`/`:resolve-cmp`/`:resolve-measure` are the root's three
   non-serializable bits, each `(fn [meta] -> thing)`.

   `mk-settings` is memoized: nodes in one store share a handful of distinct settings, so this
   turns a per-node Settings allocation into a map lookup."
  [{:keys [measure-ops default-bf ref-type resolve-storage resolve-cmp resolve-measure]}]
  (let [default-bf (or default-bf 0)]
    {:measure-ops     measure-ops
     :default-bf      default-bf
     :ref-type        ref-type
     :resolve-storage (or resolve-storage (constantly nil))
     :resolve-cmp     (or resolve-cmp (constantly nil))
     :resolve-measure (or resolve-measure (constantly nil))
     :mk-settings     (memoize (fn [bf dbs rt bdesc]
                                 (settings-for bf dbs measure-ops rt bdesc)))}))

(defn- blob-settings
  [{:keys [mk-settings default-bf ref-type]} blob]
  (mk-settings (or (:branching-factor blob) default-bf)
               (or (:diff-buf-size blob) 0)
               (or ref-type (:ref-type blob))
               (:boundary blob)))

(defn blob->leaf
  "Reconstruct a Leaf from its blob. `ctx` comes from `reader-context`."
  [ctx blob]
  (let [{:keys [keys measure]} blob
        settings (blob-settings ctx blob)]
    (-> (if-java-tree (let [l (Leaf. ^List keys ^Settings settings)]
                        (when (some? measure) (set! (.-_measure ^ANode l) measure))
                        l)
                      (leaf/->Leaf (to-array keys) settings measure))
        (restore-salt blob))))

(defn blob->branch
  "Reconstruct a Branch from its blob, re-attaching diff-buf slots. `ctx` from `reader-context`."
  [ctx blob]
  (let [{:keys [level keys addresses subtree-count measure child-measures slots]} blob
        settings (blob-settings ctx blob)]
    (-> (if-java-tree (let [b (Branch. (int level) ^List keys ^List addresses ^Settings settings)]
                        (set! (.-_subtreeCount b) (long (or subtree-count -1)))
                        (when (some? measure) (set! (.-_measure ^ANode b) measure))
              ;; Only an array that fits: one of another length is not this node's.
                        (when (and (some? child-measures) (= (count child-measures) (count keys)))
                          (set! (.-_childMeasures b) (object-array child-measures)))
                        (when slots (attach-slots! b addresses slots))
                        b)
                      (let [node (branch/from-map {:level         level
                                                   :keys          (to-array keys)
                                                   :addresses     (to-array addresses)
                                                   :subtree-count subtree-count
                                                   :measure       measure
                                                   :child-measures child-measures
                                                   :settings      settings})]
                        (when slots (attach-slots! node addresses slots))
                        node))
        (restore-salt blob))))

;; ---------------------------------------------------------------------------
;; Root projection.
;; ---------------------------------------------------------------------------

(defn root->blob
  "Project a flushed PSS root to `{:meta :address :count :branching-factor :diff-buf-size
   (:ref-type) (:boundary)}`. Throws if the root has not been flushed — an unflushed root has
   no address, so serializing it would silently produce an unreadable blob.

   `:count` is the set's CACHED count and may be -1 (unknown): a restore+mutate invalidates
   ancestor subtree counts, and recomputing here would need the set's storage to materialize lazy
   children — but serialization must work on a storage-DETACHED root. The read ctor treats -1 as
   compute-lazily-on-demand, so the count comes back right on the reader."
  [pset]
  (if-java-tree
   (do
     (when (nil? (.-_address ^PersistentSortedSet pset))
       (throw (ex-info "PSS root must be flushed before serialization" {:type :must-be-flushed})))
     (let [^Settings s (.-_settings ^PersistentSortedSet pset)
           rt (.refType s)
           bdesc (.descriptor (.boundary s))]
       (cond-> {:meta             (meta pset)
                :address          (.-_address ^PersistentSortedSet pset)
                :count            (.-_count ^PersistentSortedSet pset)
                :branching-factor (.branchingFactor s)
                :diff-buf-size    (.diffBufSize s)}
         (and rt (not= rt RefType/SOFT)) (assoc :ref-type (ref-type->kw rt))
         bdesc (assoc :boundary bdesc))))

   (do
     (when (nil? (.-address pset))
       (throw (ex-info "PSS root must be flushed before serialization" {:type :must-be-flushed})))
     (let [s (.-settings pset)
           bdesc (when-let [bd (:boundary s)] (bnd/-descriptor bd))]
       (cond-> {:meta             (meta pset)
                :address          (.-address pset)
                :count            (.-cnt pset)
                :branching-factor (:branching-factor s)
                  ;; `(or … 0)` for the same reason as in `node-config` — match the JVM,
                  ;; which writes an int here, so a root relayed through a cljs peer keeps
                  ;; the bytes it arrived with.
                :diff-buf-size    (or (:diff-buf-size s) 0)}
         (:ref-type s) (assoc :ref-type (:ref-type s))
         bdesc (assoc :boundary bdesc))))))

(defn blob->root
  "Reconstruct a lazy PSS root, resolving storage/comparator/measure per read from the root's
   `:meta` via the `ctx` resolvers. `ctx` from `reader-context`."
  [{:keys [resolve-storage resolve-cmp resolve-measure default-bf ref-type]} blob]
  (let [{:keys [meta address count branching-factor diff-buf-size]} blob
        settings (settings-for (or branching-factor default-bf)
                               (or diff-buf-size 0)
                               (resolve-measure meta)
                               (or ref-type (:ref-type blob))
                               (:boundary blob))]
    #?(:jolt (pss/->BTSet nil (or (resolve-cmp meta) compare) settings meta (resolve-storage meta) address count)
       :clj (PersistentSortedSet. meta (resolve-cmp meta) address (resolve-storage meta)
                                  nil (int count) settings 0)
       ;; BTSet deftype: [root cnt comparator meta _hash storage address settings]
       :cljs (BTSet. nil count (resolve-cmp meta) meta nil (resolve-storage meta) address settings))))

;; ---------------------------------------------------------------------------
;; The three runtime registries — the non-serializable bits, keyed by an id a root stamps in its
;; meta. A LEXICAL (one-store) serializer can ignore these and close over its own context; a
;; shared/WIRE serializer resolves by these via the `registry-*-resolver` helpers.
;;
;; Namespaced under `pss/` (matching the tags) so the codec never squats a BARE keyword in the
;; consumer's root-metadata namespace — these keys are library-owned.
;; ---------------------------------------------------------------------------

(def ^:const storage-id-key    :pss/storage-id)
(def ^:const comparator-id-key :pss/comparator-id)
(def ^:const measure-id-key    :pss/measure-id)

(defonce ^{:doc "storage-id → IStorage (live; per-connect lifecycle)."}      storage-registry    (atom {}))
(defonce ^{:doc "comparator-id → Comparator (static fn; ns-load)."}          comparator-registry (atom {}))
(defonce ^{:doc "measure-id → IMeasure (static fn; ns-load, usually empty)."} measure-registry   (atom {}))

(defn register-storage!      [id storage] (swap! storage-registry assoc id storage) storage)
(defn unregister-storage!    [id] (swap! storage-registry dissoc id) nil)
(defn registered-storage     [id] (get @storage-registry id))
(defn register-comparator!   [id cmp] (swap! comparator-registry assoc id cmp) cmp)
(defn unregister-comparator! [id] (swap! comparator-registry dissoc id) nil)
(defn registered-comparator  [id] (get @comparator-registry id))
(defn register-measure!      [id m] (swap! measure-registry assoc id m) m)
(defn unregister-measure!    [id] (swap! measure-registry dissoc id) nil)
(defn registered-measure     [id] (get @measure-registry id))

(defn- resolve-or-throw
  "Look `id-key` up in `registry`, distinguishing the two nil cases.

   NO id in the root's meta means the writer deliberately had none — a lexically-scoped
   serializer, or a root with no storage — so nil is the answer.

   An id that IS present but unregistered is a MISCONFIGURATION, and returning nil for it
   used to defer the failure: `blob->root` accepted the nil, decode reported success, and the
   first traversal called a method on nil somewhere inside the tree walk. The result was an
   opaque NullPointerException at a point arbitrarily far from the cause, in a lazy structure
   where the cause (a store not registered, or unregistered early) is invisible. Failing here
   names the id and the registry."
  [registry meta id-key what]
  (if-let [id (get meta id-key)]
    (or (get @registry id)
        (throw (ex-info (str "PSS: no " what " registered for " id-key " " (pr-str id)
                             " — register it before deserializing this root")
                        {:type ::unregistered :id id :id-key id-key
                         :registered (vec (keys @registry))})))
    nil))

(defn registry-storage-resolver "Wire resolver: storage by (:pss/storage-id meta). Throws on an id that is present but unregistered."
  [] (fn [meta] (resolve-or-throw storage-registry meta storage-id-key "storage")))
(defn registry-cmp-resolver     "Wire resolver: comparator by (:pss/comparator-id meta). Throws on an id that is present but unregistered."
  [] (fn [meta] (resolve-or-throw comparator-registry meta comparator-id-key "comparator")))
(defn registry-measure-resolver "Wire resolver: measure-ops by (:pss/measure-id meta). Throws on an id that is present but unregistered."
  [] (fn [meta] (resolve-or-throw measure-registry meta measure-id-key "measure")))
