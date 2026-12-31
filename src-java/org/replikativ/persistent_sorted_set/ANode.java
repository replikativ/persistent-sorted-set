package org.replikativ.persistent_sorted_set;

import java.util.*;
import java.util.function.*;
import clojure.lang.*;

@SuppressWarnings("unchecked")
public abstract class ANode<Key, Address> {
  // >= 0
  public int _len;

  // NotNull
  // Only valid [0 ... _len-1]
  public final Key[] _keys;

  public final Settings _settings;

  // Optional measure for the subtree rooted at this node.
  // Null if measure is not configured in settings.
  public Object _measure;

  // A value the storage keeps with a STORED node, in its blob; null for every other node.
  // For a storage whose addresses are a hash of the node together with a random value.
  // The tree never reads it. A node made from this one by an operation does not have it,
  // see `withSalt`.
  public Object _salt;

  public ANode(int len, Key[] keys, Settings settings) {
    assert keys.length >= len;

    _len   = len;
    _keys  = keys;
    _settings  = settings;
    _measure = null;
  }

  public ANode(int len, Key[] keys, Object measure, Settings settings) {
    assert keys.length >= len;

    _len   = len;
    _keys  = keys;
    _settings  = settings;
    _measure = measure;
  }

  /**
   * Get the measure for this node. May be null if measure not configured.
   */
  public Object measure() {
    return _measure;
  }

  /**
   * Try to compute measure from this node's keys (for Leaf) or children's measures (for Branch).
   * Returns null if measure not configured in settings OR if any child has unavailable measure.
   * Used during operations (add/remove/replace) to avoid O(n) traversals.
   */
  public abstract Object tryComputeMeasure(IStorage storage);

  /**
   * Force compute measure from this node, recursively descending into children if needed.
   * Returns null if measure not configured in settings.
   * Used for explicit user queries where O(n) traversal is acceptable.
   */
  public abstract Object forceComputeMeasure(IStorage storage);

  /**
   * This node carrying `salt`, as a NEW node that shares the content. For `IStorage.store`:
   * the node it is given can be reachable from two versions of a set, each of which stores
   * it, so the value must not be written into the node itself.
   */
  public abstract ANode<Key, Address> withSalt(Object salt);

  public int len() {
    return _len;
  }

  public Key minKey() {
    return _keys[0];
  }

  public Key maxKey() {
    return _keys[_len - 1];
  }

  public List<Key> keys() {
    if (_keys.length == _len) {
      return Arrays.asList(_keys);
    } else {
      return Arrays.asList(Arrays.copyOfRange(_keys, 0, _len));
    }
  }

  public boolean editable() {
    return _settings.editable();
  }

  public int search(Key key, Comparator<Key> cmp) {
    return Arrays.binarySearch(_keys, 0, _len, key, cmp);

    // int low = 0, high = _len;
    // while (high - low > 16) {
    //   int mid = (high + low) >>> 1;
    //   int d = cmp.compare(_keys[mid], key);
    //   if (d == 0) return mid;
    //   else if (d > 0) high = mid;
    //   else low = mid;
    // }

    // // linear search
    // for (int i = low; i < high; ++i) {
    //   int d = cmp.compare(_keys[i], key);
    //   if (d == 0) return i;
    //   else if (d > 0) return -i - 1; // i
    // }

    // return -high - 1; // high
  }

  /** D1: `search`'s contract (>=0 found / -(ins+1) absent) but LEFTMOST among cmp-equal. */
  public int searchFirstEq(Key key, Comparator<Key> cmp) {
    int idx = searchFirst(key, cmp);
    if (idx < _len && 0 == cmp.compare(_keys[idx], key)) return idx;
    return -idx - 1;
  }

  public int searchFirst(Key key, Comparator<Key> cmp) {
    int low = 0, high = _len;
    while (low < high) {
      int mid = (high + low) >>> 1;
      int d = cmp.compare(_keys[mid], key);
      if (d < 0)
        low = mid + 1;
      else
        high = mid;
    }
    return low;
  }

  /**
   * Like searchFirst but starts from a known lower bound.
   * For forward cursors where we know the target is at or after startIdx.
   * Uses linear scan for small distances (<=8), binary search otherwise.
   */
  public int searchFirstFrom(Key key, Comparator<Key> cmp, int startIdx) {
    int remaining = _len - startIdx;
    if (remaining <= 0) return _len;
    // Linear scan for small distances — avoids binary search overhead
    if (remaining <= 8) {
      for (int i = startIdx; i < _len; i++) {
        if (cmp.compare(_keys[i], key) >= 0) return i;
      }
      return _len;
    }
    // Binary search from startIdx
    int low = startIdx, high = _len;
    while (low < high) {
      int mid = (high + low) >>> 1;
      int d = cmp.compare(_keys[mid], key);
      if (d < 0)
        low = mid + 1;
      else
        high = mid;
    }
    return low;
  }

  public int searchLast(Key key, Comparator<Key> cmp) {
    int low = 0, high = _len;
    while (low < high) {
      int mid = (high + low) >>> 1;
      int d = cmp.compare(_keys[mid], key);
      if (d <= 0)
        low = mid + 1;
      else
        high = mid;
    }
    return low - 1;
  }

  public static <Key, Address> ANode restore(int level, List<Key> keys, List<Address> addresses, Settings settings) {
    if (level == 0 || addresses == null) {
      return new Leaf(keys, settings);
    } else {
      return new Branch(level, keys, addresses, settings);
    }
  }

  @Override
  public String toString() {
    StringBuilder sb = new StringBuilder();
    toString(sb, null, "");
    return sb.toString();
  }

  public abstract int count(IStorage storage);
  // 0 for Leafs, 1+ for Branches
  public abstract int level();
  public abstract boolean contains(IStorage storage, Key key, Comparator<Key> cmp);
  public abstract ANode[] add(IStorage storage, Key key, Comparator<Key> cmp, Settings settings);
  public abstract ANode[] remove(IStorage storage, Key key, ANode left, ANode right, Comparator<Key> cmp, Settings settings);

  // split-seam (MST/content mode): remove without sibling-passing. Returns the modified
  // subtree (one node, possibly an empty Leaf), or null if the key was not present. Merges
  // are driven by keyLevel (a Branch merges two of its own children when the removed key was
  // a boundary at its level), so the cross-parent case is handled by the grandparent's merge.
  // See .internal/SPLIT_SEAM_DESIGN.md. Only invoked when settings.boundary().contentDefined().
  public abstract ANode removeContent(IStorage storage, Key key, Comparator<Key> cmp, Settings settings);

  // MST merge: concatenate this node with its right neighbour (same level), recursively
  // merging the junction (this.lastChild with right.firstChild) — the inverse of add's
  // multi-level promotion. Both nodes are the same concrete type and level.
  public abstract ANode mstMergeWith(ANode right, IStorage storage, Settings settings);

  /**
   * Replace an existing key with a new key at the same position.
   * The comparator must return 0 for both oldKey and newKey (same logical position).
   * This is a single-traversal update - much faster than remove + add.
   *
   * @return UNCHANGED if oldKey not found, EARLY_EXIT if replaced without maxKey change,
   *         or array with updated node(s) if maxKey changed
   */
  public abstract ANode[] replace(IStorage storage, Key oldKey, Key newKey, Comparator<Key> cmp, Settings settings);

  /**
   * `replace`, additionally reporting the element it actually REMOVED into
   * `removedOut[0]` (left untouched if the key was not found).
   *
   * Exists so a diff-buf parent can deposit `Absent(<the element the leaf really
   * held>)` without searching the leaf a second time. The caller's `oldKey` is
   * not that element whenever `cmp` is coarser than the set's comparator — see
   * `Branch.replace`. 
   *
   * Reported rather than searched for from the parent because the leaf binary
   * search is comparator-bound, and doing it twice was measurable: 200k
   * elements, 200k transient replaces, best of 3 runs of 9, a parent-side second
   * search cost +18% at bf 512, +10% at bf 64 and +4% at bf 32 against the
   * unfixed baseline. Reporting instead lands within noise of that baseline
   * (120/125/134 ms vs 115/125/137), so the correctness fix is free.
   *
   * The default ignores `removedOut`; only `Leaf` fills it, which is the only
   * level whose slots carry element diffs.
   */
  public ANode[] replace(IStorage storage, Key oldKey, Key newKey, Comparator<Key> cmp, Settings settings, Object[] removedOut) {
    return replace(storage, oldKey, newKey, cmp, settings);
  }

  /**
   * `remove`, additionally reporting the element it actually REMOVED into
   * `removedOut[0]` (left untouched if the key was not found).
   *
   * Same reason as the `replace` overload above, and the same defect: a diff-buf parent
   * deposits `Absent(...)` for the removed child, and the caller's search key is NOT that
   * element whenever `cmp` is coarser than the set's comparator. `projectLeaf` replays the
   * diff under the SET's comparator, so `Absent(<search key>)` cancels nothing and the
   * removed element comes back on the next reload.
   *
   * Reproduced: 40 elements `[i 0]` bulk-built at bf 8 with diff-buf 256, cold-restored,
   * then `(disj s [17 999] by-first)` — in memory count 39 without `[17 0]`; reloaded,
   * count 40 WITH `[17 0]`, while `contains?` still answers false because the separator
   * was updated. A LEVEL-1 root is required: at level 2 the slot is a branch marker whose
   * diff is null, which is why conj-built trees (deeper, underfull leaves) hid it.
   */
  public ANode[] remove(IStorage storage, Key key, ANode left, ANode right, Comparator<Key> cmp, Settings settings, Object[] removedOut) {
    return remove(storage, key, left, right, cmp, settings);
  }
  public abstract String str(IStorage storage, int lvl);
  public abstract void walkAddresses(IStorage storage, IFn onAddress);
  public abstract Address store(IStorage<Key, Address> storage);

  /**
   * As `store(storage)`, but this node may keep up to `buffer` changes to its children in
   * itself, and each branch written below it up to `bufferBelow`, whatever the settings say.
   * Without effect on a leaf, and where the settings switch buffering off.
   */
  Address store(IStorage<Key, Address> storage, int buffer, int bufferBelow) {
    return store(storage);
  }
  public abstract void toString(StringBuilder sb, Address address, String indent);

  protected static int newLen(int len, Settings settings) {
    if (settings.editable()) {
        int cap = len + settings.expandLen();
        // split-seam: under a content-defined (MST) boundary a node's size is geometric and
        // can exceed branchingFactor, so the editable array MUST hold the full len — capping
        // at bf overflows large leaves (e.g. a 134-key leaf into a 64-slot array). Count keeps
        // the historical bf cap (its nodes never exceed branchingFactor).
        return settings.boundary().contentDefined() ? cap : Math.min(settings.branchingFactor(), cap);
    } else
        return len;
  }

  protected static int safeLen(ANode node) {
    return node == null ? -1 : node._len;
  }
}
