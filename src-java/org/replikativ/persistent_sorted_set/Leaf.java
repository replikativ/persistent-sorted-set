package org.replikativ.persistent_sorted_set;

import java.util.*;
import java.util.function.*;
import clojure.lang.*;

@SuppressWarnings("unchecked")
public class Leaf<Key, Address> extends ANode<Key, Address> implements ISubtreeCount {
  public Leaf(int len, Key[] keys, Settings settings) {
    super(len, keys, settings);
  }

  public Leaf(int len, Key[] keys, Object measure, Settings settings) {
    super(len, keys, measure, settings);
  }

  public Leaf(int len, Settings settings) {
    super(len, (Key[]) new Object[ANode.newLen(len, settings)], settings);
  }

  public Leaf(List<Key> keys, Settings settings) {
    this(keys.size(), (Key[]) keys.toArray(), settings);
  }

  private static <K> boolean isSorted(List<K> list, Comparator<K> cmp) {
    for (int i = 1; i < list.size(); i++) {
      if (cmp.compare(list.get(i - 1), list.get(i)) >= 0) return false;
    }
    return true;
  }

  @Override
  public int level() {
    return 0;
  }

  @Override
  public Leaf<Key, Address> withSalt(Object salt) {
    final Leaf<Key, Address> copy = new Leaf<>(_len, _keys, _measure, _settings);
    copy._salt = salt;
    return copy;
  }

  @Override
  public Object tryComputeMeasure(IStorage storage) {
    // For leaves, try and force are the same - just compute from keys
    IMeasure measureOps = _settings.measure();
    if (measureOps == null) return null;

    Object result = measureOps.identity();
    for (int i = 0; i < _len; i++) {
      result = measureOps.merge(result, measureOps.extract(_keys[i]));
    }
    return result;
  }

  @Override
  public Object forceComputeMeasure(IStorage storage) {
    // For leaves, try and force are the same - just compute from keys
    _measure = tryComputeMeasure(storage);
    return _measure;
  }

  @Override
  public int count(IStorage storage) {
    return _len;
  }

  @Override
  public long subtreeCount() {
    return _len;
  }

  @Override
  public boolean contains(IStorage storage, Key key, Comparator<Key> cmp) {
    return search(key, cmp) >= 0;
  }

  @Override
  public ANode[] add(IStorage storage, Key key, Comparator<Key> cmp, Settings settings) {
    int idx = search(key, cmp);
    if (idx >= 0) // already in set
      return PersistentSortedSet.UNCHANGED;

    int ins = -idx - 1;
    assert 0 <= ins && ins <= _len;

    IMeasure measureOps = _settings.measure();

    // Skip transient shortcut when processor would fire — processor needs the
    // persistent-style path to create new arrays, run processing, and handle splits
    ILeafProcessor processor = settings.leafProcessor();
    boolean processorWillFire = processor != null && processor.shouldProcess(_len + 1, settings);

    // can modify array in place (only if processor won't fire). Content (MST) mode opts out:
    // an in-place insert would skip the boundary split, so a transient batch (e.g. yggdrasil's
    // into-based set-union) must take the persistent split path that consults the boundary.
    if (editable() && _len < _keys.length && !processorWillFire && !settings.boundary().contentDefined()) {
      if (ins == _len) {
        _keys[_len] = key;
        _len += 1;
        // Update stats incrementally only if already computed. Appending at the END, so the
        // fold is in sorted order and no commutativity is needed even here.
        if (measureOps != null && _measure != null) {
          _measure = measureOps.merge(_measure, measureOps.extract(key));
        }
        return new ANode[]{this}; // maxKey needs updating
      } else {
        ArrayUtil.copy(_keys, ins, _len, _keys, ins+1);
        _keys[ins] = key;
        _len += 1;
        // Update stats incrementally only if already computed. This inserts into the MIDDLE,
        // so folding `key` in at the end is exact only for a commutative merge — an
        // order-sensitive measure (a concatenation, a first/last) gets the elements in
        // insertion order instead of key order. A leaf can always answer exactly from its own
        // keys, and does so here rather than silently reordering; the branch above has no such
        // cheap exact answer and postpones instead (Branch.measureAfterInsert).
        //
        // This arm is transient-only, so an order-sensitive measure used through the ordinary
        // persistent API was already correct on the JVM and this changes nothing for it. It is
        // fixed alongside IMeasure.commutativeMerge because declaring a contract while one
        // implementation still quietly violates it is worse than not declaring it — and
        // ClojureScript, which takes the delta unconditionally, is the one that made the
        // assumption visible.
        if (measureOps != null && _measure != null) {
          _measure = measureOps.commutativeMerge()
              ? measureOps.merge(_measure, measureOps.extract(key))
              : tryComputeMeasure(storage);
        }
        return PersistentSortedSet.EARLY_EXIT;
      }
    }

    // Build complete entries with new key inserted
    Key[] allKeys = (Key[]) new Object[_len + 1];
    new Stitch(allKeys, 0)
      .copyAll(_keys, 0, ins)
      .copyOne(key)
      .copyAll(_keys, ins, _len);
    int totalLen = _len + 1;

    // Run processor if configured
    if (processor != null && processor.shouldProcess(totalLen, settings)) {
      List<Key> processed = processor.processLeaf(Arrays.asList(allKeys), ins, storage, settings);
      assert processed.size() > 0 : "ILeafProcessor.processLeaf must return at least one entry";
      assert isSorted(processed, cmp) : "ILeafProcessor.processLeaf must return entries in sorted order";
      totalLen = processed.size();
      allKeys = (Key[]) new Object[totalLen];
      for (int i = 0; i < totalLen; i++) {
        allKeys[i] = processed.get(i);
      }
    }

    // split-seam: the boundary policy decides whether this single insert overflows the leaf and,
    // if so, how to partition it. Count ⇒ overflows at bf, even ceil(totalLen/bf) split
    // (byte-identical); MST ⇒ O(1) check of the inserted key. null ⇒ stays one leaf.
    int[] lengths = settings.boundary().splitOnInsert(allKeys, totalLen, ins, 0, settings);

    // Fits in single leaf
    if (lengths == null) {
      Leaf n = new Leaf(totalLen, allKeys, settings);
      if (_measure != null) {
        n._measure = n.tryComputeMeasure(storage);
      }
      return new ANode[]{n};
    }

    // Split into policy-chosen pieces (lengths sum to totalLen)
    ANode[] result = new ANode[lengths.length];
    int pos = 0;
    for (int i = 0; i < lengths.length; i++) {
      int leafLen = lengths[i];
      Leaf n = new Leaf(leafLen, settings);
      ArrayUtil.copy(allKeys, pos, pos + leafLen, n._keys, 0);
      if (_measure != null) {
        n._measure = n.tryComputeMeasure(storage);
      }
      result[i] = n;
      pos += leafLen;
    }
    return result;
  }

  @Override
  public ANode[] remove(IStorage storage, Key key, ANode _left, ANode _right, Comparator<Key> cmp, Settings settings) {
    return remove(storage, key, _left, _right, cmp, settings, null);
  }

  /** Reports the element actually removed into `removedOut[0]`. See ANode. */
  @Override
  public ANode[] remove(IStorage storage, Key key, ANode _left, ANode _right, Comparator<Key> cmp, Settings settings, Object[] removedOut) {
    Leaf left = (Leaf) _left;
    Leaf right = (Leaf) _right;

    int idx = searchFirstEq(key, cmp);   // D1
    if (idx < 0) // not in set
      return PersistentSortedSet.UNCHANGED;

    // Report the element the leaf ACTUALLY holds, before any path below rewrites the
    // array. Under a coarse operation comparator this is not the caller's `key`.
    if (removedOut != null) removedOut[0] = _keys[idx];

    int newLen = _len - 1;
    IMeasure measureOps = _settings.measure();
    final Leaf thisLeaf = this;

    // Skip transient shortcut when processor would fire. Never fire on a leaf that just
    // became empty (newLen == 0): there is nothing to compact/split and the processor
    // contract (must return >= 1 entry) cannot be honored for an empty leaf — the empty
    // leaf is handled by the normal underflow/merge path below.
    ILeafProcessor processor = settings.leafProcessor();
    boolean processorWillFire = processor != null && newLen > 0 && processor.shouldProcess(newLen, settings);

    // nothing to merge — transient, can edit in place (only if processor won't fire)
    if (editable() && !processorWillFire && (newLen >= _settings.minBranchingFactor() || (left == null && right == null))) {
      // The element the leaf ACTUALLY holds, captured before the shift overwrites it.
      // NOT the caller's `key`: `cmp` may be coarser than the set's comparator (the
      // `[id value]`-compared-by-id pattern this class's `lookup` docstring advertises,
      // and datahike's datom removal), in which case `key` is merely comparator-equal
      // to the stored element and `IMeasure.remove` would subtract the wrong
      // contribution. Measured, 200 longs 3,13,23,... removed via a decade comparator
      // inside a transient: the set ended EMPTY with a cached sum of 24.0 (bf 8) and
      // 48.0 (bf 16) instead of 0. `node->map` serializes `:measure`, so that lands on
      // disk and is read back as authoritative. (This comment used to add "and changes
      // the node's content address" — not true: `node->identity` strips `:measure`
      // precisely because it is a cache that may or may not be populated. The durability
      // is the problem; the address is not.) The persistent path below never had this —
      // it recomputes from the new leaf's keys.
      Key removedElement = _keys[idx];
      ArrayUtil.copy(_keys, idx + 1, _len, _keys, idx);
      Arrays.fill(_keys, newLen, _len, null);   // TAILCLEAR
      _len = newLen;
      if (measureOps != null && _measure != null) {
        _measure = measureOps.remove(_measure, removedElement, () -> thisLeaf.tryComputeMeasure(storage));
      }
      if (idx == newLen) // removed last, need to signal new maxKey
        return new ANode[]{left, this, right};
      return PersistentSortedSet.EARLY_EXIT;
    }

    // Build center entries (this leaf minus removed key)
    Key[] centerKeys = (Key[]) new Object[newLen];
    new Stitch(centerKeys, 0)
      .copyAll(_keys, 0, idx)
      .copyAll(_keys, idx + 1, _len);
    int centerLen = newLen;

    // Run processor if configured
    if (processorWillFire) {
      // For remove, idx is the position in the original array. In centerKeys
      // (which has the entry removed), the neighbors are at idx-1 and idx.
      int modifiedIndex = Math.min(idx, centerLen - 1);
      List<Key> processed = processor.processLeaf(Arrays.asList(centerKeys), modifiedIndex, storage, settings);
      assert processed.size() > 0 : "ILeafProcessor.processLeaf must return at least one entry";
      assert isSorted(processed, cmp) : "ILeafProcessor.processLeaf must return entries in sorted order";
      assert processed.size() <= settings.branchingFactor()
          : "ILeafProcessor.processLeaf must not expand beyond branchingFactor during remove (got "
            + processed.size() + ", max " + settings.branchingFactor() + ")";
      centerLen = processed.size();
      centerKeys = (Key[]) new Object[centerLen];
      for (int i = 0; i < centerLen; i++) {
        centerKeys[i] = processed.get(i);
      }
    }

    // nothing to merge
    if (centerLen >= _settings.minBranchingFactor() || (left == null && right == null)) {
      Leaf center = new Leaf(Math.max(centerLen, 0), centerKeys, settings);
      if (_measure != null) {
        center._measure = center.tryComputeMeasure(storage);
      }
      return new ANode[] { left, center, right };
    }

    // can join with left
    if (left != null && left._len + centerLen <= _settings.branchingFactor()) {
      Leaf join = new Leaf(left._len + centerLen, settings);
      new Stitch(join._keys, 0)
        .copyAll(left._keys,  0, left._len)
        .copyAll(centerKeys,  0, centerLen);
      if (_measure != null) {
        join._measure = join.tryComputeMeasure(storage);
      }
      return new ANode[] { null, join, right };
    }

    // can join with right
    if (right != null && centerLen + right.len() <= _settings.branchingFactor()) {
      Leaf join = new Leaf(centerLen + right._len, settings);
      new Stitch(join._keys, 0)
        .copyAll(centerKeys,  0, centerLen)
        .copyAll(right._keys, 0, right._len);
      if (_measure != null) {
        join._measure = join.tryComputeMeasure(storage);
      }
      return new ANode[]{ left, join, null };
    }

    // borrow from left
    //
    // WHICH sibling we borrow from must not depend on whether a node happens to be
    // editable. `left.editable()` is true only inside a transient, so this made the same
    // logical delete produce a DIFFERENT TREE depending on whether the caller batched it —
    // measured before this change, 3 of 8 shapes differed between a transient and a
    // persistent remove of the same keys:
    //
    //     bf 16 n 40  drop 3    persistent [10 8 8]        transient [8 8 10]
    //     bf 16 n 100 drop 3    persistent [10 11 11 10 9 15]  transient [10 11 11 10 16 8]
    //     bf  8 n 100 drop 2    persistent [6 6 6 6 4 4 6 4 8] transient [6 6 6 6 4 4 6 4 4 4]
    //
    // A transient is meant to be a pure performance optimization over the persistent path,
    // so a shape that depends on it is a defect on its own terms — and under
    // content-addressed storage it means the same data gets a different merkle root
    // depending on how it was written. datahike batches through `db-transient`, so both
    // paths are live.
    //
    // `Branch.remove`'s corresponding arm (:1297) never had the clause, so this also makes
    // the leaf and branch rules agree. `editable()` is still consulted BELOW to mutate in
    // place — that is about HOW to rebalance, not WHICH sibling to rebalance with.
    if (left != null && (right == null || left._len >= right._len)) {
      int totalLen     = left._len + centerLen,
          newLeftLen   = totalLen >>> 1,
          newCenterLen = totalLen - newLeftLen;

      Leaf newLeft, newCenter;

      // prepend left tail to center
      if (editable() && newCenterLen <= _keys.length) {
        int leftTail = left._len - newLeftLen;
        newCenter = this;
        ArrayUtil.copy(centerKeys,  0, centerLen, _keys, leftTail);
        ArrayUtil.copy(left._keys, newLeftLen, left._len, _keys, 0);
        if (newCenterLen < _len) Arrays.fill(_keys, newCenterLen, _len, null);   // TAILCLEAR
        _len = newCenterLen;
        if (measureOps != null && _measure != null) {
          newCenter._measure = newCenter.tryComputeMeasure(storage);
        }
      } else {
        newCenter = new Leaf(newCenterLen, settings);
        new Stitch(newCenter._keys, 0)
          .copyAll(left._keys,  newLeftLen, left._len)
          .copyAll(centerKeys,  0,          centerLen);
        if (_measure != null) {
          newCenter._measure = newCenter.tryComputeMeasure(storage);
        }
      }

      // shrink left
      if (left.editable()) {
        newLeft  = left;
        if (newLeftLen < left._len) Arrays.fill(left._keys, newLeftLen, left._len, null);   // TAILCLEAR
        left._len = newLeftLen;
        // Guarded on the measure of the node being MODIFIED, not on `this`.
        // `left` is shrunk IN PLACE here, so its cached measure describes keys it
        // no longer holds; testing `_measure` (this leaf's) meant that whenever
        // this leaf had no cached measure and the sibling did, the sibling kept a
        // PRE-SHRINK total forever. Measured: a leaf holding [413 414] (sum 827)
        // carrying `_measure` 1659 = 413+414+415+417, its content before the
        // rebalance moved two keys out. `forceComputeMeasure` then trusts that
        // cache (it only recurses when the child's measure is null) and writes the
        // wrong aggregate up to the root.
        if (measureOps != null && newLeft._measure != null) {
          newLeft._measure = newLeft.tryComputeMeasure(storage);
        }
      } else {
        newLeft = new Leaf(newLeftLen, settings);
        ArrayUtil.copy(left._keys, 0, newLeftLen, newLeft._keys, 0);
        if (_measure != null) {
          newLeft._measure = newLeft.tryComputeMeasure(storage);
        }
      }

      return new ANode[]{ newLeft, newCenter, right };
    }

    // borrow from right
    if (right != null) {
      int totalLen     = centerLen + right._len,
          newCenterLen = totalLen >>> 1,
          newRightLen  = totalLen - newCenterLen,
          rightHead    = right._len - newRightLen;

      Leaf newCenter, newRight;

      // append right head to center
      if (editable() && newCenterLen <= _keys.length) {
        newCenter = this;
        ArrayUtil.copy(centerKeys,  0, centerLen, _keys, 0);
        ArrayUtil.copy(right._keys, 0, rightHead, _keys, centerLen);
        if (newCenterLen < _len) Arrays.fill(_keys, newCenterLen, _len, null);   // TAILCLEAR
        _len = newCenterLen;
        if (measureOps != null && _measure != null) {
          newCenter._measure = newCenter.tryComputeMeasure(storage);
        }
      } else {
        newCenter = new Leaf(newCenterLen, settings);
        new Stitch(newCenter._keys, 0)
          .copyAll(centerKeys,  0, centerLen)
          .copyAll(right._keys, 0, rightHead);
        if (_measure != null) {
          newCenter._measure = newCenter.tryComputeMeasure(storage);
        }
      }

      // cut head from right
      if (right.editable()) {
        newRight = right;
        ArrayUtil.copy(right._keys, rightHead, right._len, right._keys, 0);
        if (newRightLen < right._len) Arrays.fill(right._keys, newRightLen, right._len, null);   // TAILCLEAR
        right._len = newRightLen;
        // Same wrong-guard as the left branch above: `right` is mutated in place,
        // so the test must be on ITS cached measure, not on this leaf's.
        if (measureOps != null && newRight._measure != null) {
          newRight._measure = newRight.tryComputeMeasure(storage);
        }
      } else {
        newRight = new Leaf(newRightLen, settings);
        ArrayUtil.copy(right._keys, rightHead, right._len, newRight._keys, 0);
        if (_measure != null) {
          newRight._measure = newRight.tryComputeMeasure(storage);
        }
      }

      return new ANode[]{ left, newCenter, newRight };
    }
    throw new RuntimeException("Unreachable");
  }

  @Override
  public ANode removeContent(IStorage storage, Key key, Comparator<Key> cmp, Settings settings) {
    int idx = searchFirstEq(key, cmp);   // D1
    if (idx < 0) return null; // not present

    int newLen = _len - 1;
    Key[] newKeys = (Key[]) new Object[newLen];
    new Stitch(newKeys, 0)
      .copyAll(_keys, 0, idx)
      .copyAll(_keys, idx + 1, _len);
    Leaf n = new Leaf(newLen, newKeys, settings);
    if (settings.measure() != null) {
      n._measure = n.tryComputeMeasure(storage);
    }
    return n;
  }

  @Override
  public ANode mstMergeWith(ANode right, IStorage storage, Settings settings) {
    Leaf r = (Leaf) right;
    int n = _len + r._len;
    Key[] keys = (Key[]) new Object[n];
    new Stitch(keys, 0)
      .copyAll(_keys, 0, _len)
      .copyAll(r._keys, 0, r._len);
    Leaf merged = new Leaf(n, keys, settings);
    if (settings.measure() != null) {
      merged._measure = merged.tryComputeMeasure(storage);
    }
    return merged;
  }

  /**
   * `replace` PRECONDITION: the element being replaced must be the only one in
   * its leaf that `cmp` considers equal to it.
   *
   * `replace` writes `newKey` into the OLD element's slot. That keeps the set
   * sorted only while the replacement belongs in that same position. When `cmp`
   * is coarser than the SET's comparator -- datahike's datom upsert searches
   * `[e a _ _]` and replaces the whole datom -- a leaf may hold several elements
   * `cmp` calls equal, `search` picks an ARBITRARY one, and writing over it can
   * move it past a sibling. The set is then left UNSORTED, and on the JVM an
   * element still present becomes unfindable, because every later lookup binary
   * searches an array that is no longer ordered.
   *
   * Checked rather than prevented: repositioning would make `replace` a
   * disj+conj with a different cost, and every in-tree caller (datahike upserts
   * only CARDINALITY-ONE attributes, where no second datom shares `[e a]`) is
   * already within the precondition. So this costs nothing when assertions are
   * off, and turns a silent corruption into a named failure for anyone
   * developing against `-ea`.
   *
   * Leaf-local, so a sibling in the ADJACENT leaf is not caught. That bounds it
   * to two comparisons; the same-leaf case is the one that actually arises,
   * since elements equal under `cmp` are adjacent and a leaf holds many.
   */
  private boolean noEqualSibling(int idx, Key key, Comparator<Key> cmp) {
    if (idx > 0 && 0 == cmp.compare(_keys[idx - 1], key)) return false;
    if (idx < _len - 1 && 0 == cmp.compare(_keys[idx + 1], key)) return false;
    return true;
  }

  private String replaceAmbiguous(int idx, Key oldKey, Key newKey) {
    return "replace(" + oldKey + " -> " + newKey + "): the leaf holds another element"
      + " the operation comparator calls equal (at or next to index " + idx + " of " + _len
      + "), so which element is replaced is arbitrary and the result may be UNSORTED."
      + " `replace` requires at most one cmp-equal element per leaf; use disj+conj instead.";
  }

  @Override
  public ANode[] replace(IStorage storage, Key oldKey, Key newKey, Comparator<Key> cmp, Settings settings) {
    return replace(storage, oldKey, newKey, cmp, settings, null);
  }

  /**
   * Reports the element actually removed into `removedOut[0]`. See ANode.
   */
  @Override
  public ANode[] replace(IStorage storage, Key oldKey, Key newKey, Comparator<Key> cmp, Settings settings, Object[] removedOut) {
    assert 0 == cmp.compare(oldKey, newKey) : "oldKey and newKey must compare as equal (cmp.compare must return 0)";

    int idx = searchFirstEq(oldKey, cmp);   // D1
    if (idx < 0) // not in set
      return PersistentSortedSet.UNCHANGED;

    assert noEqualSibling(idx, oldKey, cmp) : replaceAmbiguous(idx, oldKey, newKey);

    if (removedOut != null) removedOut[0] = _keys[idx];

    IMeasure measureOps = settings.measure();

    // Transient: can modify in place
    if (editable()) {
      _keys[idx] = newKey;
      // Recompute stats from final state (after replacement)
      if (measureOps != null && _measure != null) {
        _measure = tryComputeMeasure(storage);
      }
      // If we replaced the last element, maxKey changed
      if (idx == _len - 1) {
        return new ANode[]{this}; // signal maxKey update needed
      }
      return PersistentSortedSet.EARLY_EXIT;
    }

    // Persistent: create new leaf with replaced key
    Leaf n = new Leaf(_len, settings);
    ArrayUtil.copy(_keys, 0, _len, n._keys, 0);
    n._keys[idx] = newKey;
    // Recompute stats from final state (after replacement)
    if (measureOps != null && _measure != null) {
      n._measure = n.tryComputeMeasure(storage);
    }

    // Always return the new node - parent needs to update its child reference
    return new ANode[]{n};
  }

  @Override
  public void walkAddresses(IStorage storage, IFn onAddress) {
    // noop
  }

  @Override
  public Address store(IStorage<Key, Address> storage) {
    return storage.store(this);
  }

  @Override
  public String str(IStorage storage, int lvl) {
    StringBuilder sb = new StringBuilder("{");
    for (int i = 0; i < _len; ++i) {
      if (i > 0) sb.append(" ");
      sb.append(_keys[i].toString());
    }
    return sb.append("}").toString();
  }

  @Override
  public void toString(StringBuilder sb, Address address, String indent) {
    sb.append(indent);
    sb.append("Leaf   addr: " + address + " len: " + _len + " ");
  }

}
