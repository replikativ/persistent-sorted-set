#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
if [ -z "${JOLT:-}" ]; then
  archive=jolt-v0.8.32-x86_64-linux.tar.gz
  (cd "$out"
   curl -fsSL --retry 3 -O "https://github.com/jolt-lang/jolt/releases/download/v0.8.32/$archive"
   echo "947c850f1b8ba3a6b15da8f9584f411729107f30c190738193897289d22bca21  $archive" | sha256sum -c -
   tar -xzf "$archive")
  JOLT="$out/${archive%.tar.gz}/jolt"
fi

export JOLT
clojure -T:build java
"$JOLT" -Sdeps '{:paths ["src-clojure" "test-clojure" "test-jolt"]}' -e "
(require 'clojure.test 'storage-delta 'org.replikativ.persistent-sorted-set.test.branching-factor 'org.replikativ.persistent-sorted-set.test.resident-api 'warm-cases)
(let [r (clojure.test/run-tests 'storage-delta 'org.replikativ.persistent-sorted-set.test.branching-factor 'org.replikativ.persistent-sorted-set.test.resident-api 'warm-cases)]
  (assert (and (pos? (:test r)) (zero? (+ (:fail r) (:error r))))))"
test-jolt/compare-leaves.sh
test-jolt/compare-branches.sh
(cd test-jolt
 mkdir "$out/jvm" "$out/jolt"
 clojure -M:oracle:cbor -m cbor-cases write "$out/jvm"
 "$JOLT" -M:cbor -m cbor-cases read "$out/jvm"
 "$JOLT" -M:cbor -m cbor-cases write "$out/jolt"
 clojure -M:oracle:cbor -m cbor-cases read "$out/jolt"
 mkdir "$out/bulk-jvm" "$out/bulk-jolt"
 clojure -M:oracle:cbor -m cbor-cases bulk "$out/bulk-jvm"
 "$JOLT" -M:cbor -m cbor-cases bulk "$out/bulk-jolt"
 diff -qr "$out/bulk-jvm" "$out/bulk-jolt")
