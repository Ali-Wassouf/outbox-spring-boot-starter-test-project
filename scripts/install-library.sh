#!/usr/bin/env bash
# Builds and installs the outbox library into ~/.m2 and records exactly what was installed in
# perf-out/build-info.json (findings B3, B4). perf-runner refuses to run if the installed jars,
# the library sources or the service jars no longer match this record.
#
# Env: OUTBOX_LIB_DIR (default ../outbox-spring-boot-starter), RUN_LIB_TESTS=1 to run the library's
#      own test suite first.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LIB="$(cd "${OUTBOX_LIB_DIR:-$ROOT/../outbox-spring-boot-starter}" && pwd)"
OUT="$ROOT/perf-out"
mkdir -p "$OUT"

VERSION="$(mvn -q -f "$LIB/pom.xml" help:evaluate -Dexpression=project.version -DforceStdout)"
WANTED="$(mvn -q -f "$ROOT/pom.xml" -N help:evaluate -Dexpression=outbox.version -DforceStdout)"

# B1: installing the fixed build as 1.0.0 would silently overwrite the Maven Central release in
# ~/.m2, after which nobody can tell which one a run tested.
if [ "$VERSION" = "1.0.0" ] && [ "${ALLOW_RELEASE_VERSION:-0}" != 1 ]; then
  cat >&2 <<MSG
error: the library at $LIB is versioned 1.0.0, the published release.
Installing it would replace the release in ~/.m2. Version the fixed build first:
  (cd "$LIB" && mvn versions:set -DnewVersion=$WANTED -DgenerateBackupPoms=false)
MSG
  exit 1
fi
if [ "$VERSION" != "$WANTED" ]; then
  echo "warning: library version $VERSION differs from this project's outbox.version $WANTED;" >&2
  echo "         run perf.sh with -Doutbox.version=$VERSION or change pom.xml" >&2
fi

if [ "${RUN_LIB_TESTS:-0}" = 1 ]; then
  echo "== Running the library's own tests"
  mvn -q -f "$LIB/pom.xml" verify
fi

echo "== Installing outbox library $VERSION from $LIB"
mvn -q -f "$LIB/pom.xml" -DskipTests -Dgpg.skip=true install

BUILT_AT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
COMMIT="$(git -C "$LIB" rev-parse HEAD 2>/dev/null || echo unknown)"
BRANCH="$(git -C "$LIB" rev-parse --abbrev-ref HEAD 2>/dev/null || echo unknown)"
DIRTY=false
[ -n "$(git -C "$LIB" status --porcelain 2>/dev/null)" ] && DIRTY=true

M2="${MAVEN_REPO:-$HOME/.m2/repository}/space/aliwassouf"
JARS=""
for a in outbox-core outbox-spring-boot-starter outbox-test-support; do
  jar="$M2/$a/$VERSION/$a-$VERSION.jar"
  [ -f "$jar" ] || continue
  sum="$(shasum -a 256 "$jar" | cut -d' ' -f1)"
  JARS="$JARS${JARS:+,}\"$a\":\"$sum\""
done

cat > "$OUT/build-info.json" <<JSON
{
  "version": "$VERSION",
  "gitCommit": "$COMMIT",
  "gitDirty": $DIRTY,
  "gitBranch": "$BRANCH",
  "builtAt": "$BUILT_AT",
  "libraryDir": "$LIB",
  "jars": {$JARS}
}
JSON
echo "== Wrote $OUT/build-info.json"
cat "$OUT/build-info.json"
