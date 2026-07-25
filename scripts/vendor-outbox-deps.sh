#!/usr/bin/env bash
set -euo pipefail

# NOT NEEDED for normal use anymore: outbox-spring-boot-starter has been published to Maven
# Central since v1.0.0, so ledger-service's Dockerfile resolves it directly - no local .m2
# vendoring required.
#
# Only useful if you're testing against a local, unreleased build of the library (e.g. a SNAPSHOT
# with changes not yet published). In that case: `mvn install` in the outbox-spring-boot-starter
# repo, point ledger-service/pom.xml's dependency version at that local version, run this script to
# vendor it into the Docker build context, then re-run it whenever the local build changes.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEST="$SCRIPT_DIR/../ledger-service/.m2-repo/space/aliwassouf"
SRC="$HOME/.m2/repository/space/aliwassouf"

if [ ! -d "$SRC" ]; then
  echo "error: $SRC not found - run 'mvn install' in the outbox-spring-boot-starter repo first" >&2
  exit 1
fi

mkdir -p "$DEST"
rsync -a --delete "$SRC/" "$DEST/"
echo "Vendored outbox-* artifacts into ledger-service/.m2-repo/space/aliwassouf"