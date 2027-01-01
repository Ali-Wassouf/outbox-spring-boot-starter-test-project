#!/usr/bin/env bash
# Runs the performance suite against the outbox build installed by scripts/install-library.sh.
#
#   ./scripts/perf.sh                                  # S1 at smoke scale
#   ./scripts/perf.sh --scale smoke --scenarios S1,S7
#   ./scripts/perf.sh --scale full --scenarios all --repeat 3
#   ./scripts/perf.sh --scenarios S16                   # optional: release vs SNAPSHOT
#
# Options are passed to perf-runner (see Main.java): --scenarios, --scale, --repeat, --adapter,
# --accept-baseline, --allow-stale, --skip-build. SKIP_MVN=1 skips the host build.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

OUTBOX_VERSION="$(sed -n 's:.*<outbox.version>\(.*\)</outbox.version>.*:\1:p' pom.xml | head -1)"
echo "== outbox.version ${OUTBOX_VERSION}"

# The install record is outbox-spring-boot-starter's (adapter aliwassouf-starter, the default).
ADAPTER=aliwassouf-starter
args=("$@")
for ((i = 0; i < ${#args[@]}; i++)); do
  case "${args[$i]}" in
    --adapter) ADAPTER="${args[$((i + 1))]:-}" ;;
    --adapter=*) ADAPTER="${args[$i]#--adapter=}" ;;
  esac
done
if [[ "$ADAPTER" == aliwassouf-starter && ! -f perf-out/build-info.json ]]; then
  echo "perf-out/build-info.json is missing: run ./scripts/install-library.sh first" >&2
  exit 2
fi

if [[ "${SKIP_MVN:-0}" != "1" ]]; then
  echo "== building the services, runner and embedded harness on the host"
  # The harness builds without an outbox library; the profile sut-<adapter> adds the library's modules.
  mvn -q -B -DskipTests -Doutbox.version="${OUTBOX_VERSION}" -P "sut-${ADAPTER}" package
fi

docker info >/dev/null 2>&1 || { echo "Docker is not running" >&2; exit 2; }

set +e
java -Duser.timezone=UTC -Xmx4g -jar perf-runner/target/perf-runner.jar --root "$ROOT" \
  --outbox-version "${OUTBOX_VERSION}" "$@"
code=$?
set -e

if [[ -f perf-out/latest ]]; then
  # the newest .html in the run folder: <scenarios>-<run date>-<run time>.html (report.html in old runs)
  report="$(ls -t "$(cat perf-out/latest)"/*.html 2>/dev/null | head -1)"
  echo "== report: ${report}"
  if [[ -f "$report" && -z "${CI:-}" ]] && command -v open >/dev/null; then open "$report"; fi
fi
exit $code
