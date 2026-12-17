#!/bin/sh
set -eu

cd "$(dirname "$0")/../.."

# The added 4-worker case reproduced a LinuxKit RCU stall and resisted SIGKILL.
# Never silently rerun it on a shared development VM. This gate does not skip
# tests or turn partial coverage into a pass; full qualification remains blocked
# until the operator selects an appropriate disposable runtime and acknowledges it.
if [ "${ARCHITECTURE_RUNTIME_QUALIFICATION_ACK:-}" != "1" ]; then
  echo 'Full qualification includes a concurrency case that stalled the shared Docker VM. Use a disposable qualification runtime and explicitly set ARCHITECTURE_RUNTIME_QUALIFICATION_ACK=1; nothing was started.' >&2
  exit 1
fi

# Check the actual Docker filesystem before PostgreSQL initialization or the
# write-heavy suite. This never prunes images, caches, or volumes automatically.
docker compose -f tests/architecture/compose.yaml up -d minio
probe_free_kib=$(docker compose -f tests/architecture/compose.yaml exec -T minio df -Pk /data | awk 'NR == 2 {print $4}')
case "$probe_free_kib" in
  ''|*[!0-9]*) echo 'Cannot determine Docker test-volume free space.' >&2; exit 1 ;;
esac
if [ "$probe_free_kib" -lt 1048576 ]; then
  echo "Architecture qualification requires at least 1 GiB available; found $probe_free_kib KiB. Reclaim disposable Docker storage before retrying; nothing was deleted." >&2
  exit 1
fi

# Keep the reader-guard fault-injection group in a fresh native process. Combining
# it with the full core run reproduced Docker/LinuxKit RCU stalls on this host.
# Both groups are required; a core-only pass is not the full qualification.
# This isolates the tests; it does not establish or fix the kernel stall's cause.
docker compose -f tests/architecture/compose.yaml run --rm probe \
  '-test.run=^Test(LakeProcessIsolation|Authority)' \
  '-test.skip=^TestAuthority(ReaderGuard|GuardReaderProcess)' \
  -test.v -test.timeout=240s

docker compose -f tests/architecture/compose.yaml run --rm probe \
  '-test.run=^TestAuthority(ReaderGuard|GuardReaderProcess)' \
  -test.v -test.timeout=120s
