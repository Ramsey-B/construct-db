#!/bin/sh
# Isolated local fixture only. Uses the mc already shipped in the pinned MinIO
# image. No new daemon, production credential inheritance or writer-user edits.
set -eu
export MC_CONFIG_DIR=/tmp/constructdb-reader-setup
mc alias set fixture http://objects:9000 count-task-test count-task-local-test >/dev/null
# Exact-version reclamation is part of the ordinary background lifecycle.
# Enabling versioning preserves existing objects (including null versions);
# never reset the bucket or delete control jobs to make cleanup pass.
mc mb --ignore-existing fixture/trino-application
mc version enable fixture/trino-application
mc admin policy create fixture constructdb-reader-test /setup/reader-policy.json
if ! mc admin user info fixture constructdb-reader-test >/dev/null 2>&1; then
  mc admin user add fixture constructdb-reader-test constructdb-reader-local-test
fi
mc admin policy attach fixture constructdb-reader-test --user constructdb-reader-test
