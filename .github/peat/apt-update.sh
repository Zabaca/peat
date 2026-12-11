#!/usr/bin/env bash
# CI: `apt-get update`, tried again when it fails. Ubuntu's mirrors serve index files of the
# wrong size while they sync ("File has unexpected size ... Mirror sync in progress"), and
# that failed eight arm64 jobs of one run of main on 2026-12-02. A sync is over in minutes.
set -euo pipefail
for attempt in 1 2 3 4 5 6; do
  sudo apt-get update -q && exit 0
  echo "::warning::apt-get update failed (attempt $attempt of 6)"
  [ "$attempt" = 6 ] || sleep 30
done
exit 1
