#!/usr/bin/env bash
# CI: `apt-get update`, tried again when it fails. Ubuntu's mirrors serve index files of the
# wrong size while they sync ("File has unexpected size ... Mirror sync in progress"), and
# that failed eight arm64 jobs of one run of main on 2026-12-02. A sync is over in minutes.
# GitHub's ubuntu-24.04 image carries Microsoft's package repository among its apt sources, and a 403 from it
# ("no longer signed") fails `apt-get update` for every job, though nothing here installs from it.
# Its source files are removed first, so that the update reads only the Ubuntu archives.
set -euo pipefail
{ sudo grep -rlE 'packages\.microsoft\.com' /etc/apt/sources.list.d 2>/dev/null || true; } | xargs -r sudo rm -fv
for attempt in 1 2 3 4 5 6; do
  sudo apt-get update -q && exit 0
  echo "::warning::apt-get update failed (attempt $attempt of 6)"
  [ "$attempt" = 6 ] || sleep 30
done
exit 1
