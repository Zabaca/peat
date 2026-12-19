#!/usr/bin/env bash
# CI and local lab: build pgvector, with Neon's patch, against one Postgres install of this tree
# and install it there, so the compute image (which copies that install) carries it.
# The patch makes an index build tell the storage layer (smgr_start_unlogged_build and its
# finish calls) and WAL-log the pages it wrote: Neon's storage keeps only what is in the WAL,
# so an index built without it comes back empty or broken after a compute restart.
# `trusted = true` lets a database owner CREATE EXTENSION vector, as in Neon's compute image.
# The release tarball is checked against the SHA-256 written here. OPTFLAGS is emptied
# because pgvector's Makefile otherwise adds -march=native, and the image runs on other
# machines than the one that builds it.
# Usage: pgvector.sh <install dir, e.g. pg_install/v19> <pgvector version, e.g. 0.8.7>
set -euo pipefail
pg=$(cd "$1" && pwd)
version=$2
root=$(cd "$(dirname "$0")/../.." && pwd)
case "$version" in
  0.8.7) sha256=cac0b10c360f05b2d521200105ba3697e773d4cd3731f5a915a7e37ebe0bea85 ;;
  1.0.0) sha256=4c51677b5620bce4544f06b34e354805ce05662be58927ae6119ce54c4d15952 ;;
  *) echo "pgvector $version: no checksum written in $0" >&2; exit 1 ;;
esac
patch_file="$root/compute/patches/pgvector_v$version.patch"
[ -f "$patch_file" ] || { echo "no Neon patch for pgvector $version ($patch_file)" >&2; exit 1; }
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
curl --proto '=https' --tlsv1.2 -sSfL -o "$work/pgvector.tar.gz" \
  "https://github.com/pgvector/pgvector/archive/refs/tags/v$version.tar.gz"
echo "$sha256  $work/pgvector.tar.gz" | sha256sum -c -
mkdir "$work/src"
tar xzf "$work/pgvector.tar.gz" --strip-components=1 -C "$work/src"
cd "$work/src"
patch -p1 < "$patch_file"
make -j"$(nproc)" PG_CONFIG="$pg/bin/pg_config" OPTFLAGS=""
make PG_CONFIG="$pg/bin/pg_config" OPTFLAGS="" install
echo 'trusted = true' >> "$("$pg/bin/pg_config" --sharedir)/extension/vector.control"
# pgvector's licence (the PostgreSQL licence) goes with the install, where package-images.sh finds it and puts it in the compute image
install -D -m 644 LICENSE "$pg/share/doc/pgvector/LICENSE"
# the patched build must call the storage layer's hooks, or the patch did not take effect (the symbol list is read into a file first:
# grep -q closing the pipe early would fail nm under pipefail)
nm -D "$("$pg/bin/pg_config" --pkglibdir)/vector.so" > "$work/symbols.txt"
grep -q smgr_start_unlogged_build "$work/symbols.txt" \
  || { echo "vector.so does not call smgr_start_unlogged_build: the build was not patched for Neon's storage" >&2; exit 1; }
