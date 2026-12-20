#!/usr/bin/env bash
# CI: pack the build context of Peat's images from a release build made with the default
# features (not the regression suite's `--features testing`, which turns on the pageserver's
# test-only HTTP API and other test-only code): the four storage programs, the storage controller's copy tool, the storage scrubber, compute_ctl, and the
# installs of Postgres 18 and 19 without their headers and static libraries (and, for the compute image alone, the extensions in ext/), with debug
# information stripped (symbol names stay, so a backtrace still names its functions). Usage: package-images.sh <out.tar.zst>
set -euo pipefail
out=$1
stage=$(mktemp -d)
mkdir -p "$stage/bin" "$stage/pg"
for bin in storage_broker storage_controller storcon_records storage_scrubber safekeeper pageserver compute_ctl; do
  cp "target/release/$bin" "$stage/bin/$bin"
done
for v in v18 v19; do
  cp -a "pg_install/$v" "$stage/pg/$v"
  rm -rf "$stage/pg/$v/include"
  rm -f "$stage/pg/$v"/lib/*.a
  # pgvector (pgvector.sh installs it into pg_install/v19 only) is the compute image's alone: it is moved to ext/$v, which
  # compute.Dockerfile copies over the install and storage.Dockerfile does not (the storage image has no use for an extension).
  mkdir -p "$stage/ext/$v/lib/postgresql" "$stage/ext/$v/share/postgresql/extension" "$stage/ext/$v/doc"
  for f in "$stage/pg/$v"/lib/postgresql/vector.so "$stage/pg/$v"/share/postgresql/extension/vector.control "$stage/pg/$v"/share/postgresql/extension/vector--*.sql; do
    [ -e "$f" ] || continue
    mv "$f" "$stage/ext/$v/${f#"$stage/pg/$v/"}"
  done
  # its licence, where the compute image's /usr/share/doc has it (the PostgreSQL licence asks for the notice to travel with the software)
  if [ -d "$stage/pg/$v/share/doc/pgvector" ]; then mv "$stage/pg/$v/share/doc/pgvector" "$stage/ext/$v/doc/pgvector"; fi
  # neon_test_utils is a test extension marked trusted: a database owner could create it and
  # crash or stall the compute (trigger_panic, test_consume_memory and others). The suite's
  # build keeps it; the images leave it out.
  rm -f "$stage/pg/$v"/lib/postgresql/neon_test_utils.so "$stage/pg/$v"/share/postgresql/extension/neon_test_utils[.-]*
done
find "$stage/bin" "$stage/pg" -type f -print0 | while IFS= read -r -d '' f; do
  if [ "$(head -c 4 "$f" | od -An -tx1 | tr -d ' ')" = 7f454c46 ]; then
    strip --strip-debug "$f"
  fi
done
cp LICENSE NOTICE "$stage/"
{
  echo "commit: $(git rev-parse HEAD)"
  echo "postgres: $("$stage/pg/v18/bin/postgres" --version)"
  echo "postgres: $("$stage/pg/v19/bin/postgres" --version)"
  # an extension the compute image carries, and which version (its control file's default_version; the patch is Neon's, ported for 1.0.0)
  for v in v18 v19; do
    [ -f "$stage/ext/$v/share/postgresql/extension/vector.control" ] \
      && echo "pgvector: $(sed -n "s/^default_version = '\(.*\)'/\1/p" "$stage/ext/$v/share/postgresql/extension/vector.control") with Neon's patch, in the compute image of Postgres ${v#v}"
  done
  echo "built: $(date -u +%Y-%m-%dT%H:%M:%SZ) on $(uname -m)"
} > "$stage/PROVENANCE"
tar -C "$stage" -cf - . | zstd -T0 -10 -q -o "$out"
du -sh "$stage"/bin "$stage"/pg
rm -rf "$stage"
ls -l "$out"
