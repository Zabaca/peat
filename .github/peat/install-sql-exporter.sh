#!/usr/bin/env bash
# CI (GitHub-hosted ubuntu-24.04 runners): sql_exporter, for the regression suite's
# test_sql_exporter_metrics_e2e. With a sql_exporter on PATH the test runs it as a process
# (SqlExporterNativeRunner); without one it starts Docker Hub's image through testcontainers,
# which first pulls testcontainers/ryuk, and a runner whose Docker Hub login is refused then
# fails the test. The binary is the release the compute image carries, checked against the
# same SHA-256 (compute/compute-node.Dockerfile); keep the version the same as there, in
# build-tools/Dockerfile and in test_runner/regress/test_compute_metrics.py.
set -euo pipefail
version=0.17.3
case "$(uname -m)" in
  x86_64) arch=amd64; sum=9a41127a493e8bfebfe692bf78c7ed2872a58a3f961ee534d1b0da9ae584aaab ;;
  aarch64) arch=arm64; sum=530e6afc77c043497ed965532c4c9dfa873bc2a4f0b3047fad367715c0081d6a ;;
  *) echo "::error::no sql_exporter for $(uname -m)"; exit 1 ;;
esac
dl=$(mktemp -d)
# retried: a 504 from GitHub's release host failed two shards of the first run on this script
curl -fsSL --retry 5 --retry-all-errors --retry-delay 5 -o "$dl/sql_exporter.tar.gz" \
  "https://github.com/burningalchemist/sql_exporter/releases/download/$version/sql_exporter-$version.linux-$arch.tar.gz"
tar xzf "$dl/sql_exporter.tar.gz" --strip-components=1 -C "$dl"
echo "$sum  $dl/sql_exporter" | sha256sum -c -
sudo install -m 0755 "$dl/sql_exporter" /usr/local/bin/sql_exporter
rm -rf "$dl"
command -v sql_exporter
