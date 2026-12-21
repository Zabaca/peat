#!/usr/bin/env bash
# CI (the promote job): a release made from images that are already published. A commit of main gets its images under its own hash
# only after every suite and the install test passed on them (the publish job), so a release whose tree differs from that commit's in
# nothing an image or a test reads puts those very images under the release's tag, and builds and tests nothing again. For each name:
#   1. <source tag> must be an index of exactly one linux/arm64 and one linux/amd64 image.
#   2. <tag>, where it exists, must already hold those two images: then it is left alone, so a rerun is harmless; anything else under
#      it fails the job before anything is written.
#   3. Every name is looked at before any <tag> is made; then each index is made from the two images by digest, read back and checked.
# With PEAT_DIGESTS naming a file, a line "<name> <index digest>" is added to it for each name (image-map.sh makes the release's image
# map from it), as push-images.sh does. Tested by test-push-images.sh.
# Usage: [PEAT_DIGESTS=<file>] promote-images.sh <registry path, e.g. ghcr.io/zabaca/peat> <source tag> <tag>
set -euo pipefail
dest=${1:?registry path}; source=${2:?source tag}; tag=${3:?tag}
names=(storage compute-pg18 compute-pg19 control)
arches=(arm64 amd64)
summary=${GITHUB_STEP_SUMMARY:-/dev/null}
fail() { echo "::error::$*"; exit 1; }
inspect_raw() { docker buildx imagetools inspect --raw "$1"; }
# arch_digest <json of an index> <arch>: the one linux/<arch> image's digest, or what was found in its place
arch_digest() { echo "$1" | jq -r --arg a "$2" '[.manifests[]? | select(.platform.os == "linux" and .platform.architecture == $a) | .digest] | join(",")'; }

declare -A digest=() index=() done_already=()
err=$(mktemp)
for name in "${names[@]}"; do
  raw=$(inspect_raw "$dest/$name:$source" 2>"$err") || { cat "$err"; fail "$dest/$name:$source cannot be read: no release is made from it"; }
  [ "$(echo "$raw" | jq '.manifests | length')" = 2 ] || fail "$dest/$name:$source is not an index of exactly two images"
  for arch in "${arches[@]}"; do
    d=$(arch_digest "$raw" "$arch")
    [[ $d =~ ^sha256:[0-9a-f]{64}$ ]] || fail "$dest/$name:$source has no single linux/$arch image ('$d')"
    digest[$name,$arch]=$d
  done
  if raw=$(inspect_raw "$dest/$name:$tag" 2>"$err"); then
    for arch in "${arches[@]}"; do
      [ "$(echo "$raw" | jq '.manifests | length')" = 2 ] && [ "$(arch_digest "$raw" "$arch")" = "${digest[$name,$arch]}" ] \
        || fail "$dest/$name:$tag exists and is not the images of $source; not overwriting it"
    done
    done_already[$name]=1
    echo "$dest/$name:$tag is already published and is the images of $source: leaving it"
  elif grep -qi 'not found' "$err"; then
    echo "$dest/$name:$tag is not published yet"
  else
    cat "$err"
    fail "could not tell whether $dest/$name:$tag exists"
  fi
done

for name in "${names[@]}"; do
  if [ -z "${done_already[$name]:-}" ]; then
    docker buildx imagetools create --tag "$dest/$name:$tag" "$dest/$name@${digest[$name,arm64]}" "$dest/$name@${digest[$name,amd64]}"
  fi
  readback=$(inspect_raw "$dest/$name:$tag")
  [ "$(echo "$readback" | jq '.manifests | length')" = 2 ] || fail "$dest/$name:$tag read back with other than two images"
  for arch in "${arches[@]}"; do
    [ "$(arch_digest "$readback" "$arch")" = "${digest[$name,$arch]}" ] || fail "$dest/$name:$tag read back with another linux/$arch image than $source's"
  done
  index[$name]=$(docker buildx imagetools inspect --format '{{json .Manifest}}' "$dest/$name:$tag" | jq -r .digest)
  [[ ${index[$name]} =~ ^sha256:[0-9a-f]{64}$ ]] || fail "$dest/$name:$tag read back with no index digest ('${index[$name]}')"
  echo "$dest/$name:$tag is ${index[$name]}: arm64 ${digest[$name,arm64]}, amd64 ${digest[$name,amd64]} (the images of $source)"
  [ -z "${PEAT_DIGESTS:-}" ] || echo "$name ${index[$name]}" >> "$PEAT_DIGESTS"
done
{
  echo "### Published from the images of $source"
  echo
  echo "| Image | Tag | Index digest | arm64 digest | amd64 digest |"
  echo "|---|---|---|---|---|"
  for name in "${names[@]}"; do echo "| $dest/$name | $tag | ${index[$name]} | ${digest[$name,arm64]} | ${digest[$name,amd64]} |"; done
} >> "$summary"
