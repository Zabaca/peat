#!/usr/bin/env bash
# An unreleased ("edge") build of Peat: the files a release carries (the install file peat.yaml, the image map images.json, and the peat
# command with SHA256SUMS) for a commit of main, with no GitHub release made. Every merge to main that publishes images keeps these files
# as its CI run's artifacts, made by the same jobs that make a release's (`peat-install`, `peat-command`); this finds the run and downloads them.
#
# Needs the GitHub CLI (`gh`), signed in as any GitHub account: GitHub serves a run's artifacts only to a signed-in user, even for a public
# repository. The artifacts are kept 90 days (the install file) and 30 days (the command); the images are not removed.
#
# Usage: edge.sh [<commit of main> | latest] [<folder>]
#   latest (the default)  the newest merge to main that published images (a merge of prose only publishes none, and is passed over)
#   <commit>              that commit's own run, by its full or abbreviated hash; refused if it published no images or its files are gone
#   <folder>              where the files go (default ./peat-edge/<commit>)
# Writes <folder>/peat.yaml, images.json, and peat (the command for this machine; the other platforms' are in <folder>/peat-command/).
# Then: kubectl apply --server-side -f <folder>/peat.yaml, and set the Platform's `release` to the commit hash printed (guide/upgrading.md).
set -euo pipefail
repo=Zabaca/peat
want=${1:-latest}
if [ "$want" != latest ]; then
  [[ $want =~ ^[0-9a-f]{7,40}$ ]] || { echo "a commit is 'latest' or at least 7 hex characters of its hash, not '$want'" >&2; exit 1; }
fi
out_arg=${2:-}
command -v gh >/dev/null || { echo "edge.sh needs the GitHub CLI (gh), signed in: https://cli.github.com" >&2; exit 1; }

# the runs of main's merges, newest first: "<run id> <full commit hash>", only those that finished green
runs=$(gh run list -R "$repo" -w peat-ci.yml -b main -e push -s success -L 200 --json databaseId,headSha --jq '.[] | "\(.databaseId) \(.headSha)"')

have_files() { # <run id>: does it hold both artifacts, unexpired?
  local names
  names=$(gh api "repos/$repo/actions/runs/$1/artifacts?per_page=100" --jq '.artifacts[] | select(.expired == false) | .name')
  grep -qx peat-install <<<"$names" && grep -qx peat-command <<<"$names"
}

run=; sha=
while read -r id head; do
  [ -n "$id" ] || continue
  if [ "$want" = latest ]; then
    have_files "$id" && { run=$id; sha=$head; break; }
  elif [[ $head == "$want"* ]]; then
    have_files "$id" && { run=$id; sha=$head; break; }
    echo "the run of $head published no images (a change to prose only publishes none) or its files have expired; try an earlier commit, or 'latest'" >&2
    exit 1
  fi
done <<<"$runs"
[ -n "$run" ] || { echo "no run of main among the last 200 successful ones holds an edge build for '$want'" >&2; exit 1; }

dir=${out_arg:-./peat-edge/$sha}
# a folder used before holds an earlier build: clear what this script writes, so a stale peat-command can never be mistaken for the new one
rm -rf "$dir/peat-command" "$dir/.download" "$dir/peat" "$dir/peat.yaml" "$dir/images.json"
mkdir -p "$dir"
gh run download "$run" -R "$repo" -n peat-install -n peat-command -D "$dir/.download"
mv "$dir/.download/peat-install/"* "$dir/"
mv "$dir/.download/peat-command" "$dir/peat-command"
rm -r "$dir/.download"

case "$(uname -s)-$(uname -m)" in
  Linux-x86_64) target=linux-x64 ;;
  Linux-aarch64 | Linux-arm64) target=linux-arm64 ;;
  Darwin-x86_64) target=darwin-x64 ;;
  Darwin-arm64) target=darwin-arm64 ;;
  *) target= ;;
esac
if [ -n "$target" ]; then
  (cd "$dir/peat-command" && grep " peat-$target\$" SHA256SUMS | { if command -v sha256sum >/dev/null; then sha256sum -c -; else shasum -a 256 -c -; fi; })
  cp "$dir/peat-command/peat-$target" "$dir/peat"
  chmod +x "$dir/peat"
fi

echo
echo "edge build of main at $sha (CI run $run), in $dir:"
echo "  peat.yaml    install file:  kubectl apply --server-side -f $dir/peat.yaml"
echo "  images.json  every image by digest"
[ -z "$target" ] || echo "  peat         the command for this machine ($target): $dir/peat status"
echo "then set the Platform's release to $sha (kubectl patch platform peat --type merge -p '{\"spec\":{\"release\":\"$sha\"}}')"
