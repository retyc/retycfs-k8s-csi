#!/bin/sh
# Fails when the retyc-cli core library the driver links (go.mod: github.com/retyc/retyc-cli/core)
# is not the same release as the mount pods' image (values.yaml: mount.image), as the chart renders
# it into mount.json: vX.Y.Z of the module against the tag vX.Y.Z of the image. Needs helm and the
# chart's dependencies (helm dependency build). Runs from the root of the repository whatever the
# current directory: relative arguments are taken from there.
set -eu
cd "$(dirname "$0")/../.."

chart=${1:-charts/retycfs-csi}
gomod=${2:-go.mod}
module=github.com/retyc/retyc-cli/core

# The require line, in a block or alone: "<module> vX.Y.Z" (a trailing "// indirect" is ignored). A
# replace directive ("<module> => ../path") is skipped: only a vX.Y.Z following the module counts.
version=$(awk -v m="$module" '{ for (i = 1; i < NF; i++) if ($i == m && $(i + 1) ~ /^v[0-9]/) { print $(i + 1); exit } }' "$gomod")
[ -n "$version" ] || {
  echo "::error file=$gomod::no requirement on $module: the driver must link the retyc-cli core library"
  exit 1
}

# A replace of the module links another code than the release named above: fine for local work on
# both repositories, never to merge (the image build and the CI cannot reach a local path).
if awk -v m="$module" '$1 == "replace" && $2 == m { f = 1 } END { exit !f }' "$gomod"; then
  echo "::error file=$gomod::$module is replaced: release the core and require it instead"
  exit 1
fi

image=$(helm template check "$chart" --show-only templates/mount-config.yaml |
  sed -n 's/^ *"image": *"\(.*\)",\{0,1\}$/\1/p')
[ -n "$image" ] || { echo "::error::no image in the rendered mount.json"; exit 1; }

tag=${image##*:}
if [ "$tag" != "$version" ]; then
  echo "::error file=$chart/values.yaml::mount.image is $image, $gomod requires $module $version: bump both together"
  exit 1
fi
echo "retyc-cli $version in both $gomod (core library) and the chart ($image)"
