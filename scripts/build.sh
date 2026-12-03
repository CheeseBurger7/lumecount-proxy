#!/usr/bin/env sh
# Builds the capture proxy for every supported platform and writes a
# SHA256SUMS file next to the binaries. The build is reproducible: the same
# commit, version and Go toolchain give byte-identical binaries, so anyone
# can rebuild a release and compare checksums.
#
# Usage: scripts/build.sh v1.2.3 [outdir]
# Output: <outdir>/lumecount-proxy_<version>_<os>_<arch>[.exe] and
#         <outdir>/SHA256SUMS (default outdir: dist/<version>)
set -eu

version="${1:-}"
case "$version" in
  v[0-9]*.[0-9]*.[0-9]*) ;;
  *) echo "usage: $0 vMAJOR.MINOR.PATCH [outdir]" >&2; exit 2 ;;
esac
# Reject anything but a plain semver tag with an optional pre-release, so
# the version cannot carry spaces or quotes into -ldflags or file names.
if ! printf '%s' "$version" | grep -Eq '^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?$'; then
  echo "version must look like v1.2.3 or v1.2.3-rc.1, got: $version" >&2
  exit 2
fi
out="${2:-dist/$version}"

platforms="linux/amd64 linux/arm64 darwin/amd64 darwin/arm64 windows/amd64 windows/arm64"

rm -rf "$out"
mkdir -p "$out"
for p in $platforms; do
  goos="${p%/*}"
  goarch="${p#*/}"
  name="lumecount-proxy_${version}_${goos}_${goarch}"
  [ "$goos" = windows ] && name="$name.exe"
  echo "building $name"
  CGO_ENABLED=0 GOOS="$goos" GOARCH="$goarch" go build \
    -trimpath -buildvcs=false \
    -ldflags "-s -w -buildid= -X main.version=$version" \
    -o "$out/$name" ./cmd/lumecount-proxy
done

cd "$out"
if command -v sha256sum >/dev/null 2>&1; then
  sha256sum lumecount-proxy_* > SHA256SUMS
else
  shasum -a 256 lumecount-proxy_* > SHA256SUMS
fi
echo "wrote $out/SHA256SUMS"
