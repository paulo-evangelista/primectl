#!/usr/bin/env sh
# Build reproducible release artifacts and staged npm packages. This script
# writes only to dist/, which is intentionally ignored.
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
version=${VERSION:-v0.1.0}
case "$version" in
  v[0-9]*.[0-9]*.[0-9]*) ;;
  *) echo "VERSION must be a v-prefixed semver (for example v0.1.0)" >&2; exit 2 ;;
esac
out="$root/dist"
staging="$out/npm"
release="$out/release"
rm -rf "$out"
mkdir -p "$staging" "$release"

build_target() {
  target_os=$1
  npm_arch=$2
  go_arch=$3
  target="$target_os-$npm_arch"
  binary="$out/bin/$target/primectl"
  package_dir="$staging/$target"
  archive_dir="$release/primectl-$version-$target"

  mkdir -p "$(dirname -- "$binary")" "$package_dir/bin" "$archive_dir"
  (
    cd "$root"
    CGO_ENABLED=0 GOOS="$target_os" GOARCH="$go_arch" \
      go build -trimpath -buildvcs=false \
      -ldflags="-s -w -buildid= -X main.version=$version" \
      -o "$binary" ./cmd/primectl
  )
  chmod 0755 "$binary"
  cp "$binary" "$package_dir/bin/primectl"
  cp "$root/npm/platform/$target/package.json" "$package_dir/package.json"
  cp "$root/npm/platform/$target/README.md" "$package_dir/README.md"
  cp "$root/LICENSE" "$package_dir/LICENSE"
  # The release archive is intentionally a portable native distribution, not
  # an npm package: binary plus the project license and usage documentation.
  cp "$binary" "$archive_dir/primectl"
  cp "$root/LICENSE" "$archive_dir/LICENSE"
  cp "$root/README.md" "$archive_dir/README.md"
  find "$package_dir" "$archive_dir" -exec touch -t 200001010000 {} +
  (
    cd "$release"
    tar -cf - "primectl-$version-$target" | gzip -n > "primectl-$version-$target.tar.gz"
  )
  rm -rf "$archive_dir"
}

build_target darwin arm64 arm64
build_target darwin x64 amd64
build_target linux arm64 arm64
build_target linux x64 amd64

# Stage the launcher separately. Its optional dependencies remain exact and
# require no JavaScript runtime dependencies.
mkdir -p "$staging/primectl"
cp -R "$root/npm/primectl/." "$staging/primectl/"
find "$staging/primectl" -exec touch -t 200001010000 {} +

(
  cd "$release"
  shasum -a 256 ./*.tar.gz > SHA256SUMS
)

printf 'Built %s artifacts in %s\n' "$version" "$out"
