#!/usr/bin/env sh
# Pack every npm package, then install the current platform package and the
# launcher from those tarballs. No registry access or publishing is required.
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
if [ ! -d "$root/dist/npm/primectl" ]; then
  "$root/scripts/build-release.sh"
fi
packs="$root/dist/npm-packs"
smoke="$root/dist/npm-smoke"
rm -rf "$packs" "$smoke"
mkdir -p "$packs" "$smoke"

pack() {
  package_dir=$1
  (
    cd "$package_dir"
    npm pack --dry-run --ignore-scripts >/dev/null 2>&1
    npm pack --ignore-scripts >/dev/null 2>&1
    set -- ./*.tgz
    mv "$1" "$packs/"
  )
}

for target in darwin-arm64 darwin-x64 linux-arm64 linux-x64; do
  pack "$root/dist/npm/$target"
done
pack "$root/dist/npm/primectl"

host=$(node -p 'process.platform + "-" + process.arch')
case "$host" in
  darwin-arm64|darwin-x64|linux-arm64|linux-x64) ;;
  *) echo "npm smoke test is unsupported on host $host" >&2; exit 2 ;;
esac
platform_tar=$(find "$packs" -name "primectl-$host-*.tgz" -print -quit)
launcher_tar=$(find "$packs" -name 'primectl-0.1.0.tgz' -print -quit)
if [ -z "$platform_tar" ] || [ -z "$launcher_tar" ]; then
  echo "expected npm tarballs were not created" >&2
  exit 1
fi

(
  cd "$smoke"
  npm init -y >/dev/null
  npm install --ignore-scripts --no-audit --no-fund "$platform_tar" "$launcher_tar" >/dev/null
  ./node_modules/.bin/primectl --version | grep -Fx 'v0.1.0' >/dev/null
  node - "$root/dist/npm/primectl/bin/primectl.js" <<'NODE'
const launcher = require(process.argv[2]);
for (const args of [['freebsd', 'x64'], ['linux', 'arm64']]) {
  try {
    launcher.resolveBinary(...args);
    throw new Error(`expected ${args.join('/')} to fail`);
  } catch (error) {
    if (!/does not support|could not find its optional package/.test(error.message)) throw error;
  }
}
NODE
)

printf 'Packed and smoke-tested npm packages in %s\n' "$packs"
