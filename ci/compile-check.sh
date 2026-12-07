#!/usr/bin/env bash
# Compile check for rust/CrafterConnector.cs against the real Rust and Oxide assemblies, the way Oxide compiles a
# plugin on a server. Runs in GitHub Actions (ci.yml / release.yml); not meant for laptops.
#
# Downloads only RustDedicated_Data/Managed/*.dll of the Rust dedicated server (Steam app 258550, anonymous login,
# a few hundred MB instead of the full ~10 GB server) with DepotDownloader, then lays the Oxide.Rust release
# (patched Assembly-CSharp.dll + Oxide.*.dll) on top. Everything is cached in the given directory between runs.
#
# Usage: compile-check.sh <cache-dir> <output-dir>
set -euo pipefail

CACHE=${1:?cache directory}
OUT=${2:?output directory}
OXIDE_VERSION=${OXIDE_VERSION:-2.0.7925}
DEPOTDOWNLOADER_VERSION=${DEPOTDOWNLOADER_VERSION:-3.4.0}
RUST_APP_ID=258550
HERE=$(cd "$(dirname "$0")" && pwd)
PLUGIN="$HERE/../CrafterConnector.cs"

mkdir -p "$CACHE" "$OUT"

if ! command -v unzip >/dev/null; then
  apt-get update -qq >/dev/null
  apt-get install -y -qq --no-install-recommends unzip >/dev/null
fi

case "$(uname -m)" in
  x86_64) DD_ARCH=linux-x64 ;;
  aarch64) DD_ARCH=linux-arm64 ;;
  *) echo "Unsupported architecture $(uname -m)" >&2; exit 1 ;;
esac

DD_DIR="$CACHE/tools/DepotDownloader-$DEPOTDOWNLOADER_VERSION-$DD_ARCH"
if [ ! -x "$DD_DIR/DepotDownloader" ]; then
  mkdir -p "$DD_DIR"
  curl -fsSL -o "$DD_DIR.zip" \
    "https://github.com/SteamRE/DepotDownloader/releases/download/DepotDownloader_$DEPOTDOWNLOADER_VERSION/DepotDownloader-$DD_ARCH.zip"
  unzip -q -o "$DD_DIR.zip" -d "$DD_DIR"
  rm -f "$DD_DIR.zip"
  chmod +x "$DD_DIR/DepotDownloader"
fi

echo "Fetching Rust managed assemblies (app $RUST_APP_ID, Managed/*.dll only)"
printf '%s\n' 'regex:^RustDedicated_Data/Managed/[^/]+\.dll$' > "$CACHE/filelist.txt"
"$DD_DIR/DepotDownloader" -app "$RUST_APP_ID" -os linux -filelist "$CACHE/filelist.txt" -dir "$CACHE/rust" \
  | grep -E '^(Depot|Total|Got|Downloading|Manifest)' || true
test -f "$CACHE/rust/RustDedicated_Data/Managed/Assembly-CSharp.dll" \
  || { echo "Rust assemblies were not downloaded" >&2; exit 1; }

OXIDE_ZIP="$CACHE/Oxide.Rust-$OXIDE_VERSION-linux.zip"
if [ ! -f "$OXIDE_ZIP" ]; then
  curl -fsSL -o "$OXIDE_ZIP.part" \
    "https://github.com/OxideMod/Oxide.Rust/releases/download/$OXIDE_VERSION/Oxide.Rust-linux.zip"
  mv "$OXIDE_ZIP.part" "$OXIDE_ZIP"
fi

MANAGED="$CACHE/managed"
rm -rf "$MANAGED"
mkdir -p "$MANAGED"
cp "$CACHE"/rust/RustDedicated_Data/Managed/*.dll "$MANAGED/"
unzip -q -o -j "$OXIDE_ZIP" 'RustDedicated_Data/Managed/*.dll' -x 'RustDedicated_Data/Managed/x86/*' \
  'RustDedicated_Data/Managed/x64/*' -d "$MANAGED"
echo "Oxide.Rust $OXIDE_VERSION over the current public Rust build: $(ls "$MANAGED" | wc -l) assemblies"

# Oxide.Compiler turns \uXXXX escapes in the plugin source into raw characters before compiling, so an escaped
# line separator inside a char or string literal breaks the build on real servers (#786) while Roslyn accepts it here
if grep -n '\\u[0-9A-Fa-f]\{4\}' "$PLUGIN"; then
  echo "rust/CrafterConnector.cs: use (char)0xXXXX instead of \\uXXXX escapes (Oxide.Compiler, #786)" >&2
  exit 1
fi

DOTNET_DIR=$(dirname "$(readlink -f "$(command -v dotnet)")")
CSC=$(ls -d "$DOTNET_DIR"/sdk/*/Roslyn/bincore/csc.dll | sort -V | tail -1)
# Oxide.References.dll carries its own Newtonsoft.Json; referencing Rust's copy too makes every JSON type ambiguous
# (CS0433). Plugins compile against Oxide's, so drop Rust's.
rm -f "$MANAGED/Newtonsoft.Json.dll"
REFS=()
for dll in "$MANAGED"/*.dll; do REFS+=("-r:$dll"); done

# Oxide defines OXIDE and RUST; Carbon defines CARBON (the plugin only uses it to report the platform)
for platform in OXIDE CARBON; do
  echo "Compiling CrafterConnector.cs ($platform)"
  dotnet exec "$CSC" -nologo -noconfig -nostdlib+ -target:library -langversion:9 -optimize+ \
    -nowarn:CS1701,CS1702 -define:"$platform;RUST" -out:"$OUT/CrafterConnector.$platform.dll" \
    "${REFS[@]}" "$PLUGIN"
done
echo "Rust plugin compiles against Rust + Oxide.Rust $OXIDE_VERSION"

# The optional WebSocket extension (rust/extension): a normal assembly, not sandboxed, loaded by Oxide from
# RustDedicated_Data/Managed/Oxide.Ext.CrafterConnect.dll
EXTENSION="$HERE/../extension/Oxide.Ext.CrafterConnect.cs"
echo "Compiling Oxide.Ext.CrafterConnect.dll"
dotnet exec "$CSC" -nologo -noconfig -nostdlib+ -target:library -langversion:9 -optimize+ \
  -nowarn:CS1701,CS1702 -out:"$OUT/Oxide.Ext.CrafterConnect.dll" "${REFS[@]}" "$EXTENSION"
echo "Oxide.Ext.CrafterConnect compiles against Oxide.Core $OXIDE_VERSION"
