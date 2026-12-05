#!/usr/bin/env bash
# Regression tests for the artifact preflight guard. No Minecraft server required.
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
checker="$root/e2e/scripts/verify-virtual-limbo-artifact.sh"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
mkdir -p "$tmp/classes/de/tubyoub/velocitypteropower/service" "$tmp/empty"
printf 'adapter' > "$tmp/classes/de/tubyoub/velocitypteropower/service/LimboApiGateway.class"
jar cf "$tmp/good-shaded.jar" -C "$tmp/classes" .
printf '%s\n' '0123456789abcdef0123456789abcdef01234567' > "$tmp/virtual-limbo-build.sha"
(cd "$tmp" && zip -q good.zip good-shaded.jar virtual-limbo-build.sha)
bash "$checker" "$tmp/good.zip" > "$tmp/good.log"
grep -q '^PASS:' "$tmp/good.log"
bash "$checker" "$tmp/good.zip" '0123456789abcdef' > "$tmp/good.log"
if bash "$checker" "$tmp/good.zip" 'ffffffffffffffffffffffffffffffffffffffff' > "$tmp/error.log" 2>&1; then
  echo "ERROR: mismatched build commit accepted" >&2
  exit 1
fi
# Reject a JAR that does not contain the optional adapter.
jar cf "$tmp/bad-shaded.jar" -C "$tmp/empty" .
(cd "$tmp" && zip -q missing-adapter.zip bad-shaded.jar)
if bash "$checker" "$tmp/missing-adapter.zip" > "$tmp/error.log" 2>&1; then
  echo "ERROR: missing adapter accepted" >&2
  exit 1
fi
# Reject an archive containing multiple candidate plugins.
(cd "$tmp" && zip -q multiple.zip good-shaded.jar bad-shaded.jar)
if bash "$checker" "$tmp/multiple.zip" > "$tmp/error.log" 2>&1; then
  echo "ERROR: ambiguous plugin archive accepted" >&2
  exit 1
fi
# Reject an archive with the dependency shaded into VPP.
mkdir -p "$tmp/classes/net/elytrium/limboapi"
printf 'dependency' > "$tmp/classes/net/elytrium/limboapi/Embedded.class"
jar cf "$tmp/embedded-shaded.jar" -C "$tmp/classes" .
(cd "$tmp" && zip -q embedded.zip embedded-shaded.jar)
if bash "$checker" "$tmp/embedded.zip" > "$tmp/error.log" 2>&1; then
  echo "ERROR: embedded LimboAPI accepted" >&2
  exit 1
fi
# Reject missing or malformed provenance when a commit is explicitly requested.
(cd "$tmp" && zip -q no-manifest.zip good-shaded.jar)
if bash "$checker" "$tmp/no-manifest.zip" '0123456789abcdef' > "$tmp/error.log" 2>&1; then
  echo "ERROR: missing commit manifest accepted" >&2
  exit 1
fi
printf '%s\n' 'not-a-sha' > "$tmp/virtual-limbo-build.sha"
(cd "$tmp" && zip -q malformed-manifest.zip good-shaded.jar virtual-limbo-build.sha)
if bash "$checker" "$tmp/malformed-manifest.zip" '0123456789abcdef' > "$tmp/error.log" 2>&1; then
  echo "ERROR: malformed commit manifest accepted" >&2
  exit 1
fi
printf '%s\n' '0123456789abcdef0123456789abcdef01234567' > "$tmp/virtual-limbo-build.sha"
# Reject nested unexpected payloads, even when the plugin JAR is valid.
mkdir -p "$tmp/unexpected"
printf 'payload' > "$tmp/unexpected/payload.txt"
(cd "$tmp" && zip -q unexpected.zip good-shaded.jar unexpected/payload.txt)
if bash "$checker" "$tmp/unexpected.zip" > "$tmp/error.log" 2>&1; then
  echo "ERROR: unexpected payload accepted" >&2
  exit 1
fi
# Reject ZIP traversal entries without writing outside the extraction directory.
python3 - "$tmp/traversal.zip" "$tmp/good-shaded.jar" <<'PY'
import sys
import zipfile
with zipfile.ZipFile(sys.argv[1], "w") as archive:
    archive.write(sys.argv[2], arcname="good-shaded.jar")
    archive.writestr("../escape.txt", "should never be extracted")
PY
if bash "$checker" "$tmp/traversal.zip" > "$tmp/error.log" 2>&1; then
  echo "ERROR: traversal entry accepted" >&2
  exit 1
fi
# Reject absolute-path and backslash ZIP entries before extraction.
python3 - "$tmp/absolute.zip" "$tmp/backslash.zip" "$tmp/good-shaded.jar" <<'PY'
import sys
import zipfile
for output, entry in ((sys.argv[1], "/tmp/escape.txt"), (sys.argv[2], r"folder\\escape.txt")):
    with zipfile.ZipFile(output, "w") as archive:
        archive.write(sys.argv[3], arcname="good-shaded.jar")
        archive.writestr(entry, "unsafe")
PY
for archive in absolute backslash; do
  if bash "$checker" "$tmp/$archive.zip" > "$tmp/error.log" 2>&1; then
    echo "ERROR: $archive path accepted" >&2
    exit 1
  fi
done
# ZIP files can contain duplicate filenames with different bytes; reject ambiguity.
python3 - "$tmp/duplicate.zip" "$tmp/good-shaded.jar" <<'PY'
import sys
import warnings
import zipfile
with warnings.catch_warnings():
    warnings.simplefilter("ignore", UserWarning)
    with zipfile.ZipFile(sys.argv[1], "w") as archive:
        archive.write(sys.argv[2], arcname="good-shaded.jar")
        archive.write(sys.argv[2], arcname="good-shaded.jar")
PY
if bash "$checker" "$tmp/duplicate.zip" > "$tmp/error.log" 2>&1; then
  echo "ERROR: duplicate ZIP entry accepted" >&2
  exit 1
fi
# Reject corrupt ZIP archives before attempting extraction.
printf 'not a zip archive' > "$tmp/corrupt.zip"
if bash "$checker" "$tmp/corrupt.zip" > "$tmp/error.log" 2>&1; then
  echo "ERROR: corrupt archive accepted" >&2
  exit 1
fi
# Reject malformed provenance input rather than suggesting it was verified.
if bash "$checker" "$tmp/good.zip" 'not-a-commit' > "$tmp/error.log" 2>&1; then
  echo "ERROR: malformed commit SHA accepted" >&2
  exit 1
fi
echo "PASS: valid artifact accepted; invalid packages and malformed commit input rejected"
