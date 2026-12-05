#!/usr/bin/env bash
# Validate the exact optional-adapter build before installing it on a test proxy.
set -euo pipefail

usage() {
  echo "Usage: $0 <vpp-virtual-limbo-build.zip> [expected-commit-sha]" >&2
  exit 2
}
[[ $# -ge 1 && $# -le 2 ]] || usage
archive="$1"
expected="${2:-}"
[[ -f "$archive" ]] || { echo "Missing artifact ZIP: $archive" >&2; exit 1; }
command -v unzip >/dev/null || { echo "unzip is required" >&2; exit 1; }
command -v jar >/dev/null || { echo "JDK jar command is required" >&2; exit 1; }
unzip -tqq "$archive" || { echo "Corrupt artifact ZIP" >&2; exit 1; }
# Reject absolute and traversal paths before extracting a CI artifact.
mapfile -t entries < <(unzip -Z -1 "$archive")
[[ "${#entries[@]}" -ge 1 ]] || { echo "Empty artifact ZIP" >&2; exit 1; }
# ZIP permits duplicate names, which can hide replacement payloads during extraction.
declare -A seen_entries=()
for entry in "${entries[@]}"; do
  if [[ -v 'seen_entries[$entry]' ]]; then
    echo "Duplicate artifact entry: $entry" >&2
    exit 1
  fi
  seen_entries["$entry"]=1
done
for entry in "${entries[@]}"; do
  [[ "$entry" != /* && "$entry" != *\\* && "$entry" != *"../"* && "$entry" != ".." && "$entry" != *"/.." && "$entry" != *"//"* ]] || {
    echo "Unsafe artifact entry: $entry" >&2
    exit 1
  }
  case "$entry" in
    *-shaded.jar|virtual-limbo-build.sha|*.xml|*/|*/surefire-reports/*) ;;
    *) echo "Unexpected artifact entry: $entry" >&2; exit 1 ;;
  esac
done
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
unzip -q "$archive" -d "$tmp"
mapfile -d '' jars < <(find "$tmp" -type f -name '*-shaded.jar' -print0)
[[ "${#jars[@]}" -eq 1 ]] || {
  echo "Expected exactly one shaded VPP JAR, found ${#jars[@]}" >&2
  exit 1
}
plugin="${jars[0]}"
jar tf "$plugin" > "$tmp/entries"
grep -Fxq 'de/tubyoub/velocitypteropower/service/LimboApiGateway.class' "$tmp/entries" || {
  echo "Optional LimboAPI adapter is missing" >&2
  exit 1
}
if grep -Eq '^net/elytrium/limboapi/' "$tmp/entries"; then
  echo "LimboAPI classes must be provided separately, not shaded into VPP" >&2
  exit 1
fi
if [[ -n "$expected" ]]; then
  [[ "$expected" =~ ^[0-9a-fA-F]{7,40}$ ]] || { echo "Invalid expected SHA" >&2; exit 2; }
  manifest="$tmp/virtual-limbo-build.sha"
  [[ -f "$manifest" ]] || { echo "Missing build commit manifest" >&2; exit 1; }
  actual="$(tr -d '\r\n' < "$manifest")"
  [[ "$actual" =~ ^[0-9a-fA-F]{40}$ ]] || { echo "Invalid build commit manifest" >&2; exit 1; }
  [[ "${actual,,}" == "${expected,,}" || "${actual,,}" == "${expected,,}"* ]] || {
    echo "Build commit mismatch: expected $expected, found $actual" >&2
    exit 1
  }
  echo "Artifact declares workflow commit: $actual (compare run URL on GitHub Actions)"
fi
echo "PASS: optional adapter present; no bundled LimboAPI classes"
echo "JAR: $(basename "$plugin")"
sha256sum "$plugin"
echo "Install only on an isolated test Velocity proxy together with the matching LimboAPI."

# Never treat an artifact as proof that the required runtime dependency is installed.
echo "NOTE: This verifies packaging only; it does not test Velocity startup or player login."
