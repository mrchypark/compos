#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
results=$(mktemp -d)
trap 'rm -rf "$results"; test ! -e "$results"' EXIT
trap 'exit 1' HUP INT TERM
sh scripts/release/ha-quorum-gate.sh "$results"
