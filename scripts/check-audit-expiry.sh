#!/usr/bin/env bash
# Fails when an advisory exception in .cargo/audit.toml is past the date it
# expires: by then it is fixed, or looked at again and its date moved.
set -euo pipefail

today=$(date -u +%F)
expired=$(grep -n -o 'Expires [0-9]\{4\}-[0-9]\{2\}-[0-9]\{2\}' .cargo/audit.toml \
  | awk -v today="$today" '$2 < today' || true)
if [[ -n "$expired" ]]; then
  echo "::error::advisory exceptions past their expiry in .cargo/audit.toml (line:date):"
  echo "$expired"
  exit 1
fi
echo "no advisory exception is past its expiry"
