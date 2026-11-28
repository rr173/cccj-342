#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
for f in logs/ledger.pid logs/switch.pid logs/number.pid; do
  [ -f "$f" ] && kill "$(cat "$f")" 2>/dev/null || true
  rm -f "$f"
done
echo "services stopped"
