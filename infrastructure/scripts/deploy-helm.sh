#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
HELM_DIR="$ROOT/infrastructure/helm"

command -v helm >/dev/null
command -v kubectl >/dev/null

echo "=== CURRENT HELM RELEASES ==="
helm list -A

echo "=== DECLARED HELM VERSIONS ==="
cat "$HELM_DIR/versions.yaml"

echo "=== HELM VALUES FILES ==="
find "$HELM_DIR" -maxdepth 2 -type f -name '*.yaml' | sort

echo "=== HELM PLAN COMPLETE ==="
echo "No cluster changes were applied."
