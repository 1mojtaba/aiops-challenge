#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
HELM="$ROOT/infrastructure/helm"

echo "Checking Helm releases..."

helm list -A

echo "Helm configuration files:"
find "$HELM" -maxdepth 2 -type f -name '*.yaml' | sort

echo "No cluster changes were applied."
echo "Review chart versions and values before deployment."
