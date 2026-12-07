#!/usr/bin/env bash
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

KUBECONFIG="${KUBECONFIG:-$HOME/.kube/config}"
export KUBECONFIG

echo "======================================"
echo " AIOps Platform Installation"
echo "======================================"

command -v kubectl >/dev/null
command -v helm >/dev/null

kubectl cluster-info

echo "=== HELM REPOSITORIES ==="

helm repo add kuberay \
  https://ray-project.github.io/kuberay-helm/ \
  --force-update

helm repo add prometheus-community \
  https://prometheus-community.github.io/helm-charts \
  --force-update

helm repo update

echo "=== NAMESPACES ==="

kubectl create namespace ray-system \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl create namespace aiops \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl create namespace monitoring \
  --dry-run=client -o yaml | kubectl apply -f -

echo "=== KUBERAY OPERATOR ==="

helm upgrade --install kuberay-operator \
  kuberay/kuberay-operator \
  --version 1.7.0 \
  --namespace ray-system \
  --wait \
  --timeout 5m

echo "=== WAIT FOR RAY CRDS ==="

kubectl wait \
  --for=condition=Established \
  crd/rayclusters.ray.io \
  --timeout=120s

echo "=== PROMETHEUS AND GRAFANA ==="

helm upgrade --install monitoring \
  prometheus-community/kube-prometheus-stack \
  --version 94.5.0 \
  --namespace monitoring \
  --values "$ROOT/infrastructure/monitoring/values.yaml" \
  --wait \
  --timeout 15m

echo "=== APPLY RAY CLUSTER ==="

kubectl apply -f "$ROOT/kubernetes/ray/raycluster.yaml"

echo "=== APPLY VLLM ==="

kubectl apply -f "$ROOT/kubernetes/model/qwen-vllm-deployment.yaml"

kubectl apply -f "$ROOT/kubernetes/model/qwen-vllm-service.yaml"

echo "=== WAIT FOR VLLM ==="

kubectl -n aiops rollout status \
  deployment/qwen-vllm \
  --timeout=15m

echo "=== APPLY VLLM MONITORING ==="

kubectl apply -f "$ROOT/kubernetes/model/qwen-vllm-servicemonitor.yaml"

echo "=== FINAL STATUS ==="

kubectl get nodes

kubectl -n ray-system get pods

kubectl -n aiops get pods

kubectl -n monitoring get pods

echo "======================================"
echo " AIOps Platform Installation Complete"
echo "======================================"
