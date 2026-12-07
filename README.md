# ArvanCloud AIOps / SRE Challenge

A production-oriented CPU-based text generation platform
deployed on Kubernetes.

## Infrastructure

- Provisioning: Kubespray v2.32.0
- Kubernetes: v1.36.4
- Container Runtime: containerd
- CNI: Cilium 1.20.2
- Observability: Hubble
- Nodes: 3 Control Plane + 3 Workers
- etcd: 3-member cluster

## Target Application

- Model: Qwen2.5-0.5B-Instruct
- Inference: vLLM
- Distributed Serving: Ray Serve
- Operator: KubeRay
- Runtime: CPU

## API Requirements

- POST /generate
- prompt input
- max_new_tokens (maximum 64)
- JSON response with text field
- OpenAI-compatible API

## Monitoring

- Prometheus or VictoriaMetrics
- Grafana
- Load Testing
- Before/After Performance Benchmarks

## Repository Structure

- infrastructure/: Kubernetes infrastructure
- kubernetes/: Kubernetes manifests
- application/: Text generation API
- tests/: API and load tests
- docs/: Architecture and operations documentation
- benchmarks/: Performance measurements

## Current Status

Kubernetes infrastructure, Cilium networking, Hubble,
DNS and etcd backup have been implemented.

Ray, vLLM, model deployment, application API and
performance monitoring remain to be implemented.

## Security

Never commit credentials, private keys, kubeconfigs,
etcd snapshots or production backups.
