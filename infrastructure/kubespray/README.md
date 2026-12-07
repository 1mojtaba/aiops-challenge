# Kubernetes Infrastructure

## Platform

- Provisioning: Kubespray
- Kubernetes: v1.36.4
- Container Runtime: containerd 2.3.5
- CNI: Cilium 1.20.2
- Observability: Hubble
- Control Plane: 3 nodes
- Workers: 3 nodes

## Network

- Internal network: 10.20.0.0/24
- Pod CIDR: 10.233.64.0/18

## API Server Bind Addresses

- master-1: 10.20.0.134
- master-2: 10.20.0.118
- master-3: 10.20.0.154

## Security

- API Server uses Node,RBAC authorization.
- NodeRestriction admission plugin is enabled.
- API Server listeners are configured on private addresses.
- Hubble Relay TLS is enabled.
- Sensitive credentials and backups are excluded from Git.

## Status

The six-node Kubernetes cluster was verified healthy.
