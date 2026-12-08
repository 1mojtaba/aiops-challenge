#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
ANSIBLE_DIR="$ROOT/infrastructure/ansible"

cd "$ANSIBLE_DIR"

case "${1:-help}" in
    ping)
        ansible all -m ansible.builtin.ping
        ;;
    validate)
        ansible-playbook playbooks/validate-server.yml
        ;;
    inventory)
        ansible-inventory --graph
        ;;
    preflight)
        ansible-playbook playbooks/pre-setup-server.yml --syntax-check
        ;;
    helm-plan)
        "$ROOT/infrastructure/scripts/deploy-helm.sh"
        ;;
    add-worker)
        shift
        ansible-playbook playbooks/add-worker.yml "$@"
        ;;
    remove-worker)
        NODE="${2:-}"
        if [[ -z "$NODE" || "${3:-}" != "--confirm" ]]; then
            echo "Usage: aiopsctl.sh remove-worker NODE --confirm"
            exit 2
        fi
        ansible-playbook playbooks/remove-node.yml \
            -e "target_node=$NODE" \
            -e "confirm_remove_node=true"
        ;;
    help|*)
        echo "AIOps Infrastructure Controller"
        echo "ping"
        echo "validate"
        echo "inventory"
        echo "preflight"
        echo "helm-plan"
        echo "add-worker"
        echo "remove-worker NODE --confirm"
        ;;
esac
