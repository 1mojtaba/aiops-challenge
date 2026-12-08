
#!/usr/bin/env bash
set -euo pipefail

PUBKEY="$HOME/.ssh/id_ed25519_aiops_personal.pub"
JUMP_KEY="$HOME/.ssh/aiops_github_clean"

JUMP_HOST="94.101.184.239"
JUMP_USER="ansible"

NODES=(
  "master-2:10.20.0.118"
  "worker-1:10.20.0.177"
  "worker-2:10.20.0.145"
  "worker-3:10.20.0.156"
)

test -s "$PUBKEY"
test -s "$JUMP_KEY"

PUBLIC_KEY=$(cat "$PUBKEY")

echo "Installing personal SSH key on cluster nodes..."

for ENTRY in "${NODES[@]}"; do
    NAME="${ENTRY%%:*}"
    IP="${ENTRY##*:}"

    echo "=== $NAME ($IP) ==="

    printf '%s\n' "$PUBLIC_KEY" |
    ssh -i "$JUMP_KEY" \
      -o IdentitiesOnly=yes \
      -o StrictHostKeyChecking=yes \
      "$JUMP_USER@$JUMP_HOST" \
      "sudo -n bash -c '
        set -e
        install -d -m 700 -o ansible -g ansible /home/ansible/.ssh
        touch /home/ansible/.ssh/authorized_keys
        chown ansible:ansible /home/ansible/.ssh/authorized_keys
        chmod 600 /home/ansible/.ssh/authorized_keys
        grep -qxF \"$(cat)\" /home/ansible/.ssh/authorized_keys ||
          printf \"%s\n\" \"$(cat)\" >> /home/ansible/.ssh/authorized_keys
      '"

    echo "$NAME KEY_INSTALLED"
done

echo "SSH_KEY_INSTALLATION_COMPLETED"
