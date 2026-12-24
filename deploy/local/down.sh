#!/usr/bin/env bash
# Removes the local environment with all of its data.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
. "$here/env.sh"

k3d cluster delete "$cluster"
rm -f "$KUBECONFIG"
