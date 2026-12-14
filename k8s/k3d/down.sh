#!/usr/bin/env bash
# Delete the local k3d cluster and everything in it.
source "$(dirname "${BASH_SOURCE[0]}")/../bin/lib.sh"
need k3d
k3d cluster delete gdelt
