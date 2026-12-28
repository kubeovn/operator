#!/usr/bin/env bash
set -euo pipefail

readonly default_namespace="kube-ovn-operator-system"
readonly operator_service_account="kube-ovn-operator"

if [[ $# -ne 1 ]]; then
  printf 'error: exactly one Kubernetes namespace is required\n' >&2
  printf 'usage: bash %s <namespace>\n' "${0##*/}" >&2
  exit 1
fi

namespace=$1
if [[ ! "$namespace" =~ ^[a-z0-9]([-a-z0-9]*[a-z0-9])?$ || ${#namespace} -gt 63 ]]; then
  printf 'error: invalid Kubernetes namespace %q: expected a DNS-1123 label of at most 63 lowercase letters, digits or hyphens\n' "$namespace" >&2
  exit 1
fi

script_dir=${BASH_SOURCE[0]%/*}
if [[ "$script_dir" == "${BASH_SOURCE[0]}" ]]; then
  script_dir=.
fi
repo_root=$(cd -- "$script_dir/../.." && pwd)
source_file="$repo_root/config/olm/prerequisites.yaml"
if [[ ! -r "$source_file" ]]; then
  printf 'error: cannot read %s\n' "$source_file" >&2
  exit 1
fi

from="system:serviceaccount:${default_namespace}:${operator_service_account}"
to="system:serviceaccount:${namespace}:${operator_service_account}"
while IFS= read -r line || [[ -n "$line" ]]; do
  printf '%s\n' "${line//$from/$to}"
done < "$source_file"
