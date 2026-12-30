#!/usr/bin/env bash
# Generate the OLM Classic bundle from the native SDK inputs under config/.
set -eo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$repo_root"

operator_sdk="operator-sdk"
version="1.18.0"
image_repository=""
image_tag=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --operator-sdk) operator_sdk="${2:?missing value for --operator-sdk}"; shift 2 ;;
    --version) version="${2:?missing value for --version}"; shift 2 ;;
    --image-repository) image_repository="${2:-}"; shift 2 ;;
    --image-tag) image_tag="${2:-}"; shift 2 ;;
    *) echo "bundle.sh: unknown argument: $1" >&2; exit 2 ;;
  esac
done

base_csv="config/manifests/bases/kube-ovn-operator.clusterserviceversion.yaml"
manager="config/manager/manager.yaml"
workdir="$(mktemp -d)"
trap 'rm -rf "$workdir"' EXIT
mkdir -p "$workdir/manifests/bases"

if [[ ! -f "$base_csv" || ! -f "$manager" ]]; then
  echo "bundle.sh: required native SDK inputs are missing" >&2
  exit 1
fi

default_image="$(awk '$1 == "image:" { gsub(/"/, "", $2); print $2; exit }' "$manager")"
if [[ -z "$default_image" || "${default_image##*/}" != *:* ]]; then
  echo "bundle.sh: $manager image must be tagged" >&2
  exit 1
fi
default_repository="${default_image%:*}"
default_tag="${default_image##*:}"
if [[ -z "$default_repository" || -z "$default_tag" ]]; then
  echo "bundle.sh: $manager image must include a repository and tag" >&2
  exit 1
fi
image="${image_repository:-$default_repository}:${image_tag:-$default_tag}"

# Point the temporary manager Deployment and CSV containerImage at the
# requested image. operator-sdk does not infer this annotation.
awk -v image="$image" '
  !replaced && $1 == "image:" {
    match($0, /^[[:space:]]*/)
    print substr($0, 1, RLENGTH) "image: \"" image "\""
    replaced = 1
    next
  }
  { print }
' "$manager" > "$workdir/manager.yaml"
if ! grep -Fq "image: \"$image\"" "$workdir/manager.yaml"; then
  echo "bundle.sh: manager Deployment must contain an image line" >&2
  exit 1
fi

awk -v image="$image" '{
  sub(/^    containerImage:.*/, "    containerImage: " image)
  print
}' "$base_csv" > "$workdir/manifests/bases/kube-ovn-operator.clusterserviceversion.yaml"
if ! grep -Fxq "    containerImage: $image" "$workdir/manifests/bases/kube-ovn-operator.clusterserviceversion.yaml"; then
  echo "bundle.sh: base CSV must contain a containerImage annotation line" >&2
  exit 1
fi

{
  cat "$workdir/manager.yaml"
  for file in \
    config/rbac/service_account.yaml \
    config/rbac/cluster_role.yaml \
    config/rbac/cluster_role_binding.yaml \
    config/rbac/role.yaml \
    config/rbac/role_binding.yaml \
    config/crd/bases/operator.kubeovn.io_kubeovninstallations.yaml \
    config/crd/bases/operator.kubeovn.io_ovncentralmembers.yaml \
    config/samples/operator*.yaml \
    config/scorecard/bases/config.yaml; do
    printf '\n---\n'
    cat "$file"
  done
} | "$operator_sdk" generate bundle -q \
      --overwrite \
      --version "$version" \
      --channels stable \
      --default-channel stable \
      --kustomize-dir "$workdir/manifests"

# operator-sdk v1.42.3 stamps a wall-clock createdAt CSV annotation and offers
# no flag to disable it. Drop only that optional annotation in place via a
# temporary file so repeated generation is byte-for-byte reproducible.
csv="bundle/manifests/kube-ovn-operator.clusterserviceversion.yaml"
if grep -q '^    createdAt: "' "$csv"; then
  awk '!/^    createdAt: "/' "$csv" > "$workdir/csv.yaml"
  mv "$workdir/csv.yaml" "$csv"
fi
