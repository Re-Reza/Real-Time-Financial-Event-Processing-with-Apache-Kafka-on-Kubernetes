#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
profile=${PROFILE:-finance}
image="${IMAGE:-finance-kafka:1.0.0}"
[[ "$image" =~ ^[A-Za-z0-9._:/@-]+$ ]] || { echo 'Invalid image'; exit 2; }
context=$(kubectl config current-context)
[[ $context == "$profile" ]] || { echo "Expected context $profile, found $context"; exit 2; }
if [[ ${BUILD:-1} == 1 ]]; then
  minikube -p "$profile" image build -t "$image" .
fi
k=(kubectl -n finance)
kubectl create namespace finance --dry-run=client -o yaml | kubectl apply -f -
if ! "${k[@]}" get secret db-auth >/dev/null 2>&1; then
  openssl rand -hex 24 | tr -d '\n' | "${k[@]}" create secret generic db-auth --from-file=PGPASSWORD=/dev/stdin
fi
manifest=$(mktemp)
trap 'rm -f "$manifest"' EXIT
kubectl kustomize k8s | sed "s|image: finance-kafka:1.0.0|image: $image|g" >"$manifest"
"${k[@]}" delete job bootstrap --ignore-not-found --wait
"${k[@]}" apply -f "$manifest" -l 'phase!=app'
for sts in postgres kafka; do "${k[@]}" rollout status "statefulset/$sts" --timeout=420s; done
"${k[@]}" wait --for=condition=complete job/bootstrap --timeout=420s || {
  "${k[@]}" logs job/bootstrap --tail=50; exit 1;
}
"${k[@]}" logs job/bootstrap
"${k[@]}" apply -f "$manifest" -l 'phase=app'
# Reload the same local tag and ConfigMap on subsequent deploys.
"${k[@]}" rollout restart deployment -l phase=app
for d in producer analytics fraud; do "${k[@]}" rollout status "deployment/$d" --timeout=300s; done
"${k[@]}" get pods,svc,pvc
"${k[@]}" get deployments,statefulsets,jobs -o 'custom-columns=NAME:.metadata.name,IMAGE:.spec.template.spec.containers[*].image'
"${k[@]}" exec deployment/producer -- node scripts/check.js status smoke
