#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
: "${IMAGE:?Set IMAGE to your registry path with a version tag}"
[[ $IMAGE == */*:* ]] || { echo 'Supply registry/user/repository:tag'; exit 2; }
docker build --tag "$IMAGE" .
docker push "$IMAGE"
docker image inspect "$IMAGE" --format '{{json .RepoDigests}}'
