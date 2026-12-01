#!/usr/bin/env bash
set -euo pipefail
context=$1
shift
script_dir=$(cd "$(dirname "$0")" && pwd)
maven_repository=${OUF_CI_MAVEN_REPOSITORY:-$HOME/.m2/repository}
maven_stage='^FROM maven:.* AS build[[:space:]]*$'
if ! grep -Eq "$maven_stage" "$context/Dockerfile"; then
  echo "Missing Maven build stage in $context/Dockerfile" >&2
  exit 1
fi

dockerfile=$(mktemp)
trap 'rm -f -- "$dockerfile"' EXIT
contexts=(--build-context "ouf-ci-maven-settings=$script_dir")
# Match the runner's Maven repository ID and leave the build instructions intact.
insertions=(-e "/$maven_stage/a COPY --from=ouf-ci-maven-settings maven-central-settings.xml /root/.m2/settings.xml")
if [[ -d "$maven_repository" ]]; then
  contexts+=(--build-context "ouf-ci-maven-cache=$maven_repository")
  insertions+=(-e "/$maven_stage/a COPY --from=ouf-ci-maven-cache . /root/.m2/repository/")
fi
# Historical revisions may not expose the Maven retry options.
source "$script_dir/maven-central-retry.sh"
if ! grep -Fxq 'ARG MAVEN_OPTS' "$context/Dockerfile"; then
  insertions+=(-e "/$maven_stage/a ARG MAVEN_OPTS")
fi
sed "${insertions[@]}" "$context/Dockerfile" > "$dockerfile"
docker build --build-arg "MAVEN_OPTS=${central_retry_opts[*]}" "$@" "${contexts[@]}" -f "$dockerfile" "$context"
