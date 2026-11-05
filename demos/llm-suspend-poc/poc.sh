#!/usr/bin/env bash

# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Driver for the suspend-on-egress POC on the kind cluster. See README.md.
#
# Usage: demos/llm-suspend-poc/poc.sh <command> [args]
#
#   build                 build bin/kubectl-ate; ko-build slowserver and
#                         llmwaiter and record their digests
#   deploy-server         apply slowserver (namespace poc-target, Deployment
#                         and Service "slow")
#   create                atespace, three templates with a fresh version
#                         suffix, actors poc-slow, poc-stream, poc-control,
#                         each with an allow-all-HTTP egress policy; nothing
#                         is resumed
#   state <actor>         state, worker pod, node, uid, template
#   logs <actor> [flags]  kubectl ate logs actor (default flags: -f)
#   suspend <actor>       record the hosting worker, then suspend
#                         (MODE=sync|async, default sync)
#   resume <actor>
#   worker <actor>        <namespace>/<pod> hosting the actor, or the one
#                         recorded at its last suspend
#   kill-worker <actor>   delete that worker pod
#
# Environment: KUBECTL_CONTEXT (default kind-kind), ATESPACE (default poc),
# TARGET_HOST (default: the slow Service's cluster IP), KO (default ~/go/bin/ko),
# KATE_BIN (default bin/kubectl-ate), STATE_DIR (default bin/llm-suspend-poc).

set -o errexit -o nounset -o pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
CTX=${KUBECTL_CONTEXT:-kind-kind}
ATESPACE=${ATESPACE:-poc}
# /bin/ is gitignored, so nothing here gets snapshotted.
STATE_DIR=${STATE_DIR:-$ROOT/bin/llm-suspend-poc}
IMAGES_ENV="$STATE_DIR/images.env"
KATE_BIN=${KATE_BIN:-$ROOT/bin/kubectl-ate}
TARGET_NS=poc-target
TARGET_SVC=slow
# <actor>:<template kind>
ACTORS="poc-slow:slow poc-stream:stream poc-control:control"

ALLOW_ALL_HTTP='rules:
- http: {hostnames: ["*"], ports: {all: {}}}'

die() { echo "poc.sh: $*" >&2; exit 1; }

k() { kubectl --context "$CTX" "$@"; }

build_kate() {
  echo "building $KATE_BIN" >&2
  (cd "$ROOT" && go build -o "$KATE_BIN" ./cmd/kubectl-ate)
}

kate() {
  [[ -x "$KATE_BIN" ]] || build_kate
  "$KATE_BIN" --context "$CTX" "$@"
}

load_images() {
  [[ -f "$IMAGES_ENV" ]] || die "no $IMAGES_ENV; run: $0 build"
  # shellcheck disable=SC1090
  source "$IMAGES_ENV"
}

# render <file> KEY=VALUE...: replace each ${KEY} in file.
render() {
  local file=$1 kv out
  shift
  local args=()
  for kv in "$@"; do
    args+=(-e "s|\${${kv%%=*}}|${kv#*=}|g")
  done
  out=$(sed "${args[@]}" "$file")
  # shellcheck disable=SC2016 # a literal ${
  if grep -q '\${' <<<"$out"; then
    die "unfilled placeholder in $file: $(grep -o '\${[A-Z_]*}' <<<"$out" | sort -u | tr '\n' ' ')"
  fi
  printf '%s\n' "$out"
}

ko_build() {
  # From the repo root so .ko.yaml applies.
  (cd "$ROOT" && KO_DOCKER_REPO="${KO_DOCKER_REPO:-localhost:5001}" \
    KO_DEFAULTPLATFORMS="${KO_DEFAULTPLATFORMS:-linux/arm64}" \
    "${KO:-$HOME/go/bin/ko}" build --base-import-paths "$1" | tail -n 1)
}

cmd_build() {
  mkdir -p "$STATE_DIR"
  build_kate
  local server actor
  server=$(ko_build ./demos/llm-suspend-poc/slowserver)
  actor=$(ko_build ./demos/llm-suspend-poc/llmwaiter)
  [[ "$server" == *@sha256:* ]] || die "slowserver: ko printed no digest ref: $server"
  [[ "$actor" == *@sha256:* ]] || die "llmwaiter: ko printed no digest ref: $actor"
  printf 'SERVER_IMAGE=%s\nACTOR_IMAGE=%s\n' "$server" "$actor" >"$IMAGES_ENV"
  echo "SERVER_IMAGE=$server"
  echo "ACTOR_IMAGE=$actor"
  echo "recorded in $IMAGES_ENV"
}

cmd_deploy_server() {
  load_images
  render "$HERE/slowserver.yaml.tmpl" IMAGE="$SERVER_IMAGE" | k apply -f -
  k -n "$TARGET_NS" rollout status "deploy/$TARGET_SVC" --timeout=180s
  echo "slowserver at http://$(k -n "$TARGET_NS" get svc "$TARGET_SVC" -o jsonpath='{.spec.clusterIP}')/"
}

# not_found <stderr text>: whether a kubectl-ate error was NotFound.
not_found() { grep -q 'NotFound' <<<"$1"; }

delete_actor_if_exists() {
  local actor=$1 out
  if out=$(kate get actor "$actor" -a "$ATESPACE" 2>&1); then
    :
  elif not_found "$out"; then
    return 0
  else
    die "get actor $actor: $out"
  fi
  echo "deleting existing actor $actor"
  if ! out=$(kate delete egress-policy "$actor" -a "$ATESPACE" 2>&1) &&
    ! not_found "$out" && ! grep -q 'has no egress policy' <<<"$out"; then
    die "delete egress-policy $actor: $out"
  fi
  kate delete actor "$actor" -a "$ATESPACE"
  for _ in $(seq 1 60); do
    if ! out=$(kate get actor "$actor" -a "$ATESPACE" 2>&1) && not_found "$out"; then
      return 0
    fi
    sleep 2
  done
  die "actor $actor still exists 120s after delete"
}

cmd_create() {
  load_images
  mkdir -p "$STATE_DIR"
  local host=${TARGET_HOST:-}
  if [[ -z "$host" ]]; then
    host=$(k -n "$TARGET_NS" get svc "$TARGET_SVC" -o jsonpath='{.spec.clusterIP}') ||
      die "no Service $TARGET_NS/$TARGET_SVC; run: $0 deploy-server"
  fi
  local version=${VERSION:-$(date +%m%d-%H%M%S)}
  local out pair actor kind template file

  if ! out=$(kate get atespace "$ATESPACE" 2>&1); then
    not_found "$out" || die "get atespace $ATESPACE: $out"
    kate create atespace "$ATESPACE"
  fi

  for pair in $ACTORS; do
    actor=${pair%%:*}
    kind=${pair#*:}
    template="llmwait-$kind-$version"
    file="$STATE_DIR/$template.yaml"
    render "$HERE/llmwaiter-$kind-template.yaml.tmpl" \
      ATESPACE="$ATESPACE" VERSION="$version" IMAGE="$ACTOR_IMAGE" TARGET_HOST="$host" >"$file"
    kate create actor-template -f "$file" >/dev/null
    delete_actor_if_exists "$actor"
    kate create actor "$actor" -a "$ATESPACE" --template "$template" >/dev/null
    printf '%s\n' "$ALLOW_ALL_HTTP" | kate create egress-policy "$actor" -a "$ATESPACE" -f - >/dev/null
    rm -f "$STATE_DIR/$actor.lastworker"
    echo "actor $ATESPACE/$actor  template $template  ($file)"
  done
  echo "target: http://$host/   nothing is resumed yet; see README.md for the scenarios"
}

# worker_of <actor>: "<namespace>/<pod>" of the hosting worker, or empty.
worker_of() {
  kate get actor "$1" -a "$ATESPACE" -o json |
    jq -r '.status.workerAssignment // {} | select((.workerPod // "") != "") | "\(.workerNamespace)/\(.workerPod)"'
}

cmd_state() {
  kate get actor "$1" -a "$ATESPACE" -o json | jq -r '[
    "state=" + (.status.state // "ACTOR_STATE_UNSPECIFIED"),
    "worker=" + ((.status.workerAssignment.workerNamespace // "") + "/" + (.status.workerAssignment.workerPod // "")),
    "node=" + (.status.assignedNode // ""),
    "uid=" + (.metadata.uid // ""),
    "template=" + (.actorTemplate.name // "")
  ] | join("  ")'
}

cmd_logs() {
  local actor=$1
  shift
  [[ $# -gt 0 ]] || set -- -f
  kate logs actor "$actor" -a "$ATESPACE" "$@"
}

cmd_suspend() {
  local actor=$1 w
  mkdir -p "$STATE_DIR"
  w=$(worker_of "$actor")
  if [[ -n "$w" ]]; then
    echo "$w" >"$STATE_DIR/$actor.lastworker"
    echo "hosting worker: $w"
  fi
  kate suspend actor "$actor" -a "$ATESPACE" --mode="${MODE:-sync}"
}

cmd_resume() {
  kate resume actor "$1" -a "$ATESPACE"
}

# known_worker <actor>: the hosting worker, else the one recorded at suspend.
known_worker() {
  local actor=$1 w
  w=$(worker_of "$actor")
  if [[ -z "$w" && -f "$STATE_DIR/$actor.lastworker" ]]; then
    w=$(cat "$STATE_DIR/$actor.lastworker")
    echo "$actor is not on a worker; using the one recorded at its last suspend" >&2
  fi
  [[ -n "$w" ]] || die "no worker known for $actor"
  echo "$w"
}

cmd_worker() {
  known_worker "$1"
}

cmd_kill_worker() {
  local w ns pod
  w=$(known_worker "$1")
  ns=${w%%/*}
  pod=${w#*/}
  echo "deleting worker pod $ns/$pod"
  k -n "$ns" delete pod "$pod" --wait=false
  # An idle worker exits at once; one still running an actor waits for it.
  k -n "$ns" wait --for=delete "pod/$pod" --timeout=120s ||
    echo "warning: $ns/$pod is still terminating" >&2
  k -n "$ns" get pods -o wide
}

need_actor() { [[ $# -ge 1 && -n "$1" ]] || die "usage: $0 $CMD <actor>"; }

CMD=${1:-}
[[ $# -gt 0 ]] && shift
case "$CMD" in
  build) cmd_build ;;
  deploy-server) cmd_deploy_server ;;
  create) cmd_create ;;
  state) need_actor "$@"; cmd_state "$1" ;;
  logs) need_actor "$@"; cmd_logs "$@" ;;
  suspend) need_actor "$@"; cmd_suspend "$1" ;;
  resume) need_actor "$@"; cmd_resume "$1" ;;
  worker) need_actor "$@"; cmd_worker "$1" ;;
  kill-worker) need_actor "$@"; cmd_kill_worker "$1" ;;
  *)
    sed -n '/^# Usage:/,/^# Environment:/p' "$0" | sed -e 's/^# \{0,1\}//' -e '$d'
    exit 2
    ;;
esac
