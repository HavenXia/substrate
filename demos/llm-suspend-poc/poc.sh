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

# Driver for the suspend-on-egress POC on a kind cluster. See README.md.
#
# Usage: demos/llm-suspend-poc/poc.sh <command> [args]
#
#   build [all|go|sdk]    go: build bin/kubectl-ate, ko-build slowserver and
#                         llmwaiter; sdk: docker buildx sdkclient; all (the
#                         default): both. Digests go to $STATE_DIR/images.env.
#   deploy-server         apply slowserver (namespace poc-target, Deployment
#                         and Service "slow", HTTP on 80 and HTTPS on 443),
#                         and the same as "slow-idle" with IDLE_TIMEOUT
#   create [kind...]      atespace, one template per kind with a fresh
#                         version suffix, actor poc-<kind> with an
#                         allow-all-HTTP egress policy; nothing is resumed.
#                         Default kinds: base. Kinds:
#                           base     = slow stream control
#                           extra    = https concurrent ballast256 sdk
#                           ballast1024 (needs deploy-big-pool)
#                           wake     = idle-keepalive sdk-plain
#                                      sdk-plain-response-end
#                                      stream-response-end slow-response-end
#                           microvm  = microvm-slow microvm-stream
#                                      microvm-control microvm-sdk
#                           microvm-sdk-plain
#                           microvm-sdk-plain-response-end
#                           microvm-idle-keepalive
#                           watchdog upload microvm-watchdog
#                           microvm-upload (scenarios S1 and S2)
#   render <kind>         print the template create would use for kind
#   state <actor>         state, worker pod, node, uid, template
#   logs <actor> [flags]  kubectl ate logs actor (default flags: -f)
#   suspend <actor>       record the hosting worker, then suspend
#                         (MODE=sync|async, default sync)
#   resume <actor>
#   worker <actor>        <namespace>/<pod> hosting the actor, or the one
#                         recorded at its last suspend
#   kill-worker <actor>   delete that worker pod, in whichever pool it is
#   deploy-big-pool       a one-worker 1792Mi gVisor pool (poc-big) for
#                         ballast1024, on the counter pool's worker image
#   delete-big-pool
#
# Environment:
#   CONTEXT       kube context (default $KUBECTL_CONTEXT, else kind-kind)
#   REGISTRY      image registry (default $KO_DOCKER_REPO, else localhost:5001)
#   PLATFORM      image platform (default $KO_DEFAULTPLATFORMS, else linux/arm64)
#   DOCKER_HOST   passed through to docker buildx as it is
#   SEC           call length in seconds for create and render (default 60):
#                 /slow?sec=, /stream?sec=, the SDK's think time; for the
#                 watchdog kinds /slow?sec= (default 150), for the upload
#                 kinds /upload's wait after the body (default 0)
#   EVERY         /stream line interval (default 5)
#   PING_EVERY    SSE ping interval for the sdk kinds (default 5; 0 = none)
#   IDLE_TIMEOUT  slow-idle's keep-alive idle timeout for deploy-server
#                 (default 20s)
#   ATESPACE      default poc
#   TARGET_HOST   default: the slow Service's DNS name
#   VERSION       template name suffix (default MMDD-HHMMSS)
#   WORKER_IMAGE  worker image for deploy-big-pool (default: the counter pool's)
#   KO            default ~/go/bin/ko
#   KATE_BIN      default bin/kubectl-ate
#   STATE_DIR     default bin/llm-suspend-poc for kind-kind, else
#                 bin/llm-suspend-poc/<context>
#
# The Lima micro-VM cluster: REGISTRY=localhost:5002 CONTEXT=kind-microvm
# DOCKER_HOST=<its docker socket> demos/llm-suspend-poc/poc.sh ...

set -o errexit -o nounset -o pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
CTX=${CONTEXT:-${KUBECTL_CONTEXT:-kind-kind}}
REGISTRY=${REGISTRY:-${KO_DOCKER_REPO:-localhost:5001}}
PLATFORM=${PLATFORM:-${KO_DEFAULTPLATFORMS:-linux/arm64}}
ATESPACE=${ATESPACE:-poc}
# SEC as the caller set it, for the per-kind defaults in kind_sec.
SEC_SET=${SEC:-}
SEC=${SEC:-60}
EVERY=${EVERY:-5}
PING_EVERY=${PING_EVERY:-5}
IDLE_TIMEOUT=${IDLE_TIMEOUT:-20s}
# /bin/ is gitignored, so nothing here gets snapshotted. One state dir per
# cluster; kind-kind keeps the path round 1 used.
if [[ -z "${STATE_DIR:-}" ]]; then
  STATE_DIR=$ROOT/bin/llm-suspend-poc
  [[ "$CTX" == kind-kind ]] || STATE_DIR=$STATE_DIR/$CTX
fi
IMAGES_ENV="$STATE_DIR/images.env"
KATE_BIN=${KATE_BIN:-$ROOT/bin/kubectl-ate}
TARGET_NS=poc-target
TARGET_SVC=slow
IDLE_SVC=slow-idle
BIG_NS=poc-big
BIG_POOL=big
BASE_KINDS="slow stream control"
EXTRA_KINDS="https concurrent ballast256 sdk"
WAKE_KINDS="idle-keepalive sdk-plain sdk-plain-response-end stream-response-end slow-response-end"
MICROVM_KINDS="microvm-slow microvm-stream microvm-control microvm-sdk"

# The holder relays TLS only under a TLS rule for the SNI and port.
ALLOW_ALL_HTTP='rules:
- http: {hostnames: ["*"], ports: {all: {}}}
- tlsPassthrough: {hostnames: ["*"], ports: {numbers: [443]}}'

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

# read_images: SERVER_IMAGE, ACTOR_IMAGE and SDK_IMAGE from images.env, each
# empty if not built yet.
read_images() {
  SERVER_IMAGE="" ACTOR_IMAGE="" SDK_IMAGE=""
  # shellcheck disable=SC1090
  [[ ! -f "$IMAGES_ENV" ]] || source "$IMAGES_ENV"
}

load_images() {
  [[ -f "$IMAGES_ENV" ]] || die "no $IMAGES_ENV; run: $0 build"
  read_images
  local ref
  for ref in "$SERVER_IMAGE" "$ACTOR_IMAGE" "$SDK_IMAGE"; do
    [[ -z "$ref" || "$ref" == "$REGISTRY/"* ]] ||
      die "$IMAGES_ENV has $ref, not an image in REGISTRY=$REGISTRY; run: $0 build"
  done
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
  (cd "$ROOT" && KO_DOCKER_REPO="$REGISTRY" KO_DEFAULTPLATFORMS="$PLATFORM" \
    "${KO:-$HOME/go/bin/ko}" build --base-import-paths "$1" | tail -n 1)
}

# buildx_build <name> <dir>: build and push dir's Dockerfile, print the
# digest-pinned ref. Same flags as ate-setup's Dockerfile images.
buildx_build() {
  local name=$1 dir=$2 meta digest
  meta=$(mktemp "${TMPDIR:-/tmp}/llm-suspend-poc-buildx.XXXXXX")
  echo "building $name with docker buildx (DOCKER_HOST=${DOCKER_HOST:-unset})" >&2
  if ! docker buildx build --platform="$PLATFORM" --push --metadata-file "$meta" \
    -t "$REGISTRY/$name:poc-$(date +%Y%m%d-%H%M%S)" "$dir" >&2; then
    rm -f "${meta:?}"
    die "$name: docker buildx build --push failed"
  fi
  digest=$(jq -r '."containerimage.digest" // empty' "$meta")
  rm -f "${meta:?}"
  [[ "$digest" == sha256:* ]] || die "$name: docker buildx wrote no containerimage.digest"
  echo "$REGISTRY/$name@$digest"
}

cmd_build() {
  local what=${1:-all}
  case "$what" in all | go | sdk) ;; *) die "usage: $0 build [all|go|sdk]" ;; esac
  mkdir -p "$STATE_DIR"
  read_images
  if [[ "$what" != sdk ]]; then
    build_kate
    SERVER_IMAGE=$(ko_build ./demos/llm-suspend-poc/slowserver)
    ACTOR_IMAGE=$(ko_build ./demos/llm-suspend-poc/llmwaiter)
    [[ "$SERVER_IMAGE" == *@sha256:* ]] || die "slowserver: ko printed no digest ref: $SERVER_IMAGE"
    [[ "$ACTOR_IMAGE" == *@sha256:* ]] || die "llmwaiter: ko printed no digest ref: $ACTOR_IMAGE"
  fi
  if [[ "$what" != go ]]; then
    SDK_IMAGE=$(buildx_build llm-suspend-sdkclient "$HERE/sdkclient")
  fi
  printf 'SERVER_IMAGE=%s\nACTOR_IMAGE=%s\nSDK_IMAGE=%s\n' "$SERVER_IMAGE" "$ACTOR_IMAGE" "$SDK_IMAGE" >"$IMAGES_ENV"
  cat "$IMAGES_ENV"
  echo "recorded in $IMAGES_ENV"
}

cmd_deploy_server() {
  load_images
  [[ -n "$SERVER_IMAGE" ]] || die "no SERVER_IMAGE in $IMAGES_ENV; run: $0 build go"
  check_seconds_or_duration IDLE_TIMEOUT "$IDLE_TIMEOUT"
  # Render both first, so a bad one applies nothing.
  local slow idle ip
  slow=$(render "$HERE/slowserver.yaml.tmpl" NAME="$TARGET_SVC" IDLE_TIMEOUT=0 IMAGE="$SERVER_IMAGE")
  idle=$(render "$HERE/slowserver.yaml.tmpl" NAME="$IDLE_SVC" IDLE_TIMEOUT="$IDLE_TIMEOUT" IMAGE="$SERVER_IMAGE")
  k apply -f - <<<"$slow"
  k apply -f - <<<"$idle"
  k -n "$TARGET_NS" rollout status "deploy/$TARGET_SVC" --timeout=180s
  k -n "$TARGET_NS" rollout status "deploy/$IDLE_SVC" --timeout=180s
  ip=$(k -n "$TARGET_NS" get svc "$TARGET_SVC" -o jsonpath='{.spec.clusterIP}')
  echo "slowserver at http://$ip/ and https://$ip/"
  ip=$(k -n "$TARGET_NS" get svc "$IDLE_SVC" -o jsonpath='{.spec.clusterIP}')
  echo "slowserver with IDLE_TIMEOUT=$IDLE_TIMEOUT at http://$ip/ ($IDLE_SVC.$TARGET_NS.svc.cluster.local)"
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

# expand_kinds <kind or group>...: the template kinds, one per line.
expand_kinds() {
  local a
  for a in "$@"; do
    # shellcheck disable=SC2086 # the kind lists split on spaces
    case "$a" in
      base) printf '%s\n' $BASE_KINDS ;;
      extra) printf '%s\n' $EXTRA_KINDS ;;
      wake) printf '%s\n' $WAKE_KINDS ;;
      microvm) printf '%s\n' $MICROVM_KINDS ;;
      *) printf '%s\n' "$a" ;;
    esac
  done
}

# template_file <kind>: llmwaiter-<kind> or sdkclient-<kind>, whichever exists.
template_file() {
  local f
  for f in "$HERE/llmwaiter-$1-template.yaml.tmpl" "$HERE/sdkclient-$1-template.yaml.tmpl"; do
    if [[ -f "$f" ]]; then
      echo "$f"
      return 0
    fi
  done
  die "unknown kind $1; run $0 with no arguments for the list"
}

# template_name <rendered file>: its metadata.name.
template_name() {
  awk '/^metadata:/ { m = 1; next } m && /^  name: / { print $2; exit }' "$1"
}

target_host() {
  if [[ -n "${TARGET_HOST:-}" ]]; then
    echo "$TARGET_HOST"
    return 0
  fi
  # A name, not the cluster IP: the holder refuses a request whose Host is an IP.
  k -n "$TARGET_NS" get svc "$TARGET_SVC" -o name >/dev/null ||
    die "no Service $TARGET_NS/$TARGET_SVC; run: $0 deploy-server"
  echo "$TARGET_SVC.$TARGET_NS.svc.cluster.local"
}

check_seconds() { [[ "$2" =~ ^[0-9]+([.][0-9]+)?$ ]] || die "$1=$2: want a number of seconds"; }

check_seconds_or_duration() {
  [[ "$2" =~ ^[0-9]+([.][0-9]+)?(ms|s|m|h)?$ ]] || die "$1=$2: want seconds or a duration like 20s"
}

# check_kinds <kind>...: die on an unknown kind or a bad SEC, EVERY or
# PING_EVERY before anything is written.
check_kinds() {
  local kind
  for kind in "$@"; do
    template_file "$kind" >/dev/null
  done
  check_seconds SEC "$SEC"
  check_seconds EVERY "$EVERY"
  check_seconds PING_EVERY "$PING_EVERY"
}

# kind_sec <kind>: SEC for kind. The watchdog kinds wait 150 s by default, so
# a suspend can outlast their 60 s watchdog; the upload kinds reply at once.
kind_sec() {
  case "$1" in
    *watchdog) echo "${SEC_SET:-150}" ;;
    *upload) echo "${SEC_SET:-0}" ;;
    *) echo "$SEC" ;;
  esac
}

# render_kind <kind> <version> <host>: the rendered template on stdout.
render_kind() {
  local kind=$1 version=$2 host=$3 file image
  file=$(template_file "$kind")
  case "$(basename "$file")" in
    sdkclient-*)
      image=$SDK_IMAGE
      [[ -n "$image" ]] || die "no SDK_IMAGE in $IMAGES_ENV; run: $0 build sdk"
      ;;
    *)
      image=$ACTOR_IMAGE
      [[ -n "$image" ]] || die "no ACTOR_IMAGE in $IMAGES_ENV; run: $0 build go"
      ;;
  esac
  render "$file" ATESPACE="$ATESPACE" VERSION="$version" IMAGE="$image" TARGET_HOST="$host" \
    SEC="$(kind_sec "$kind")" EVERY="$EVERY" PING_EVERY="$PING_EVERY"
}

cmd_render() {
  load_images
  check_kinds "$1"
  local host
  host=$(target_host)
  render_kind "$1" "${VERSION:-render}" "$host"
}

cmd_create() {
  load_images
  mkdir -p "$STATE_DIR"
  [[ $# -gt 0 ]] || set -- base
  local host version kinds out kind actor template file
  host=$(target_host)
  version=${VERSION:-$(date +%m%d-%H%M%S)}
  kinds=$(expand_kinds "$@")
  # shellcheck disable=SC2086 # one kind per word
  check_kinds $kinds

  # Render every kind first, so a bad one creates nothing.
  for kind in $kinds; do
    render_kind "$kind" "$version" "$host" >"$STATE_DIR/template-$kind-$version.yaml"
  done

  if ! out=$(kate get atespace "$ATESPACE" 2>&1); then
    not_found "$out" || die "get atespace $ATESPACE: $out"
    kate create atespace "$ATESPACE"
  fi

  for kind in $kinds; do
    actor="poc-$kind"
    file="$STATE_DIR/template-$kind-$version.yaml"
    template=$(template_name "$file")
    kate create actor-template -f "$file" >/dev/null
    delete_actor_if_exists "$actor"
    kate create actor "$actor" -a "$ATESPACE" --template "$template" >/dev/null
    printf '%s\n' "$ALLOW_ALL_HTTP" | kate create egress-policy "$actor" -a "$ATESPACE" -f - >/dev/null
    rm -f "${STATE_DIR:?}/${actor:?}.lastworker"
    echo "actor $ATESPACE/$actor  template $template  SEC=$(kind_sec "$kind")  ($file)"
  done
  echo "target: $host (http 80, https 443)  EVERY=$EVERY PING_EVERY=$PING_EVERY"
  echo "nothing is resumed yet; see README.md for the scenarios"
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

cmd_deploy_big_pool() {
  local image=${WORKER_IMAGE:-}
  if [[ -z "$image" ]]; then
    image=$(k -n ate-demo-counter get workerpool counter -o jsonpath='{.spec.workerImage}') ||
      die "no WorkerPool ate-demo-counter/counter to copy the worker image from; set WORKER_IMAGE"
  fi
  [[ -n "$image" ]] || die "ate-demo-counter/counter has no workerImage; set WORKER_IMAGE"
  echo "worker image: $image"
  render "$HERE/bigpool.yaml.tmpl" WORKER_IMAGE="$image" | k apply -f -
  # The controller creates the Deployment a moment after the pool.
  for _ in $(seq 1 30); do
    k -n "$BIG_NS" get "deploy/$BIG_POOL" >/dev/null 2>&1 && break
    sleep 2
  done
  k -n "$BIG_NS" rollout status "deploy/$BIG_POOL" --timeout=10m
}

cmd_delete_big_pool() {
  k -n "$BIG_NS" delete workerpool "$BIG_POOL" --ignore-not-found
  k delete namespace "$BIG_NS" --ignore-not-found
}

need_actor() { [[ $# -ge 1 && -n "$1" ]] || die "usage: $0 $CMD <actor>"; }
need_kind() { [[ $# -ge 1 && -n "$1" ]] || die "usage: $0 $CMD <kind>"; }

# demo.sh sources this file for the helpers above.
[[ "${BASH_SOURCE[0]}" == "$0" ]] || return 0

CMD=${1:-}
[[ $# -gt 0 ]] && shift
case "$CMD" in
  build) cmd_build "$@" ;;
  deploy-server) cmd_deploy_server ;;
  create) cmd_create "$@" ;;
  render) need_kind "$@"; cmd_render "$1" ;;
  deploy-big-pool) cmd_deploy_big_pool ;;
  delete-big-pool) cmd_delete_big_pool ;;
  state) need_actor "$@"; cmd_state "$1" ;;
  logs) need_actor "$@"; cmd_logs "$@" ;;
  suspend) need_actor "$@"; cmd_suspend "$1" ;;
  resume) need_actor "$@"; cmd_resume "$1" ;;
  worker) need_actor "$@"; cmd_worker "$1" ;;
  kill-worker) need_actor "$@"; cmd_kill_worker "$1" ;;
  *)
    sed -n '/^# Usage:/,/^$/p' "$0" | sed -e 's/^# \{0,1\}//' -e '$d'
    exit 2
    ;;
esac
