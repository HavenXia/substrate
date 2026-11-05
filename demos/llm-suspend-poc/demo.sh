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

# One-command live demo of the suspend-on-egress POC. See README.md.
#
# Usage: demos/llm-suspend-poc/demo.sh [slow|sdk-plain|control]
#
#   slow       llmwaiter makes one GET /slow?sec=SEC through the holder
#              (scenario A). The default.
#   sdk-plain  the anthropic SDK streams one Messages call that thinks SEC s
#              and pings every PING_EVERY s, over plain HTTP (scenario P1)
#   control    as slow, without ATE_POC_HOLD_EGRESS: today's behavior
#              (scenario D); the call is expected to fail
#
# It creates a fresh actor, resumes it, suspends it SUSPEND_AFTER seconds
# after its call starts and prints one timeline as things happen: actor state
# polls, the actor's log, the holder, the worker's egress-handoff lines,
# slowserver, and ateapi's SuspendActor and ResumeActor with the caller. A
# three-line verdict ends it, and the actor and its template are deleted.
# The exit status is 0 when the verdict is the expected one.
#
# It deploys nothing. ate-system with the holder, the counter WorkerPool,
# slowserver and the poc.sh images must be in place; it says what to run if
# one is missing.
#
# Environment (poc.sh's also apply):
#   CONTEXT        kube context (default kind-kind)
#   REGISTRY       image registry of the poc.sh images (default localhost:5001)
#   SEC            call length in seconds (default 30)
#   SUSPEND_AFTER  seconds from "call start" to the suspend (default 3)
#   CONTROL_WAIT   control: seconds to stay suspended before the manual
#                  resume (default 20)
#   KEEP           1 keeps the actor and its template
#
# Raw logs and the timeline stay in bin/llm-suspend-poc/demo/<actor>/.

set -o errexit -o nounset -o pipefail

CONTEXT=${CONTEXT:-kind-kind}
REGISTRY=${REGISTRY:-localhost:5001}
SEC=${SEC:-30}
SUSPEND_AFTER=${SUSPEND_AFTER:-3}
CONTROL_WAIT=${CONTROL_WAIT:-20}

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
POC=$HERE/poc.sh
# shellcheck source=demos/llm-suspend-poc/poc.sh
source "$POC"

WORKER_NS=ate-demo-counter
WORKER_POOL=counter

usage() {
  sed -n '/^# Usage:/,/^$/p' "${BASH_SOURCE[0]}" | sed -e 's/^# \{0,1\}//' -e '$d' >&2
  exit 2
}

SCENARIO=${1:-slow}
case "$SCENARIO" in
  slow | sdk-plain | control) ;;
  *) usage ;;
esac
KIND=$SCENARIO
check_seconds SUSPEND_AFTER "$SUSPEND_AFTER"
check_seconds CONTROL_WAIT "$CONTROL_WAIT"

# missing <problem> <command>...: say what is missing and how to get it.
missing() {
  echo "demo.sh: $1" >&2
  shift
  [[ $# -eq 0 ]] || printf '  %s\n' "$@" >&2
  exit 1
}

check_cluster() {
  local deploy_help=(
    "From the repo root, with the env block in README.md (Prerequisites):"
    "go build -o bin/ate-setup ./cmd/ate-setup"
    "bin/ate-setup deploy ate-system && bin/ate-setup deploy demo counter"
  )
  kubectl config get-contexts "$CTX" >/dev/null 2>&1 || missing "no kube context $CTX; set CONTEXT"
  k -n ate-system get deploy atenet-egress ate-api-server >/dev/null 2>&1 ||
    missing "ate-system is not deployed on $CTX." "${deploy_help[@]}"
  k -n ate-system get deploy atenet-egress -o json |
    jq -e '[.spec.template.spec.containers[].ports[]? | select(.name == "holder")] | length > 0' >/dev/null ||
    missing "atenet-egress on $CTX has no holder port (15443): it does not run this workspace's code." "${deploy_help[@]}"
  local d
  for d in atenet-egress ate-api-server; do
    k -n ate-system rollout status "deploy/$d" --timeout=10s >/dev/null 2>&1 ||
      missing "ate-system/$d is not ready: kubectl --context $CTX -n ate-system get pods"
  done
  [[ "$(k -n "$WORKER_NS" get pods -l "ate.dev/worker-pool=$WORKER_POOL" -o json 2>/dev/null |
    jq '[.items[] | select(.status.phase == "Running")] | length')" -gt 0 ]] ||
    missing "no running worker in the $WORKER_NS/$WORKER_POOL WorkerPool." "bin/ate-setup deploy demo counter"
  k -n "$TARGET_NS" rollout status "deploy/$TARGET_SVC" --timeout=10s >/dev/null 2>&1 ||
    missing "slowserver ($TARGET_NS/$TARGET_SVC) is not deployed or not ready." "$POC build go" "$POC deploy-server"
  read_images
  local image=$ACTOR_IMAGE what=go
  [[ "$KIND" != sdk-plain ]] || image=$SDK_IMAGE what=sdk
  [[ -n "$image" && "$image" == "$REGISTRY/"* ]] ||
    missing "no $what image for REGISTRY=$REGISTRY in $IMAGES_ENV." "$POC build $what"
}

now() { python3 -c 'from datetime import datetime, timezone; print(datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z")'; }

# mark <text>: a "demo" line in the timeline.
mark() { echo "$(now) $*" >>"$RAW/demo.log"; }

# run <cmd>...: run a command, output to commands.log; on failure show it and stop.
run() {
  echo "+ $*" >>"$RUN/commands.log"
  if ! "$@" >>"$RUN/commands.log" 2>&1; then
    echo "demo.sh: failed: $*" >&2
    tail -n 5 "$RUN/commands.log" >&2
    exit 1
  fi
}

create_actor() {
  local version host file out
  version=demo-$(date +%m%d-%H%M%S)
  check_kinds "$KIND"
  host=$(target_host)
  file=$RUN/template.yaml
  render_kind "$KIND" "$version" "$host" >"$file"
  TEMPLATE=$(template_name "$file")
  if ! out=$(kate get atespace "$ATESPACE" 2>&1); then
    not_found "$out" || die "get atespace $ATESPACE: $out"
    run kate create atespace "$ATESPACE"
  fi
  run kate create actor-template -f "$file"
  TEMPLATE_CREATED=1
  run kate create actor "$ACTOR" -a "$ATESPACE" --template "$TEMPLATE"
  ACTOR_CREATED=1
  echo "+ create egress-policy $ACTOR" >>"$RUN/commands.log"
  printf '%s\n' "$ALLOW_ALL_HTTP" | kate create egress-policy "$ACTOR" -a "$ATESPACE" -f - >>"$RUN/commands.log" 2>&1 ||
    die "create egress-policy $ACTOR failed; see $RUN/commands.log"
}

PIDS=()

# follow <file> <cmd>...: run cmd in the background, output to raw/<file>.
follow() {
  local file=$1
  shift
  "$@" >"$RAW/$file" 2>&1 &
  PIDS+=($!)
}

# poll_state: the actor's state and worker pod about once a second.
poll_state() {
  local t s
  while :; do
    t=$(now)
    s=$("$KATE_BIN" --context "$CTX" get actor "$ACTOR" -a "$ATESPACE" -o json 2>/dev/null |
      jq -r '"\(.status.state // "-") \(.status.workerAssignment.workerPod // "-")"' 2>/dev/null) || s=""
    [[ -z "$s" ]] || echo "$t $s" >>"$RAW/state.log"
    sleep 1
  done
}

start_collectors() {
  local kc=(kubectl --context "$CTX")
  follow actor.log "$KATE_BIN" --context "$CTX" logs actor "$ACTOR" -a "$ATESPACE" -f
  follow holder.log "${kc[@]}" -n ate-system logs -f -l app=atenet-egress -c ext-proc --prefix --since=5s --max-log-requests=10
  follow worker.log "${kc[@]}" -n "$WORKER_NS" logs -f -l "ate.dev/worker-pool=$WORKER_POOL" -c worker --prefix --since=5s --max-log-requests=10
  follow server.log "${kc[@]}" -n "$TARGET_NS" logs -f "deploy/$TARGET_SVC" --since=5s
  follow ateapi.log "${kc[@]}" -n ate-system logs -f -l app=ate-api-server -c ate-api-server --prefix --since=5s --max-log-requests=10
  poll_state &
  PIDS+=($!)
}

# wait_log <raw file> <ERE> <timeout s>: whether a matching line shows up in time.
wait_log() {
  local end=$((SECONDS + $3))
  while ((SECONDS < end)); do
    grep -qE "$2" "$RAW/$1" 2>/dev/null && return 0
    sleep 0.3
  done
  return 1
}

stop_collectors() {
  [[ ${#PIDS[@]} -eq 0 ]] || kill "${PIDS[@]}" 2>/dev/null || true
  PIDS=()
}

cleanup() {
  local rc=$?
  trap - EXIT
  [[ -z "${PRINTER:-}" ]] || kill "$PRINTER" 2>/dev/null || true
  stop_collectors
  if [[ "${KEEP:-}" == 1 ]]; then
    [[ -z "${ACTOR_CREATED:-}" ]] || echo "KEEP=1: actor $ATESPACE/$ACTOR and template $TEMPLATE kept"
  else
    if [[ -n "${ACTOR_CREATED:-}" ]]; then
      (delete_actor_if_exists "$ACTOR") >>"$RUN/commands.log" 2>&1 ||
        echo "demo.sh: could not delete actor $ATESPACE/$ACTOR; see $RUN/commands.log" >&2
    fi
    if [[ -n "${TEMPLATE_CREATED:-}" ]]; then
      kate delete actor-template "$TEMPLATE" -a "$ATESPACE" >>"$RUN/commands.log" 2>&1 ||
        echo "demo.sh: could not delete template $TEMPLATE; see $RUN/commands.log" >&2
    fi
    [[ -z "${ACTOR_CREATED:-}" ]] || echo "cleaned up: deleted actor $ATESPACE/$ACTOR and template $TEMPLATE"
  fi
  [[ -z "${RUN:-}" ]] || echo "raw logs: $RUN"
  exit "$rc"
}

write_timeline_py() {
  cat >"$RUN/timeline.py" <<'PY'
"""Merge the demo's raw logs into one live timeline, then print the verdict.

Usage: timeline.py RUN ACTOR UID SCENARIO. Reads RUN/raw/*.log as they grow
and prints each event about LAG seconds after it happened, in time order.
Stops when RUN/stop exists. Exit status 0 when the verdict is the expected one.
"""
import heapq
import json
import os
import re
import sys
import time
from datetime import datetime, timezone

RUN, ACTOR, UID, SCENARIO = sys.argv[1:5]
RAW = os.path.join(RUN, "raw")
HOLD = SCENARIO != "control"
LAG = 3.0
HOLDER_SPIFFE = "spiffe://cluster.local/ns/ate-system/sa/atenet-egress"
COLOR = sys.stdout.isatty() and not os.environ.get("NO_COLOR")
COLORS = {"demo": "1", "state": "1;35", "actor": "32", "holder": "36", "worker": "33", "server": "34", "ateapi": "35"}

ISO = re.compile(r"(\d{4}-\d\d-\d\d)T(\d\d:\d\d:\d\d)(\.\d+)?Z")
GOLOG = re.compile(r"(\d{4})/(\d\d)/(\d\d) (\d\d:\d\d:\d\d)(\.\d+)? (.*)")
HEX64 = re.compile(r"\b([0-9a-f]{12})[0-9a-f]{52}\b")
CALL_DETAIL = re.compile(r" (sha256|expected|monoElapsed)=\S+")


def epoch(date, hms, frac):
    t = datetime.strptime(date + " " + hms, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
    return t.timestamp() + float(frac or 0)


def iso_epoch(s):
    m = ISO.match(s or "")
    return epoch(m.group(1), m.group(2), m.group(3)) if m else None


def golog(line):
    """(epoch, rest) for a Go log line "2026/11/05 09:24:14.382257 rest"."""
    m = GOLOG.match(line)
    if not m:
        return None, line
    return epoch(f"{m.group(1)}-{m.group(2)}-{m.group(3)}", m.group(4), m.group(5)), m.group(6)


def jobj(line):
    """(json object, text before it) for a line that may carry a --prefix."""
    i = line.find("{")
    if i < 0:
        return None, ""
    try:
        return json.loads(line[i:]), line[:i]
    except ValueError:
        return None, ""


def short(s, n=8):
    return (s or "")[:n]


def podid(prefix):
    """The pod name's last segment from "[pod/name/container] "."""
    m = re.search(r"pod/([^/\]]+)", prefix)
    return m.group(1).rsplit("-", 1)[-1] if m else "?"


def b(v):
    return str(v).lower() if isinstance(v, bool) else str(v)


class Facts:
    def __init__(self):
        self.t0 = None
        self.suspend_t = None
        self.manual_resume_t = None
        self.req_starts = []
        self.req_dones = []
        self.call_done = None
        self.call_error = None
        self.gap = None
        self.suspend_returned_t = None
        self.resumes = []  # (t, principal) after the suspend
        self.wakes = 0
        self.housekeeping = 0
        self.last_state = None


F = Facts()
events = []  # heap of (t, seq, source, text)
seq = 0


def add(t, src, text):
    global seq
    if t is None:
        return
    seq += 1
    heapq.heappush(events, (t, seq, src, text))


def on_demo(line):
    m = re.match(r"(\S+) (.*)", line)
    if not m:
        return
    t, text = iso_epoch(m.group(1)), m.group(2)
    if F.t0 is None:
        F.t0 = t
    if text.startswith("suspend ") and F.suspend_t is None:
        F.suspend_t = t
    elif text.startswith("resume ") and F.suspend_t is not None:
        F.manual_resume_t = t
    add(t, "demo", text)


def on_state(line):
    parts = line.split()
    if len(parts) < 3:
        return
    t, state, pod = iso_epoch(parts[0]), parts[1].replace("ACTOR_STATE_", ""), parts[2]
    key = (state, pod)
    if key == F.last_state:
        return
    F.last_state = key
    add(t, "state", state + ("" if pod == "-" else f" on worker {pod.rsplit('-', 1)[-1]}"))


def on_actor(line):
    j, _ = jobj(line)
    if not j or "message" not in j:
        return
    t, msg = golog(j["message"])
    t = t or iso_epoch(j.get("time"))
    if re.match(r"(llmwaiter|sdkclient) start ", msg):
        env = " ".join(re.findall(r"ATE_POC_\w+=\S*", msg))
        add(t, "actor", msg.split(" ", 2)[0] + " start " + env)
    elif re.match(r"call start seq=", msg):
        add(t, "actor", msg.split(" headers=")[0])
    elif re.match(r"call (conn|headers) seq=", msg) or re.match(r"event seq=\d+ (content_block_start|message_stop)", msg):
        add(t, "actor", msg)
    elif re.match(r"delta seq=\d+ n=(1|32) ", msg):
        add(t, "actor", msg[:90] + ("..." if len(msg) > 90 else ""))
    elif re.match(r"heartbeat .*GAP$", msg):
        F.gap = F.gap or msg
        add(t, "actor", msg + "   <- the actor was suspended")
    elif re.match(r"call done seq=", msg):
        F.call_done = F.call_done or HEX64.sub(r"\1...", msg)
        add(t, "actor", HEX64.sub(r"\1...", msg))
    elif re.match(r"call error seq=", msg):
        F.call_error = F.call_error or msg
        add(t, "actor", msg)


def on_holder(line):
    j, _ = jobj(line)
    if not j or (j.get("actor") or {}).get("name") != ACTOR:
        return
    t, msg = iso_epoch(j.get("time")), j.get("msg", "")
    cid = short(j.get("id"), 6)
    if msg == "egress holder: connection opened":
        add(t, "holder", f"opened conn {cid} to {j.get('destination')} (wake mode {j.get('wake')})")
    elif msg == "egress holder: connection parked":
        add(t, "holder", f"parked conn {cid}; the server connection stays open (upRecv={j.get('upRecv')} downSent={j.get('downSent')})")
    elif msg == "holder wake decision":
        held = (j.get("downEnd") or 0) - (j.get("from") or 0)
        if j.get("wake"):
            F.wakes += 1
        if j.get("reason") == "housekeeping":
            F.housekeeping += 1
        text = (f"wake decision: wake={b(j.get('wake'))} reason={j.get('reason')} mode={j.get('mode')} "
                f"proto={j.get('proto')} held={held}B")
        if j.get("upstreamEnded"):
            text += " upstreamEnded=true"
        add(t, "holder", text)
    elif msg == "egress holder: connection attached":
        add(t, "holder", f"attached conn {cid}; replayed {j.get('replay')} B held while suspended")


def on_worker(line):
    j, prefix = jobj(line)
    if not j or j.get("actorUID") != UID:
        return
    t, msg = iso_epoch(j.get("time")), j.get("msg", "")
    src = "worker " + podid(prefix)
    cid = short(j.get("connID"), 6)
    if msg == "egress-handoff: actor egress runs in hold mode":
        add(t, src, f"egress in hold mode (wake={j.get('wake') or 'default'})")
    elif msg == "egress-handoff: frozen connection":
        add(t, src, f"froze conn {cid} {str(j.get('tuple', '')).split(' (')[0]} upSent={j.get('upSent')} downWritten={j.get('downWritten')}")
    elif msg == "egress-handoff: dumped connection":
        add(t, src, f"dumped conn {cid} TCP state into the snapshot (sendQueue={j.get('sendQueue')} recvQueue={j.get('recvQueue')})")
    elif msg == "egress-handoff: restored connection":
        add(t, src, f"restored conn {cid} TCP socket on this worker")
    elif msg == "egress-handoff: adopted connections":
        add(t, src, f"adopted {j.get('conns')} conn(s); copying through the holder resumes")


def on_server(line):
    t, rest = golog(line)
    if t is None or (F.t0 is not None and t < F.t0):
        return
    m = re.match(r"messages id=\d+ (ping n=\d+ written|text start|text done.*)", rest)
    if rest.startswith("req start "):
        F.req_starts.append(rest)
        add(t, "server", rest)
    elif rest.startswith("req done "):
        F.req_dones.append(rest)
        add(t, "server", rest)
    elif m:
        add(t, "server", HEX64.sub(r"\1...", rest))


def on_ateapi(line):
    j, _ = jobj(line)
    if not j or j.get("msg") != "Handle RPC":
        return
    meth = j.get("method", "")
    if not meth.endswith(("/ResumeActor", "/SuspendActor")):
        return
    if ((j.get("req") or {}).get("actor") or {}).get("name") != ACTOR:
        return
    t = iso_epoch(j.get("time"))
    who = (j.get("principal") or {}).get("ID", "?")
    name = meth.rsplit("/", 1)[-1]
    if name == "SuspendActor" and F.suspend_returned_t is None:
        F.suspend_returned_t = t
    if name == "ResumeActor" and F.suspend_t is not None and t > F.suspend_t:
        F.resumes.append((t, who))
    label = "the holder" if who == HOLDER_SPIFFE else ("this script" if who.endswith(":ate-client") else "")
    err = f" err={j.get('err')}" if j.get("err") else ""
    add(t, "ateapi", f"{name} returned after {j.get('elapsed-time')}, caller {who}" + (f" ({label})" if label else "") + err)


SOURCES = [("demo.log", on_demo), ("state.log", on_state), ("actor.log", on_actor), ("holder.log", on_holder),
           ("worker.log", on_worker), ("server.log", on_server), ("ateapi.log", on_ateapi)]
offsets = {f: 0 for f, _ in SOURCES}
partial = {f: "" for f, _ in SOURCES}


def read_all():
    for name, fn in SOURCES:
        path = os.path.join(RAW, name)
        try:
            with open(path, errors="replace") as fh:
                fh.seek(offsets[name])
                data = fh.read()
                offsets[name] = fh.tell()
        except FileNotFoundError:
            continue
        data = partial[name] + data
        lines = data.split("\n")
        partial[name] = lines.pop()
        for line in lines:
            try:
                fn(line.rstrip("\r"))
            except Exception:  # one odd line must not stop the demo
                pass


out = open(os.path.join(RUN, "timeline.txt"), "w")


def emit(text, color=None):
    out.write(text + "\n")
    out.flush()
    if COLOR and color:
        text = f"\033[{color}m{text}\033[0m"
    print(text, flush=True)


def flush(upto):
    while events and events[0][0] <= upto:
        t, _, src, text = heapq.heappop(events)
        clock = datetime.fromtimestamp(t, timezone.utc).strftime("%H:%M:%S.%f")[:-3]
        rel = t - (F.t0 or t)
        line = f"{clock} {rel:+7.1f}s  {src:<12} {text}"
        if len(line) > 200:
            line = line[:197] + "..."
        emit(line, COLORS.get(src.split()[0]))


def verdict():
    ok = []
    one_req = len(F.req_starts) == 1
    went_away = any("client went away" in d for d in F.req_dones)
    done = F.req_dones[0] if F.req_dones else "no req done"
    holder = [r for r in F.resumes if r[1] == HOLDER_SPIFFE]
    others = [r for r in F.resumes if r[1] != HOLDER_SPIFFE]
    # From SuspendActor's return to the first ResumeActor's return.
    suspended = None
    if F.suspend_returned_t and F.resumes:
        suspended = F.resumes[0][0] - F.suspend_returned_t
    if HOLD:
        ok.append((one_req and len(F.req_dones) == 1 and "status=200" in done and not went_away,
                   f"one request: slowserver saw {len(F.req_starts)}, {done}"))
        ok.append((bool(F.call_done and F.call_done.endswith("verify=ok") and not F.call_error),
                   "verify=ok: " + CALL_DETAIL.sub("", F.call_done or F.call_error or "no call done")))
        ok.append((bool(holder) and not others,
                   f"resumed by the holder: {len(holder)} ResumeActor from {HOLDER_SPIFFE}, {len(others)} from anyone else"
                   + (f", after {suspended:.1f}s suspended" if suspended else "")
                   + f" ({F.wakes} wake, {F.housekeeping} housekeeping decisions)"))
        head = f"Verdict ({SCENARIO}: the call survives the suspend):"
    else:
        ok.append((one_req and went_away,
                   f"request cut at the suspend: slowserver saw {len(F.req_starts)}, {done}"))
        ok.append((bool(F.call_error and not F.call_done),
                   "no verify=ok: " + CALL_DETAIL.sub("", F.call_error or F.call_done or "no call error seen")))
        ok.append((not holder and F.manual_resume_t is not None,
                   f"not resumed by the holder: {len(holder)} ResumeActor from {HOLDER_SPIFFE}; it stayed suspended "
                   f"until the demo resumed it by hand" + (f" {suspended:.1f}s later" if suspended else "")))
        head = "Verdict (control: today's behavior, the call is expected to fail):"
    emit("")
    emit(head, "1")
    for good, text in ok:
        emit(("  ok   " if good else "  FAIL ") + text, "32" if good else "1;31")
    return all(g for g, _ in ok)


def main():
    emit(f"Timeline for actor {ACTOR} ({SCENARIO}); clock UTC, then seconds since the demo started.", "1")
    emit("")
    stop = os.path.join(RUN, "stop")
    while True:
        done = os.path.exists(stop)
        read_all()
        if done:
            flush(float("inf"))
            break
        flush(time.time() - LAG)
        time.sleep(0.3)
    return 0 if verdict() else 1


try:
    sys.exit(main())
except KeyboardInterrupt:
    sys.exit(130)
PY
}

check_cluster
ACTOR=demo-$KIND-$(date +%H%M%S)
TEMPLATE=""
RUN=$STATE_DIR/demo/$ACTOR
RAW=$RUN/raw
mkdir -p "$RAW"
trap cleanup EXIT
trap 'exit 130' INT TERM
write_timeline_py

case "$SCENARIO" in
  control) mark "demo control: actor $ATESPACE/$ACTOR without hold mode, GET /slow?sec=$SEC" ;;
  sdk-plain) mark "demo sdk-plain: actor $ATESPACE/$ACTOR in hold mode, SDK stream, think ${SEC}s, ping every ${PING_EVERY}s" ;;
  *) mark "demo slow: actor $ATESPACE/$ACTOR in hold mode, GET /slow?sec=$SEC" ;;
esac
create_actor
mark "created actor $ACTOR from template $TEMPLATE"
UID_=$(kate get actor "$ACTOR" -a "$ATESPACE" -o json 2>/dev/null | jq -r .metadata.uid)

start_collectors
python3 -I "$RUN/timeline.py" "$RUN" "$ACTOR" "$UID_" "$SCENARIO" &
PRINTER=$!
# Let the log followers attach.
sleep 3

mark "resume $ACTOR (start it; its call begins 10 s after start)"
run kate resume actor "$ACTOR" -a "$ATESPACE"
if wait_log actor.log 'call start seq=' 90; then
  sleep "$SUSPEND_AFTER"
  mark "suspend $ACTOR (sync), ${SUSPEND_AFTER}s after call start"
  run kate suspend actor "$ACTOR" -a "$ATESPACE" --mode=sync
  mark "suspend returned"
  if [[ "$SCENARIO" == control ]]; then
    sleep "$CONTROL_WAIT"
    mark "resume $ACTOR by hand: nothing resumed it in ${CONTROL_WAIT}s"
    run kate resume actor "$ACTOR" -a "$ATESPACE"
    wait_log actor.log 'call (done|error) seq=' 40 || true
    wait_log actor.log 'heartbeat .*GAP' 10 || true
  else
    wait_log actor.log 'call (done|error) seq=' $((SEC + 120)) || mark "no call done or call error in time"
    wait_log actor.log 'heartbeat .*GAP' 10 || true
  fi
else
  mark "no call start within 90 s"
fi
# ateapi logs an RPC when it returns, a little after the actor resumes.
sleep 4
touch "$RUN/stop"
rc=0
wait "$PRINTER" || rc=$?
PRINTER=""
exit "$rc"
