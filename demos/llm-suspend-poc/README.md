---
docsite: false
---

# Suspend-on-egress POC

An actor waits on a slow outbound HTTP call, the way an agent waits on an LLM.
We suspend it in the middle of the call. The egress holder keeps the upstream
connection open, resumes the actor when the answer arrives, and the actor reads
the full response, possibly on another worker. The workload is not changed.

Pieces in this directory:

- `slowserver/`: the target. `GET /slow?sec=N&bytes=B` answers after N seconds
  with one JSON line (server timestamps, payload size and sha256) followed by B
  payload bytes (default 64 KiB). `GET /stream?sec=N&every=K` sends a JSON line
  every K seconds for N seconds, then a summary line with the sha256 of all
  lines before it. `GET /healthz` is the readiness probe. Every `/slow` and
  `/stream` request logs a start and a done line.
- `llmwaiter/`: the actor. It makes one GET to `TARGET_URL` after
  `START_DELAY` (10s), or one every `INTERVAL` if that is set. It has no
  timeout. It logs every chunk it receives and a heartbeat every 2 s. At the
  end it checks the body against the sha256 the server put in it
  (`verify=ok`). `GET :8000/status` returns the last call as JSON.
- `slowserver.yaml.tmpl`: namespace `poc-target`, Deployment and Service
  `slow` (port 80 to 8080).
- `llmwaiter-{slow,stream,control}-template.yaml.tmpl`: ActorTemplates.
  `slow` and `stream` set `ATE_POC_HOLD_EGRESS=1`. `control` does not, so its
  egress goes through today's path. All use MEMORY snapshots with golden
  snapshots disabled.
- `poc.sh`: build, deploy and helper commands. Run `poc.sh` with no
  arguments for the list.

## Prerequisites

The kind cluster `kind-kind` runs ate-worker, atenet-egress (with the holder on
port 15443) and ate-api-server built from this workspace. To redeploy all of
them:

```bash
export KUBECTL_CONTEXT=kind-kind ATE_INSTALL_KIND=true ATE_INSTALL_E2E_TUNING=true \
  ATE_INSTALL_SANDBOX_CLASSES=gvisor \
  ATE_CREDENTIAL_PROVIDER='{"name":"k8s.io"}' \
  ATE_INGRESS_ALLOWED_SPIFFE_IDS='spiffe://cluster.local/ns/ate-e2e-router-client/sa/router-client,spiffe://cluster.local/ns/ate-system/sa/atenet-client'
go build -o bin/ate-setup ./cmd/ate-setup
bin/ate-setup deploy ate-system && bin/ate-setup deploy demo counter
```

The actors run on the `counter` WorkerPool (`workload: counter`).

## Setup

From the repo root:

```bash
P=demos/llm-suspend-poc/poc.sh
$P build           # bin/kubectl-ate, plus both images via ko; digests go to bin/llm-suspend-poc/images.env
$P deploy-server   # slowserver in poc-target
$P create          # atespace poc, templates, actors poc-slow, poc-stream, poc-control
```

`create` gives the templates a fresh version suffix. It deletes and recreates
the three actors, each with an egress policy that allows HTTP to any host on
any port. It resumes nothing. The actors call the Service's cluster IP; set
`TARGET_HOST` to use another host.

An actor makes its call once, so run `$P create` again before each scenario.
Run one scenario at a time.

Keep two terminals open for every scenario:

```bash
$P logs <actor>                                            # follows the actor across workers
kubectl --context kind-kind -n poc-target logs deploy/slow -f
```

Log timestamps are UTC. The examples below show the shape of each line. Your
times, IPs, ids and hashes will differ.

## Scenario A: suspend during the /slow wait

```bash
$P resume poc-slow
# wait for "call start", then, within the 60 s:
$P suspend poc-slow        # MODE=sync by default
$P state poc-slow          # state=ACTOR_STATE_SUSPENDED  worker=/
# do nothing; about 60 s after "call start":
$P state poc-slow          # state=ACTOR_STATE_RUNNING again
```

The server answers on time. The holder takes the response and resumes the
actor. Nobody runs `resume`.

slowserver:

```
2026/11/05 03:10:10.003 req start id=1 remote=10.244.0.17:40312 GET /slow?sec=60
2026/11/05 03:11:10.005 req done id=1 status=200 bytes=65731 elapsed=1m0.002s
```

There is no `client went away` line: the suspend did not close the upstream.

llmwaiter:

```
... llmwaiter start target=http://10.96.137.20/slow?sec=60 startDelay=10s interval=0s ATE_POC_HOLD_EGRESS="1"
... call start seq=1 url=http://10.96.137.20/slow?sec=60
... call conn seq=1 local=<actor-ip>:51234 remote=10.96.137.20:80
... heartbeat n=9 wallGap=2s monoGap=2s
                                  <- suspended here; nothing is logged
... heartbeat n=10 wallGap=47.3s monoGap=2s GAP
... call headers seq=1 status=200 contentLength=65731 after=1m4.1s
... chunk seq=1 n=3873 total=3873 after=1m4.1s
... chunk seq=1 n=32768 total=36641 after=1m4.1s
... chunk seq=1 n=29090 total=65731 after=1m4.1s
... call done seq=1 status=200 bytes=65731 sha256=7b28fc... elapsed=1m4.1s monoElapsed=18.2s verify=ok
... idle: INTERVAL=0, no more calls
```

What to check:

- One heartbeat marked `GAP`. `wallGap` is the real time the actor spent
  suspended. `monoGap` and `monoElapsed` show what the restored monotonic clock
  reports, which may leave the gap out.
- `call done ... status=200` and `verify=ok`: every byte arrived, in order.
  `bytes` matches the server's `req done` line.
- `elapsed` is a little more than 60 s: the server's delay plus the resume.

## Scenario B: as A, and the resume lands on another worker

```bash
$P create
$P resume poc-slow
$P worker poc-slow         # e.g. ate-demo-counter/counter-6c9f7b8d4-abcde
# right after "call start" (leave time for the pod to go away):
$P suspend poc-slow        # records the hosting worker
$P kill-worker poc-slow    # deletes that pod and waits until it is gone
# about 60 s after "call start":
$P state poc-slow          # RUNNING, with a different worker= pod
```

The logs are the same as in scenario A. `$P logs` keeps following the actor on
the new worker. The holder's resume can only land on a different pod, because
the old one is gone. All workers share one node, so this tests a different pod
on the same node, not a different node.

## Scenario C: suspend during /stream

```bash
$P create
$P resume poc-stream
# after "call headers" and a couple of chunk lines:
$P suspend poc-stream
```

The server writes a line every 5 s throughout, so the holder gets a byte within
5 s of the suspend. It resumes the actor as soon as the suspend completes. You
can suspend again after each resume. Each cycle adds one `GAP` heartbeat.

slowserver: no interruption and no write error.

```
... req start id=2 remote=10.244.0.17:40388 GET /stream?sec=60&every=5
... stream id=2 seq=1 written
...
... stream id=2 seq=12 written
... req done id=2 status=200 bytes=1258 elapsed=1m0.001s
```

llmwaiter:

```
... call start seq=1 url=http://10.96.137.20/stream?sec=60&every=5
... call headers seq=1 status=200 contentLength=-1 after=4ms
... chunk seq=1 n=74 total=74 after=4ms
... chunk seq=1 n=86 total=160 after=5.004s
                                  <- suspended here
... heartbeat n=8 wallGap=11.5s monoGap=2s GAP
... chunk seq=1 n=172 total=332 after=16.6s       <- lines the holder kept while suspended, in one burst
... chunk seq=1 n=86 total=418 after=20.004s
...
... call done seq=1 status=200 bytes=1258 sha256=... elapsed=1m0.1s monoElapsed=... verify=ok
```

`verify=ok` means the summary's line count and sha256 match what the actor
read. A line lost or repeated across the suspend shows as `MISMATCH(...)`.

## Scenario D: control, today's behavior

```bash
$P create
$P resume poc-control
# after "call start":
$P suspend poc-control
$P state poc-control       # stays SUSPENDED: no holder, nothing resumes it
$P resume poc-control
```

The suspend closes the tunnel. Envoy drops the upstream, so the server sees the
client leave at the moment of the suspend:

```
... req start id=3 remote=10.244.0.17:40420 GET /slow?sec=60
... req done id=3 status=0 bytes=0 elapsed=17.2s err="client went away after 17.2s while waiting: context canceled"
```

The actor's call fails. If the close reached the sandbox before it froze, the
error appears just before the suspend. Otherwise it appears after the manual
resume, when TCP keepalive (30 s) or the next packet hits the missing
connection:

```
... call start seq=1 url=http://10.96.137.20/slow?sec=60
... call error seq=1 status=0 bytes=0 elapsed=17.3s monoElapsed=17.3s err=Get "http://10.96.137.20/slow?sec=60": EOF
```

The error text can also be `connection reset by peer`. Either way there is no
`call done`.

## Where else to look

```bash
# Worker: checkpoint and restore of the actor
kubectl --context kind-kind -n ate-demo-counter logs <worker-pod> -c worker | grep '"ate.actor.name":"poc-slow"'
# Holder (router in egress mode, in the atenet-egress pod)
kubectl --context kind-kind -n ate-system logs deploy/atenet-egress -c ext-proc | grep -i holder
# Start, checkpoint and restore events only
$P logs poc-slow --source lifecycle
# Last result over ingress (needs the atenet-client SPIFFE ID in the router allowlist)
bin/kubectl-ate --context kind-kind proxy actor poc-slow 8000:8000 -a poc &
curl -s localhost:8000/status
```

A suspended hold-mode actor's snapshot includes `egress-handoff.json` with one
entry per held connection.

## Running the unit tests

```bash
go test ./demos/llm-suspend-poc/...
```
