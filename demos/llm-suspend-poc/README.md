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
  lines before it. `POST /v1/messages` is a fake Anthropic Messages API (see
  below). `GET /healthz` is the readiness probe. It serves HTTP on 8080 and
  HTTPS on 8443. The HTTPS certificate is self-signed, generated at startup,
  and logged as `certSHA256=`. Every request except `/healthz` logs a start
  and a done line.
- `llmwaiter/`: the actor. It makes one GET to `TARGET_URL` after
  `START_DELAY` (10s), or one round every `INTERVAL` if that is set.
  `CONCURRENCY=N` makes a round N parallel calls, each on its own connection
  and with its own `seq`. For an https URL, `TLS_INSECURE=1` skips the
  certificate check and `TLS_CA_FILE` names a PEM root. `BALLAST_MB=N` fills N
  MiB with random bytes at start and logs `ballast mb=N ... rss=`. It has no
  timeout. It logs every chunk it receives and a heartbeat every 2 s. At the
  end it checks the body against the sha256 the server put in it
  (`verify=ok`). `GET :8000/status` returns the last call as JSON, and the
  whole round when `CONCURRENCY` is more than 1.
- `sdkclient/`: a second actor, in Python. It makes one
  `client.messages.stream(...)` call with the official `anthropic` SDK (version
  pinned in `requirements.txt`) to slowserver's `/v1/messages`. It uses a dummy
  API key, `timeout=3600` and `max_retries=0`. It logs every text delta, the
  final text, its sha256, the sha256 of the text slowserver always sends, and
  `verify=ok`. It logs heartbeats like llmwaiter and serves `:8000/healthz` and
  `:8000/status`. `Dockerfile` builds it on `python:3.13-slim`.
- `slowserver.yaml.tmpl`: namespace `poc-target`, Deployment and Service
  `slow` (port 80 to 8080, port 443 to 8443).
- `llmwaiter-<kind>-template.yaml.tmpl` and `sdkclient-<kind>-template.yaml.tmpl`:
  ActorTemplates, one per kind (table below). All use MEMORY snapshots with
  golden snapshots disabled. All but the control kinds set
  `ATE_POC_HOLD_EGRESS=1`.
- `bigpool.yaml.tmpl`: a one-worker gVisor pool with 1792Mi workers, for the
  1 GiB ballast.
- `poc.sh`: build, deploy and helper commands. Run `poc.sh` with no
  arguments for the list.

| Kind | Actor | Program and call | Pool | Scenarios |
|---|---|---|---|---|
| `slow` | `poc-slow` | llmwaiter, `GET /slow?sec=SEC` | counter | A, B, I, J, K, L |
| `stream` | `poc-stream` | llmwaiter, `GET /stream?sec=SEC&every=EVERY` | counter | C |
| `control` | `poc-control` | llmwaiter, `GET /slow?sec=SEC`, no hold | counter | D |
| `https` | `poc-https` | llmwaiter, `GET https://.../slow?sec=SEC` | counter | E |
| `concurrent` | `poc-concurrent` | llmwaiter, 3 parallel `GET /slow?sec=SEC` | counter | F |
| `sdk` | `poc-sdk` | sdkclient, thinks SEC s, pings every PING_EVERY s | counter | G |
| `ballast256` | `poc-ballast256` | llmwaiter with 256 MiB, `GET /slow?sec=SEC` | counter (512Mi) | H |
| `ballast1024` | `poc-ballast1024` | llmwaiter with 1 GiB, `GET /slow?sec=SEC` | poc-big (1536Mi) | H |
| `microvm-slow`, `-stream`, `-control`, `-sdk` | `poc-microvm-...` | as `slow`, `stream`, `control`, `sdk` | counter-microvm (512Mi) | micro-VM A-D |

`SEC` defaults to 60, `EVERY` and `PING_EVERY` to 5. Set them in the
environment of `poc.sh create`.

### The fake Messages API

`POST /v1/messages` reads `model`, `max_tokens`, `messages` and `stream`. It
ignores the prompt and always sends the same 32-line text.

- With `"stream": true` it answers in the public SSE format. First come
  `message_start` and `content_block_start`. Then a `ping` every PING_EVERY
  seconds while it "thinks" for THINK_SECONDS. Then 32 `content_block_delta`
  text deltas 50 ms apart, `content_block_stop`, `message_delta`
  (`stop_reason: end_turn`) and `message_stop`.
- Without it, it waits THINK_SECONDS and returns one Message as JSON.

THINK_SECONDS and PING_EVERY come from the query (`think_seconds`,
`ping_every`), else the headers `x-poc-think-seconds` and `x-poc-ping-every`,
else slowserver's env, else 10 and 5. A PING_EVERY of 0 sends no pings.
sdkclient sends the two headers from its own `THINK_SECONDS` and `PING_EVERY`.

slowserver logs one SDK call like this:

```
... req start id=7 remote=10.244.0.40:51234 POST /v1/messages
... messages id=7 model=claude-opus-5-5 stream=true thinkSeconds=60 pingEvery=5
... messages id=7 ping n=1 written
...
... messages id=7 ping n=11 written
... messages id=7 text start
... messages id=7 text done deltas=32 chars=2496 sha256=ed0bf38bb6559f573bfc9c5ba09fb15ba813d5eb2bad822488e50ecb4843c848
... req done id=7 status=200 bytes=7220 elapsed=1m1.584s
```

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

The gVisor actors run on the `counter` WorkerPool (`workload: counter`).
`poc.sh build` also needs `docker buildx`, for the sdkclient image. The
micro-VM scenarios have their own prerequisites; see the end of this file.

## Setup

From the repo root:

```bash
P=demos/llm-suspend-poc/poc.sh
$P build           # bin/kubectl-ate, slowserver and llmwaiter via ko, sdkclient via docker buildx;
                   # digests go to bin/llm-suspend-poc/images.env
$P deploy-server   # slowserver in poc-target
$P create          # atespace poc, templates, actors poc-slow, poc-stream, poc-control
$P create extra    # poc-https, poc-concurrent, poc-ballast256, poc-sdk
```

`create` gives the templates a fresh version suffix. It deletes and recreates
the actors of the kinds it is given, each with an egress policy that allows
HTTP to any host on any port. It resumes nothing. The actors call the
Service's cluster IP; set `TARGET_HOST` to use another host.

`SEC=120 $P create slow` makes the call last 120 s without editing a template.
`$P render <kind>` prints the template that `create` would send.
`$P build go` and `$P build sdk` rebuild one side and keep the other's digest.

An actor makes its call once, so run `$P create <kind>` again before each
scenario. Run one scenario at a time.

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

## Scenario E: HTTPS through the holder

```bash
$P create https
$P resume poc-https
# after "call conn":
$P suspend poc-https
```

The holder never sees plaintext. It relays the TLS records between llmwaiter
and slowserver as bytes. The TLS session state (keys, sequence numbers) is in
the actor's memory and comes back with the snapshot. Otherwise this is
scenario A, and the logs are the same apart from the port and one extra line:

```
... call start seq=1 url=https://10.96.137.20/slow?sec=60
... call tls seq=1 version=TLS 1.3 cipher=TLS_AES_128_GCM_SHA256 peerCertSHA256=9f08e7d8cecc... err=<nil>
... call conn seq=1 local=<actor-ip>:51240 remote=10.96.137.20:443
                                  <- suspended here
... heartbeat n=10 wallGap=47.3s monoGap=2s GAP
... call headers seq=1 status=200 contentLength=65731 after=1m0.1s
... call done seq=1 status=200 bytes=65731 sha256=... elapsed=1m0.1s monoElapsed=... verify=ok
```

What to check:

- `peerCertSHA256` equals the `certSHA256` in slowserver's startup line
  (`kubectl --context kind-kind -n poc-target logs deploy/slow | grep certSHA256`).
  Nothing between the two ends terminated TLS.
- `verify=ok` after the suspend.
- The holder admits the connection by port only (443 here), as it does for
  HTTP.

## Scenario F: three calls at once

```bash
$P create concurrent
$P resume poc-concurrent
# after three "call conn" lines:
$P suspend poc-concurrent
```

llmwaiter:

```
... round start round=1 concurrency=3
... call start seq=1 url=http://10.96.137.20/slow?sec=60
... call start seq=2 url=http://10.96.137.20/slow?sec=60
... call start seq=3 url=http://10.96.137.20/slow?sec=60
... call conn seq=2 local=<actor-ip>:51302 remote=10.96.137.20:80
... call conn seq=1 local=<actor-ip>:51300 remote=10.96.137.20:80
... call conn seq=3 local=<actor-ip>:51304 remote=10.96.137.20:80
                                  <- suspended here
... heartbeat n=10 wallGap=47.3s monoGap=2s GAP
... call done seq=3 status=200 bytes=65731 ... verify=ok
... call done seq=1 status=200 bytes=65731 ... verify=ok
... call done seq=2 status=200 bytes=65731 ... verify=ok
... round done round=1 calls=3 ok=3 seqs=1,2,3
```

What to check:

- slowserver logs three `req start` and three `req done` lines, and no
  `client went away`.
- At the suspend the worker logs three `egress-handoff: frozen connection`
  lines, one per `call conn` tuple. At the resume it logs three
  `egress-handoff: restored connection` lines. The handoff file has three
  entries.
- The holder logs three `connection parked` and three `connection attached`
  lines. The three answers arrive within milliseconds of each other. The holder
  runs one resume loop per actor, so expect one `actor resumed`.

## Scenario G: the anthropic SDK, with pings while it thinks

```bash
$P create sdk              # THINK_SECONDS=SEC (60), PING_EVERY=5
$P resume poc-sdk
# after "event seq=1 content_block_start":
$P suspend poc-sdk
```

slowserver sends a `ping` event every 5 s while it thinks. A ping is upstream
data, so the holder resumes the actor at the next ping, within 5 s of the
suspend, as in scenario C. You can suspend again after each resume.

sdkclient:

```
... sdkclient start anthropic=2.3.0 baseURL=http://10.96.137.20 startDelay=10.0s timeout=3600.0s maxRetries=0 ATE_POC_HOLD_EGRESS='1'
... call start seq=1 baseURL=http://10.96.137.20 model=claude-opus-5-5 headers={"x-poc-ping-every": "5", "x-poc-think-seconds": "60"}
... call conn seq=1 local=<actor-ip>:40112 remote=10.96.137.20:80
... call headers seq=1 status=200 requestId=req_poc_000007 after=0.012s
... event seq=1 message_start id=msg_poc_000007 after=0.015s
... event seq=1 content_block_start after=0.016s
                                  <- suspended here
... heartbeat n=9 wallGap=6.105s monoGap=2.001s GAP
... delta seq=1 n=1 text='Line 01 of the slowserver reply: the quick brown fox jumps over the lazy dog.\n' after=60.004s
...
... delta seq=1 n=32 text='Line 32 of the slowserver reply: the quick brown fox jumps over the lazy dog.\n' after=61.587s
... event seq=1 content_block_stop after=61.590s
... event seq=1 message_delta stopReason=end_turn after=61.590s
... event seq=1 message_stop after=61.591s
... final text seq=1 (2496 chars):
Line 01 of the slowserver reply: the quick brown fox jumps over the lazy dog.
...
... call done seq=1 stopReason=end_turn deltas=32 chars=2496 sha256=ed0bf38b... expected=ed0bf38b... elapsed=61.591s monoElapsed=... verify=ok
```

The SDK drops `ping` events before the program sees them, so sdkclient logs
none. slowserver logs each one.

To keep the actor suspended for the whole think, turn the pings off:
`PING_EVERY=0 $P create sdk`. Then the first byte after the suspend is the
first text delta, SEC seconds after the call started, as in scenario A.

What to check:

- `verify=ok` and `deltas=32`: the SDK's SSE parser and message accumulator
  got every event, in order.
- slowserver logs one `req start` for the call. With `max_retries=0`, a broken
  connection shows as `call error`, not as a quiet second request.
- With pings on: one resume per suspend, each within PING_EVERY seconds.

## Scenario H: snapshot size

The `ballast256` actor fills 256 MiB with random bytes before its call. The
bytes are random, so neither zero-page skipping nor compression can make the
snapshot smaller.

```bash
$P create ballast256
$P resume poc-ballast256
# first line: "ballast mb=256 bytes=268435456 fill=random took=... rss=..."
# after "call start":
$P suspend poc-ballast256
```

For 1 GiB, which does not fit a counter worker (1Gi):

```bash
$P deploy-big-pool         # one 1792Mi worker on the counter pool's worker image
$P create ballast1024
$P resume poc-ballast1024
# after "call start":
$P suspend poc-ballast1024
# when done:
$P delete-big-pool
```

`deploy-big-pool` needs 1792Mi of unrequested memory on the node.

Compare with scenario A, whose snapshot was about 18 MB in round 1:

- How long `$P suspend` takes, and the worker's `CheckpointWorkload` RPC time.
- The actor's directory on the node while it is suspended, before atelet
  detaches the snapshot 30 s after the checkpoint (scenario J):
  `docker exec kind-control-plane du -sh /var/lib/ate/actors/<uid>`. `$P state`
  prints the uid.
- atelet's `Restore timing breakdown` line for the resume: `download`,
  `worker_restore` and `total`.
- The extra delay: llmwaiter's `call done` time against slowserver's
  `req done` time.

The kind object store, RustFS in `ate-system`, asks for a 1Gi volume. If the
1 GiB snapshot fails to upload, check the RustFS pod's log.

## Scenario I: two holder replicas

```bash
kubectl --context kind-kind -n ate-system scale deploy/atenet-egress --replicas=2
kubectl --context kind-kind -n ate-system rollout status deploy/atenet-egress
$P create slow
$P resume poc-slow
# after "call start":
$P suspend poc-slow
```

Holder state lives in the replica that opened the connection. That replica
returns its own address (pod IP, port 15443) in `Ate-Holder-Addr`. atunnel
then sends park, attach and drop for that connection to that address, not to
the Service. Expect the same result as scenario A. The Service picks a replica
at random, so run it a few times.

What to check:

- Each replica's `egress holder serving` line shows `advertise=<pod IP>:15443`.
  An empty `advertise` means the pod has no `POD_IP`, and park and attach go
  through the Service.
- `connection opened`, `connection parked`, `connection attached` and
  `actor resumed` all appear on one replica and not on the other:

  ```bash
  for p in $(kubectl --context kind-kind -n ate-system get pods -l app=atenet-egress -o name); do
    echo "== $p"; kubectl --context kind-kind -n ate-system logs "$p" -c ext-proc | grep 'egress holder: '
  done
  ```

- The worker's `egress-handoff: frozen connection` line has
  `holderAddr=<that pod IP>:15443`.
- A park or attach that reached the other replica shows there as
  `park refused` or `attach refused` with `status=404`, and the call fails.

Undo with `--replicas=1`. `ate-setup deploy atenet` also resets it.

## Scenario J: restore from object storage

On this install atelet uploads a suspended actor's snapshot 2 s after the
checkpoint (`--snapshot-upload-delay=2s`). It detaches the actor 30 s after
the checkpoint (`--snapshot-detach-delay=30s`): the local copy is deleted. A
resume after that downloads the snapshot from object storage, RustFS in
`ate-system`. Any suspend longer than 30 s takes this path. Round 1's
scenario A did too: its suspend lasted 51 s.

```bash
SEC=120 $P create slow
$P resume poc-slow
# after "call start":
$P suspend poc-slow
# the holder resumes it about 120 s after "call start"
kubectl --context kind-kind -n ate-system logs ds/atelet -c atelet -f | grep -E '"op":"detach"|Restore timing breakdown'
```

What to check:

- `Snapshot operation finished` with `"op":"detach"` for the actor's uid,
  before the resume.
- The `Restore timing breakdown` line: `manifest_fetch` and `download`.
  Compare with a resume within 30 s of the suspend (scenario C), which reads
  the local copy.
- `verify=ok`: `egress-handoff.json` travels with the snapshot.

RustFS runs on the same node, so this tests the code path, not network
transfer. Run it with scenario H's actors for the effect of size.

## Scenario K: the holder restarts while the actor is suspended

This is expected to fail. Holder state is in the memory of one pod (a POC
shortcut).

```bash
$P create slow
$P resume poc-slow
# after "call start":
$P suspend poc-slow
kubectl --context kind-kind -n ate-system rollout restart deploy/atenet-egress
kubectl --context kind-kind -n ate-system rollout status deploy/atenet-egress
# about 60 s after "call start":
$P state poc-slow          # still ACTOR_STATE_SUSPENDED
$P resume poc-slow
```

What to expect:

- When the old holder pod exits, slowserver logs
  `req done ... status=0 ... err="client went away after ...`.
- Nothing resumes the actor: the connection it was waiting on is gone.
- On the manual resume, atunnel sends the attach to the old pod's address,
  which no longer exists. The restore can take up to 10 s longer per
  connection (atunnel's tunnel open timeout). The worker logs
  `egress-handoff: adopt failed for some connections; they are closed`.
- atunnel closes the actor's connection. llmwaiter logs `call error` (EOF,
  or a reset) and no `call done`.

## Scenario L: a 20-minute suspend

```bash
SEC=1200 $P create slow
$P resume poc-slow
# after "call start":
$P suspend poc-slow
# wait about 20 minutes
```

Expect scenario A's result, with one `GAP` heartbeat of about 20 minutes and
slowserver's `req done ... elapsed=20m0...` with no `client went away`.

Limits on the way:

- The holder drops a parked connection after 30 minutes (`parked TTL expired`
  in the holder log). A `SEC` above about 1800 crosses that.
- The holder's 10-minute resume budget starts at the first byte from the
  server, so a long wait does not use it up.
- The snapshot is restored from object storage (scenario J).
- slowserver has no idle timeout. A real API or proxy may close a quiet
  connection sooner. The holder then gets EOF, resumes the actor, and the
  actor reads the EOF.

## Micro-VM scenarios A-D

The same four scenarios on the micro-VM (kata and cloud-hypervisor) pool.
Here the guest's own Linux TCP stack holds the actor's end of the connection.
They need:

- the Lima cluster `kind-microvm`, with its registry on localhost:5002;
- ate-worker for micro-VM built with the hold-egress changes;
- `ate-setup deploy demo counter-microvm`, for the `counter-microvm` pool.

```bash
export CONTEXT=kind-microvm REGISTRY=localhost:5002 DOCKER_HOST=<the Lima docker socket>
$P build
$P deploy-server
$P create microvm          # poc-microvm-slow, -stream, -control, -sdk
```

poc.sh keeps its state for this cluster in `bin/llm-suspend-poc/kind-microvm`,
so the kind-kind digests stay as they are.

| Scenario | Actor | Steps, as in the gVisor scenario |
|---|---|---|
| micro-VM A | `poc-microvm-slow` | resume; suspend after `call start`; wait |
| micro-VM B | `poc-microvm-slow` | resume; suspend; `kill-worker`; wait |
| micro-VM C | `poc-microvm-stream` | resume; suspend after a couple of chunks |
| micro-VM D | `poc-microvm-control` | resume; suspend; resume |

Expect the results of A-D. Differences:

- Worker pods are in `ate-demo-counter-microvm`, container `worker`.
  `$P worker` and `$P kill-worker` find them from the actor's assignment, in
  either pool.
- The pool has two workers. For B, the holder resumes the actor about 60 s
  after `call start`, so a worker must be free by then. Use `SEC=120` if the
  replacement pod is slow.
- A guest boots and restores more slowly than gVisor. The templates allow
  120 s for the wakeup probe.
- `poc-microvm-sdk` runs scenario G on micro-VM.

## Where else to look

```bash
# Worker: checkpoint and restore of the actor (ate-demo-counter-microvm for
# the micro-VM pool, poc-big for ballast1024)
kubectl --context kind-kind -n ate-demo-counter logs <worker-pod> -c worker | grep '"ate.actor.name":"poc-slow"'
# Holder (router in egress mode, in the atenet-egress pod)
kubectl --context kind-kind -n ate-system logs deploy/atenet-egress -c ext-proc | grep -i holder
# Start, checkpoint and restore events only
$P logs poc-slow --source lifecycle
# Last result over ingress (needs the atenet-client SPIFFE ID in the router
# allowlist); llmwaiter and sdkclient both serve it
bin/kubectl-ate --context kind-kind proxy actor poc-slow 8000:8000 -a poc &
curl -s localhost:8000/status
```

A suspended hold-mode actor's snapshot includes `egress-handoff.json` with one
entry per held connection.

## Running the tests

```bash
go test ./demos/llm-suspend-poc/...
python3 -m py_compile demos/llm-suspend-poc/sdkclient/sdkclient.py
```

To check that the official SDK accepts the fake Messages API, without a
cluster (port 8000 must be free):

```bash
go build -o bin/slowserver ./demos/llm-suspend-poc/slowserver
bin/slowserver --listen=127.0.0.1:18080 --listen-tls=127.0.0.1:18443 &
python3 -m venv /tmp/sdkvenv
/tmp/sdkvenv/bin/pip install -r demos/llm-suspend-poc/sdkclient/requirements.txt
ANTHROPIC_BASE_URL=http://127.0.0.1:18080 START_DELAY=0 THINK_SECONDS=4 PING_EVERY=1 \
  /tmp/sdkvenv/bin/python demos/llm-suspend-poc/sdkclient/sdkclient.py
```

It should end with `verify=ok`; stop it after `idle: one call only`. To stand
in for a suspend, freeze the client with `kill -STOP` during the think and
`kill -CONT` it a few seconds later. Expect one `GAP` heartbeat, the held
deltas in one burst, and still `verify=ok`.
