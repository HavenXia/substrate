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
  lines before it. `POST /upload?sec=N` reads the request body as it arrives,
  waits N seconds after it ends (default 0), and replies with one JSON line:
  the byte count and sha256 of the body. `POST /v1/messages` is a fake
  Anthropic Messages API (see below). `GET /healthz` is the readiness probe. It serves HTTP on 8080 and
  HTTPS on 8443. The HTTPS certificate is self-signed, generated at startup,
  and logged as `certSHA256=`. Every request except `/healthz` logs a start
  and a done line. With `IDLE_TIMEOUT` set (for example `20s`), it closes
  keep-alive connections that stay idle that long and logs
  `conn closed while idle`.
- `llmwaiter/`: the actor. It makes one GET to `TARGET_URL` after
  `START_DELAY` (10s), or one round every `INTERVAL` if that is set.
  `CONCURRENCY=N` makes a round N parallel calls, each on its own connection
  and with its own `seq`. For an https URL, `TLS_INSECURE=1` skips the
  certificate check and `TLS_CA_FILE` names a PEM root. `BALLAST_MB=N` fills N
  MiB with random bytes at start and logs `ballast mb=N ... rss=`.
  `KEEPALIVE=1` keeps one idle connection in the client pool after a call,
  instead of a fresh connection per call. It then logs `pool conn reused` when
  a call reuses it, and `pool conn closed ... by=peer` (or `by=client`) when
  it ends. `WATCHDOG=60s` cancels a call when no response byte arrives for
  60 s, counted from the end of the request on the monotonic clock. It logs
  `watchdog fired idle=...` when it fires, otherwise
  `watchdog not fired maxIdle=... maxWallIdle=...` at the end of the call.
  `UPLOAD=1` makes the call a POST with a chunked body of `UPLOAD_BYTES`
  (default 256 KiB), written at `UPLOAD_RATE` bytes/s (default 4096) in one
  piece every 20 ms. It then checks the byte count and sha256 in the
  `/upload` reply. Without `WATCHDOG` it has no timeout. It logs every chunk
  it receives and a heartbeat every 2 s. At the end it checks the body
  against the sha256 the server put in it (`verify=ok`). `GET :8000/status` returns the last call as JSON, and the
  whole round when `CONCURRENCY` is more than 1.
- `sdkclient/`: a second actor, in Python. It makes one
  `client.messages.stream(...)` call with the official `anthropic` SDK (version
  pinned in `requirements.txt`) to slowserver's `/v1/messages`. It uses a dummy
  API key, `timeout=3600` and `max_retries=0`. It logs every text delta, the
  final text, its sha256, the sha256 of the text slowserver always sends, and
  `verify=ok`. It logs heartbeats like llmwaiter and serves `:8000/healthz` and
  `:8000/status`. `Dockerfile` builds it on `python:3.13-slim`.
- `slowserver.yaml.tmpl`: namespace `poc-target`, Deployment and Service
  `slow` (port 80 to 8080, port 443 to 8443). `poc.sh deploy-server` also
  renders it as `slow-idle`, with `IDLE_TIMEOUT` (default `20s`), for
  scenario N.
- `llmwaiter-<kind>-template.yaml.tmpl` and `sdkclient-<kind>-template.yaml.tmpl`:
  ActorTemplates, one per kind (table below). All use MEMORY snapshots with
  golden snapshots disabled. All but the control kinds set
  `ATE_POC_HOLD_EGRESS=1`.
- `bigpool.yaml.tmpl`: a one-worker gVisor pool with 1792Mi workers, for the
  1 GiB ballast.
- `poc.sh`: build, deploy and helper commands. Run `poc.sh` with no
  arguments for the list.
- `demo.sh`: runs scenario A, P1 or D in one command and prints a live
  timeline (see Live demo).

| Kind | Actor | Program and call | Pool | Scenarios |
|---|---|---|---|---|
| `slow` | `poc-slow` | llmwaiter, `GET /slow?sec=SEC` | counter | A, B, I, J, K, L |
| `stream` | `poc-stream` | llmwaiter, `GET /stream?sec=SEC&every=EVERY` | counter | C |
| `control` | `poc-control` | llmwaiter, `GET /slow?sec=SEC`, no hold | counter | D |
| `https` | `poc-https` | llmwaiter, `GET https://.../slow?sec=SEC` | counter | E |
| `concurrent` | `poc-concurrent` | llmwaiter, 3 parallel `GET /slow?sec=SEC` | counter | F |
| `sdk` | `poc-sdk` | sdkclient over plain HTTP, thinks SEC s, pings every PING_EVERY s | counter | G |
| `sdk-https` | `poc-sdk-https` | as `sdk`, over HTTPS (`TLS_INSECURE=1`) | counter | G |
| `ballast256` | `poc-ballast256` | llmwaiter with 256 MiB, `GET /slow?sec=SEC` | counter (512Mi) | H |
| `ballast1024` | `poc-ballast1024` | llmwaiter with 1 GiB, `GET /slow?sec=SEC` | poc-big (1536Mi) | H |
| `idle-keepalive` | `poc-idle-keepalive` | llmwaiter `KEEPALIVE=1`, `GET http://slow-idle.poc-target.svc.cluster.local/slow?sec=1` | counter | N |
| `sdk-plain` | `poc-sdk-plain` | sdkclient against `http://slow.poc-target.svc.cluster.local` | counter | P1 |
| `sdk-plain-response-end` | `poc-sdk-plain-response-end` | as `sdk-plain`, `ATE_POC_WAKE=response-end` | counter | P2 |
| `stream-response-end` | `poc-stream-response-end` | as `stream`, `ATE_POC_WAKE=response-end` | counter | Q |
| `slow-response-end` | `poc-slow-response-end` | as `slow`, `ATE_POC_WAKE=response-end` | counter | R |
| `microvm-slow`, `-stream`, `-control`, `-sdk` | `poc-microvm-...` | as `slow`, `stream`, `control`, `sdk` | counter-microvm (512Mi) | micro-VM A-D |
| `microvm-sdk-plain` | `poc-microvm-sdk-plain` | as `sdk-plain` | counter-microvm (512Mi) | micro-VM P1 |
| `microvm-sdk-plain-response-end` | `poc-microvm-sdk-plain-response-end` | as `sdk-plain-response-end` | counter-microvm (512Mi) | micro-VM P2 |
| `microvm-idle-keepalive` | `poc-microvm-idle-keepalive` | as `idle-keepalive` | counter-microvm (512Mi) | micro-VM N |
| `watchdog` | `poc-watchdog` | llmwaiter `WATCHDOG=60s`, `GET /slow?sec=SEC` | counter | S1 |
| `upload` | `poc-upload` | llmwaiter `UPLOAD=1`, `POST /upload?sec=SEC` | counter | S2 |
| `microvm-watchdog`, `microvm-upload` | `poc-microvm-...` | as `watchdog`, `upload` | counter-microvm (512Mi) | micro-VM S1, S2 |

`SEC` defaults to 60 (150 for the watchdog kinds, 0 for the upload kinds),
`EVERY` and `PING_EVERY` to 5. Set them in the environment of `poc.sh create`.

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
$P deploy-server   # slowserver in poc-target: slow, and slow-idle with IDLE_TIMEOUT=20s
$P create          # atespace poc, templates, actors poc-slow, poc-stream, poc-control
$P create extra    # poc-https, poc-concurrent, poc-ballast256, poc-sdk
$P create wake     # poc-idle-keepalive, poc-sdk-plain, poc-sdk-plain-response-end,
                   # poc-stream-response-end, poc-slow-response-end
$P create watchdog upload   # poc-watchdog, poc-upload (scenarios S1 and S2)
```

`create` gives the templates a fresh version suffix. It deletes and recreates
the actors of the kinds it is given, each with an egress policy that allows
HTTP to any host on any port and TLS to any host on 443. It resumes nothing.
The actors call the slow Service by its DNS name; set `TARGET_HOST` to use
another host. Use a name, not an IP: the holder dials the host that the
request's Host header or the TLS SNI names, if the policy allows it, and
refuses an IP. The `idle-keepalive` and `sdk-plain*` kinds always call the
Services by DNS name, so `TARGET_HOST` does not apply to them.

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

## Live demo

```bash
demos/llm-suspend-poc/demo.sh slow         # scenario A
demos/llm-suspend-poc/demo.sh sdk-plain    # scenario P1
demos/llm-suspend-poc/demo.sh control      # scenario D
```

`demo.sh` deploys nothing. It checks for ate-system with the holder, the
counter pool, slowserver and the `poc.sh build` images, and prints what to run
if one is missing. It creates a fresh actor (`demo-<scenario>-<time>`), starts
it and suspends it 3 s (`SUSPEND_AFTER`) after its call starts. For `control`
it resumes the actor by hand 20 s later (`CONTROL_WAIT`). While it runs it
prints one timeline from the actor's state, the actor's log, the holder, the
worker's `egress-handoff` lines, slowserver and ateapi. It ends with a
three-line verdict (one request, `verify=ok`, resumed by the holder; for
`control`, the expected failure) and deletes the actor. `SEC` defaults to 30
here. `CONTEXT` and `REGISTRY` default to kind-kind and localhost:5001. Raw
logs stay in `bin/llm-suspend-poc/demo/<actor>/`.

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
- The holder dials the name in the ClientHello's SNI, which the policy's
  `tlsPassthrough` rule allows on 443. It does not terminate TLS.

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

slowserver sends a `ping` event every 5 s while it thinks. The `sdk` kind calls
slowserver over plain HTTP (port 80), so the holder can read the SSE
stream. Each ping logs `wake=false reason=housekeeping`, and the actor stays
suspended until the first text delta (`wake=true reason=data`), as in scenario
P1.

`$P create sdk-https` makes the same call over HTTPS (port 443). The holder
cannot read TLS (`proto=opaque`), so every ping wakes the actor
(`wake=true reason=data`), within 5 s of the suspend. You can suspend again
after each resume; each suspend gets one wake. `ATE_POC_WAKE=response-end`
does not change this: on an opaque connection it falls back to first-byte.

sdkclient:

```
... sdkclient start anthropic=2.3.0 baseURL=http://10.96.137.20 startDelay=10.0s timeout=3600.0s maxRetries=0 ATE_POC_HOLD_EGRESS='1' ATE_POC_WAKE=''
... call start seq=1 baseURL=http://10.96.137.20 model=claude-opus-5-5 headers={"x-poc-ping-every": "5", "x-poc-think-seconds": "60"}
... call conn seq=1 local=<actor-ip>:40112 remote=10.96.137.20:80
... call headers seq=1 status=200 requestId=req_poc_000007 after=0.012s
... event seq=1 message_start id=msg_poc_000007 after=0.015s
... event seq=1 content_block_start after=0.016s
                                  <- suspended here
... heartbeat n=6 wallGap=1m0.943s monoGap=2.001s GAP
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

Over HTTPS, to keep the actor suspended for the whole think, turn the pings
off: `PING_EVERY=0 $P create sdk-https`. Then the first byte after the
suspend is the first text delta, SEC seconds after the call started, as in
scenario A.

What to check:

- `verify=ok` and `deltas=32`: the SDK's SSE parser and message accumulator
  got every event, in order.
- slowserver logs one `req start` for the call. With `max_retries=0`, a broken
  connection shows as `call error`, not as a quiet second request.
- `sdk`: one resume, at the first text delta, after one `housekeeping`
  decision per ping.
- `sdk-https` with pings on: one resume per suspend, each at the next ping.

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
  in the holder log). A `SEC` above about 1800 crosses that. The call is
  still waiting, so the holder then resumes the actor, and llmwaiter logs
  `call error` with a reset.
- The holder's 10-minute resume budget starts at the first byte from the
  server, so a long wait does not use it up.
- The snapshot is restored from object storage (scenario J).
- `slow` has no idle timeout. A real API or proxy may close or reset a quiet
  connection sooner. If the call is still waiting on it, the holder resumes
  the actor (`reason=truncated`), and the actor sees the connection end.
  Scenario N covers a close of an idle connection, which does not wake the
  actor.

## Wake modes: scenarios N, P1, P2, Q and R

These scenarios test when the holder wakes a suspended actor. They need the
holder change that reads `ATE_POC_WAKE`. The round 2 holder wakes the actor on
any upstream byte or EOF, so it fails N, P2 and Q and logs no wake decisions.

- Default (`first-byte`): the holder wakes the actor at the response head or
  the first content event on a parked connection. SSE pings, keepalives and
  `:` comments are housekeeping and never wake it.
- `ATE_POC_WAKE=response-end` on the template container: the holder wakes the
  actor only when the response in flight has fully arrived (the end of a
  `Content-Length`, chunked or close-delimited body), or at once on a non-2xx
  status.
- In both modes, the server closing a plain HTTP connection with no request
  in flight does not wake the actor (`reason=eof-deferred`); the close reaches
  the actor at its next resume. A close or reset while a request waits for its
  response does wake it (`reason=truncated`).
- Over TLS the holder cannot see requests (`proto=opaque`), so it wakes the
  actor on any byte, pings included. `response-end` falls back to `first-byte`
  and logs `wake tracking ... fallback=true` once. A server that closes an
  idle TLS connection first sends a close_notify alert, and that wakes the
  actor. A reset wakes it too (`reason=reset`).

The holder can only follow HTTP framing in plain text, so these kinds use port
80.

For events on a parked connection the holder logs `holder wake decision`
lines: every wake and every housekeeping event, and each other `wake=false`
reason once per park. The holder logs JSON; the examples below are shortened
to key=value, with ids cut and the `actor` field left out. The fields:

- `id`, `actor`: the connection and its actor (atespace and name).
- `wake`: whether the holder resumes the actor.
- `reason`: `data` (bytes that are not housekeeping), `status` (a non-2xx
  status line), `response-end`, `housekeeping` (a ping or comment),
  `partial` (a response or event not complete yet), `eof-deferred`,
  `truncated` or `reset` (see above).
- `mode`: the mode in force, `first-byte` or `response-end`.
- `proto`: `http` or `opaque`.
- `from`: the bytes the actor had received at the park. `downEnd`: the bytes
  received from the server so far. The holder holds `downEnd - from` for the
  actor.
- `upstreamEnded`: the server has closed its side.

The `resume attempt` and `actor resumed` lines come when ResumeActor returns,
so they follow `connection attached`. To see the decisions next to the other
holder lines:

```bash
kubectl --context kind-kind -n ate-system logs deploy/atenet-egress -c ext-proc |
  grep -E 'wake decision|connection (opened|parked|attached|closed)|resume attempt|actor resumed'
```

## Scenario N: the server closes an idle keep-alive connection

The actor makes one short call to `slow-idle` and keeps the connection in its
client pool. While the actor is suspended, `slow-idle` closes that connection
after 20 s idle. Nothing is waiting on it, so the actor must stay suspended.

```bash
$P deploy-server           # once; also deploys slow-idle
$P create idle-keepalive
$P resume poc-idle-keepalive
# right after "call done" (slow-idle closes the connection 20 s later):
$P suspend poc-idle-keepalive
# wait at least 40 s
$P state poc-idle-keepalive    # still ACTOR_STATE_SUSPENDED
$P resume poc-idle-keepalive
```

slow-idle (`kubectl --context kind-kind -n poc-target logs deploy/slow-idle -f`).
The remote address is the holder, which dialed the server:

```
... slowserver listening on :8080 idleTimeout=20s
... req start id=1 remote=10.244.0.30:40312 GET /slow?sec=1
... req done id=1 status=200 bytes=65730 elapsed=1.001s
... conn closed while idle remote=10.244.0.30:40312 idle=20.001s idleTimeout=20s
```

Holder:

```
egress holder: connection opened   id=b044b8... destination=10.96.32.183:80 wake=first-byte
egress holder: connection parked   id=b044b8... upRecv=106 downSent=65941 resume=false
holder wake decision               id=b044b8... wake=false reason=eof-deferred mode=first-byte proto=http from=65941 downEnd=65941 upstreamEnded=true
                                  <- no resume attempt; the actor stays suspended
egress holder: connection attached id=b044b8... downOffset=65941 upOffset=106 replay=0    <- the manual resume
egress holder: connection closed   id=b044b8...
```

llmwaiter:

```
... llmwaiter start target=http://slow-idle.poc-target.svc.cluster.local/slow?sec=1 ... keepAlive=true ATE_POC_HOLD_EGRESS="1" ATE_POC_WAKE=""
... call start seq=1 url=http://slow-idle.poc-target.svc.cluster.local/slow?sec=1
... call conn seq=1 local=<actor-ip>:51234 remote=10.96.80.5:80
... call done seq=1 status=200 bytes=65730 sha256=... elapsed=1.01s monoElapsed=1.01s verify=ok
... idle: INTERVAL=0, no more calls
                                  <- suspended here
... heartbeat n=6 wallGap=45.2s monoGap=2s GAP               <- the manual resume
... pool conn closed local=<actor-ip>:51234 remote=10.96.80.5:80 by=peer err=EOF sinceLastRead=45.9s
```

What to check:

- slow-idle logs `conn closed while idle` while `$P state` shows the actor
  SUSPENDED.
- The holder's decision for that EOF is `wake=false reason=eof-deferred`,
  with `from` equal to `downEnd`: the actor had already received every byte.
  There is no `resume attempt` or `actor resumed` until the manual resume, and
  ateapi logs no ResumeActor from
  `spiffe://cluster.local/ns/ate-system/sa/atenet-egress`.
- After the manual resume, llmwaiter logs `pool conn closed ... by=peer err=EOF`:
  the close reaches the client only then. There is no `call error`, because no
  call was in flight.
- If `pool conn closed` appears before the suspend, the suspend came too late.
  Run `$P create idle-keepalive` and suspend sooner, or give slow-idle more
  time with `IDLE_TIMEOUT=60s $P deploy-server`.

## Scenarios P1 and P2: the SDK over plain HTTP, first byte or response end

Both use scenario G's SDK call (think 60 s, a ping every 5 s), sent to
`http://slow.poc-target.svc.cluster.local`. P1 uses the default wake mode,
P2 sets `ATE_POC_WAKE=response-end`.

P1:

```bash
$P create sdk-plain
$P resume poc-sdk-plain
# after "event seq=1 content_block_start":
$P suspend poc-sdk-plain
```

Expect scenario G's result. The pings are housekeeping and do not wake the
actor. It stays suspended until the first text delta, 60 s after the call
started, and is woken once:

```
egress holder: connection parked   id=591abc... upRecv=847 downSent=562 resume=false
holder wake decision               id=591abc... wake=false reason=housekeeping mode=first-byte proto=http from=562 downEnd=603 upstreamEnded=false    <- ping n=1
...                                                                                                                                                  <- one per ping
holder wake decision               id=591abc... wake=false reason=housekeeping mode=first-byte proto=http from=562 downEnd=1013 upstreamEnded=false   <- ping n=11
holder wake decision               id=591abc... wake=true reason=data mode=first-byte proto=http from=562 downEnd=1213 upstreamEnded=false           <- the first text delta
egress holder: connection attached id=591abc... downOffset=562 upOffset=847 replay=1251
egress holder resume attempt       attempt=1 code=OK
egress holder: actor resumed       attempts=1
```

sdkclient's start line shows `baseURL=http://slow.poc-target.svc.cluster.local`
and `ATE_POC_WAKE=''`. Its `call conn` line shows the slow Service's cluster IP
on port 80.

P2:

```bash
$P create sdk-plain-response-end
$P resume poc-sdk-plain-response-end
# after "event seq=1 content_block_start":
$P suspend poc-sdk-plain-response-end
# do nothing; the actor stays suspended until the reply ends, about 61.6 s after "call start"
```

Holder:

```
egress holder: connection parked   id=f2d8c4... upRecv=847 downSent=562 resume=false
holder wake decision               id=f2d8c4... wake=false reason=housekeeping mode=response-end proto=http from=562 downEnd=603 upstreamEnded=false    <- each ping, every 5 s
...
holder wake decision               id=f2d8c4... wake=false reason=partial mode=response-end proto=http from=562 downEnd=1213 upstreamEnded=false        <- the first text delta; later deltas log nothing
holder wake decision               id=f2d8c4... wake=true reason=response-end mode=response-end proto=http from=562 downEnd=7698 upstreamEnded=false    <- the last chunk, after message_stop
egress holder: connection attached id=f2d8c4... downOffset=562 upOffset=847 replay=7136    <- every ping, delta and stop event since the park
egress holder resume attempt       attempt=1 code=OK
egress holder: actor resumed       attempts=1
```

sdkclient:

```
... sdkclient start ... ATE_POC_HOLD_EGRESS='1' ATE_POC_WAKE='response-end'
... event seq=1 content_block_start after=0.016s
                                  <- suspended here
... heartbeat n=6 wallGap=1m0.9s monoGap=2.001s GAP
... delta seq=1 n=1 text='Line 01 of the slowserver reply: ...' after=61.7s
...
... delta seq=1 n=32 text='Line 32 of the slowserver reply: ...' after=61.7s
... event seq=1 message_stop after=61.7s
... call done seq=1 stopReason=end_turn deltas=32 chars=2496 sha256=ed0bf38b... expected=ed0bf38b... elapsed=61.7s monoElapsed=... verify=ok
```

What to check:

- P1: one `reason=housekeeping` decision per slowserver `ping n=... written`
  line, and one `actor resumed`, at slowserver's `text start`.
- P2: exactly one `actor resumed`, after slowserver's `text done` line.
  slowserver logs every `ping n=... written` while the actor stays SUSPENDED.
- P2: the 32 deltas arrive within a few milliseconds of each other. In P1 only
  the first few, held during the restore, arrive together; the rest are 50 ms
  apart, as slowserver sends them.
- Both: `verify=ok`, one `req start` and no `client went away`.

## Scenario Q: /stream, woken at the response end

```bash
$P create stream-response-end
$P resume poc-stream-response-end
# after "call headers" and a couple of chunk lines:
$P suspend poc-stream-response-end
```

Scenario C's call with `ATE_POC_WAKE=response-end`. The lines every 5 s do not
wake the actor. The summary line and the last chunk, 60 s after the call
started, do.

Holder:

```
egress holder: connection parked   id=36c81d... upRecv=111 downSent=441 resume=false
holder wake decision               id=36c81d... wake=false reason=partial mode=response-end proto=http from=441 downEnd=535 upstreamEnded=false         <- the next line; later lines log nothing
holder wake decision               id=36c81d... wake=true reason=response-end mode=response-end proto=http from=441 downEnd=1562 upstreamEnded=false   <- the last chunk
egress holder: connection attached id=36c81d... downOffset=441 upOffset=111 replay=1121
egress holder: actor resumed       attempts=1
```

llmwaiter:

```
... call headers seq=1 status=200 contentLength=-1 after=4ms
... chunk seq=1 n=74 total=74 after=4ms
... chunk seq=1 n=86 total=160 after=5.004s
                                  <- suspended here
... heartbeat n=8 wallGap=55.2s monoGap=2s GAP
... chunk seq=1 n=1098 total=1258 after=1m0.1s     <- every later line and the summary, in one burst
... call done seq=1 status=200 bytes=1258 sha256=... elapsed=1m0.1s monoElapsed=... verify=ok
```

What to check: one `actor resumed`, after slowserver's `req done`; one `GAP`
heartbeat; `verify=ok`.

## Scenario R: /slow, woken at the response end

```bash
$P create slow-response-end
$P resume poc-slow-response-end
# after "call start":
$P suspend poc-slow-response-end
```

Scenario A's call with `ATE_POC_WAKE=response-end`. The server sends the
headers and the 64 KiB body at once after 60 s. The holder wakes the actor once
it has the whole `Content-Length` body. A read that ends before that logs
`reason=partial`:

```
egress holder: connection parked   id=83c58a... upRecv=101 downSent=0 resume=false
holder wake decision               id=83c58a... wake=false reason=partial mode=response-end proto=http from=0 downEnd=32768 upstreamEnded=false        <- the first 32 KiB
holder wake decision               id=83c58a... wake=true reason=response-end mode=response-end proto=http from=0 downEnd=65961 upstreamEnded=false
egress holder: connection attached id=83c58a... downOffset=0 upOffset=101 replay=65961
egress holder: actor resumed       attempts=1
```

llmwaiter logs what it logs in scenario A, ending with `verify=ok`. The resume
comes at about the same time as in A, because the body is small and arrives
all at once.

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
- `poc-microvm-sdk` runs scenario G on micro-VM. For the wake scenarios,
  `$P create` with `microvm-sdk-plain`, `microvm-sdk-plain-response-end` or
  `microvm-idle-keepalive` makes the micro-VM actor for P1, P2 or N.

## Scenario S1: a client watchdog across a long suspend

Agents guard a long streaming call with an idle timer: when nothing arrives
for a few minutes, they abort the call. The watchdog kinds model this with
`WATCHDOG=60s` on a `GET /slow?sec=150`. llmwaiter measures the idle time
with `time.Since`, which reads the monotonic clock. So the watchdog fires
during a suspend only if the restored monotonic clock counts the suspend.

gVisor:

```bash
$P create watchdog         # SEC defaults to 150 for this kind
$P resume poc-watchdog
# right after "call start"; after 60 s the watchdog fires before the suspend:
$P suspend poc-watchdog
# do nothing; the holder resumes the actor about 150 s after "call start"
```

micro-VM, with the environment from the micro-VM section above:

```bash
$P create microvm-watchdog
$P resume poc-microvm-watchdog
# right after "call start":
$P suspend poc-microvm-watchdog
```

Expected on gVisor: the restored monotonic clock leaves the suspend out (a
20-minute suspend in scenario L kept `monoGap=2s`). The watchdog sees a few
seconds of idle time and does not fire. The call ends as in scenario A:

```
... llmwaiter start target=http://10.96.137.20/slow?sec=150 ... watchdog=1m0s upload=off ATE_POC_HOLD_EGRESS="1" ATE_POC_WAKE=""
... call start seq=1 url=http://10.96.137.20/slow?sec=150
... call conn seq=1 local=<actor-ip>:51234 remote=10.96.137.20:80
                                  <- suspended here
... heartbeat n=4 wallGap=2m24.6s monoGap=2s GAP
... call headers seq=1 status=200 contentLength=65732 after=2m30.1s
...
... watchdog not fired seq=1 maxIdle=5.7s maxWallIdle=2m30.1s limit=1m0s
... call done seq=1 status=200 bytes=65732 sha256=... elapsed=2m30.1s monoElapsed=5.8s verify=ok
```

Expected on micro-VM: the guest clock moves forward by the suspend (`monoGap`
equals `wallGap`). At resume the watchdog sees more than 60 s of idle time
and fires, just before the held response reaches the actor. The call fails:

```
                                  <- suspended here
... watchdog fired idle=2m30.2s wallIdle=2m30.2s seq=1 limit=1m0s
... heartbeat n=4 wallGap=2m25.4s monoGap=2m25.4s GAP
... call error seq=1 status=0 bytes=0 elapsed=2m30.2s monoElapsed=2m30.2s err=Get "http://10.96.137.20/slow?sec=150": watchdog fired: no response byte for 2m30.2s (limit 1m0s)
```

What to check:

- The watchdog line: `not fired` on gVisor, `fired` on micro-VM.
  `maxWallIdle` is the real time without a response byte; `maxIdle` is what
  the restored monotonic clock reports.
- slowserver logs one `req start`, and `req done ... status=200` about 150 s
  later on both runtimes. The holder has the response in both cases and logs
  one `actor resumed`. On micro-VM the actor gives up on it at resume.
- If `watchdog fired` appears before the suspend, the suspend came more than
  60 s after `call start`. Run `$P create watchdog` again.

On micro-VM, an agent with a watchdog of a few minutes fails the same way
after any suspend longer than its watchdog.

## Scenario S2: an upload during suspend and restore

The other scenarios suspend an actor that only reads. Here the actor writes
while it is suspended and restored. The upload kinds POST a 256 KiB chunked
body to `/upload`, about 80 bytes every 20 ms (4096 bytes/s, 64 s in all).
This covers two cases:

- Bytes in flight at the dump. The worker freezes the connection a moment
  before the sandbox pauses. What the actor writes in between lands in the
  frozen socket's receive queue and travels in the snapshot, as `recvQueue`
  in the worker's `dumped connection` line.
- Writes during the restore. On gVisor the worker drops the actor's packets
  from the start of `runsc restore` until it logs `unlocked connections`, so
  gVisor's TCP stack must resend what the actor wrote in that window. On
  micro-VM the worker restores the socket before the guest runs, and drops
  nothing.

```bash
$P create upload           # SEC defaults to 0 for this kind: the reply comes when the body ends
$P resume poc-upload
# after one or two "upload progress" lines:
$P suspend poc-upload
$P state poc-upload        # stays SUSPENDED
# wait about 30 s
$P resume poc-upload
```

The resume is by hand. slowserver sends nothing until the body ends, so the
holder has nothing to wake the actor for. On micro-VM use `microvm-upload` and
`poc-microvm-upload`.

llmwaiter (gVisor):

```
... llmwaiter start target=http://10.96.137.20/upload?sec=0 ... watchdog=0s upload=262144B@4096B/s ATE_POC_HOLD_EGRESS="1" ATE_POC_WAKE=""
... call start seq=1 url=http://10.96.137.20/upload?sec=0
... call conn seq=1 local=<actor-ip>:51234 remote=10.96.137.20:80
... upload progress seq=1 sent=16384 total=262144 after=4s
... upload progress seq=1 sent=32768 total=262144 after=8s
                                  <- suspended here
... upload stalled seq=1 sent=40632 wallGap=31.6s monoGap=104ms      <- the manual resume; on micro-VM monoGap equals wallGap
... heartbeat n=9 wallGap=31.7s monoGap=2s GAP
... upload progress seq=1 sent=49152 total=262144 after=41.7s
...
... upload body done seq=1 bytes=262144 sha256=3f5a... after=1m35.6s
... call headers seq=1 status=200 contentLength=239 after=1m35.6s
... chunk seq=1 n=239 total=239 after=1m35.6s
... call done seq=1 status=200 bytes=239 sha256=... elapsed=1m35.6s monoElapsed=1m4.1s verify=ok
```

`bytes` in `call done` is the size of the reply. `verify=ok` means the byte
count and sha256 that slowserver computed over the body equal what llmwaiter
wrote: nothing was lost, repeated or reordered across the suspend.

slowserver. The remote address is the holder:

```
... req start id=9 remote=10.244.0.30:40312 POST /upload?sec=0
... upload id=9 read=32768 after=8s
                                  <- the actor is suspended; the read waits
... upload id=9 bytes resumed after gap=31.7s read=40467
... upload id=9 read=65536 after=47.6s
...
... upload id=9 body done bytes=262144 sha256=3f5a... after=1m35.6s
... req done id=9 status=200 bytes=239 elapsed=1m35.6s
```

Worker (`egress-handoff` lines, JSON shortened):

```
egress-handoff: frozen connection     connID=6d1f... upSent=43233 downWritten=0
egress-handoff: dumped connection     connID=6d1f... upSent=43233 downWritten=0 sendQueue=0 unsent=0 recvQueue=88    <- one 82-byte piece and its chunk framing
                                  <- the manual resume
egress-handoff: restored connection   connID=6d1f... upSent=43233 downWritten=0 sendQueue=0 unsentTail=0 recvQueue=88
egress-handoff: unlocked connections                     <- gVisor only
egress-handoff: kicked connection     connID=6d1f...
egress-handoff: adopted connections   conns=1
```

What to check:

- `verify=ok`, one `req start`, `body done bytes=262144`, and no read error
  in slowserver's `req done` line.
- `dumped connection ... recvQueue=N` with N above 0: bytes were in flight at
  the dump. The worker and holder count bytes on the wire, with the request
  head and chunk framing; llmwaiter and slowserver count body bytes. A write
  every 20 ms makes N above 0 likely but not certain; if it is 0, run the
  scenario again.
- The holder's `connection parked` line shows `upRecv` equal to the worker's
  `upSent`, with no `park up offset mismatch` warning.
- gVisor: a second `bytes resumed after gap=` line right after the first
  shows the actor's TCP stack waiting to resend writes dropped during the
  restore. slowserver logs any gap over 250 ms.

slowserver reads the body as it arrives. A server that stopped reading would
back the body up into the holder, whose park waits up to 5 s for every byte
atunnel sent; this scenario does not test that. `SEC=60 $P create upload`
makes slowserver wait 60 s after the body ends before it replies. A second
suspend in that wait is woken by the holder, as in scenario A.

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
