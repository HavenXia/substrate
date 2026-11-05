# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""An actor for the suspend-on-egress POC that waits on a real SDK call.

It makes one client.messages.stream(...) call with the official anthropic SDK
against slowserver's fake Messages API, logs every text delta, and checks the
final text against the text slowserver is known to send. A heartbeat line
every 2 s makes a suspend gap visible in the log.

Environment:

  ANTHROPIC_BASE_URL  required; e.g. http://<slow Service IP>
  ANTHROPIC_API_KEY   default "dummy"; slowserver ignores it
  MODEL               default claude-opus-5-5; slowserver echoes it
  THINK_SECONDS       sent as x-poc-think-seconds (slowserver default 10)
  PING_EVERY          sent as x-poc-ping-every (slowserver default 5)
  START_DELAY         seconds before the call (default 10)
  TIMEOUT             SDK timeout in seconds (default 3600)
  MAX_RETRIES         SDK retries (default 0, so a broken call shows as one)
  TLS_INSECURE        1 skips the certificate check, for slowserver's
                      self-signed HTTPS certificate

GET :8000/status returns the call as JSON; GET :8000/healthz is the wakeup
probe.
"""

import datetime
import hashlib
import http.server
import json
import os
import sys
import threading
import time

import anthropic

STATUS_PORT = 8000
HEARTBEAT_SECONDS = 2.0

# slowserver/messages.go sends exactly this text; keep the two in step.
EXPECTED_DELTAS = 32


def expected_text():
    return "".join(
        f"Line {i + 1:02d} of the slowserver reply: the quick brown fox jumps over the lazy dog.\n"
        for i in range(EXPECTED_DELTAS)
    )


_log_lock = threading.Lock()


def log(msg):
    # Same timestamp shape as the Go programs: UTC, microseconds.
    now = datetime.datetime.now(datetime.timezone.utc)
    with _log_lock:
        print(now.strftime("%Y/%m/%d %H:%M:%S.%f") + " " + msg, flush=True)


_state_lock = threading.Lock()
_state = {"heartbeats": 0, "call": None}


def update(**fields):
    with _state_lock:
        _state["call"].update(fields)


def heartbeat():
    prev_wall, prev_mono = time.time(), time.monotonic()
    n = 0
    while True:
        time.sleep(HEARTBEAT_SECONDS)
        wall, mono = time.time(), time.monotonic()
        n += 1
        with _state_lock:
            _state["heartbeats"] = n
        wall_gap, mono_gap = wall - prev_wall, mono - prev_mono
        mark = " GAP" if wall_gap > 2 * HEARTBEAT_SECONDS else ""
        log(f"heartbeat n={n} wallGap={wall_gap:.3f}s monoGap={mono_gap:.3f}s{mark}")
        prev_wall, prev_mono = wall, mono


class StatusHandler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/healthz":
            body, ctype = b"ok\n", "text/plain"
        elif self.path == "/status":
            with _state_lock:
                body, ctype = json.dumps(_state).encode() + b"\n", "application/json"
        else:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass  # the wakeup probe would flood the log


def conn_tuple(response):
    """The socket's local and remote address, to match worker and holder logs."""
    stream = response.extensions.get("network_stream")
    if stream is None:
        return "unknown", "unknown"

    def fmt(addr):
        return f"{addr[0]}:{addr[1]}" if addr else "unknown"

    return fmt(stream.get_extra_info("client_addr")), fmt(stream.get_extra_info("server_addr"))


def call(client, model, headers):
    seq = 1
    start_wall, start_mono = time.time(), time.monotonic()

    def after():
        return f"{time.time() - start_wall:.3f}s"

    with _state_lock:
        _state["call"] = {"seq": seq, "inFlight": True, "start": start_wall, "deltas": 0}
    log(f"call start seq={seq} baseURL={client.base_url} model={model} headers={json.dumps(headers, sort_keys=True)}")
    deltas = 0
    try:
        with client.messages.stream(
            model=model,
            max_tokens=1024,
            messages=[{"role": "user", "content": "Take your time, then answer."}],
            extra_headers=headers,
        ) as stream:
            local, remote = conn_tuple(stream.response)
            log(f"call conn seq={seq} local={local} remote={remote}")
            log(f"call headers seq={seq} status={stream.response.status_code} requestId={stream.request_id} after={after()}")
            for event in stream:
                if event.type == "content_block_delta" and event.delta.type == "text_delta":
                    deltas += 1
                    update(deltas=deltas)
                    log(f"delta seq={seq} n={deltas} text={event.delta.text!r} after={after()}")
                elif event.type == "message_start":
                    log(f"event seq={seq} message_start id={event.message.id} after={after()}")
                elif event.type == "message_delta":
                    log(f"event seq={seq} message_delta stopReason={event.delta.stop_reason} after={after()}")
                elif event.type in ("content_block_start", "content_block_stop", "message_stop"):
                    log(f"event seq={seq} {event.type} after={after()}")
            message = stream.get_final_message()
    except Exception as err:  # noqa: BLE001 - every failure is the result
        elapsed, mono = time.time() - start_wall, time.monotonic() - start_mono
        update(inFlight=False, error=f"{type(err).__name__}: {err}")
        log(
            f"call error seq={seq} deltas={deltas} elapsed={elapsed:.3f}s monoElapsed={mono:.3f}s "
            f"err={type(err).__name__}: {err}"
        )
        return

    text = "".join(block.text for block in message.content if block.type == "text")
    got = hashlib.sha256(text.encode()).hexdigest()
    want = hashlib.sha256(expected_text().encode()).hexdigest()
    if got == want and deltas == EXPECTED_DELTAS:
        verify = "ok"
    elif got == want:
        verify = f"MISMATCH(deltas got={deltas} want={EXPECTED_DELTAS})"
    else:
        verify = "MISMATCH(sha256)"
    elapsed, mono = time.time() - start_wall, time.monotonic() - start_mono
    update(inFlight=False, sha256=got, verify=verify, stopReason=message.stop_reason)
    log(f"final text seq={seq} ({len(text)} chars):\n{text}")
    log(
        f"call done seq={seq} stopReason={message.stop_reason} deltas={deltas} chars={len(text)} "
        f"sha256={got} expected={want} elapsed={elapsed:.3f}s monoElapsed={mono:.3f}s verify={verify}"
    )


def main():
    base_url = os.environ.get("ANTHROPIC_BASE_URL", "")
    if not base_url:
        sys.exit("ANTHROPIC_BASE_URL is required")
    model = os.environ.get("MODEL", "claude-opus-5-5")
    start_delay = float(os.environ.get("START_DELAY", "10"))
    timeout = float(os.environ.get("TIMEOUT", "3600"))
    max_retries = int(os.environ.get("MAX_RETRIES", "0"))
    headers = {}
    if os.environ.get("THINK_SECONDS"):
        headers["x-poc-think-seconds"] = os.environ["THINK_SECONDS"]
    if os.environ.get("PING_EVERY"):
        headers["x-poc-ping-every"] = os.environ["PING_EVERY"]

    tls_insecure = os.environ.get("TLS_INSECURE") == "1"
    client = anthropic.Anthropic(
        base_url=base_url,
        api_key=os.environ.get("ANTHROPIC_API_KEY") or "dummy",
        timeout=timeout,
        max_retries=max_retries,
        http_client=anthropic.DefaultHttpxClient(verify=False) if tls_insecure else None,
    )
    log(
        f"sdkclient start anthropic={anthropic.__version__} baseURL={base_url} startDelay={start_delay}s "
        f"timeout={timeout}s maxRetries={max_retries} tlsInsecure={tls_insecure} ATE_POC_HOLD_EGRESS={os.environ.get('ATE_POC_HOLD_EGRESS', '')!r} "
        f"ATE_POC_WAKE={os.environ.get('ATE_POC_WAKE', '')!r}"
    )

    threading.Thread(target=heartbeat, daemon=True).start()
    server = http.server.ThreadingHTTPServer(("", STATUS_PORT), StatusHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()

    time.sleep(start_delay)
    call(client, model, headers)
    log("idle: one call only")
    threading.Event().wait()


if __name__ == "__main__":
    main()
