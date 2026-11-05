// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Command llmwaiter is the actor of the suspend-on-egress POC. It makes a long
// outbound HTTP call, the way an agent waits on an LLM, and logs every chunk it
// receives. A heartbeat line every 2 s makes a suspend gap visible in the log.
//
// Environment:
//
//	TARGET_URL   required; the URL to GET
//	START_DELAY  wait before the first call (default 10s)
//	INTERVAL     0: one call, then idle (default); >0: wait this long after
//	             each call and call again
//
// GET :8000/status returns the current or last call as JSON; GET :8000/healthz
// is the wakeup probe.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptrace"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

const (
	statusAddress     = ":8000"
	heartbeatInterval = 2 * time.Second
	// POC: bodies up to this size are kept in memory and verified.
	maxVerifyBytes = 64 << 20
)

func main() {
	log.SetFlags(log.Ldate | log.Ltime | log.Lmicroseconds | log.LUTC)
	log.SetOutput(os.Stdout)

	target := os.Getenv("TARGET_URL")
	if target == "" {
		log.Fatal("TARGET_URL is required")
	}
	startDelay, err := durationEnv("START_DELAY", 10*time.Second)
	if err != nil {
		log.Fatal(err)
	}
	interval, err := durationEnv("INTERVAL", 0)
	if err != nil {
		log.Fatal(err)
	}

	w := newWaiter(target, log.Default())
	log.Printf("llmwaiter start target=%s startDelay=%s interval=%s ATE_POC_HOLD_EGRESS=%q",
		target, startDelay, interval, os.Getenv("ATE_POC_HOLD_EGRESS"))

	go w.heartbeat(heartbeatInterval)
	go func() {
		srv := &http.Server{Addr: statusAddress, Handler: w.statusHandler(), ReadHeaderTimeout: 10 * time.Second}
		log.Fatal(srv.ListenAndServe())
	}()

	time.Sleep(startDelay)
	for {
		w.call(context.Background())
		if interval <= 0 {
			log.Printf("idle: INTERVAL=0, no more calls")
			select {}
		}
		time.Sleep(interval)
	}
}

// durationEnv parses a Go duration, or a bare number of seconds.
func durationEnv(name string, def time.Duration) (time.Duration, error) {
	v := os.Getenv(name)
	if v == "" {
		return def, nil
	}
	if s, err := strconv.ParseFloat(v, 64); err == nil {
		return time.Duration(s * float64(time.Second)), nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%s=%q: %w", name, v, err)
	}
	return d, nil
}

// newClient returns a client that never gives up on a call: no overall
// timeout, no response-header timeout, and a fresh connection per call.
func newClient() *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			Proxy: nil,
			// Same dialer as http.DefaultTransport: the timeout covers only the
			// connect, and TCP keepalive stays on as in an unmodified workload.
			DialContext: (&net.Dialer{
				Timeout:   30 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			DisableKeepAlives:  true,
			DisableCompression: true,
			ForceAttemptHTTP2:  false,
		},
	}
}

// result is one call, as served by /status.
type result struct {
	Seq         int       `json:"seq"`
	URL         string    `json:"url"`
	InFlight    bool      `json:"inFlight"`
	Start       time.Time `json:"start"`
	End         time.Time `json:"end,omitzero"`
	Status      int       `json:"status,omitempty"`
	Bytes       int64     `json:"bytes"`
	SHA256      string    `json:"sha256,omitempty"`
	Verify      string    `json:"verify,omitempty"`
	Elapsed     string    `json:"elapsed,omitempty"`
	MonoElapsed string    `json:"monoElapsed,omitempty"`
	Error       string    `json:"error,omitempty"`
}

type waiter struct {
	client *http.Client
	url    string
	log    *log.Logger

	heartbeats atomic.Int64

	mu    sync.Mutex
	calls int
	last  result
}

func newWaiter(url string, logger *log.Logger) *waiter {
	return &waiter{client: newClient(), url: url, log: logger}
}

func (w *waiter) heartbeat(every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	prev := time.Now()
	for range t.C {
		// Not the tick's value: a tick buffered across a freeze carries the
		// time it fired, which would hide the gap.
		now := time.Now()
		n := w.heartbeats.Add(1)
		// Round(0) drops the monotonic reading, so wallGap includes time
		// the sandbox spent checkpointed.
		wallGap := now.Round(0).Sub(prev.Round(0))
		monoGap := now.Sub(prev)
		mark := ""
		if wallGap > 2*every {
			mark = " GAP"
		}
		w.log.Printf("heartbeat n=%d wallGap=%s monoGap=%s%s", n, wallGap.Round(time.Millisecond), monoGap.Round(time.Millisecond), mark)
		prev = now
	}
}

func (w *waiter) update(f func(*result)) {
	w.mu.Lock()
	defer w.mu.Unlock()
	f(&w.last)
}

// call makes one GET and returns its outcome. It never times out.
func (w *waiter) call(ctx context.Context) result {
	w.mu.Lock()
	w.calls++
	start := time.Now()
	w.last = result{Seq: w.calls, URL: w.url, InFlight: true, Start: start.UTC()}
	seq := w.calls
	w.mu.Unlock()

	elapsed := func() (wall, mono time.Duration) {
		now := time.Now()
		return now.Round(0).Sub(start.Round(0)).Round(time.Millisecond), now.Sub(start).Round(time.Millisecond)
	}
	finish := func(f func(*result)) result {
		wall, mono := elapsed()
		var out result
		w.update(func(r *result) {
			r.InFlight = false
			r.End = time.Now().UTC()
			r.Elapsed = wall.String()
			r.MonoElapsed = mono.String()
			f(r)
			out = *r
		})
		return out
	}

	w.log.Printf("call start seq=%d url=%s", seq, w.url)
	// The socket's 4-tuple, to match against worker and holder logs.
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			w.log.Printf("call conn seq=%d local=%s remote=%s", seq, info.Conn.LocalAddr(), info.Conn.RemoteAddr())
		},
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, w.url, nil)
	if err != nil {
		return w.failed(finish, seq, 0, 0, err)
	}
	resp, err := w.client.Do(req)
	if err != nil {
		return w.failed(finish, seq, 0, 0, err)
	}
	defer resp.Body.Close()
	wall, _ := elapsed()
	w.log.Printf("call headers seq=%d status=%d contentLength=%d after=%s", seq, resp.StatusCode, resp.ContentLength, wall)
	w.update(func(r *result) { r.Status = resp.StatusCode })

	h := sha256.New()
	var kept bytes.Buffer
	var total int64
	buf := make([]byte, 32<<10)
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			total += int64(n)
			h.Write(buf[:n])
			if total <= maxVerifyBytes {
				kept.Write(buf[:n])
			}
			wall, _ := elapsed()
			w.log.Printf("chunk seq=%d n=%d total=%d after=%s", seq, n, total, wall)
			w.update(func(r *result) { r.Bytes = total })
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return w.failed(finish, seq, resp.StatusCode, total, rerr)
		}
	}

	sum := hex.EncodeToString(h.Sum(nil))
	verify := "skipped(body too large)"
	if total <= maxVerifyBytes {
		verify = verifyBody(kept.Bytes())
	}
	out := finish(func(r *result) {
		r.Bytes = total
		r.SHA256 = sum
		r.Verify = verify
	})
	w.log.Printf("call done seq=%d status=%d bytes=%d sha256=%s elapsed=%s monoElapsed=%s verify=%s",
		seq, out.Status, out.Bytes, out.SHA256, out.Elapsed, out.MonoElapsed, out.Verify)
	return out
}

func (w *waiter) failed(finish func(func(*result)) result, seq, status int, total int64, err error) result {
	out := finish(func(r *result) {
		r.Status = status
		r.Bytes = total
		r.Error = err.Error()
	})
	w.log.Printf("call error seq=%d status=%d bytes=%d elapsed=%s monoElapsed=%s err=%v",
		seq, status, total, out.Elapsed, out.MonoElapsed, err)
	return out
}

// verifyBody checks a slowserver body against the sha256 the server put in
// it: the head line of /slow, or the summary line of /stream.
func verifyBody(body []byte) string {
	var head struct {
		Kind   string `json:"kind"`
		Bytes  int    `json:"bytes"`
		Lines  int    `json:"lines"`
		SHA256 string `json:"sha256"`
	}
	if i := bytes.IndexByte(body, '\n'); i >= 0 && json.Unmarshal(body[:i], &head) == nil && head.Kind == "slow" {
		payload := body[i+1:]
		if len(payload) != head.Bytes {
			return fmt.Sprintf("MISMATCH(payload bytes got=%d want=%d)", len(payload), head.Bytes)
		}
		if got := sha256.Sum256(payload); hex.EncodeToString(got[:]) != head.SHA256 {
			return "MISMATCH(payload sha256)"
		}
		return "ok"
	}

	trimmed := bytes.TrimSuffix(body, []byte("\n"))
	j := bytes.LastIndexByte(trimmed, '\n')
	if len(trimmed) == len(body) || json.Unmarshal(trimmed[j+1:], &head) != nil || head.Kind != "summary" {
		return "unknown-format"
	}
	prefix := body[:j+1]
	if n := bytes.Count(prefix, []byte("\n")); n != head.Lines {
		return fmt.Sprintf("MISMATCH(lines got=%d want=%d)", n, head.Lines)
	}
	if got := sha256.Sum256(prefix); hex.EncodeToString(got[:]) != head.SHA256 {
		return "MISMATCH(stream sha256)"
	}
	return "ok"
}

func (w *waiter) statusHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(rw http.ResponseWriter, _ *http.Request) {
		io.WriteString(rw, "ok\n")
	})
	mux.HandleFunc("GET /status", func(rw http.ResponseWriter, _ *http.Request) {
		w.mu.Lock()
		body := struct {
			Calls      int     `json:"calls"`
			Heartbeats int64   `json:"heartbeats"`
			Last       *result `json:"last,omitempty"`
		}{Calls: w.calls, Heartbeats: w.heartbeats.Load()}
		if w.calls > 0 {
			last := w.last
			body.Last = &last
		}
		w.mu.Unlock()
		rw.Header().Set("Content-Type", "application/json")
		json.NewEncoder(rw).Encode(body)
	})
	return mux
}
