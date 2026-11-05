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
//	TARGET_URL    required; the http or https URL to GET
//	START_DELAY   wait before the first round (default 10s)
//	INTERVAL      0: one round, then idle (default); >0: wait this long after
//	              each round and run another
//	CONCURRENCY   parallel calls per round, each on its own connection
//	              (default 1)
//	TLS_INSECURE  1: do not verify the server certificate
//	TLS_CA_FILE   PEM roots to trust instead of the system ones
//	BALLAST_MB    allocate and fill this many MiB at start (default 0), to
//	              grow the memory snapshot
//	KEEPALIVE     1: keep one idle connection in the pool after a call, and
//	              log when a call reuses it and when it closes; default: a
//	              fresh connection per call
//	WATCHDOG      >0: cancel a call when no response byte arrives for this
//	              long, counted from the end of the request on the monotonic
//	              clock, like an agent's stream idle timer (default 0, off)
//	UPLOAD        1: POST a paced, chunked body instead of a GET, and check
//	              the byte count and sha256 that slowserver's /upload returns
//	UPLOAD_BYTES  body size for UPLOAD (default 262144)
//	UPLOAD_RATE   body bytes per second for UPLOAD (default 4096)
//
// GET :8000/status returns the current or last call, and the whole round
// when CONCURRENCY > 1, as JSON; GET :8000/healthz is the wakeup probe.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptrace"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	statusAddress     = ":8000"
	heartbeatInterval = 2 * time.Second
	// POC: bodies up to this size are kept in memory and verified.
	maxVerifyBytes = 64 << 20
	// With KEEPALIVE=1 the client never closes the idle connection first.
	keepAliveIdleTimeout = 24 * time.Hour
	// UPLOAD writes one body piece per tick, logs progress every
	// uploadLogEvery bytes, and logs a gap between pieces over uploadStall.
	// Short ticks make it likely that the actor writes between the freeze
	// and the checkpoint, so bytes are in flight at the dump.
	uploadTick     = 20 * time.Millisecond
	uploadLogEvery = 16 << 10
	uploadStall    = time.Second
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
	concurrency, err := intEnv("CONCURRENCY", 1, 1)
	if err != nil {
		log.Fatal(err)
	}
	ballastMB, err := intEnv("BALLAST_MB", 0, 0)
	if err != nil {
		log.Fatal(err)
	}
	tlsConfig, err := tlsConfigFromEnv()
	if err != nil {
		log.Fatal(err)
	}
	keepAlive := os.Getenv("KEEPALIVE") == "1"
	watchdogLimit, err := durationEnv("WATCHDOG", 0)
	if err != nil {
		log.Fatal(err)
	}
	upload, err := uploadConfigFromEnv()
	if err != nil {
		log.Fatal(err)
	}

	if ballastMB > 0 {
		fillBallast(ballastMB, log.Default())
	}
	w := newWaiter(target, tlsConfig, keepAlive, log.Default())
	w.watchdog = watchdogLimit
	w.upload = upload
	log.Printf("llmwaiter start target=%s startDelay=%s interval=%s concurrency=%d ballastMB=%d tlsInsecure=%t tlsCAFile=%q keepAlive=%t watchdog=%s upload=%s ATE_POC_HOLD_EGRESS=%q ATE_POC_WAKE=%q",
		target, startDelay, interval, concurrency, ballastMB, tlsConfig != nil && tlsConfig.InsecureSkipVerify,
		os.Getenv("TLS_CA_FILE"), keepAlive, watchdogLimit, upload, os.Getenv("ATE_POC_HOLD_EGRESS"), os.Getenv("ATE_POC_WAKE"))

	go w.heartbeat(heartbeatInterval)
	go func() {
		srv := &http.Server{Addr: statusAddress, Handler: w.statusHandler(), ReadHeaderTimeout: 10 * time.Second}
		log.Fatal(srv.ListenAndServe())
	}()

	time.Sleep(startDelay)
	for {
		w.round(context.Background(), concurrency)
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

// intEnv parses an integer of at least minimum.
func intEnv(name string, def, minimum int) (int, error) {
	v := os.Getenv(name)
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < minimum {
		return 0, fmt.Errorf("%s=%q: want an integer >= %d", name, v, minimum)
	}
	return n, nil
}

// tlsConfigFromEnv returns nil, the transport's default, unless TLS_INSECURE
// or TLS_CA_FILE is set.
func tlsConfigFromEnv() (*tls.Config, error) {
	insecure := os.Getenv("TLS_INSECURE") == "1"
	caFile := os.Getenv("TLS_CA_FILE")
	if !insecure && caFile == "" {
		return nil, nil
	}
	cfg := &tls.Config{InsecureSkipVerify: insecure}
	if caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("TLS_CA_FILE: %w", err)
		}
		cfg.RootCAs = x509.NewCertPool()
		if !cfg.RootCAs.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("TLS_CA_FILE %s: no PEM certificates", caFile)
		}
	}
	return cfg, nil
}

// uploadConfig is UPLOAD mode: the size and pace of the request body.
type uploadConfig struct {
	bytes int64
	rate  int64 // bytes per second
}

func (c *uploadConfig) String() string {
	if c == nil {
		return "off"
	}
	return fmt.Sprintf("%dB@%dB/s", c.bytes, c.rate)
}

// uploadConfigFromEnv returns nil unless UPLOAD=1.
func uploadConfigFromEnv() (*uploadConfig, error) {
	if os.Getenv("UPLOAD") != "1" {
		return nil, nil
	}
	size, err := intEnv("UPLOAD_BYTES", 256<<10, 1)
	if err != nil {
		return nil, err
	}
	rate, err := intEnv("UPLOAD_RATE", 4096, 1)
	if err != nil {
		return nil, err
	}
	return &uploadConfig{bytes: int64(size), rate: int64(rate)}, nil
}

// ballast keeps the BALLAST_MB allocation alive for the life of the process.
var ballast []byte

func fillBallast(mb int, logger *log.Logger) {
	start := time.Now()
	ballast = make([]byte, mb<<20)
	// Random bytes, so neither zero-page skipping nor compression can shrink
	// the snapshot.
	_, _ = rand.NewChaCha8([32]byte{'l', 'l', 'm', 'w', 'a', 'i', 't', 'e', 'r'}).Read(ballast) // never fails
	logger.Printf("ballast mb=%d bytes=%d fill=random took=%s rss=%q",
		mb, len(ballast), time.Since(start).Round(time.Millisecond), residentSet())
}

// residentSet returns VmRSS from /proc/self/status, or "unknown".
func residentSet() string {
	status, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return "unknown"
	}
	for line := range strings.Lines(string(status)) {
		if v, ok := strings.CutPrefix(line, "VmRSS:"); ok {
			return strings.TrimSpace(v)
		}
	}
	return "unknown"
}

// newClient returns a client that never gives up on a call: no overall
// timeout and no response-header timeout. It opens a fresh connection per
// call, or with keepAlive keeps one idle connection per host and logs how it
// is reused and closed. tlsConfig nil means the default verification against
// the system roots.
func newClient(tlsConfig *tls.Config, keepAlive bool, logger *log.Logger) *http.Client {
	// Same dialer as http.DefaultTransport: the timeout covers only the
	// connect, and TCP keepalive stays on as in an unmodified workload.
	dialer := &net.Dialer{
		Timeout:   30 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	transport := &http.Transport{
		Proxy:              nil,
		DialContext:        dialer.DialContext,
		TLSClientConfig:    tlsConfig,
		DisableKeepAlives:  !keepAlive,
		DisableCompression: true,
		ForceAttemptHTTP2:  false,
	}
	if keepAlive {
		transport.MaxIdleConnsPerHost = 1
		transport.IdleConnTimeout = keepAliveIdleTimeout
		transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
			c, err := dialer.DialContext(ctx, network, address)
			if err != nil {
				return nil, err
			}
			return newTrackedConn(c, logger), nil
		}
	}
	return &http.Client{Transport: transport}
}

// trackedConn logs how a pooled connection ends: a Read error is the peer
// closing or resetting it, a Close first is the client dropping it.
type trackedConn struct {
	net.Conn
	log      *log.Logger
	lastRead atomic.Int64 // wall clock, unix nanoseconds
	once     sync.Once
}

func newTrackedConn(c net.Conn, logger *log.Logger) *trackedConn {
	tc := &trackedConn{Conn: c, log: logger}
	tc.lastRead.Store(time.Now().UnixNano())
	return tc
}

func (c *trackedConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.lastRead.Store(time.Now().UnixNano())
	}
	if err != nil {
		c.ended("peer", err)
	}
	return n, err
}

func (c *trackedConn) Close() error {
	c.ended("client", nil)
	return c.Conn.Close()
}

// ended logs the first end only. sinceLastRead is wall time, so it includes
// time the sandbox spent checkpointed.
func (c *trackedConn) ended(by string, err error) {
	c.once.Do(func() {
		since := time.Duration(time.Now().UnixNano() - c.lastRead.Load()).Round(time.Millisecond)
		c.log.Printf("pool conn closed local=%s remote=%s by=%s err=%v sinceLastRead=%s",
			c.LocalAddr(), c.RemoteAddr(), by, err, since)
	})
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
	Uploaded    int64     `json:"uploaded,omitempty"`
	Watchdog    string    `json:"watchdog,omitempty"`
}

type waiter struct {
	client    *http.Client
	url       string
	keepAlive bool
	log       *log.Logger
	// watchdog > 0 cancels a call idle that long; upload non-nil POSTs a
	// paced body. Both are set before the first call.
	watchdog time.Duration
	upload   *uploadConfig

	heartbeats atomic.Int64

	mu      sync.Mutex
	calls   int
	rounds  int
	results map[int]*result // by seq: the latest round's calls
}

func newWaiter(url string, tlsConfig *tls.Config, keepAlive bool, logger *log.Logger) *waiter {
	return &waiter{client: newClient(tlsConfig, keepAlive, logger), url: url, keepAlive: keepAlive, log: logger, results: map[int]*result{}}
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

func (w *waiter) update(seq int, f func(*result)) {
	w.mu.Lock()
	defer w.mu.Unlock()
	f(w.results[seq])
}

// round runs n calls at once, each on its own connection, and waits for all
// of them. With n == 1 it logs exactly what a single call logs.
func (w *waiter) round(ctx context.Context, n int) []result {
	w.mu.Lock()
	w.rounds++
	r := w.rounds
	clear(w.results)
	w.mu.Unlock()
	if n == 1 {
		return []result{w.call(ctx)}
	}

	w.log.Printf("round start round=%d concurrency=%d", r, n)
	out := make([]result, n)
	var wg sync.WaitGroup
	for i := range out {
		wg.Go(func() { out[i] = w.call(ctx) })
	}
	wg.Wait()
	slices.SortFunc(out, func(a, b result) int { return a.Seq - b.Seq })
	var ok int
	var seqs []string
	for _, res := range out {
		seqs = append(seqs, strconv.Itoa(res.Seq))
		if res.Verify == "ok" {
			ok++
		}
	}
	w.log.Printf("round done round=%d calls=%d ok=%d seqs=%s", r, n, ok, strings.Join(seqs, ","))
	return out
}

// call makes one GET and returns its outcome. It never times out.
func (w *waiter) call(ctx context.Context) result {
	w.mu.Lock()
	w.calls++
	start := time.Now()
	seq := w.calls
	w.results[seq] = &result{Seq: seq, URL: w.url, InFlight: true, Start: start.UTC()}
	w.mu.Unlock()

	elapsed := func() (wall, mono time.Duration) {
		now := time.Now()
		return now.Round(0).Sub(start.Round(0)).Round(time.Millisecond), now.Sub(start).Round(time.Millisecond)
	}
	var dog *watchdog
	if w.watchdog > 0 {
		var cancel context.CancelCauseFunc
		ctx, cancel = context.WithCancelCause(ctx)
		defer cancel(nil)
		dog = &watchdog{limit: w.watchdog, seq: seq, cancel: cancel, log: w.log}
		go dog.run(ctx)
	}
	var upload *uploadBody
	if w.upload != nil {
		upload = newUploadBody(seq, *w.upload, w.log)
		defer upload.Close()
	}
	finish := func(f func(*result)) result {
		wall, mono := elapsed()
		watchdogSummary := dog.finish()
		var out result
		w.update(seq, func(r *result) {
			r.InFlight = false
			r.End = time.Now().UTC()
			r.Elapsed = wall.String()
			r.MonoElapsed = mono.String()
			r.Watchdog = watchdogSummary
			if upload != nil {
				r.Uploaded, _, _ = upload.result()
			}
			f(r)
			out = *r
		})
		return out
	}
	fail := func(status int, total int64, err error) result {
		// Unless net/http already reports the cancel cause.
		if cause := dog.firedErr(); cause != nil && !errors.Is(err, errWatchdog) {
			err = fmt.Errorf("%w: %w", cause, err)
		}
		return w.failed(finish, seq, status, total, err)
	}

	w.log.Printf("call start seq=%d url=%s", seq, w.url)
	// The socket's 4-tuple, to match against worker and holder logs.
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			w.log.Printf("call conn seq=%d local=%s remote=%s", seq, info.Conn.LocalAddr(), info.Conn.RemoteAddr())
			if w.keepAlive && info.Reused {
				w.log.Printf("pool conn reused seq=%d local=%s remote=%s idleTime=%s",
					seq, info.Conn.LocalAddr(), info.Conn.RemoteAddr(), info.IdleTime.Round(time.Millisecond))
			}
		},
		// The peer certificate hash matches slowserver's certSHA256 when TLS
		// is end to end, with nothing terminating it on the way.
		TLSHandshakeDone: func(cs tls.ConnectionState, err error) {
			w.log.Printf("call tls seq=%d version=%s cipher=%s peerCertSHA256=%s err=%v",
				seq, tls.VersionName(cs.Version), tls.CipherSuiteName(cs.CipherSuite), peerCertSHA256(cs), err)
		},
		// The watchdog counts from the end of the request.
		WroteRequest:         func(httptrace.WroteRequestInfo) { dog.touch() },
		GotFirstResponseByte: dog.touch,
	})
	method, body := http.MethodGet, io.Reader(nil)
	if upload != nil {
		method, body = http.MethodPost, upload
	}
	req, err := http.NewRequestWithContext(ctx, method, w.url, body)
	if err != nil {
		return fail(0, 0, err)
	}
	resp, err := w.client.Do(req)
	if err != nil {
		return fail(0, 0, err)
	}
	defer resp.Body.Close()
	wall, _ := elapsed()
	w.log.Printf("call headers seq=%d status=%d contentLength=%d after=%s", seq, resp.StatusCode, resp.ContentLength, wall)
	w.update(seq, func(r *result) { r.Status = resp.StatusCode })

	h := sha256.New()
	var kept bytes.Buffer
	var total int64
	buf := make([]byte, 32<<10)
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			dog.touch()
			total += int64(n)
			h.Write(buf[:n])
			if total <= maxVerifyBytes {
				kept.Write(buf[:n])
			}
			wall, _ := elapsed()
			w.log.Printf("chunk seq=%d n=%d total=%d after=%s", seq, n, total, wall)
			w.update(seq, func(r *result) { r.Bytes = total })
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return fail(resp.StatusCode, total, rerr)
		}
	}

	sum := hex.EncodeToString(h.Sum(nil))
	verify := "skipped(body too large)"
	switch {
	case total > maxVerifyBytes:
	case upload != nil:
		verify = verifyUpload(kept.Bytes(), upload)
	default:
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

func peerCertSHA256(cs tls.ConnectionState) string {
	if len(cs.PeerCertificates) == 0 {
		return "none"
	}
	sum := sha256.Sum256(cs.PeerCertificates[0].Raw)
	return hex.EncodeToString(sum[:])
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

// verifyUpload checks slowserver's /upload reply against what the body sent.
func verifyUpload(reply []byte, upload *uploadBody) string {
	var got struct {
		Kind   string `json:"kind"`
		Bytes  int64  `json:"bytes"`
		SHA256 string `json:"sha256"`
	}
	line, _, _ := bytes.Cut(reply, []byte("\n"))
	if json.Unmarshal(line, &got) != nil || got.Kind != "upload" {
		return "unknown-format"
	}
	sent, sum, done := upload.result()
	switch {
	case !done:
		return fmt.Sprintf("MISMATCH(upload unfinished sent=%d)", sent)
	case got.Bytes != sent:
		return fmt.Sprintf("MISMATCH(upload bytes got=%d want=%d)", got.Bytes, sent)
	case got.SHA256 != sum:
		return "MISMATCH(upload sha256)"
	}
	return "ok"
}

var errWatchdog = errors.New("watchdog fired")

// watchdog cancels a call when no response byte arrives for limit, like an
// agent's stream idle timer. Idle time is time.Since a time.Now reading, so
// it follows the monotonic clock: if a restore leaves that clock without the
// suspend, the suspend does not count.
type watchdog struct {
	limit  time.Duration
	seq    int
	cancel context.CancelCauseFunc
	log    *log.Logger

	mu    sync.Mutex
	armed bool
	last  time.Time // the end of the request or the last response byte
	// The longest gaps between response bytes, monotonic and wall.
	maxIdle, maxWallIdle time.Duration
	fired                error
	finished             bool
}

// touch marks the end of the request (which arms the watchdog) or a response
// byte. A nil watchdog does nothing.
func (d *watchdog) touch() {
	if d == nil {
		return
	}
	now := time.Now()
	d.mu.Lock()
	defer d.mu.Unlock()
	d.observeLocked(now)
	d.armed, d.last = true, now
}

func (d *watchdog) observeLocked(now time.Time) {
	if !d.armed {
		return
	}
	d.maxIdle = max(d.maxIdle, now.Sub(d.last))
	// Round(0) drops the monotonic reading: wall time, suspend included.
	d.maxWallIdle = max(d.maxWallIdle, now.Round(0).Sub(d.last.Round(0)))
}

// run checks the idle time until ctx ends or the watchdog fires. Each check
// reads the clock itself; a tick can be stale after a freeze.
func (d *watchdog) run(ctx context.Context) {
	t := time.NewTicker(min(time.Second, max(d.limit/10, time.Millisecond)))
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		d.mu.Lock()
		if d.finished {
			d.mu.Unlock()
			return
		}
		if !d.armed {
			d.mu.Unlock()
			continue
		}
		idle := time.Since(d.last)
		if idle < d.limit {
			d.mu.Unlock()
			continue
		}
		wallIdle := time.Now().Round(0).Sub(d.last.Round(0))
		d.fired = fmt.Errorf("%w: no response byte for %s (limit %s)", errWatchdog, idle.Round(time.Millisecond), d.limit)
		cause := d.fired
		d.mu.Unlock()
		d.log.Printf("watchdog fired idle=%s wallIdle=%s seq=%d limit=%s",
			idle.Round(time.Millisecond), wallIdle.Round(time.Millisecond), d.seq, d.limit)
		d.cancel(cause)
		return
	}
}

// firedErr returns the cause the watchdog cancelled the call with, or nil.
func (d *watchdog) firedErr() error {
	if d == nil {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.fired
}

// finish logs "watchdog not fired" unless it fired, and returns a summary for
// /status. A nil watchdog returns "".
func (d *watchdog) finish() string {
	if d == nil {
		return ""
	}
	d.mu.Lock()
	d.finished = true
	d.observeLocked(time.Now())
	fired, maxIdle, maxWallIdle := d.fired, d.maxIdle.Round(time.Millisecond), d.maxWallIdle.Round(time.Millisecond)
	d.mu.Unlock()
	if fired != nil {
		return fired.Error()
	}
	d.log.Printf("watchdog not fired seq=%d maxIdle=%s maxWallIdle=%s limit=%s", d.seq, maxIdle, maxWallIdle, d.limit)
	return fmt.Sprintf("not fired maxIdle=%s maxWallIdle=%s", maxIdle, maxWallIdle)
}

var errUploadClosed = errors.New("upload body closed")

// uploadBody is a paced request body: a fixed pseudo-random byte stream,
// written rate bytes per second in one piece per uploadTick. Ticks missed
// while a write blocks or the sandbox is frozen are skipped, not made up.
type uploadBody struct {
	seq    int
	config uploadConfig
	log    *log.Logger
	ticker *time.Ticker
	closed chan struct{}
	once   sync.Once

	// Used by Read only; the transport reads from one goroutine.
	start, lastPiece time.Time
	ticks, written   int64
	rng              *rand.ChaCha8
	hash             hash.Hash

	mu   sync.Mutex
	sent int64
	sum  string // set once the whole body is written
}

func newUploadBody(seq int, config uploadConfig, logger *log.Logger) *uploadBody {
	return &uploadBody{
		seq:    seq,
		config: config,
		log:    logger,
		ticker: time.NewTicker(uploadTick),
		closed: make(chan struct{}),
		rng:    rand.NewChaCha8([32]byte{'u', 'p', 'l', 'o', 'a', 'd'}),
		hash:   sha256.New(),
	}
}

func (b *uploadBody) Read(p []byte) (int, error) {
	if b.written >= b.config.bytes {
		return 0, io.EOF
	}
	if b.start.IsZero() {
		b.start = time.Now()
		b.lastPiece = b.start
	}
	var n int64
	for n <= 0 {
		select {
		case <-b.ticker.C:
		case <-b.closed:
			return 0, errUploadClosed
		}
		b.ticks++
		allowed := b.ticks * b.config.rate / int64(time.Second/uploadTick)
		n = min(int64(len(p)), allowed-b.written, b.config.bytes-b.written)
	}
	now := time.Now()
	// A long gap is the previous write blocking, or a freeze.
	if wallGap := now.Round(0).Sub(b.lastPiece.Round(0)); wallGap > uploadStall {
		b.log.Printf("upload stalled seq=%d sent=%d wallGap=%s monoGap=%s",
			b.seq, b.written, wallGap.Round(time.Millisecond), now.Sub(b.lastPiece).Round(time.Millisecond))
	}
	b.lastPiece = now

	_, _ = b.rng.Read(p[:n]) // never fails
	b.hash.Write(p[:n])
	before := b.written
	b.written += n
	var sum string
	if b.written == b.config.bytes {
		sum = hex.EncodeToString(b.hash.Sum(nil))
	}
	b.mu.Lock()
	b.sent, b.sum = b.written, sum
	b.mu.Unlock()

	after := now.Round(0).Sub(b.start.Round(0)).Round(time.Millisecond)
	if sum != "" {
		b.log.Printf("upload body done seq=%d bytes=%d sha256=%s after=%s", b.seq, b.written, sum, after)
	} else if b.written/uploadLogEvery > before/uploadLogEvery {
		b.log.Printf("upload progress seq=%d sent=%d total=%d after=%s", b.seq, b.written, b.config.bytes, after)
	}
	return int(n), nil
}

// Close stops the body; a blocked Read returns errUploadClosed.
func (b *uploadBody) Close() error {
	b.once.Do(func() {
		b.ticker.Stop()
		close(b.closed)
	})
	return nil
}

// result returns the bytes written so far, their sha256 once the body is
// complete, and whether it is.
func (b *uploadBody) result() (sent int64, sum string, done bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sent, b.sum, b.sum != ""
}

func (w *waiter) statusHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(rw http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(rw, "ok\n")
	})
	mux.HandleFunc("GET /status", func(rw http.ResponseWriter, _ *http.Request) {
		w.mu.Lock()
		body := struct {
			Calls      int      `json:"calls"`
			Heartbeats int64    `json:"heartbeats"`
			Last       *result  `json:"last,omitempty"`
			Round      []result `json:"round,omitempty"`
		}{Calls: w.calls, Heartbeats: w.heartbeats.Load()}
		if last, ok := w.results[w.calls]; ok {
			body.Last = new(*last)
		}
		if len(w.results) > 1 {
			for _, r := range w.results {
				body.Round = append(body.Round, *r)
			}
			slices.SortFunc(body.Round, func(a, b result) int { return a.Seq - b.Seq })
		}
		w.mu.Unlock()
		rw.Header().Set("Content-Type", "application/json")
		json.NewEncoder(rw).Encode(body)
	})
	return mux
}
