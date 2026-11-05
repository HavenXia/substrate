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

// Command slowserver is the egress target of the suspend-on-egress POC. It
// answers like a slow LLM API: /slow holds the request for a while and then
// returns a verifiable body, /stream sends a line every few seconds, POST
// /upload reads a request body and reports what it got, and POST
// /v1/messages is a fake Anthropic Messages API (see messages.go).
//
// /slow body: one JSON line (kind "slow", server timestamps, payload size and
// sha256), then the payload itself. /stream body: JSON lines, the last of
// which (kind "summary") carries the sha256 of every line before it. /upload
// reply: one JSON line (kind "upload", byte count and sha256 of the body).
//
// The same handlers are served over HTTP on --listen and over HTTPS on
// --listen-tls, with a self-signed certificate generated at startup.
//
// Environment: IDLE_TIMEOUT (a Go duration or seconds; default 0, none)
// closes keep-alive connections that stay idle that long, on both listeners.
package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	maxPayload = 64 << 20
	// /upload logs progress every uploadLogEvery bytes, and a gap between
	// reads longer than uploadGap: llmwaiter writes every 20 ms, so a longer
	// gap is a suspend or a retransmit wait.
	uploadLogEvery = 32 << 10
	uploadGap      = 250 * time.Millisecond
)

var requestSeq atomic.Int64

func main() {
	listen := flag.String("listen", ":8080", "HTTP listen address")
	listenTLS := flag.String("listen-tls", ":8443", "HTTPS listen address; empty disables HTTPS")
	tlsHosts := flag.String("tls-hosts", "localhost,127.0.0.1,slow,slow.poc-target,slow.poc-target.svc,slow.poc-target.svc.cluster.local",
		"comma-separated DNS names and IPs for the self-signed certificate")
	flag.Parse()
	log.SetFlags(log.Ldate | log.Ltime | log.Lmicroseconds | log.LUTC)
	log.SetOutput(os.Stdout)
	idleTimeout, err := idleTimeoutEnv()
	if err != nil {
		log.Fatal(err)
	}

	mux := newMux()
	if *listenTLS != "" {
		cert, err := selfSignedCert(strings.Split(*tlsHosts, ","))
		if err != nil {
			log.Fatal(err)
		}
		tlsSrv := newServer(*listenTLS, mux, idleTimeout)
		tlsSrv.TLSConfig = &tls.Config{Certificates: []tls.Certificate{cert.tls}}
		log.Printf("slowserver https listening on %s certSHA256=%s hosts=%s", *listenTLS, cert.sha256, *tlsHosts)
		go func() { log.Fatal(tlsSrv.ListenAndServeTLS("", "")) }()
	}

	srv := newServer(*listen, mux, idleTimeout)
	log.Printf("slowserver listening on %s idleTimeout=%s", *listen, idleTimeout)
	log.Fatal(srv.ListenAndServe())
}

// idleTimeoutEnv parses IDLE_TIMEOUT: a Go duration, or a bare number of
// seconds.
func idleTimeoutEnv() (time.Duration, error) {
	v := os.Getenv("IDLE_TIMEOUT")
	if v == "" {
		return 0, nil
	}
	if s, err := strconv.ParseFloat(v, 64); err == nil && s >= 0 && !math.IsInf(s, 0) {
		return seconds(s), nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < 0 {
		return 0, fmt.Errorf("IDLE_TIMEOUT=%q: want a non-negative duration or number of seconds", v)
	}
	return d, nil
}

// newServer serves h on addr. idleTimeout > 0 closes keep-alive connections
// idle that long and logs each close of an idle connection.
func newServer(addr string, h http.Handler, idleTimeout time.Duration) *http.Server {
	srv := &http.Server{
		Addr:              addr,
		Handler:           h,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       idleTimeout,
	}
	if idleTimeout > 0 {
		srv.ConnState = logIdleCloses(idleTimeout)
	}
	return srv
}

// logIdleCloses returns a ConnState hook that logs a connection closed while
// idle, by the idle timeout or by the client.
func logIdleCloses(idleTimeout time.Duration) func(net.Conn, http.ConnState) {
	var mu sync.Mutex
	idleSince := map[net.Conn]time.Time{}
	return func(c net.Conn, state http.ConnState) {
		mu.Lock()
		defer mu.Unlock()
		if state == http.StateIdle {
			idleSince[c] = time.Now()
			return
		}
		if since, ok := idleSince[c]; ok && state == http.StateClosed {
			log.Printf("conn closed while idle remote=%s idle=%s idleTimeout=%s",
				c.RemoteAddr(), time.Since(since).Round(time.Millisecond), idleTimeout)
		}
		delete(idleSince, c)
	}
}

func newMux() http.Handler {
	mux := http.NewServeMux()
	// Not logged: the readiness probe would flood the log.
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok\n")
	})
	mux.Handle("GET /slow", logged(handleSlow))
	mux.Handle("GET /stream", logged(handleStream))
	mux.Handle("POST /upload", logged(handleUpload))
	mux.Handle("POST /v1/messages", logged(handleMessages))
	return mux
}

// requestInfo is what a handler reports to the request log line.
type requestInfo struct {
	id  int64
	err string
}

type infoKey struct{}

func infoFrom(ctx context.Context) *requestInfo {
	return ctx.Value(infoKey{}).(*requestInfo)
}

type countingWriter struct {
	http.ResponseWriter
	status int
	bytes  int64
}

func (w *countingWriter) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *countingWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	n, err := w.ResponseWriter.Write(p)
	w.bytes += int64(n)
	return n, err
}

// Unwrap lets http.ResponseController reach the Flusher.
func (w *countingWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func logged(h http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		info := &requestInfo{id: requestSeq.Add(1)}
		start := time.Now()
		log.Printf("req start id=%d remote=%s %s %s", info.id, r.RemoteAddr, r.Method, r.URL.RequestURI())
		cw := &countingWriter{ResponseWriter: w}
		h(cw, r.WithContext(context.WithValue(r.Context(), infoKey{}, info)))
		suffix := ""
		if info.err != "" {
			suffix = " err=" + strconv.Quote(info.err)
		}
		log.Printf("req done id=%d status=%d bytes=%d elapsed=%s%s",
			info.id, cw.status, cw.bytes, time.Since(start).Round(time.Millisecond), suffix)
	})
}

// slowHead is the first line of a /slow body.
type slowHead struct {
	Kind   string    `json:"kind"`
	ID     int64     `json:"id"`
	Sec    float64   `json:"sec"`
	Bytes  int       `json:"bytes"`
	SHA256 string    `json:"sha256"`
	Start  time.Time `json:"start"`
	End    time.Time `json:"end"`
}

func handleSlow(w http.ResponseWriter, r *http.Request) {
	info := infoFrom(r.Context())
	sec, err := floatParam(r, "sec", 10)
	if err != nil {
		badRequest(w, info, err)
		return
	}
	size, err := intParam(r, "bytes", 64<<10)
	if err != nil || size < 0 || size > maxPayload {
		badRequest(w, info, fmt.Errorf("bytes must be 0..%d", maxPayload))
		return
	}

	start := time.Now()
	if err := sleepCtx(r.Context(), seconds(sec)); err != nil {
		info.err = fmt.Sprintf("client went away after %s while waiting: %v", time.Since(start).Round(time.Millisecond), err)
		return
	}

	payload := makePayload(size)
	sum := sha256.Sum256(payload)
	head, _ := json.Marshal(slowHead{
		Kind: "slow", ID: info.id, Sec: sec, Bytes: size, SHA256: hex.EncodeToString(sum[:]),
		Start: start.UTC(), End: time.Now().UTC(),
	})
	head = append(head, '\n')

	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(head)+len(payload)))
	w.Header().Set("X-Payload-Sha256", hex.EncodeToString(sum[:]))
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write(head); err != nil {
		info.err = "write: " + err.Error()
		return
	}
	if _, err := w.Write(payload); err != nil {
		info.err = "write: " + err.Error()
	}
}

// streamLine is one line of a /stream body. The last line has kind
// "summary", Lines and SHA256 (over every byte before it).
type streamLine struct {
	Kind    string    `json:"kind"`
	ID      int64     `json:"id"`
	Seq     int       `json:"seq,omitempty"`
	T       time.Time `json:"t"`
	Elapsed string    `json:"elapsed"`
	Lines   int       `json:"lines,omitempty"`
	SHA256  string    `json:"sha256,omitempty"`
}

func handleStream(w http.ResponseWriter, r *http.Request) {
	info := infoFrom(r.Context())
	sec, err := floatParam(r, "sec", 60)
	if err != nil {
		badRequest(w, info, err)
		return
	}
	every, err := floatParam(r, "every", 5)
	if err != nil || every <= 0 {
		badRequest(w, info, errors.New("every must be > 0"))
		return
	}

	rc := http.NewResponseController(w)
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("X-Content-Type-Options", "nosniff")

	start := time.Now()
	h := sha256.New()
	lines := 0
	write := func(l streamLine) error {
		l.ID = info.id
		l.T = time.Now().UTC()
		l.Elapsed = time.Since(start).Round(time.Millisecond).String()
		b, _ := json.Marshal(l)
		b = append(b, '\n')
		if _, err := w.Write(b); err != nil {
			return err
		}
		if l.Kind != "summary" {
			h.Write(b)
			lines++
		}
		return rc.Flush()
	}

	// The start line goes out at once, like the headers of a streaming API.
	if err := write(streamLine{Kind: "start"}); err != nil {
		info.err = "write: " + err.Error()
		return
	}
	n := int(math.Floor(sec/every + 1e-9))
	for seq := 1; seq <= n; seq++ {
		if err := sleepCtx(r.Context(), time.Until(start.Add(seconds(every*float64(seq))))); err != nil {
			info.err = fmt.Sprintf("client went away after %s at seq=%d: %v", time.Since(start).Round(time.Millisecond), seq, err)
			return
		}
		if err := write(streamLine{Kind: "line", Seq: seq}); err != nil {
			info.err = fmt.Sprintf("write at seq=%d: %v", seq, err)
			return
		}
		log.Printf("stream id=%d seq=%d written", info.id, seq)
	}
	if err := sleepCtx(r.Context(), time.Until(start.Add(seconds(sec)))); err != nil {
		info.err = fmt.Sprintf("client went away after %s before summary: %v", time.Since(start).Round(time.Millisecond), err)
		return
	}
	if err := write(streamLine{Kind: "summary", Lines: lines, SHA256: hex.EncodeToString(h.Sum(nil))}); err != nil {
		info.err = "write summary: " + err.Error()
	}
}

// uploadReply is the body of a POST /upload reply.
type uploadReply struct {
	Kind    string    `json:"kind"`
	ID      int64     `json:"id"`
	Sec     float64   `json:"sec"`
	Bytes   int64     `json:"bytes"`
	SHA256  string    `json:"sha256"`
	Start   time.Time `json:"start"`
	BodyEnd time.Time `json:"bodyEnd"`
	End     time.Time `json:"end"`
}

// handleUpload reads the request body as it arrives, then waits sec seconds
// (default 0) and replies with the byte count and sha256 of the body. It
// reads without pause: a stalled reader would back the body up into the
// egress holder, whose park waits for every byte atunnel sent.
func handleUpload(w http.ResponseWriter, r *http.Request) {
	info := infoFrom(r.Context())
	sec, err := floatParam(r, "sec", 0)
	if err != nil {
		badRequest(w, info, err)
		return
	}

	start := time.Now()
	body := http.MaxBytesReader(w, r.Body, maxPayload)
	h := sha256.New()
	var total int64
	lastRead := start
	buf := make([]byte, 32<<10)
	for {
		n, rerr := body.Read(buf)
		if n > 0 {
			now := time.Now()
			if gap := now.Sub(lastRead); gap > uploadGap {
				log.Printf("upload id=%d bytes resumed after gap=%s read=%d", info.id, gap.Round(time.Millisecond), total)
			}
			lastRead = now
			h.Write(buf[:n])
			before := total
			total += int64(n)
			if total/uploadLogEvery > before/uploadLogEvery {
				log.Printf("upload id=%d read=%d after=%s", info.id, total, now.Sub(start).Round(time.Millisecond))
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			info.err = fmt.Sprintf("read after %d bytes, %s: %v", total, time.Since(start).Round(time.Millisecond), rerr)
			if _, ok := errors.AsType[*http.MaxBytesError](rerr); ok {
				http.Error(w, rerr.Error(), http.StatusRequestEntityTooLarge)
			}
			return
		}
	}
	bodyEnd := time.Now()
	sum := hex.EncodeToString(h.Sum(nil))
	log.Printf("upload id=%d body done bytes=%d sha256=%s after=%s", info.id, total, sum, bodyEnd.Sub(start).Round(time.Millisecond))

	if err := sleepCtx(r.Context(), seconds(sec)); err != nil {
		info.err = fmt.Sprintf("client went away after %s while waiting: %v", time.Since(start).Round(time.Millisecond), err)
		return
	}
	reply, _ := json.Marshal(uploadReply{
		Kind: "upload", ID: info.id, Sec: sec, Bytes: total, SHA256: sum,
		Start: start.UTC(), BodyEnd: bodyEnd.UTC(), End: time.Now().UTC(),
	})
	reply = append(reply, '\n')
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(reply)))
	if _, err := w.Write(reply); err != nil {
		info.err = "write: " + err.Error()
	}
}

// makePayload returns n deterministic printable bytes: hex of sha256 over a
// counter, so an offset error cannot hide behind a short repeating pattern.
func makePayload(n int) []byte {
	out := make([]byte, 0, n+64)
	var block [8 + 16]byte
	copy(block[8:], "llm-suspend-poc:")
	for i := uint64(0); len(out) < n; i++ {
		binary.BigEndian.PutUint64(block[:8], i)
		sum := sha256.Sum256(block[:])
		out = hex.AppendEncode(out, sum[:])
	}
	return out[:n]
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

func seconds(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }

func floatParam(r *http.Request, name string, def float64) (float64, error) {
	v := r.URL.Query().Get(name)
	if v == "" {
		return def, nil
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil || f < 0 || math.IsInf(f, 0) || math.IsNaN(f) {
		return 0, fmt.Errorf("%s must be a non-negative number", name)
	}
	return f, nil
}

func intParam(r *http.Request, name string, def int) (int, error) {
	v := r.URL.Query().Get(name)
	if v == "" {
		return def, nil
	}
	return strconv.Atoi(v)
}

func badRequest(w http.ResponseWriter, info *requestInfo, err error) {
	info.err = err.Error()
	http.Error(w, err.Error(), http.StatusBadRequest)
}
