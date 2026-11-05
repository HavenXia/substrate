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

package egress

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"
)

// captureLogs sends the default logger to a buffer as JSON for the test.
func captureLogs(t *testing.T) *lockedBuffer {
	t.Helper()
	var logs lockedBuffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return &logs
}

// logRecord is the part of a holder log line the tests read.
type logRecord struct {
	Msg      string `json:"msg"`
	ID       string `json:"id"`
	Wake     any    `json:"wake"`
	Reason   string `json:"reason"`
	Fallback bool   `json:"fallback"`
	Host     string `json:"host"`
}

func records(logs *lockedBuffer, msg string) []logRecord {
	var out []logRecord
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		var rec logRecord
		if json.Unmarshal([]byte(line), &rec) == nil && rec.Msg == msg {
			out = append(out, rec)
		}
	}
	return out
}

// decisions lists the wake decisions logged for id as "wake reason".
func decisions(logs *lockedBuffer, id string) []string {
	var out []string
	for _, rec := range records(logs, "holder wake decision") {
		if rec.ID == id {
			out = append(out, fmt.Sprintf("%v %s", rec.Wake, rec.Reason))
		}
	}
	return out
}

func heldConnFor(t *testing.T, h *Holder, id string) *heldConn {
	t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	c := h.conns[id]
	if c == nil {
		t.Fatalf("holder has no connection %s", id)
	}
	return c
}

// waitBuffered waits until the holder has n down bytes for c.
func waitBuffered(t *testing.T, c *heldConn, n int) {
	t.Helper()
	eventually(t, fmt.Sprintf("%d buffered down bytes", n), func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.downEnd() == int64(n)
	})
}

// noResume fails if ResumeActor is called within a short wait.
func noResume(t *testing.T, env *holderTestEnv, want int32, what string) {
	t.Helper()
	time.Sleep(150 * time.Millisecond)
	if n := env.client.resumeCalls.Load(); n != want {
		t.Fatalf("%s: ResumeActor called %d times, want %d", what, n, want)
	}
}

func chunkOf(s string) string { return fmt.Sprintf("%x\r\n%s\r\n", len(s), s) }

// An upstream that closes an idle keep-alive conn while parked does not
// resume the actor. The EOF waits for the next attach.
func TestHolderBareEOFDeferred(t *testing.T) {
	logs := captureLogs(t)
	env := newHolderTestEnv(t)
	const req = "GET /idle HTTP/1.1\r\nHost: up\r\n\r\n"
	const resp = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"
	closeNow := make(chan struct{})
	dest := startUpstream(t, func(c *net.TCPConn) {
		defer c.Close()
		if _, err := io.ReadFull(c, make([]byte, len(req))); err != nil {
			return
		}
		_, _ = io.WriteString(c, resp)
		<-closeNow
	})
	cert := env.actorCA.actorCert(t, holderTestActor)
	open := env.do(t, cert, holderOpOpen, "c1", dest)
	wantHolderStatus(t, open, http.StatusOK)
	if _, err := io.WriteString(open, req); err != nil {
		t.Fatal(err)
	}
	readN(t, open, len(resp))
	wantHolderStatus(t, env.do(t, cert, holderOpPark, "c1", dest, offsets(int64(len(resp)), int64(len(req)))...), http.StatusOK)

	c := heldConnFor(t, env.holder, "c1")
	close(closeNow)
	eventually(t, "the upstream EOF", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.upstreamDone
	})
	noResume(t, env, 0, "after a bare EOF")
	if got := decisions(logs, "c1"); strings.Join(got, ",") != "false eof-deferred" {
		t.Fatalf("wake decisions = %q, want one eof-deferred", got)
	}

	attach := env.do(t, cert, holderOpAttach, "c1", dest, offsets(int64(len(resp)), int64(len(req)))...)
	wantHolderStatus(t, attach, http.StatusOK)
	_ = attach.tls.SetReadDeadline(time.Now().Add(5 * time.Second))
	wantEOF(t, attach)
}

// An upstream that resets while a request waits for its response resumes
// the actor.
func TestHolderWakeTruncated(t *testing.T) {
	logs := captureLogs(t)
	env := newHolderTestEnv(t)
	const req = "POST /v1/messages HTTP/1.1\r\nHost: api\r\nContent-Length: 2\r\n\r\n{}"
	reset := make(chan struct{})
	dest := startUpstream(t, func(c *net.TCPConn) {
		defer c.Close()
		if _, err := io.ReadFull(c, make([]byte, len(req))); err != nil {
			return
		}
		<-reset
		_ = c.SetLinger(0)
	})
	cert := env.actorCA.actorCert(t, holderTestActor)
	open := env.do(t, cert, holderOpOpen, "c1", dest)
	wantHolderStatus(t, open, http.StatusOK)
	if _, err := io.WriteString(open, req); err != nil {
		t.Fatal(err)
	}
	wantHolderStatus(t, env.do(t, cert, holderOpPark, "c1", dest, offsets(0, int64(len(req)))...), http.StatusOK)
	close(reset)
	eventually(t, "a resume", func() bool { return env.client.resumeCalls.Load() == 1 })
	if got := decisions(logs, "c1"); strings.Join(got, ",") != "true truncated" {
		t.Fatalf("wake decisions = %q, want one truncated wake", got)
	}
}

// A dial that fails after park answered resumes the actor: no upstream byte
// will.
func TestHolderDialFailureWhileParkedResumes(t *testing.T) {
	env := newHolderTestEnv(t)
	release := make(chan struct{})
	env.holder.lookupIP = func(context.Context, string) ([]netip.Addr, error) {
		<-release
		return nil, errors.New("no answer")
	}
	const dest = "192.0.2.1:80"
	const req = "GET /slow HTTP/1.1\r\nHost: up.test\r\n\r\n"
	cert := env.actorCA.actorCert(t, holderTestActor)
	open := env.do(t, cert, holderOpOpen, "c1", dest)
	wantHolderStatus(t, open, http.StatusOK)
	if _, err := io.WriteString(open, req); err != nil {
		t.Fatal(err)
	}
	// Park stops waiting for the dial after parkWait.
	wantHolderStatus(t, env.do(t, cert, holderOpPark, "c1", dest, offsets(0, int64(len(req)))...), http.StatusOK)
	noResume(t, env, 0, "while the dial runs")
	close(release)
	eventually(t, "a resume", func() bool { return env.client.resumeCalls.Load() == 1 })
	eventually(t, "the connection to be released", func() bool { return env.holder.connCount() == 0 })
}

// A decision made while park is still detaching judges from the actor's
// offset, so a ping after the response head does not wake.
func TestHolderDetachSetsParkFrom(t *testing.T) {
	logs := captureLogs(t)
	env := newHolderTestEnv(t)
	const req = "POST /v1/messages HTTP/1.1\r\nHost: api\r\nContent-Length: 2\r\n\r\n{}"
	head := "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n"
	ping := chunkOf("event: ping\ndata: {\"type\": \"ping\"}\n\n")
	sendPing := make(chan struct{})
	dest := startUpstream(t, func(c *net.TCPConn) {
		defer c.Close()
		if _, err := io.ReadFull(c, make([]byte, len(req))); err != nil {
			return
		}
		_, _ = io.WriteString(c, head)
		<-sendPing
		_, _ = io.WriteString(c, ping)
		_, _ = io.Copy(io.Discard, c)
	})
	cert := env.actorCA.actorCert(t, holderTestActor)
	open := env.do(t, cert, holderOpOpen, "c1", dest)
	wantHolderStatus(t, open, http.StatusOK)
	if _, err := io.WriteString(open, req); err != nil {
		t.Fatal(err)
	}
	readN(t, open, len(head))
	c := heldConnFor(t, env.holder, "c1")
	// Where park is before it sets parkFrom itself.
	env.holder.detach(c, int64(len(head)))
	close(sendPing)
	waitBuffered(t, c, len(head+ping))
	noResume(t, env, 0, "a ping while detaching")
	if got := decisions(logs, "c1"); strings.Join(got, ",") != "false housekeeping" {
		t.Fatalf("wake decisions = %q, want one housekeeping", got)
	}
}

// In first-byte mode a parked SSE stream does not wake the actor for pings,
// comments or keepalive data; the next content event does.
func TestHolderWakeFirstByteSkipsPings(t *testing.T) {
	logs := captureLogs(t)
	env := newHolderTestEnv(t)
	const req = "POST /v1/messages HTTP/1.1\r\nHost: api\r\nContent-Length: 2\r\n\r\n{}"
	head := "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n" +
		chunkOf("event: message_start\ndata: {\"type\":\"message_start\"}\n\n")
	pingChunks := []string{chunkOf("event: ping\ndata: {\"type\": \"ping\"}\n\n"), chunkOf(": keepalive\n\n"), chunkOf("data: {\"type\":\"keepalive\"}\n\n")}
	pings := strings.Join(pingChunks, "")
	delta := chunkOf("event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"delta\":{\"text\":\"hi\"}}\n\n")
	sendPings, sendDelta := make(chan struct{}), make(chan struct{})
	dest := startUpstream(t, func(c *net.TCPConn) {
		defer c.Close()
		if _, err := io.ReadFull(c, make([]byte, len(req))); err != nil {
			return
		}
		_, _ = io.WriteString(c, head)
		<-sendPings
		for _, p := range pingChunks {
			_, _ = io.WriteString(c, p)
			time.Sleep(10 * time.Millisecond)
		}
		<-sendDelta
		_, _ = io.WriteString(c, delta)
		_, _ = io.Copy(io.Discard, c)
	})
	cert := env.actorCA.actorCert(t, holderTestActor)
	open := env.do(t, cert, holderOpOpen, "c1", dest)
	wantHolderStatus(t, open, http.StatusOK)
	if _, err := io.WriteString(open, req); err != nil {
		t.Fatal(err)
	}
	readN(t, open, len(head))
	wantHolderStatus(t, env.do(t, cert, holderOpPark, "c1", dest, offsets(int64(len(head)), int64(len(req)))...), http.StatusOK)

	c := heldConnFor(t, env.holder, "c1")
	close(sendPings)
	waitBuffered(t, c, len(head+pings))
	noResume(t, env, 0, "after pings")
	got := decisions(logs, "c1")
	if len(got) == 0 || got[len(got)-1] != "false housekeeping" {
		t.Fatalf("wake decisions = %q, want the last to be housekeeping", got)
	}
	for _, d := range got {
		if strings.HasPrefix(d, "true") {
			t.Fatalf("wake decisions = %q, want no wake", got)
		}
	}

	close(sendDelta)
	eventually(t, "a resume", func() bool { return env.client.resumeCalls.Load() == 1 })
	if got := decisions(logs, "c1"); got[len(got)-1] != "true data" {
		t.Fatalf("wake decisions = %q, want the last to wake for data", got)
	}
	attach := env.do(t, cert, holderOpAttach, "c1", dest, offsets(int64(len(head)), int64(len(req)))...)
	wantHolderStatus(t, attach, http.StatusOK)
	if got := readN(t, attach, len(pings+delta)); got != pings+delta {
		t.Fatalf("replay = %q, want the pings and the delta", got)
	}
}

// In response-end mode the actor wakes only when a response is complete, or
// at a non-2xx status line. The mode outlives each re-attach.
func TestHolderWakeResponseEnd(t *testing.T) {
	logs := captureLogs(t)
	env := newHolderTestEnv(t)
	reqs := []string{
		"POST /1 HTTP/1.1\r\nHost: api\r\nContent-Length: 1\r\n\r\na",
		"GET /2 HTTP/1.1\r\nHost: api\r\n\r\n",
		"GET /3 HTTP/1.1\r\nHost: api\r\n\r\n",
	}
	// Each response in parts; only the last part of each wakes the actor.
	resps := [][]string{
		{"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\n0123", "456789"},
		{"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n" + chunkOf("data: {\"type\":\"delta\"}\n\n"), "0\r\n\r\n"},
		{"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 100\r\n\r\npartial"},
	}
	step := make(chan struct{})
	gotReq := make(chan struct{})
	dest := startUpstream(t, func(c *net.TCPConn) {
		defer c.Close()
		for i, req := range reqs {
			if _, err := io.ReadFull(c, make([]byte, len(req))); err != nil {
				return
			}
			gotReq <- struct{}{}
			for _, part := range resps[i] {
				<-step
				_, _ = io.WriteString(c, part)
			}
		}
		_, _ = io.Copy(io.Discard, c)
	})
	cert := env.actorCA.actorCert(t, holderTestActor)
	data := env.do(t, cert, holderOpOpen, "c1", dest, holderWakeHeader, wakeResponseEnd)
	wantHolderStatus(t, data, http.StatusOK)
	c := heldConnFor(t, env.holder, "c1")

	var up, down int
	for i, req := range reqs {
		if _, err := io.WriteString(data, req); err != nil {
			t.Fatal(err)
		}
		up += len(req)
		<-gotReq
		wantHolderStatus(t, env.do(t, cert, holderOpPark, "c1", dest, offsets(int64(down), int64(up))...), http.StatusOK)

		resp := ""
		for j, part := range resps[i] {
			step <- struct{}{}
			resp += part
			waitBuffered(t, c, down+len(resp))
			if j < len(resps[i])-1 {
				noResume(t, env, int32(i), fmt.Sprintf("response %d incomplete", i+1))
			}
		}
		eventually(t, fmt.Sprintf("resume %d", i+1), func() bool { return env.client.resumeCalls.Load() == int32(i+1) })

		data = env.do(t, cert, holderOpAttach, "c1", dest, offsets(int64(down), int64(up))...)
		wantHolderStatus(t, data, http.StatusOK)
		if got := readN(t, data, len(resp)); got != resp {
			t.Fatalf("response %d = %q, want %q", i+1, got, resp)
		}
		down += len(resp)
	}

	want := "false partial,true response-end,false partial,true response-end,true status"
	if got := strings.Join(decisions(logs, "c1"), ","); got != want {
		t.Fatalf("wake decisions = %s, want %s", got, want)
	}
}

// Response-end needs readable HTTP: a TLS conn wakes on any byte, and the
// fallback is logged once.
func TestHolderWakeOpaqueFallsBack(t *testing.T) {
	logs := captureLogs(t)
	env := newHolderTestEnv(t)
	hello := string(clientHello(t, "up.test"))
	reply := make(chan struct{})
	dest := startUpstream(t, func(c *net.TCPConn) {
		defer c.Close()
		if _, err := io.ReadFull(c, make([]byte, len(hello))); err != nil {
			return
		}
		<-reply
		_, _ = c.Write([]byte{0x16})
		_, _ = io.Copy(io.Discard, c)
	})
	cert := env.actorCA.actorCert(t, holderTestActor)
	open := env.do(t, cert, holderOpOpen, "c1", dest, holderWakeHeader, wakeResponseEnd)
	wantHolderStatus(t, open, http.StatusOK)
	if _, err := io.WriteString(open, hello); err != nil {
		t.Fatal(err)
	}
	wantHolderStatus(t, env.do(t, cert, holderOpPark, "c1", dest, offsets(0, int64(len(hello)))...), http.StatusOK)
	close(reply)
	eventually(t, "a resume", func() bool { return env.client.resumeCalls.Load() == 1 })
	if got := decisions(logs, "c1"); strings.Join(got, ",") != "true data" {
		t.Fatalf("wake decisions = %q, want one data wake", got)
	}
	var fallbacks int
	for _, rec := range records(logs, "egress holder: wake tracking") {
		if rec.ID == "c1" && rec.Fallback {
			fallbacks++
		}
	}
	if fallbacks != 1 {
		t.Fatalf("logged the response-end fallback %d times, want once", fallbacks)
	}
}

func TestHolderOpenRejectsUnknownWakeMode(t *testing.T) {
	env := newHolderTestEnv(t)
	dest := startUpstream(t, func(c *net.TCPConn) { _ = c.Close() })
	open := env.do(t, env.actorCA.actorCert(t, holderTestActor), holderOpOpen, "c1", dest, holderWakeHeader, "on-ping")
	wantHolderStatus(t, open, http.StatusBadRequest)
}

// parkThenWake opens id to an upstream that answers once parked, parks it,
// and waits for minCalls ResumeActor calls. The returned channel closes once
// the holder closes that upstream.
func parkThenWake(t *testing.T, env *holderTestEnv, id string, minCalls int32) <-chan struct{} {
	t.Helper()
	ended := make(chan struct{})
	reply := make(chan struct{})
	hello := clientHello(t, "up.test")
	dest := startUpstream(t, func(c *net.TCPConn) {
		defer c.Close()
		if _, err := io.ReadFull(c, make([]byte, len(hello))); err != nil {
			return
		}
		<-reply
		_, _ = c.Write([]byte("data"))
		_, _ = io.Copy(io.Discard, c)
		close(ended)
	})
	cert := env.actorCA.actorCert(t, holderTestActor)
	open := env.do(t, cert, holderOpOpen, id, dest)
	wantHolderStatus(t, open, http.StatusOK)
	if _, err := open.Write(hello); err != nil {
		t.Fatal(err)
	}
	wantHolderStatus(t, env.do(t, cert, holderOpPark, id, dest, offsets(0, int64(len(hello)))...), http.StatusOK)
	close(reply)
	eventually(t, "the resume loop", func() bool { return env.client.resumeCalls.Load() >= minCalls })
	return ended
}

// On SIGTERM the holder stops its resume loops and drops parked conns at
// once. Attached conns keep running, and parks are refused.
func TestHolderSIGTERMStopsResumes(t *testing.T) {
	logs := captureLogs(t)
	env := newHolderTestEnv(t)
	// Every ResumeActor is Aborted, so the loop keeps retrying.
	env.client.resumeFailures.Store(1 << 30)
	parkedEnded := parkThenWake(t, env, "parked", 2)
	echo := startUpstream(t, func(c *net.TCPConn) { _, _ = io.Copy(c, c); _ = c.Close() })
	cert := env.actorCA.actorCert(t, holderTestActor)
	attached := env.do(t, cert, holderOpOpen, "attached", echo)
	wantHolderStatus(t, attached, http.StatusOK)

	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the parked conn to be dropped", func() bool { return env.holder.connCount() == 1 })
	select {
	case <-parkedEnded:
	case <-time.After(5 * time.Second):
		t.Fatal("the parked upstream was not closed")
	}
	calls := env.client.resumeCalls.Load()
	noResume(t, env, calls, "after SIGTERM")
	env.holder.requestResume(holderTestActor)
	noResume(t, env, calls, "a resume requested after SIGTERM")

	hello := string(clientHello(t, "up.test"))
	if _, err := io.WriteString(attached, hello); err != nil {
		t.Fatal(err)
	}
	if got := readN(t, attached, len(hello)); got != hello {
		t.Fatalf("attached conn echoed %q, want the ClientHello", got)
	}
	up := int64(len(hello))
	wantHolderStatus(t, env.do(t, cert, holderOpPark, "attached", echo, offsets(up, up)...), http.StatusServiceUnavailable)
	wantHolderStatus(t, env.do(t, cert, holderOpAttach, "parked", echo, offsets(0, up)...), http.StatusNotFound)

	stops := records(logs, "egress holder stopping: resume loops stopped, parked connections dropped")
	if len(stops) != 1 || stops[0].Reason != "SIGTERM" {
		t.Fatalf("stop logs = %+v, want one for SIGTERM", stops)
	}
}

// When Serve's context ends, a ResumeActor in flight is cancelled and no
// other starts, before the conns are closed.
func TestHolderContextCancelStopsResumes(t *testing.T) {
	env := newHolderTestEnv(t)
	h := NewHolder(New(env.client, env.actorCA.loadRoots, 0, nil), HolderConfig{ServingCertPath: env.bundle})
	h.lookupIP = holderTestLookup
	h.mayDial = holderTestMayDial
	h.parkWait = 200 * time.Millisecond
	h.resumeBackoffInitial = 10 * time.Millisecond
	h.resumeBackoffMax = 10 * time.Millisecond
	lis := listenLoopback(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- h.Serve(ctx, lis) }()
	e := *env
	e.holder, e.addr = h, lis.Addr().String()

	// Hold each ResumeActor until its context ends.
	env.client.resumeGate = make(chan struct{})
	parkedEnded := parkThenWake(t, &e, "parked", 1)

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Serve: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return")
	}
	select {
	case <-parkedEnded:
	case <-time.After(5 * time.Second):
		t.Fatal("the parked upstream was not closed")
	}
	noResume(t, &e, 1, "after the context ended")
	if n := h.connCount(); n != 0 {
		t.Fatalf("holder keeps %d connections", n)
	}
}
