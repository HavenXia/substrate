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

package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// syncBuffer collects log output written from server goroutines.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func captureLog(t *testing.T) *syncBuffer {
	t.Helper()
	buf := &syncBuffer{}
	log.SetOutput(buf)
	t.Cleanup(func() { log.SetOutput(io.Discard) })
	return buf
}

func TestSlowAnswersAfterDelayWithVerifiablePayload(t *testing.T) {
	logs := captureLog(t)
	srv := httptest.NewServer(newMux())
	defer srv.Close()

	start := time.Now()
	resp, err := http.Get(srv.URL + "/slow?sec=0.3&bytes=1000")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed < 300*time.Millisecond {
		t.Errorf("answered after %s, want >= 300ms", elapsed)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}

	headLine, payload, ok := bytes.Cut(body, []byte("\n"))
	if !ok {
		t.Fatalf("no head line in %q", body)
	}
	var head slowHead
	if err := json.Unmarshal(headLine, &head); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(payload)
	if head.Kind != "slow" || head.Bytes != 1000 || len(payload) != 1000 || head.SHA256 != hex.EncodeToString(sum[:]) {
		t.Errorf("head %+v does not describe the %d-byte payload", head, len(payload))
	}
	if !bytes.Equal(payload, makePayload(1000)) {
		t.Error("payload is not the deterministic one")
	}
	if got := resp.Header.Get("X-Payload-Sha256"); got != head.SHA256 {
		t.Errorf("X-Payload-Sha256 %q, want %q", got, head.SHA256)
	}
	if !strings.Contains(logs.String(), "req start id=") {
		t.Errorf("no request start line in log:\n%s", logs)
	}
	waitFor(t, logs, " status=200 bytes=")
}

func TestSlowLogsClientThatWentAway(t *testing.T) {
	logs := captureLog(t)
	srv := httptest.NewServer(newMux())
	defer srv.Close()

	client := &http.Client{Timeout: 200 * time.Millisecond}
	if _, err := client.Get(srv.URL + "/slow?sec=5"); err == nil {
		t.Fatal("call with a 200ms timeout to a 5s endpoint succeeded")
	}
	waitFor(t, logs, "client went away after")
}

func TestStreamFlushesEachLineAndEndsWithSummary(t *testing.T) {
	captureLog(t)
	srv := httptest.NewServer(newMux())
	defer srv.Close()

	start := time.Now()
	resp, err := http.Get(srv.URL + "/stream?sec=0.6&every=0.2")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	var raw bytes.Buffer
	var lines []streamLine
	var arrived []time.Duration
	r := bufio.NewReader(resp.Body)
	for {
		b, err := r.ReadBytes('\n')
		if len(b) > 0 {
			arrived = append(arrived, time.Since(start))
			var l streamLine
			if err := json.Unmarshal(b, &l); err != nil {
				t.Fatalf("line %q: %v", b, err)
			}
			if l.Kind != "summary" {
				raw.Write(b)
			}
			lines = append(lines, l)
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}

	// start, 3 lines, summary
	if len(lines) != 5 {
		t.Fatalf("got %d lines, want 5: %+v", len(lines), lines)
	}
	if arrived[0] > 150*time.Millisecond || arrived[1] > 400*time.Millisecond {
		t.Errorf("lines were not flushed as written: arrival times %v", arrived)
	}
	sum := lines[4]
	want := sha256.Sum256(raw.Bytes())
	if sum.Kind != "summary" || sum.Lines != 4 || sum.SHA256 != hex.EncodeToString(want[:]) {
		t.Errorf("summary %+v does not match the 4 lines before it", sum)
	}
}

// The HTTPS listener serves the same handlers with a generated certificate
// that a client can trust as its own root.
func TestHTTPSServesSameHandlersWithSelfSignedCert(t *testing.T) {
	captureLog(t)
	cert, err := selfSignedCert([]string{"localhost", "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewUnstartedServer(newMux())
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{cert.tls}}
	srv.StartTLS()
	defer srv.Close()

	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(cert.pem) {
		t.Fatal("generated PEM does not parse")
	}
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}}}
	resp, err := client.Get(srv.URL + "/slow?sec=0&bytes=100")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || len(body) < 100 {
		t.Errorf("status %d, %d bytes", resp.StatusCode, len(body))
	}
	peer := sha256.Sum256(resp.TLS.PeerCertificates[0].Raw)
	if hex.EncodeToString(peer[:]) != cert.sha256 {
		t.Errorf("peer certificate sha256 %x, want %s", peer, cert.sha256)
	}
}

// With an idle timeout the server closes a keep-alive connection that stays
// idle after a response, and logs the close.
func TestIdleTimeoutClosesIdleKeepAliveConn(t *testing.T) {
	logs := captureLog(t)
	srv := httptest.NewUnstartedServer(nil)
	srv.Config = newServer("", newMux(), 300*time.Millisecond)
	srv.Start()
	defer srv.Close()

	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := io.WriteString(conn, "GET /slow?sec=0&bytes=10 HTTP/1.1\r\nHost: slow\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	r := bufio.NewReader(conn)
	resp, err := http.ReadResponse(r, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(io.Discard, resp.Body); err != nil || resp.Close {
		t.Fatalf("response not kept alive: close=%t err=%v", resp.Close, err)
	}

	idleStart := time.Now()
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := r.ReadByte(); err != io.EOF {
		t.Fatalf("read on the idle connection: %v, want EOF", err)
	}
	if idle := time.Since(idleStart); idle < 250*time.Millisecond {
		t.Errorf("closed after %s idle, want about 300ms", idle)
	}
	waitFor(t, logs, "conn closed while idle remote="+conn.LocalAddr().String())
}

// /upload reads a body that arrives in pieces and replies, sec seconds after
// the body ends, with its byte count and sha256.
func TestUploadRepliesAfterBodyWithCountAndSHA256(t *testing.T) {
	logs := captureLog(t)
	srv := httptest.NewServer(newMux())
	defer srv.Close()

	piece := bytes.Repeat([]byte("upload-"), 1000)
	pr, pw := io.Pipe()
	var bodyEnd time.Time
	go func() {
		for range 3 {
			pw.Write(piece)
			time.Sleep(100 * time.Millisecond)
		}
		bodyEnd = time.Now()
		pw.Close()
	}()
	resp, err := http.Post(srv.URL+"/upload?sec=0.2", "application/octet-stream", pr)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d: %s", resp.StatusCode, body)
	}
	if wait := time.Since(bodyEnd); wait < 200*time.Millisecond {
		t.Errorf("replied %s after the body ended, want >= 200ms", wait)
	}

	var reply uploadReply
	if err := json.Unmarshal(body, &reply); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(bytes.Repeat(piece, 3))
	if reply.Kind != "upload" || reply.Bytes != int64(3*len(piece)) || reply.SHA256 != hex.EncodeToString(sum[:]) {
		t.Errorf("reply %+v, want %d bytes with sha256 %x", reply, 3*len(piece), sum)
	}
	waitFor(t, logs, "body done bytes=21000 sha256="+reply.SHA256)
	waitFor(t, logs, " status=200 bytes=")
}

func waitFor(t *testing.T, logs *syncBuffer, substr string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(logs.String(), substr) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Errorf("log never contained %q:\n%s", substr, logs)
}
