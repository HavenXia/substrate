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
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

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

func testWaiter(url string) (*waiter, *syncBuffer) {
	logs := &syncBuffer{}
	return newWaiter(url, nil, false, log.New(logs, "", 0)), logs
}

// slowBody builds a body in slowserver's /slow format.
func slowBody(payload []byte, claimedSHA string) []byte {
	if claimedSHA == "" {
		sum := sha256.Sum256(payload)
		claimedSHA = hex.EncodeToString(sum[:])
	}
	head := fmt.Sprintf(`{"kind":"slow","bytes":%d,"sha256":%q}`+"\n", len(payload), claimedSHA)
	return append([]byte(head), payload...)
}

// A server that goes quiet mid-body stands in for a suspend: the call has no
// timeout, so it must finish and verify once the rest arrives.
func TestCallSurvivesStallMidBody(t *testing.T) {
	body := slowBody(bytes.Repeat([]byte("0123456789abcdef"), 4096), "")
	half := len(body) / 2
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.Write(body[:half])
		http.NewResponseController(w).Flush()
		time.Sleep(1500 * time.Millisecond)
		w.Write(body[half:])
	}))
	defer srv.Close()

	w, logs := testWaiter(srv.URL)
	got := w.call(context.Background())

	sum := sha256.Sum256(body)
	if got.Error != "" || got.Status != 200 || got.Bytes != int64(len(body)) || got.SHA256 != hex.EncodeToString(sum[:]) || got.Verify != "ok" {
		t.Errorf("result %+v, want status 200, %d bytes, verify ok", got, len(body))
	}
	out := logs.String()
	for _, want := range []string{"call start seq=1", "call conn seq=1 local=127.0.0.1:", "call headers seq=1 status=200", "chunk seq=1 n=", "call done seq=1 status=200 bytes=" + strconv.Itoa(len(body)) + " sha256=" + got.SHA256} {
		if !strings.Contains(out, want) {
			t.Errorf("log missing %q:\n%s", want, out)
		}
	}
	if n := strings.Count(out, "chunk seq=1"); n < 2 {
		t.Errorf("logged %d chunks, want the halves before and after the stall:\n%s", n, out)
	}
}

func TestCallFlagsCorruptPayload(t *testing.T) {
	body := slowBody([]byte("payload"), strings.Repeat("0", 64))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.Write(body) }))
	defer srv.Close()

	w, _ := testWaiter(srv.URL)
	if got := w.call(context.Background()); got.Verify != "MISMATCH(payload sha256)" {
		t.Errorf("verify = %q, want MISMATCH(payload sha256)", got.Verify)
	}
}

// What the control case shows today: the connection is cut mid-response.
func TestCallReportsCutConnection(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "1000")
		w.Write([]byte("partial"))
		http.NewResponseController(w).Flush()
		conn, _, err := http.NewResponseController(w).Hijack()
		if err == nil {
			conn.Close()
		}
	}))
	defer srv.Close()

	w, logs := testWaiter(srv.URL)
	got := w.call(context.Background())
	if !strings.Contains(got.Error, "unexpected EOF") || got.Bytes != 7 {
		t.Errorf("result %+v, want unexpected EOF after 7 bytes", got)
	}
	if !strings.Contains(logs.String(), "call error seq=1 status=200 bytes=7") {
		t.Errorf("no call error line:\n%s", logs)
	}
}

func TestVerifyStreamBody(t *testing.T) {
	lines := `{"kind":"start"}` + "\n" + `{"kind":"line","seq":1}` + "\n"
	sum := sha256.Sum256([]byte(lines))
	good := lines + fmt.Sprintf(`{"kind":"summary","lines":2,"sha256":%q}`, hex.EncodeToString(sum[:])) + "\n"
	if got := verifyBody([]byte(good)); got != "ok" {
		t.Errorf("verify(good) = %q", got)
	}
	dropped := strings.Replace(good, `{"kind":"line","seq":1}`+"\n", "", 1)
	if got := verifyBody([]byte(dropped)); !strings.HasPrefix(got, "MISMATCH") {
		t.Errorf("verify(dropped line) = %q, want MISMATCH", got)
	}
	if got := verifyBody([]byte("hello\n")); got != "unknown-format" {
		t.Errorf("verify(other) = %q", got)
	}
}

func TestStatusServesLastCall(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.Write(slowBody([]byte("x"), "")) }))
	defer target.Close()
	w, _ := testWaiter(target.URL)
	w.call(context.Background())

	rec := httptest.NewRecorder()
	w.statusHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/status", nil))
	var got struct {
		Calls int     `json:"calls"`
		Last  *result `json:"last"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Calls != 1 || got.Last == nil || got.Last.InFlight || got.Last.Verify != "ok" {
		t.Errorf("status %s", rec.Body)
	}
}

func TestDurationEnv(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  time.Duration
	}{
		{"", 10 * time.Second},
		{"0", 0},
		{"2.5", 2500 * time.Millisecond},
		{"90s", 90 * time.Second},
		{"1m", time.Minute},
	} {
		t.Setenv("START_DELAY", tc.value)
		got, err := durationEnv("START_DELAY", 10*time.Second)
		if err != nil || got != tc.want {
			t.Errorf("START_DELAY=%q: got %v, %v; want %v", tc.value, got, err, tc.want)
		}
	}
	t.Setenv("START_DELAY", "soon")
	if _, err := durationEnv("START_DELAY", 0); err == nil {
		t.Error("START_DELAY=soon parsed")
	}
}

// Each call of a round has its own connection and its own log lines, and
// the calls really overlap: the server answers only once all have arrived.
func TestRoundRunsCallsInParallelOnSeparateConnections(t *testing.T) {
	const n = 3
	var mu sync.Mutex
	remotes := map[string]bool{}
	arrived := make(chan struct{}, n)
	all := make(chan struct{})
	go func() {
		for range n {
			<-arrived
		}
		close(all)
	}()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		remotes[r.RemoteAddr] = true
		mu.Unlock()
		arrived <- struct{}{}
		select {
		case <-all:
		case <-time.After(5 * time.Second):
			http.Error(w, "the calls did not overlap", http.StatusInternalServerError)
			return
		}
		w.Write(slowBody([]byte(r.RemoteAddr), ""))
	}))
	defer srv.Close()

	w, logs := testWaiter(srv.URL)
	got := w.round(context.Background(), n)

	out := logs.String()
	for i, res := range got {
		if res.Seq != i+1 || res.Verify != "ok" {
			t.Errorf("call %d: %+v, want seq %d verify ok", i, res, i+1)
		}
		for _, want := range []string{fmt.Sprintf("call conn seq=%d local=", i+1), fmt.Sprintf("call done seq=%d status=200", i+1)} {
			if !strings.Contains(out, want) {
				t.Errorf("log missing %q:\n%s", want, out)
			}
		}
	}
	if len(remotes) != n {
		t.Errorf("server saw %d connections, want %d: %v", len(remotes), n, remotes)
	}
	if !strings.Contains(out, "round done round=1 calls=3 ok=3 seqs=1,2,3") {
		t.Errorf("no round summary:\n%s", out)
	}

	rec := httptest.NewRecorder()
	w.statusHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/status", nil))
	var status struct {
		Round []result `json:"round"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &status); err != nil || len(status.Round) != n {
		t.Errorf("status round: %s (%v)", rec.Body, err)
	}
}

func TestTLSTargets(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write(slowBody([]byte("over tls"), ""))
	}))
	defer srv.Close()
	certSum := sha256.Sum256(srv.Certificate().Raw)
	caFile := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name, insecure, caFile string
		wantErr                string
	}{
		{name: "insecure", insecure: "1"},
		{name: "ca file", caFile: caFile},
		{name: "system roots", wantErr: "certificate"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("TLS_INSECURE", tc.insecure)
			t.Setenv("TLS_CA_FILE", tc.caFile)
			cfg, err := tlsConfigFromEnv()
			if err != nil {
				t.Fatal(err)
			}
			logs := &syncBuffer{}
			got := newWaiter(srv.URL, cfg, false, log.New(logs, "", 0)).call(context.Background())
			if tc.wantErr != "" {
				if !strings.Contains(got.Error, tc.wantErr) {
					t.Errorf("error %q, want one about the %s", got.Error, tc.wantErr)
				}
				return
			}
			if got.Verify != "ok" {
				t.Errorf("result %+v, want verify ok", got)
			}
			if want := "peerCertSHA256=" + hex.EncodeToString(certSum[:]) + " err=<nil>"; !strings.Contains(logs.String(), want) {
				t.Errorf("log missing %q:\n%s", want, logs)
			}
		})
	}
}

// KEEPALIVE=1: the second call reuses the pooled connection, and the server
// closing it at its idle timeout is logged once.
func TestKeepAliveReusesPooledConnAndLogsServerClose(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write(slowBody([]byte("x"), ""))
	}))
	srv.Config.IdleTimeout = 300 * time.Millisecond
	srv.Start()
	defer srv.Close()

	logs := &syncBuffer{}
	w := newWaiter(srv.URL, nil, true, log.New(logs, "", 0))
	for range 2 {
		if got := w.call(context.Background()); got.Verify != "ok" {
			t.Fatalf("result %+v, want verify ok", got)
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for !strings.Contains(logs.String(), "pool conn closed") && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}

	out := logs.String()
	for _, want := range []string{"pool conn reused seq=2 local=127.0.0.1:", "pool conn closed local=127.0.0.1:", " by=peer err=EOF sinceLastRead="} {
		if !strings.Contains(out, want) {
			t.Errorf("log missing %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "pool conn reused seq=1") || strings.Count(out, "pool conn closed") != 1 {
		t.Errorf("want one new connection, reused once and closed once:\n%s", out)
	}
}

func TestFillBallast(t *testing.T) {
	t.Cleanup(func() { ballast = nil })
	logs := &syncBuffer{}
	fillBallast(2, log.New(logs, "", 0))
	if len(ballast) != 2<<20 {
		t.Fatalf("ballast is %d bytes, want %d", len(ballast), 2<<20)
	}
	if zeros := bytes.Count(ballast, []byte{0}); zeros > len(ballast)/100 {
		t.Errorf("%d of %d ballast bytes are zero; want random bytes", zeros, len(ballast))
	}
	if !strings.Contains(logs.String(), "ballast mb=2 bytes=2097152 fill=random took=") {
		t.Errorf("no ballast line:\n%s", logs)
	}
}
