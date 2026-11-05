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
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
)

// The holder dials the host the first up bytes name, by name and on the
// port the actor dialed, if the actor's policy allows it there. Anything else
// resets the data conn and dials nothing.
func TestHolderDialsApprovedHost(t *testing.T) {
	hello := func(name string) string { return string(clientHello(t, name)) }
	thirds := func(s string) []string { return []string{s[:3], s[3 : len(s)/2], s[len(s)/2:]} }
	const resp = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"
	tests := []struct {
		name string
		// policy is nil for an http rule for allowed.test and a
		// tls_passthrough rule for tls.test, both on every port.
		policy *ateapi.EgressPolicy
		// first is written in these pieces.
		first    []string
		wantHost string
	}{
		{name: "allowed host", first: []string{"GET /x HTTP/1.1\r\nHost: allowed.test\r\n\r\n"}, wantHost: "allowed.test"},
		{name: "Host split across reads", first: []string{"GET /x HTTP/1.1\r\nHo", "st: Allowed.Test:8080\r\n", "\r\n"}, wantHost: "allowed.test"},
		{name: "denied host", first: []string{"GET /x HTTP/1.1\r\nHost: evil.test\r\n\r\n"}},
		{name: "absolute-form target", first: []string{"GET http://allowed.test/x HTTP/1.1\r\nHost: evil.test\r\n\r\n"}},
		{name: "IP-only request", policy: holderAllowAllPolicy(), first: []string{"GET /x HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n"}},
		{name: "no Host", policy: holderAllowAllPolicy(), first: []string{"GET /x HTTP/1.0\r\n\r\n"}},
		{name: "host resolves link-local", policy: holderAllowAllPolicy(), first: []string{"GET /x HTTP/1.1\r\nHost: metadata.linklocal.test\r\n\r\n"}},
		{name: "host resolves to the holder pod", policy: holderAllowAllPolicy(), first: []string{"GET /x HTTP/1.1\r\nHost: admin.pod.test\r\n\r\n"}},
		{name: "SNI split across reads", first: thirds(hello("tls.test")), wantHost: "tls.test"},
		{name: "SNI denied", first: []string{hello("evil.test")}},
		{name: "TLS without SNI", policy: holderAllowAllPolicy(), first: []string{hello("")}},
		{name: "neither TLS nor HTTP", policy: holderAllowAllPolicy(), first: []string{"hello"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureLogs(t)
			env := newHolderTestEnv(t)
			policy := tc.policy
			if policy == nil {
				policy = combined(httpPolicyOnPorts(allPorts(), "allowed.test"), passthroughPolicy(allPorts(), "tls.test"))
			}
			env.client.policy.Store(policy)
			first := strings.Join(tc.first, "")
			var accepts atomic.Int32
			got := make(chan string, 1)
			upstream := startUpstream(t, func(c *net.TCPConn) {
				defer c.Close()
				accepts.Add(1)
				buf := make([]byte, len(first))
				_, _ = io.ReadFull(c, buf)
				got <- string(buf)
				_, _ = io.WriteString(c, resp)
				_, _ = io.Copy(io.Discard, c)
			})
			_, port, _ := net.SplitHostPort(upstream)
			// The actor dialed a TEST-NET address; only its port is used.
			dest := net.JoinHostPort("192.0.2.1", port)

			conn := env.do(t, env.actorCA.actorCert(t, holderTestActor), holderOpOpen, "c1", dest)
			wantHolderStatus(t, conn, http.StatusOK)
			for _, piece := range tc.first {
				if _, err := io.WriteString(conn, piece); err != nil {
					t.Fatal(err)
				}
				time.Sleep(20 * time.Millisecond)
			}
			_ = conn.tls.SetReadDeadline(time.Now().Add(5 * time.Second))

			if tc.wantHost == "" {
				if _, err := conn.Read(make([]byte, 1)); !errors.Is(err, syscall.ECONNRESET) {
					t.Fatalf("data conn read = %v, want a reset", err)
				}
				eventually(t, "the connection to be released", func() bool { return env.holder.connCount() == 0 })
				if n := accepts.Load(); n != 0 {
					t.Fatalf("the holder dialed the upstream %d times", n)
				}
				if n := len(records(logs, "holder policy denied")); n != 1 {
					t.Fatalf("logged %d policy denials, want 1", n)
				}
				return
			}
			select {
			case b := <-got:
				if b != first {
					t.Fatalf("upstream got %q, want %q", b, first)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the upstream got nothing")
			}
			if got := readN(t, conn, len(resp)); got != resp {
				t.Fatalf("actor got %q, want %q", got, resp)
			}
			dials := records(logs, "egress holder: upstream dialed")
			if len(dials) != 1 || dials[0].Host != tc.wantHost {
				t.Fatalf("dial logs = %+v, want one for %s", dials, tc.wantHost)
			}
		})
	}
}
