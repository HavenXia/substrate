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
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/resources"
)

const holderTestServerName = "atenet-egress.ate-system.svc"

var (
	holderTestActor  = resources.ActorRef{Atespace: testEgressAtespace, Name: testEgressActor}
	holderOtherActor = resources.ActorRef{Atespace: testEgressAtespace, Name: "other-actor"}
)

// holderFakeClient is the slice of ateapi the holder calls.
type holderFakeClient struct {
	ateapi.ControlClient
	state  atomic.Int32
	policy atomic.Pointer[ateapi.EgressPolicy]

	// resumeFailures is how many Aborted answers ResumeActor gives before OK.
	resumeFailures atomic.Int32
	resumeCalls    atomic.Int32
	// resumeGate, when set, holds each ResumeActor until it is closed.
	resumeGate chan struct{}

	mu          sync.Mutex
	resumed     []resources.ActorRef
	resumeTimes []time.Time
	getCalls    []ateapi.ActorState
}

func newHolderFakeClient() *holderFakeClient {
	f := &holderFakeClient{}
	f.setState(ateapi.ActorState_ACTOR_STATE_RUNNING)
	f.policy.Store(holderAllowAllPolicy())
	return f
}

// holderAllowAllPolicy allows every name over cleartext HTTP and TLS on
// every port, so tests can dial loopback ports.
func holderAllowAllPolicy() *ateapi.EgressPolicy {
	return combined(httpPolicyOnPorts(allPorts(), "*"), httpsPolicyOnPorts(allPorts(), "*"))
}

// holderTestUpstreamIP is where test upstreams listen; the test holders may
// dial it, unlike other loopback addresses.
var holderTestUpstreamIP = netip.MustParseAddr("127.0.0.1")

// holderTestLookup resolves every name to holderTestUpstreamIP, except names
// under linklocal.test, which resolve to the metadata address, and names under
// pod.test, which resolve to addresses of the holder's own pod.
func holderTestLookup(_ context.Context, host string) ([]netip.Addr, error) {
	switch {
	case strings.HasSuffix(host, ".linklocal.test"):
		return []netip.Addr{netip.MustParseAddr("169.254.169.254")}, nil
	case strings.HasSuffix(host, ".pod.test"):
		var addrs []netip.Addr
		for _, a := range []string{"127.0.0.2", "::1", "0.0.0.0", "::", "224.0.0.1"} {
			addrs = append(addrs, netip.MustParseAddr(a))
		}
		return addrs, nil
	}
	return []netip.Addr{holderTestUpstreamIP}, nil
}

func holderTestMayDial(addr netip.Addr) bool {
	return addr == holderTestUpstreamIP || holderMayDial(addr)
}

// clientHello returns the first record a TLS client sends for serverName.
func clientHello(t *testing.T, serverName string) []byte {
	t.Helper()
	client, server := net.Pipe()
	defer server.Close()
	go func() {
		defer client.Close()
		// Without a name the client needs InsecureSkipVerify to start; the
		// handshake never gets as far as verifying anything.
		_ = tls.Client(client, &tls.Config{ServerName: serverName, InsecureSkipVerify: serverName == "", MinVersion: tls.VersionTLS12}).Handshake()
	}()
	_ = server.SetReadDeadline(time.Now().Add(5 * time.Second))
	record := make([]byte, 5)
	if _, err := io.ReadFull(server, record); err != nil {
		t.Fatal(err)
	}
	body := make([]byte, int(record[3])<<8|int(record[4]))
	if _, err := io.ReadFull(server, body); err != nil {
		t.Fatal(err)
	}
	return append(record, body...)
}

func (f *holderFakeClient) setState(s ateapi.ActorState) { f.state.Store(int32(s)) }

func (f *holderFakeClient) GetActor(_ context.Context, req *ateapi.GetActorRequest, _ ...grpc.CallOption) (*ateapi.Actor, error) {
	state := ateapi.ActorState(f.state.Load())
	f.mu.Lock()
	f.getCalls = append(f.getCalls, state)
	f.mu.Unlock()
	return &ateapi.Actor{
		Metadata: &ateapi.ResourceMetadata{Atespace: req.GetActor().GetAtespace(), Name: req.GetActor().GetName()},
		Status:   &ateapi.ActorStatus{State: state},
	}, nil
}

func (f *holderFakeClient) GetActorEgressPolicy(context.Context, *ateapi.GetActorEgressPolicyRequest, ...grpc.CallOption) (*ateapi.EgressPolicy, error) {
	p := f.policy.Load()
	if p == nil {
		return nil, status.Error(codes.NotFound, "EgressPolicy not found")
	}
	return p, nil
}

func (f *holderFakeClient) ResumeActor(ctx context.Context, req *ateapi.ResumeActorRequest, _ ...grpc.CallOption) (*ateapi.ResumeActorResponse, error) {
	f.resumeCalls.Add(1)
	f.mu.Lock()
	f.resumed = append(f.resumed, resources.ActorRefFromObjectRef(req.GetActor()))
	f.resumeTimes = append(f.resumeTimes, time.Now())
	f.mu.Unlock()
	if f.resumeGate != nil {
		select {
		case <-f.resumeGate:
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}
	if f.resumeFailures.Add(-1) >= 0 {
		return nil, status.Error(codes.Aborted, "another operation is in progress for this actor")
	}
	return &ateapi.ResumeActorResponse{Resumed: true}, nil
}

type holderTestEnv struct {
	holder      *Holder
	client      *holderFakeClient
	addr        string
	actorCA     *testCA
	serverCA    *testCA
	serverRoots *x509.CertPool
	bundle      string
}

func newHolderTestEnv(t *testing.T) *holderTestEnv {
	t.Helper()
	return newHolderTestEnvWith(t, HolderConfig{}, nil)
}

// newHolderTestEnvWith starts a holder with cfg on lis, or on a new loopback
// listener if lis is nil. cfg.ServingCertPath is filled in.
func newHolderTestEnvWith(t *testing.T, cfg HolderConfig, lis net.Listener) *holderTestEnv {
	t.Helper()
	serverCA := newTestCA(t, "servicedns")
	roots := x509.NewCertPool()
	roots.AddCert(serverCA.cert)
	env := &holderTestEnv{
		client:      newHolderFakeClient(),
		actorCA:     newTestCA(t, "actor-identity"),
		serverCA:    serverCA,
		serverRoots: roots,
		bundle:      filepath.Join(t.TempDir(), "credential-bundle.pem"),
	}
	writeServingBundle(t, serverCA, env.bundle)
	env.holder, env.addr = env.serveHolder(t, cfg, lis)
	return env
}

// replica starts another holder replica that shares e's CAs and ateapi.
func (e *holderTestEnv) replica(t *testing.T, cfg HolderConfig, lis net.Listener) *holderTestEnv {
	t.Helper()
	r := *e
	r.holder, r.addr = e.serveHolder(t, cfg, lis)
	return &r
}

func (e *holderTestEnv) serveHolder(t *testing.T, cfg HolderConfig, lis net.Listener) (*Holder, string) {
	t.Helper()
	cfg.ServingCertPath = e.bundle
	holder := NewHolder(New(e.client, e.actorCA.loadRoots, 0, nil), cfg)
	holder.lookupIP = holderTestLookup
	holder.mayDial = holderTestMayDial
	holder.parkWait = 200 * time.Millisecond
	holder.resumeBackoffInitial = 10 * time.Millisecond
	holder.resumeBackoffMax = 10 * time.Millisecond
	holder.resumeBudget = 5 * time.Second

	if lis == nil {
		lis = listenLoopback(t)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- holder.Serve(ctx, lis) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	return holder, lis.Addr().String()
}

func listenLoopback(t *testing.T) net.Listener {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return lis
}

// writeServingBundle writes a credential bundle for holderTestServerName.
func writeServingBundle(t *testing.T, ca *testCA, path string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
		SerialNumber: big.NewInt(10),
		Subject:      pkix.Name{CommonName: holderTestServerName},
		DNSNames:     []string{holderTestServerName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	out := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	out = append(out, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...)
	if err := os.WriteFile(path, out, 0o600); err != nil {
		t.Fatal(err)
	}
}

// actorCert issues the worker-for-actor client certificate atunnel presents.
func (ca *testCA) actorCert(t *testing.T, ref resources.ActorRef) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, big.NewInt(1<<62))
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: ref.Name},
		URIs:         []*url.URL{resources.WorkerForActorSPIFFEID(ref)},
		NotBefore:    time.Now().Add(-5 * time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// holderTestConn is one client TLS conn after the holder's response.
type holderTestConn struct {
	tls  *tls.Conn
	r    *bufio.Reader
	resp *http.Response
}

func (c *holderTestConn) Read(p []byte) (int, error)  { return c.r.Read(p) }
func (c *holderTestConn) Write(p []byte) (int, error) { return c.tls.Write(p) }

// do sends one holder request as atunnel would.
func (e *holderTestEnv) do(t *testing.T, cert tls.Certificate, op, id, dest string, headerPairs ...string) *holderTestConn {
	t.Helper()
	conn, err := tls.Dial("tcp", e.addr, &tls.Config{
		MinVersion:   tls.VersionTLS12,
		ServerName:   holderTestServerName,
		RootCAs:      e.serverRoots,
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{"http/1.1"},
	})
	if err != nil {
		t.Fatalf("dialing the holder: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	req := &http.Request{Method: http.MethodConnect, URL: &url.URL{Host: dest}, Host: dest, Header: http.Header{}}
	req.Header.Set(holderOpHeader, op)
	req.Header.Set(holderConnIDHeader, id)
	for i := 0; i+1 < len(headerPairs); i += 2 {
		req.Header.Set(headerPairs[i], headerPairs[i+1])
	}
	if err := req.Write(conn); err != nil {
		t.Fatalf("writing %s request: %v", op, err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, req)
	if err != nil {
		t.Fatalf("reading %s response: %v", op, err)
	}
	return &holderTestConn{tls: conn, r: br, resp: resp}
}

func wantHolderStatus(t *testing.T, c *holderTestConn, want int) {
	t.Helper()
	if c.resp.StatusCode != want {
		t.Fatalf("status = %d, want %d", c.resp.StatusCode, want)
	}
}

func offsets(down, up int64) []string {
	return []string{holderDownOffsetHeader, strconv.FormatInt(down, 10), holderUpOffsetHeader, strconv.FormatInt(up, 10)}
}

// startUpstream serves each accepted connection with handle.
func startUpstream(t *testing.T, handle func(*net.TCPConn)) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lis.Close() })
	go func() {
		for {
			conn, err := lis.Accept()
			if err != nil {
				return
			}
			go handle(conn.(*net.TCPConn))
		}
	}()
	return lis.Addr().String()
}

func readN(t *testing.T, r io.Reader, n int) string {
	t.Helper()
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		t.Fatalf("reading %d bytes: %v (got %q)", n, err, buf)
	}
	return string(buf)
}

func wantEOF(t *testing.T, r io.Reader) {
	t.Helper()
	rest, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("want a clean EOF, got %v", err)
	}
	if len(rest) != 0 {
		t.Fatalf("want EOF, got extra bytes %q", rest)
	}
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (s *Holder) connCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}

func TestHolderOpenEcho(t *testing.T) {
	env := newHolderTestEnv(t)
	dest := startUpstream(t, func(c *net.TCPConn) {
		defer c.Close()
		_, _ = io.Copy(c, c)
		// The actor half-closed; the upstream can still answer.
		_, _ = c.Write([]byte("bye"))
		_ = c.CloseWrite()
	})

	conn := env.do(t, env.actorCA.actorCert(t, holderTestActor), holderOpOpen, "c1", dest)
	wantHolderStatus(t, conn, http.StatusOK)
	if got := conn.resp.Header.Get(holderAddrHeader); got != "" {
		t.Errorf("open without an advertise address sent %s %q", holderAddrHeader, got)
	}
	hello := string(clientHello(t, "up.test"))
	if _, err := io.WriteString(conn, hello); err != nil {
		t.Fatal(err)
	}
	if got := readN(t, conn, len(hello)); got != hello {
		t.Fatalf("echo = %q, want the ClientHello", got)
	}

	// Real close: a data conn EOF while not parked half-closes the upstream.
	if err := conn.tls.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if got := readN(t, conn, 3); got != "bye" {
		t.Fatalf("after half-close got %q, want bye", got)
	}
	wantEOF(t, conn)
	eventually(t, "the connection to be released", func() bool { return env.holder.connCount() == 0 })
}

func TestHolderParkResumeAttach(t *testing.T) {
	env := newHolderTestEnv(t)
	env.client.resumeFailures.Store(2)

	hello := string(clientHello(t, "up.test"))
	sendPart2 := make(chan struct{})
	upstreamGot := make(chan string, 2)
	dest := startUpstream(t, func(c *net.TCPConn) {
		defer c.Close()
		buf := make([]byte, len(hello))
		if _, err := io.ReadFull(c, buf); err != nil {
			return
		}
		upstreamGot <- string(buf)
		_, _ = c.Write([]byte("part1"))
		<-sendPart2
		_, _ = c.Write([]byte("part2"))
		buf = make([]byte, 4)
		if _, err := io.ReadFull(c, buf); err != nil {
			return
		}
		upstreamGot <- string(buf)
		_, _ = c.Write([]byte("part3"))
	})

	oldConn := env.do(t, env.actorCA.actorCert(t, holderTestActor), holderOpOpen, "c1", dest)
	wantHolderStatus(t, oldConn, http.StatusOK)
	if _, err := io.WriteString(oldConn, hello); err != nil {
		t.Fatal(err)
	}
	if got := <-upstreamGot; got != hello {
		t.Fatalf("upstream got %q, want the ClientHello", got)
	}
	up := int64(len(hello))
	if got := readN(t, oldConn, 5); got != "part1" {
		t.Fatalf("got %q, want part1", got)
	}

	// The actor is SUSPENDING during the checkpoint; park must not need it
	// placed on a worker.
	env.client.setState(ateapi.ActorState_ACTOR_STATE_SUSPENDING)
	park := env.do(t, env.actorCA.actorCert(t, holderTestActor), holderOpPark, "c1", dest, holderUpOffsetHeader, strconv.FormatInt(up, 10))
	wantHolderStatus(t, park, http.StatusOK)
	if got := park.resp.Header.Get(holderDownOffsetHeader); got != "5" {
		t.Fatalf("park Down-Offset = %q, want 5", got)
	}
	_ = oldConn.tls.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := oldConn.Read(make([]byte, 1)); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("old data conn read = %v, want closed by the holder", err)
	}

	// Nothing pending: no resume.
	time.Sleep(100 * time.Millisecond)
	if n := env.client.resumeCalls.Load(); n != 0 {
		t.Fatalf("ResumeActor called %d times before any upstream byte", n)
	}

	// The upstream answers while parked: Aborted twice, then OK.
	close(sendPart2)
	eventually(t, "three ResumeActor calls", func() bool { return env.client.resumeCalls.Load() == 3 })
	env.client.mu.Lock()
	for _, ref := range env.client.resumed {
		if ref != holderTestActor {
			t.Errorf("resumed %v, want %v", ref, holderTestActor)
		}
	}
	env.client.mu.Unlock()

	// The restored atunnel on another worker has a new certificate. Its actor
	// socket accepted 3 of the 5 bytes of part1 before the freeze.
	env.client.setState(ateapi.ActorState_ACTOR_STATE_RESUMING)
	conn := env.do(t, env.actorCA.actorCert(t, holderTestActor), holderOpAttach, "c1", dest, offsets(3, up)...)
	wantHolderStatus(t, conn, http.StatusOK)
	if got := conn.resp.Header.Get(holderUpOffsetHeader); got != strconv.FormatInt(up, 10) {
		t.Fatalf("attach Up-Offset = %q, want %d", got, up)
	}
	if got := readN(t, conn, 7); got != "t1part2" {
		t.Fatalf("replay = %q, want t1part2", got)
	}
	_ = conn.tls.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
	if n, err := conn.Read(make([]byte, 1)); n != 0 || !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("read after replay = %d, %v; want nothing more yet", n, err)
	}
	_ = conn.tls.SetReadDeadline(time.Time{})

	// Live both ways.
	if _, err := conn.Write([]byte("more")); err != nil {
		t.Fatal(err)
	}
	if got := <-upstreamGot; got != "more" {
		t.Fatalf("upstream got %q, want more", got)
	}
	if got := readN(t, conn, 5); got != "part3" {
		t.Fatalf("got %q, want part3", got)
	}
	// Upstream close: EOF once everything is written.
	wantEOF(t, conn)
	if n := env.client.resumeCalls.Load(); n != 3 {
		t.Fatalf("ResumeActor called %d times, want 3", n)
	}
}

func TestHolderOffsetMismatch(t *testing.T) {
	env := newHolderTestEnv(t)
	hello := clientHello(t, "up.test")
	up := int64(len(hello))
	got := make(chan struct{})
	dest := startUpstream(t, func(c *net.TCPConn) {
		defer c.Close()
		if _, err := io.ReadFull(c, make([]byte, len(hello))); err == nil {
			close(got)
		}
		_, _ = io.Copy(io.Discard, c)
	})
	cert := env.actorCA.actorCert(t, holderTestActor)
	open := env.do(t, cert, holderOpOpen, "c1", dest)
	wantHolderStatus(t, open, http.StatusOK)
	if _, err := open.Write(hello); err != nil {
		t.Fatal(err)
	}
	<-got

	// atunnel claims more than arrived: 409 after the wait, parked anyway.
	park := env.do(t, cert, holderOpPark, "c1", dest, holderUpOffsetHeader, strconv.FormatInt(up+7, 10))
	wantHolderStatus(t, park, http.StatusConflict)

	wantHolderStatus(t, env.do(t, cert, holderOpAttach, "c1", dest, offsets(0, up-1)...), http.StatusConflict)
	wantHolderStatus(t, env.do(t, cert, holderOpAttach, "c1", dest, offsets(1, up)...), http.StatusConflict)
	attach := env.do(t, cert, holderOpAttach, "c1", dest, offsets(0, up)...)
	wantHolderStatus(t, attach, http.StatusOK)
}

func TestHolderUnknownID(t *testing.T) {
	env := newHolderTestEnv(t)
	cert := env.actorCA.actorCert(t, holderTestActor)
	wantHolderStatus(t, env.do(t, cert, holderOpPark, "nope", "127.0.0.1:80", holderUpOffsetHeader, "0"), http.StatusNotFound)
	wantHolderStatus(t, env.do(t, cert, holderOpAttach, "nope", "127.0.0.1:80", offsets(0, 0)...), http.StatusNotFound)
}

func TestHolderWrongActor(t *testing.T) {
	env := newHolderTestEnv(t)
	dest := startUpstream(t, func(c *net.TCPConn) { _, _ = io.Copy(io.Discard, c); _ = c.Close() })
	owner := env.actorCA.actorCert(t, holderTestActor)
	other := env.actorCA.actorCert(t, holderOtherActor)

	wantHolderStatus(t, env.do(t, owner, holderOpOpen, "c1", dest), http.StatusOK)
	wantHolderStatus(t, env.do(t, other, holderOpPark, "c1", dest, holderUpOffsetHeader, "0"), http.StatusForbidden)
	wantHolderStatus(t, env.do(t, owner, holderOpPark, "c1", dest, holderUpOffsetHeader, "0"), http.StatusOK)
	wantHolderStatus(t, env.do(t, other, holderOpAttach, "c1", dest, offsets(0, 0)...), http.StatusForbidden)
	wantHolderStatus(t, env.do(t, owner, holderOpAttach, "c1", dest, offsets(0, 0)...), http.StatusOK)
}

func TestHolderAbruptClose(t *testing.T) {
	env := newHolderTestEnv(t)
	hello := clientHello(t, "up.test")
	accepted, upstreamEnded := make(chan struct{}), make(chan struct{})
	dest := startUpstream(t, func(c *net.TCPConn) {
		if _, err := io.ReadFull(c, make([]byte, len(hello))); err == nil {
			close(accepted)
		}
		_, _ = io.Copy(io.Discard, c)
		close(upstreamEnded)
		_ = c.Close()
	})
	conn := env.do(t, env.actorCA.actorCert(t, holderTestActor), holderOpOpen, "c1", dest)
	wantHolderStatus(t, conn, http.StatusOK)
	if _, err := conn.Write(hello); err != nil {
		t.Fatal(err)
	}
	<-accepted

	// A data conn error while not parked closes the upstream.
	raw := conn.tls.NetConn().(*net.TCPConn)
	_ = raw.SetLinger(0)
	_ = raw.Close()
	select {
	case <-upstreamEnded:
	case <-time.After(5 * time.Second):
		t.Fatal("upstream was not closed")
	}
	eventually(t, "the connection to be released", func() bool { return env.holder.connCount() == 0 })
}

// An upstream reset reaches atunnel as a reset of the data conn, after the
// bytes before it, not as a clean EOF.
func TestHolderUpstreamResetResetsDataConn(t *testing.T) {
	env := newHolderTestEnv(t)
	const req = "GET /x HTTP/1.1\r\nHost: up\r\n\r\n"
	reset := make(chan struct{})
	dest := startUpstream(t, func(c *net.TCPConn) {
		if _, err := io.ReadFull(c, make([]byte, len(req))); err != nil {
			return
		}
		_, _ = io.WriteString(c, "partial")
		<-reset
		_ = c.SetLinger(0)
		_ = c.Close()
	})
	conn := env.do(t, env.actorCA.actorCert(t, holderTestActor), holderOpOpen, "c1", dest)
	wantHolderStatus(t, conn, http.StatusOK)
	if _, err := io.WriteString(conn, req); err != nil {
		t.Fatal(err)
	}
	if got := readN(t, conn, len("partial")); got != "partial" {
		t.Fatalf("got %q, want partial", got)
	}
	close(reset)
	_ = conn.tls.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := conn.Read(make([]byte, 1)); !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("data conn read after the upstream reset = %v, want a reset", err)
	}
	eventually(t, "the connection to be released", func() bool { return env.holder.connCount() == 0 })
}

// An upstream that resets after a complete response while parked: attach
// replays every byte to a slow reader before the reset.
func TestHolderUpstreamResetAfterReplay(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the holder reads its send queue with Linux's SIOCOUTQ")
	}
	env := newHolderTestEnv(t)
	const req = "GET /big HTTP/1.1\r\nHost: up\r\n\r\n"
	const body = 4 << 20
	resp := "HTTP/1.1 200 OK\r\nContent-Length: " + strconv.Itoa(body) + "\r\n\r\n" + strings.Repeat("x", body)
	send := make(chan struct{})
	dest := startUpstream(t, func(c *net.TCPConn) {
		if _, err := io.ReadFull(c, make([]byte, len(req))); err != nil {
			return
		}
		<-send
		_, _ = io.WriteString(c, resp)
		time.Sleep(time.Second)
		_ = c.SetLinger(0)
		_ = c.Close()
	})
	cert := env.actorCA.actorCert(t, holderTestActor)
	open := env.do(t, cert, holderOpOpen, "c1", dest)
	wantHolderStatus(t, open, http.StatusOK)
	if _, err := io.WriteString(open, req); err != nil {
		t.Fatal(err)
	}
	wantHolderStatus(t, env.do(t, cert, holderOpPark, "c1", dest, offsets(0, int64(len(req)))...), http.StatusOK)
	close(send)
	c := heldConnFor(t, env.holder, "c1")
	eventually(t, "the upstream reset", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.upstreamErr != nil
	})

	attach := env.do(t, cert, holderOpAttach, "c1", dest, offsets(0, int64(len(req)))...)
	wantHolderStatus(t, attach, http.StatusOK)
	time.Sleep(300 * time.Millisecond)
	_ = attach.tls.SetReadDeadline(time.Now().Add(10 * time.Second))
	n, buf := 0, make([]byte, 16<<10)
	var err error
	for err == nil {
		var k int
		k, err = attach.Read(buf)
		n += k
		time.Sleep(time.Millisecond)
	}
	if n != len(resp) || !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("read %d of %d bytes, then %v; want all of them, then a reset", n, len(resp), err)
	}
}

// An upstream that replies and ends while parked resumes the actor; one that
// ends with no new byte does not. Attach replays every byte, then the EOF.
func TestHolderUpstreamEOFWhileParked(t *testing.T) {
	for _, tc := range []struct {
		name  string
		reply string
		// fullClose closes the socket, as a server does after a Connection:
		// close response; otherwise the upstream half-closes.
		fullClose  bool
		wantResume int32
	}{
		{name: "half-close after a reply", reply: "tail", wantResume: 1},
		{name: "close after a Connection: close reply", reply: "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 2\r\n\r\nok", fullClose: true, wantResume: 1},
		{name: "close before any byte", fullClose: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newHolderTestEnv(t)
			hello := clientHello(t, "up.test")
			up := int64(len(hello))
			finish := make(chan struct{})
			dest := startUpstream(t, func(c *net.TCPConn) {
				defer c.Close()
				if _, err := io.ReadFull(c, make([]byte, len(hello))); err != nil {
					return
				}
				<-finish
				_, _ = io.WriteString(c, tc.reply)
				if !tc.fullClose {
					_ = c.CloseWrite()
					_, _ = io.Copy(io.Discard, c)
				}
			})
			cert := env.actorCA.actorCert(t, holderTestActor)
			open := env.do(t, cert, holderOpOpen, "c1", dest)
			wantHolderStatus(t, open, http.StatusOK)
			if _, err := open.Write(hello); err != nil {
				t.Fatal(err)
			}
			wantHolderStatus(t, env.do(t, cert, holderOpPark, "c1", dest, holderUpOffsetHeader, strconv.FormatInt(up, 10)), http.StatusOK)

			close(finish)
			if tc.wantResume > 0 {
				eventually(t, "a resume", func() bool { return env.client.resumeCalls.Load() == tc.wantResume })
			} else {
				c := heldConnFor(t, env.holder, "c1")
				eventually(t, "the upstream EOF", func() bool {
					c.mu.Lock()
					defer c.mu.Unlock()
					return c.upstreamDone
				})
				noResume(t, env, 0, "a bare EOF")
			}

			conn := env.do(t, cert, holderOpAttach, "c1", dest, offsets(0, up)...)
			wantHolderStatus(t, conn, http.StatusOK)
			_ = conn.tls.SetReadDeadline(time.Now().Add(5 * time.Second))
			if got := readN(t, conn, len(tc.reply)); got != tc.reply {
				t.Fatalf("got %q, want %q", got, tc.reply)
			}
			wantEOF(t, conn)
			if err := conn.tls.CloseWrite(); err != nil {
				t.Fatal(err)
			}
			eventually(t, "the connection to be released", func() bool { return env.holder.connCount() == 0 })
			if n := env.client.resumeCalls.Load(); n != tc.wantResume {
				t.Fatalf("ResumeActor called %d times, want %d", n, tc.wantResume)
			}
		})
	}
}

// A parked conn closes at the TTL. If the actor may still wait on it, the
// actor is resumed, and its attach fails.
func TestHolderParkedTTL(t *testing.T) {
	for _, tc := range []struct {
		name string
		// resp, if any, answers req before the park.
		req, resp  string
		wantResume int32
	}{
		{name: "idle", req: "GET /idle HTTP/1.1\r\nHost: up\r\n\r\n", resp: "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"},
		{name: "request in flight", req: "GET /slow HTTP/1.1\r\nHost: up\r\n\r\n", wantResume: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newHolderTestEnvWith(t, HolderConfig{ParkedTTL: 50 * time.Millisecond}, nil)
			upstreamEnded := make(chan struct{})
			dest := startUpstream(t, func(c *net.TCPConn) {
				if _, err := io.ReadFull(c, make([]byte, len(tc.req))); err == nil {
					_, _ = io.WriteString(c, tc.resp)
				}
				_, _ = io.Copy(io.Discard, c)
				close(upstreamEnded)
				_ = c.Close()
			})
			cert := env.actorCA.actorCert(t, holderTestActor)
			open := env.do(t, cert, holderOpOpen, "c1", dest)
			wantHolderStatus(t, open, http.StatusOK)
			if _, err := io.WriteString(open, tc.req); err != nil {
				t.Fatal(err)
			}
			readN(t, open, len(tc.resp))
			up, down := int64(len(tc.req)), int64(len(tc.resp))
			wantHolderStatus(t, env.do(t, cert, holderOpPark, "c1", dest, offsets(down, up)...), http.StatusOK)
			select {
			case <-upstreamEnded:
			case <-time.After(5 * time.Second):
				t.Fatal("parked upstream was not closed at the TTL")
			}
			if tc.wantResume > 0 {
				eventually(t, "a resume", func() bool { return env.client.resumeCalls.Load() == tc.wantResume })
			}
			noResume(t, env, tc.wantResume, "after the TTL")
			wantHolderStatus(t, env.do(t, cert, holderOpAttach, "c1", dest, offsets(down, up)...), http.StatusNotFound)
		})
	}
}

func TestHolderOpenRefusals(t *testing.T) {
	env := newHolderTestEnv(t)
	dest := startUpstream(t, func(c *net.TCPConn) { _ = c.Close() })
	_, destPort, _ := net.SplitHostPort(dest)
	port, _ := strconv.Atoi(destPort)

	untrusted := newTestCA(t, "untrusted").actorCert(t, holderTestActor)
	tests := []struct {
		name   string
		cert   tls.Certificate
		state  ateapi.ActorState
		policy *ateapi.EgressPolicy
		dest   string
		want   int
	}{
		{name: "allowed", want: http.StatusOK},
		{name: "http rule naming a host on the port", policy: httpPolicyOnPorts(ports(int32(port)), "example.com"), want: http.StatusOK},
		{name: "certificate from another CA", cert: untrusted, want: http.StatusForbidden},
		{name: "actor suspended", state: ateapi.ActorState_ACTOR_STATE_SUSPENDED, want: http.StatusForbidden},
		{name: "no rule on the port", policy: httpsPolicy("*"), want: http.StatusForbidden},
		{name: "not an IP", dest: "example.com:80", want: http.StatusForbidden},
		{name: "link-local", dest: "169.254.169.254:80", want: http.StatusForbidden},
	}
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cert := tt.cert
			if cert.Certificate == nil {
				cert = env.actorCA.actorCert(t, holderTestActor)
			}
			state := tt.state
			if state == ateapi.ActorState_ACTOR_STATE_UNSPECIFIED {
				state = ateapi.ActorState_ACTOR_STATE_RUNNING
			}
			env.client.setState(state)
			policy := tt.policy
			if policy == nil {
				policy = allowAllPolicy()
			}
			env.client.policy.Store(policy)
			target := tt.dest
			if target == "" {
				target = dest
			}
			wantHolderStatus(t, env.do(t, cert, holderOpOpen, "open-"+strconv.Itoa(i), target), tt.want)
		})
	}
}

func TestHolderResumeSingleflight(t *testing.T) {
	env := newHolderTestEnv(t)
	dest := startUpstream(t, func(c *net.TCPConn) { _, _ = io.Copy(io.Discard, c); _ = c.Close() })
	wantHolderStatus(t, env.do(t, env.actorCA.actorCert(t, holderTestActor), holderOpOpen, "c1", dest), http.StatusOK)
	env.client.resumeGate = make(chan struct{})
	for range 5 {
		env.holder.requestResume(holderTestActor)
	}
	eventually(t, "a ResumeActor call", func() bool { return env.client.resumeCalls.Load() == 1 })
	time.Sleep(50 * time.Millisecond)
	close(env.client.resumeGate)
	time.Sleep(50 * time.Millisecond)
	if n := env.client.resumeCalls.Load(); n != 1 {
		t.Fatalf("ResumeActor called %d times, want 1", n)
	}
}

// lockedBuffer is a bytes.Buffer safe for concurrent log writes.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// A resume that races the checkpoint is retried after 100 ms, then with a
// doubling delay up to 1 s. Every attempt is logged with its code and latency.
func TestHolderResumeBackoff(t *testing.T) {
	if h := NewHolder(nil, HolderConfig{}); h.resumeBackoffInitial != 100*time.Millisecond || h.resumeBackoffMax != time.Second {
		t.Fatalf("default resume backoff = %v up to %v, want 100ms up to 1s", h.resumeBackoffInitial, h.resumeBackoffMax)
	}

	var logs lockedBuffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	env := newHolderTestEnv(t)
	env.holder.resumeBackoffInitial = 50 * time.Millisecond
	env.holder.resumeBackoffMax = 150 * time.Millisecond
	env.client.resumeFailures.Store(5)
	dest := startUpstream(t, func(c *net.TCPConn) { _, _ = io.Copy(io.Discard, c); _ = c.Close() })
	wantHolderStatus(t, env.do(t, env.actorCA.actorCert(t, holderTestActor), holderOpOpen, "c1", dest), http.StatusOK)

	env.holder.requestResume(holderTestActor)
	eventually(t, "six ResumeActor calls", func() bool { return env.client.resumeCalls.Load() == 6 })
	env.client.mu.Lock()
	times := append([]time.Time(nil), env.client.resumeTimes...)
	env.client.mu.Unlock()
	want := []time.Duration{50, 100, 150, 150, 150}
	for i, w := range want {
		gap := times[i+1].Sub(times[i])
		w *= time.Millisecond
		// Uncapped doubling would wait 200, 400 and 800 ms.
		if gap < w || gap >= w+150*time.Millisecond {
			t.Errorf("delay before attempt %d = %v, want about %v", i+2, gap, w)
		}
	}

	var codes []string
	eventually(t, "six attempt logs", func() bool {
		codes = codes[:0]
		for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
			var rec struct {
				Msg     string `json:"msg"`
				Code    string `json:"code"`
				Latency *int64 `json:"latency"`
			}
			if json.Unmarshal([]byte(line), &rec) != nil || rec.Msg != "egress holder resume attempt" {
				continue
			}
			if rec.Latency == nil {
				t.Fatalf("attempt log without a latency: %s", line)
			}
			codes = append(codes, rec.Code)
		}
		return len(codes) == 6
	})
	if got, want := strings.Join(codes, ","), "Aborted,Aborted,Aborted,Aborted,Aborted,OK"; got != want {
		t.Errorf("attempt codes = %s, want %s", got, want)
	}
}

// atunnel reports at park what reached the actor; bytes that did not resume
// the actor. An EOF alone waits for the next attach.
func TestHolderParkResumesForUndeliveredDown(t *testing.T) {
	for _, tc := range []struct {
		name        string
		upstreamEOF bool
		delivered   int64
		wantResume  bool
	}{
		{name: "bytes atunnel dropped", delivered: 3, wantResume: true},
		{name: "EOF atunnel dropped", upstreamEOF: true, delivered: 5, wantResume: false},
		{name: "everything delivered", delivered: 5, wantResume: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newHolderTestEnv(t)
			hello := clientHello(t, "up.test")
			dest := startUpstream(t, func(c *net.TCPConn) {
				_, _ = c.Write([]byte("abcde"))
				if tc.upstreamEOF {
					_ = c.CloseWrite()
				}
				_, _ = io.Copy(io.Discard, c)
				_ = c.Close()
			})
			cert := env.actorCA.actorCert(t, holderTestActor)
			conn := env.do(t, cert, holderOpOpen, "c1", dest)
			wantHolderStatus(t, conn, http.StatusOK)
			// The first bytes have the holder dial the upstream.
			if _, err := conn.Write(hello); err != nil {
				t.Fatal(err)
			}
			// The holder wrote everything to the data conn.
			if got := readN(t, conn, 5); got != "abcde" {
				t.Fatalf("got %q, want abcde", got)
			}
			if tc.upstreamEOF {
				wantEOF(t, conn)
			}

			park := env.do(t, cert, holderOpPark, "c1", dest, offsets(tc.delivered, int64(len(hello)))...)
			wantHolderStatus(t, park, http.StatusOK)
			if got := park.resp.Header.Get(holderDownOffsetHeader); got != "5" {
				t.Fatalf("park Down-Offset = %q, want 5", got)
			}
			if tc.wantResume {
				eventually(t, "a resume", func() bool { return env.client.resumeCalls.Load() == 1 })
				return
			}
			time.Sleep(100 * time.Millisecond)
			if n := env.client.resumeCalls.Load(); n != 0 {
				t.Fatalf("ResumeActor called %d times with nothing pending", n)
			}
		})
	}
}

// A drop closes the upstream at once; nothing resumes the actor for it.
func TestHolderDrop(t *testing.T) {
	env := newHolderTestEnv(t)
	hello := clientHello(t, "up.test")
	up := int64(len(hello))
	accepted, upstreamEnded := make(chan struct{}), make(chan struct{})
	reply := make(chan struct{})
	dest := startUpstream(t, func(c *net.TCPConn) {
		if _, err := io.ReadFull(c, make([]byte, len(hello))); err == nil {
			close(accepted)
		}
		<-reply
		_, _ = c.Write([]byte("late"))
		_, _ = io.Copy(io.Discard, c)
		close(upstreamEnded)
		_ = c.Close()
	})
	owner := env.actorCA.actorCert(t, holderTestActor)
	open := env.do(t, owner, holderOpOpen, "c1", dest)
	wantHolderStatus(t, open, http.StatusOK)
	if _, err := open.Write(hello); err != nil {
		t.Fatal(err)
	}
	<-accepted
	wantHolderStatus(t, env.do(t, owner, holderOpPark, "c1", dest, offsets(0, up)...), http.StatusOK)

	wantHolderStatus(t, env.do(t, env.actorCA.actorCert(t, holderOtherActor), holderOpDrop, "c1", dest), http.StatusForbidden)
	wantHolderStatus(t, env.do(t, owner, holderOpDrop, "c1", dest), http.StatusOK)
	close(reply)
	select {
	case <-upstreamEnded:
	case <-time.After(5 * time.Second):
		t.Fatal("dropped upstream was not closed")
	}
	if n := env.holder.connCount(); n != 0 {
		t.Fatalf("holder keeps %d connections after the drop", n)
	}
	wantHolderStatus(t, env.do(t, owner, holderOpAttach, "c1", dest, offsets(0, up)...), http.StatusNotFound)
	wantHolderStatus(t, env.do(t, owner, holderOpDrop, "c1", dest), http.StatusNotFound)
	if n := env.client.resumeCalls.Load(); n != 0 {
		t.Fatalf("ResumeActor called %d times for a dropped connection", n)
	}
}

// failingListener fails its second Accept once armed is closed.
type failingListener struct {
	net.Listener
	armed chan struct{}
	calls atomic.Int32
}

func (l *failingListener) Accept() (net.Conn, error) {
	if l.calls.Add(1) == 2 {
		<-l.armed
		return nil, &net.OpError{Op: "accept", Net: "tcp", Err: syscall.EMFILE}
	}
	return l.Listener.Accept()
}

// A failed Accept neither stops the holder nor drops held connections.
func TestHolderSurvivesAcceptError(t *testing.T) {
	lis := &failingListener{Listener: listenLoopback(t), armed: make(chan struct{})}
	env := newHolderTestEnvWith(t, HolderConfig{}, lis)
	dest := startUpstream(t, func(c *net.TCPConn) { _, _ = io.Copy(c, c); _ = c.Close() })
	cert := env.actorCA.actorCert(t, holderTestActor)
	held := env.do(t, cert, holderOpOpen, "c1", dest)
	wantHolderStatus(t, held, http.StatusOK)

	close(lis.armed)
	eventually(t, "the failed Accept", func() bool { return lis.calls.Load() >= 3 })

	wantHolderStatus(t, env.do(t, cert, holderOpOpen, "c2", dest), http.StatusOK)
	hello := string(clientHello(t, "up.test"))
	if _, err := io.WriteString(held, hello); err != nil {
		t.Fatal(err)
	}
	if got := readN(t, held, len(hello)); got != hello {
		t.Fatalf("held connection echoed %q, want the ClientHello", got)
	}
}
