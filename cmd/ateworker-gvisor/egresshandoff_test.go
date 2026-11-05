//go:build linux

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
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"go.ate.dev/substrate/internal/ateworker/actornet"
	"go.ate.dev/substrate/internal/atunnel/egress"
	"go.ate.dev/substrate/internal/linuxsys"
	"go.ate.dev/substrate/internal/netns"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.ate.dev/substrate/internal/roottest"
	"go.ate.dev/substrate/internal/tcprepair"
	"go.ate.dev/substrate/internal/testcert"
	"golang.org/x/sys/unix"
)

func TestHoldEgressRequested(t *testing.T) {
	spec := func(envs ...[]string) *ateworkerpb.WorkloadSpec {
		s := &ateworkerpb.WorkloadSpec{}
		for _, env := range envs {
			s.Containers = append(s.Containers, &ateworkerpb.Container{ContainerSpec: &ateworkerpb.ContainerSpec{Env: env}})
		}
		return s
	}
	for _, tc := range []struct {
		name string
		spec *ateworkerpb.WorkloadSpec
		want bool
	}{
		{"no spec", nil, false},
		{"no env", spec(nil), false},
		{"set on a later container", spec([]string{"A=1"}, []string{"B=2", "ATE_POC_HOLD_EGRESS=1"}), true},
		{"other value", spec([]string{"ATE_POC_HOLD_EGRESS=true"}), false},
		{"prefix only", spec([]string{"ATE_POC_HOLD_EGRESS_X=1"}), false},
	} {
		if got := holdEgressRequested(tc.spec); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestEgressHandoffFile(t *testing.T) {
	dir := t.TempDir()
	if _, err := readEgressHandoff(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing file: got %v, want ErrNotExist", err)
	}
	// Restore treats a missing file as nothing to do, before touching the namespace.
	if r := restoreEgress(context.Background(), "uid", -1, dir); r != nil {
		t.Fatalf("restoreEgress without a file returned %+v", r)
	}

	want := &egressHandoff{Version: egressHandoffVersion, Conns: []egressHandoffConn{{
		ID: "abc", Destination: "10.96.1.2:80", UpSent: 123, DownWritten: 456,
		TCP: &tcprepair.State{SendSeq: 7, SendQueue: []byte("queued"), Unsent: 2},
	}}}
	if err := writeEgressHandoff(dir, want); err != nil {
		t.Fatal(err)
	}
	files, err := listSnapshotFiles(dir)
	if err != nil || len(files) != 1 || files[0] != egressHandoffFileName {
		t.Fatalf("snapshot files %v, %v; want the handoff file shipped", files, err)
	}
	got, err := readEgressHandoff(dir)
	if err != nil {
		t.Fatal(err)
	}
	if c := got.Conns[0]; len(got.Conns) != 1 || c.ID != "abc" || c.Destination != "10.96.1.2:80" ||
		c.UpSent != 123 || c.DownWritten != 456 || c.TCP.SendSeq != 7 || string(c.TCP.SendQueue) != "queued" || c.TCP.Unsent != 2 {
		t.Fatalf("round trip: got %+v", got)
	}

	if err := os.WriteFile(filepath.Join(dir, egressHandoffFileName), []byte(`{"version":2,"conns":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readEgressHandoff(dir); err == nil {
		t.Fatal("version 2 was accepted")
	}
}

const (
	handoffTestUID         = "e0000000-0000-0000-0000-00000000000e"
	handoffTestDestination = "93.184.216.34:443"
	handoffTestEgressPort  = 15001
)

// An actor's egress connection survives two suspend/resume cycles, each onto
// a new worker: real sandbox networks, hold-mode atunnel, TCP_REPAIR and the
// handoff file, with a fake holder. The actor is a kernel socket in the
// runtime namespace; its "sandbox save and restore" is a TCP_REPAIR dump and
// restore into the next worker's runtime namespace. Data is pending in both
// directions at every suspend and must arrive exactly once, in order.
func TestEgressHandoffAcrossWorkers(t *testing.T) {
	roottest.Require(t, "creates network namespaces and uses TCP_REPAIR")
	env := newHandoffTestEnv(t)
	w := env.startWorker(t)
	client := w.dialActor(t)
	upstream := env.acceptUpstream(t)

	var down, up bytes.Buffer // everything the upstream sent and the actor sent
	send := func(conn *net.TCPConn, buf *bytes.Buffer, data []byte) {
		t.Helper()
		buf.Write(data)
		writeAll(t, conn, data)
	}
	var clientRead, upstreamRead int
	expect := func(conn *net.TCPConn, all *bytes.Buffer, read *int, n int, what string) {
		t.Helper()
		got := readExactly(t, conn, n, what)
		if want := all.Bytes()[*read : *read+n]; !bytes.Equal(got, want) {
			t.Fatalf("%s: bytes %d-%d differ", what, *read, *read+n)
		}
		*read += n
	}

	send(client, &up, []byte("POST /v1/chat HTTP/1.1\r\n\r\n"))
	expect(upstream, &up, &upstreamRead, up.Len(), "request")
	send(upstream, &down, []byte("HTTP/1.1 200 OK\r\n\r\n"))
	expect(client, &down, &clientRead, down.Len()-clientRead, "response head")

	for cycle := 1; cycle <= 2; cycle++ {
		// The actor reads only part of a large response, so bytes sit in
		// every buffer on the way, and has a request that is in flight.
		send(upstream, &down, pattern(cycle, 3<<20))
		expect(client, &down, &clientRead, 64<<10, "response before suspend")
		send(client, &up, pattern(cycle+10, 4000))
		expect(upstream, &up, &upstreamRead, 4000, "request before suspend")

		// CheckpointWorkload: Freeze and lock, Deactivate, runsc checkpoint,
		// dump, terminate.
		dir := t.TempDir()
		frozen := freezeEgress(context.Background(), w.proxy, handoffTestUID, w.session.Network.GatewayNetNS)
		if frozen == nil || len(frozen.conns) != 1 {
			t.Fatalf("cycle %d: freezeEgress returned %+v; want one connection", cycle, frozen)
		}
		frozenConn := frozen.conns[0].Conn
		if v := socketInt(t, frozenConn, func(fd int) (int, error) {
			return unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_KEEPALIVE)
		}); v != 0 {
			t.Fatalf("cycle %d: frozen socket keeps SO_KEEPALIVE=%d", cycle, v)
		}
		// Sent by the actor after the lock: it queues in the frozen socket
		// and travels in the dump, so no retransmission is needed after the
		// restore (gVisor restores its timers disabled).
		send(client, &up, pattern(cycle+20, 3000))
		waitUntil(t, "the post-lock bytes to queue in the frozen socket", func() bool {
			return socketInt(t, frozenConn, func(fd int) (int, error) { return unix.IoctlGetInt(fd, unix.SIOCINQ) }) == 3000
		})
		if err := w.proxy.Deactivate(context.Background(), handoffTestUID); err != nil {
			t.Fatal(err)
		}
		actorState := dumpActor(t, client)
		frozen.dump(context.Background(), dir)
		w.stop()
		frozen.release()
		handoff, err := readEgressHandoff(dir)
		if err != nil || len(handoff.Conns) != 1 || handoff.Conns[0].TCP == nil {
			t.Fatalf("cycle %d: handoff file %+v, %v", cycle, handoff, err)
		}
		t.Logf("cycle %d: handed off conn %s up %d down %d, send queue %d (unsent %d), receive queue %d",
			cycle, handoff.Conns[0].ID, handoff.Conns[0].UpSent, handoff.Conns[0].DownWritten,
			len(handoff.Conns[0].TCP.SendQueue), handoff.Conns[0].TCP.Unsent, len(handoff.Conns[0].TCP.RecvQueue))
		if !bytes.Equal(handoff.Conns[0].TCP.RecvQueue, up.Bytes()[up.Len()-3000:]) {
			t.Fatalf("cycle %d: receive queue of %d bytes is not what the actor sent after the lock", cycle, len(handoff.Conns[0].TCP.RecvQueue))
		}

		// The upstream keeps answering while the actor is suspended.
		send(upstream, &down, pattern(cycle+30, 500<<10))

		// RestoreWorkload on another worker: restore and lock before runsc,
		// runsc restore, then adopt.
		w = env.startWorker(t)
		restored := restoreEgress(context.Background(), handoffTestUID, w.session.Network.GatewayNetNS, dir)
		if restored == nil || len(restored.conns) != 1 {
			t.Fatalf("cycle %d: restoreEgress returned %+v; want one connection", cycle, restored)
		}
		client = restoreActor(t, w.session.Network.RuntimeNetNS, actorState)
		restored.adopt(context.Background(), w.proxy)

		expect(client, &down, &clientRead, down.Len()-clientRead, "response after resume")
		expect(upstream, &up, &upstreamRead, up.Len()-upstreamRead, "request after resume")
		send(upstream, &down, []byte("live down"))
		expect(client, &down, &clientRead, len("live down"), "live response")
		send(client, &up, []byte("live up"))
		expect(upstream, &up, &upstreamRead, len("live up"), "live request")
	}

	// Closes in both directions still go through.
	if err := upstream.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	expectEOF(t, client, "actor")
	if err := client.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	expectEOF(t, upstream, "upstream")
	if n := env.holder.attaches(); n != 2 {
		t.Errorf("holder saw %d attaches, want 2", n)
	}
}

// A failed checkpoint leaves the actor running: its frozen connection is
// unlocked and closed, so the actor sees it end instead of hanging, and the
// holder drops its upstream.
func TestEgressHandoffAbortClosesConnections(t *testing.T) {
	roottest.Require(t, "creates network namespaces and uses TCP_REPAIR")
	env := newHandoffTestEnv(t)
	w := env.startWorker(t)
	client := w.dialActor(t)
	upstream := env.acceptUpstream(t)
	writeAll(t, upstream, []byte("hello"))
	readExactly(t, client, 5, "hello")

	frozen := freezeEgress(context.Background(), w.proxy, handoffTestUID, w.session.Network.GatewayNetNS)
	if frozen == nil || len(frozen.conns) != 1 {
		t.Fatalf("freezeEgress returned %+v; want one connection", frozen)
	}
	frozen.abort(context.Background())
	frozen.release()
	_ = client.SetReadDeadline(time.Now().Add(30 * time.Second))
	_, err := client.Read(make([]byte, 1))
	if !errors.Is(err, io.EOF) && !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("actor read after abort: got %v, want EOF or a reset", err)
	}
	if n := env.holder.dropped(); n != 1 {
		t.Errorf("holder saw %d drops, want 1", n)
	}
	_ = upstream.SetReadDeadline(time.Now().Add(30 * time.Second))
	if _, err := io.ReadAll(upstream); err != nil && !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("upstream after the drop: %v, want it closed", err)
	}
}

func socketInt(t *testing.T, conn *net.TCPConn, get func(fd int) (int, error)) int {
	t.Helper()
	raw, err := conn.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var v int
	var getErr error
	if err := raw.Control(func(fd uintptr) { v, getErr = get(int(fd)) }); err != nil {
		t.Fatal(err)
	}
	if getErr != nil {
		t.Fatal(getErr)
	}
	return v
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func pattern(seed, n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(seed*31 + i*7 + i/251)
	}
	return b
}

func writeAll(t *testing.T, conn *net.TCPConn, data []byte) {
	t.Helper()
	_ = conn.SetWriteDeadline(time.Now().Add(30 * time.Second))
	if _, err := conn.Write(data); err != nil {
		t.Fatalf("write: %v", err)
	}
}

func readExactly(t *testing.T, conn *net.TCPConn, n int, what string) []byte {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(30 * time.Second))
	buf := make([]byte, n)
	if got, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("%s: read %d of %d bytes: %v", what, got, n, err)
	}
	return buf
}

func expectEOF(t *testing.T, conn *net.TCPConn, what string) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(30 * time.Second))
	if n, err := conn.Read(make([]byte, 1)); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("%s: got %d bytes, %v; want EOF", what, n, err)
	}
}

// dumpActor stands in for the sandbox save: the actor's side of the
// connection is captured without a FIN or reset.
func dumpActor(t *testing.T, client *net.TCPConn) *tcprepair.State {
	t.Helper()
	st, err := tcprepair.DumpConn(client)
	if err != nil {
		t.Fatalf("dumping the actor socket: %v", err)
	}
	return st
}

// restoreActor stands in for runsc restore in the new runtime namespace.
func restoreActor(t *testing.T, ns netns.Handle, st *tcprepair.State) *net.TCPConn {
	t.Helper()
	conn, tail, err := tcprepair.Restore(context.Background(), ns, st)
	if err != nil {
		t.Fatalf("restoring the actor socket: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if len(tail) > 0 {
		writeAll(t, conn, tail)
	}
	return conn
}

type handoffTestEnv struct {
	holder     *testHolder
	upstreamLn *net.TCPListener
	trustPath  string
	clientCert tls.Certificate
}

func newHandoffTestEnv(t *testing.T) *handoffTestEnv {
	t.Helper()
	serverTLS := testcert.NewServerTLS(t, net.IPv4(127, 0, 0, 1))
	cert, err := tls.X509KeyPair(serverTLS.Certificate, serverTLS.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	trustPath := filepath.Join(t.TempDir(), "trust.pem")
	if err := os.WriteFile(trustPath, serverTLS.RootCA, 0o600); err != nil {
		t.Fatal(err)
	}
	ln, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	env := &handoffTestEnv{upstreamLn: ln, trustPath: trustPath, clientCert: cert}
	env.holder = newTestHolder(t, cert, func() (net.Conn, error) { return net.Dial("tcp", ln.Addr().String()) })
	return env
}

func (env *handoffTestEnv) acceptUpstream(t *testing.T) *net.TCPConn {
	t.Helper()
	_ = env.upstreamLn.SetDeadline(time.Now().Add(30 * time.Second))
	conn, err := env.upstreamLn.AcceptTCP()
	if err != nil {
		t.Fatalf("accepting the holder's upstream connection: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// handoffWorker is one worker hosting the actor: its own Proxy and a fresh
// sandbox network, as hostActor and ActivateEgress build them.
type handoffWorker struct {
	proxy   *egress.Proxy
	session *actornet.SandboxSession
}

func (env *handoffTestEnv) startWorker(t *testing.T) *handoffWorker {
	t.Helper()
	ctx := context.Background()
	proxy, err := egress.New(linuxsys.TCPOriginalDestination)
	if err != nil {
		t.Fatal(err)
	}
	session, err := actornet.ServeSandbox(ctx, actornet.SandboxNetworkConfig{
		ActorUID: handoffTestUID, Veth: true, EgressPort: handoffTestEgressPort,
	}, proxy, nil)
	if err != nil {
		t.Fatalf("ServeSandbox: %v", err)
	}
	w := &handoffWorker{proxy: proxy, session: session}
	t.Cleanup(w.stop)
	holder, err := egress.NewHolderClient(egress.HolderConfig{
		Address:              env.holder.addr,
		ServerName:           "127.0.0.1",
		TrustBundlePath:      env.trustPath,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &env.clientCert, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := proxy.ActivateWithHolder(handoffTestUID, noGateway{t}, holder, fixedCertificate{}, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	return w
}

// stop is terminateWorkload's part: deactivate egress, then unhost.
func (w *handoffWorker) stop() {
	_ = w.proxy.Deactivate(context.Background(), handoffTestUID)
	_ = w.session.Close(context.Background())
}

func (w *handoffWorker) dialActor(t *testing.T) *net.TCPConn {
	t.Helper()
	var client *net.TCPConn
	if err := netns.Do(context.Background(), w.session.Network.RuntimeNetNS, func(context.Context) error {
		c, err := net.DialTimeout("tcp", handoffTestDestination, 10*time.Second)
		if err != nil {
			return err
		}
		client = c.(*net.TCPConn)
		return nil
	}); err != nil {
		t.Fatalf("dialing %s from the runtime namespace: %v", handoffTestDestination, err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

type noGateway struct{ t *testing.T }

func (g noGateway) DialContext(context.Context, string) (net.Conn, error) {
	g.t.Error("hold mode dialed the egress gateway")
	return nil, errors.New("hold mode must not use the gateway")
}

func (noGateway) Close() error { return nil }

type fixedCertificate struct{}

func (fixedCertificate) MintWorkerCertificate(context.Context) (time.Time, error) {
	return time.Now().Add(time.Hour), nil
}

// testHolder implements the holder side of the SPEC protocol in process,
// retaining every upstream byte.
type testHolder struct {
	addr string
	dial func() (net.Conn, error)

	mu       sync.Mutex
	conns    map[string]*testHeldConn
	attached int
	drops    int
}

type testHeldConn struct {
	upstream *net.TCPConn

	mu          sync.Mutex
	cond        *sync.Cond
	retained    []byte
	upstreamEOF bool
	upRecv      int64
	session     *testHolderSession
}

type testHolderSession struct {
	conn       *tls.Conn
	pos        int64
	stopped    bool
	writerDone chan struct{}
	readerDone chan struct{}
}

func newTestHolder(t *testing.T, cert tls.Certificate, dial func() (net.Conn, error)) *testHolder {
	t.Helper()
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
		ClientAuth:   tls.RequireAnyClientCert,
		NextProtos:   []string{"http/1.1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	h := &testHolder{addr: ln.Addr().String(), dial: dial, conns: map[string]*testHeldConn{}}
	t.Cleanup(func() {
		_ = ln.Close()
		h.mu.Lock()
		defer h.mu.Unlock()
		for _, c := range h.conns {
			_ = c.upstream.Close()
			c.mu.Lock()
			if c.session != nil {
				_ = c.session.conn.NetConn().Close()
			}
			c.mu.Unlock()
		}
	})
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go h.serve(conn.(*tls.Conn))
		}
	}()
	return h
}

func (h *testHolder) attaches() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.attached
}

func (h *testHolder) dropped() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.drops
}

func reply(conn *tls.Conn, status int, header http.Header) {
	var b bytes.Buffer
	fmt.Fprintf(&b, "HTTP/1.1 %d %s\r\n", status, http.StatusText(status))
	_ = header.Write(&b)
	b.WriteString("\r\n")
	_, _ = conn.Write(b.Bytes())
}

func (h *testHolder) serve(conn *tls.Conn) {
	br := bufio.NewReader(conn)
	req, err := http.ReadRequest(br)
	if err != nil || req.Method != http.MethodConnect {
		_ = conn.Close()
		return
	}
	id := req.Header.Get("Ate-Conn-Id")
	h.mu.Lock()
	c := h.conns[id]
	h.mu.Unlock()
	switch op := req.Header.Get("Ate-Holder-Op"); {
	case op == "open":
		upstream, err := h.dial()
		if err != nil {
			reply(conn, http.StatusBadGateway, nil)
			_ = conn.Close()
			return
		}
		c := &testHeldConn{upstream: upstream.(*net.TCPConn)}
		c.cond = sync.NewCond(&c.mu)
		h.mu.Lock()
		h.conns[id] = c
		h.mu.Unlock()
		reply(conn, http.StatusOK, nil)
		go c.readUpstream()
		c.mu.Lock()
		c.startSessionLocked(conn, br, 0)
		c.mu.Unlock()
	case c == nil:
		reply(conn, http.StatusNotFound, nil)
		_ = conn.Close()
	case op == "park":
		upOffset, _ := strconv.ParseInt(req.Header.Get("Ate-Up-Offset"), 10, 64)
		deadline := time.Now().Add(5 * time.Second)
		c.mu.Lock()
		for c.upRecv < upOffset && time.Now().Before(deadline) {
			c.mu.Unlock()
			time.Sleep(5 * time.Millisecond)
			c.mu.Lock()
		}
		down := c.parkLocked()
		status := http.StatusOK
		if c.upRecv != upOffset {
			status = http.StatusConflict
		}
		c.mu.Unlock()
		reply(conn, status, http.Header{"Ate-Down-Offset": {strconv.FormatInt(down, 10)}})
		_ = conn.Close()
	case op == "attach":
		downOffset, err1 := strconv.ParseInt(req.Header.Get("Ate-Down-Offset"), 10, 64)
		upOffset, err2 := strconv.ParseInt(req.Header.Get("Ate-Up-Offset"), 10, 64)
		c.mu.Lock()
		c.parkLocked()
		if err1 != nil || err2 != nil || upOffset != c.upRecv || downOffset > int64(len(c.retained)) {
			upRecv := c.upRecv
			c.mu.Unlock()
			reply(conn, http.StatusConflict, http.Header{"Ate-Up-Offset": {strconv.FormatInt(upRecv, 10)}})
			_ = conn.Close()
			return
		}
		reply(conn, http.StatusOK, http.Header{"Ate-Up-Offset": {strconv.FormatInt(c.upRecv, 10)}})
		c.startSessionLocked(conn, br, downOffset)
		c.mu.Unlock()
		h.mu.Lock()
		h.attached++
		h.mu.Unlock()
	case op == "drop":
		_ = c.upstream.Close()
		c.mu.Lock()
		c.parkLocked()
		c.mu.Unlock()
		h.mu.Lock()
		delete(h.conns, id)
		h.drops++
		h.mu.Unlock()
		reply(conn, http.StatusOK, nil)
		_ = conn.Close()
	default:
		reply(conn, http.StatusBadRequest, nil)
		_ = conn.Close()
	}
}

func (c *testHeldConn) readUpstream() {
	buf := make([]byte, 64<<10)
	for {
		n, err := c.upstream.Read(buf)
		c.mu.Lock()
		c.retained = append(c.retained, buf[:n]...)
		if err != nil {
			c.upstreamEOF = true
		}
		c.cond.Broadcast()
		c.mu.Unlock()
		if err != nil {
			return
		}
	}
}

// parkLocked stops the current data session and returns its down offset.
func (c *testHeldConn) parkLocked() int64 {
	s := c.session
	if s == nil {
		return 0
	}
	c.session = nil
	s.stopped = true
	c.cond.Broadcast()
	c.mu.Unlock()
	_ = s.conn.NetConn().Close()
	<-s.writerDone
	<-s.readerDone
	c.mu.Lock()
	return s.pos
}

func (c *testHeldConn) startSessionLocked(conn *tls.Conn, br *bufio.Reader, from int64) {
	s := &testHolderSession{conn: conn, pos: from, writerDone: make(chan struct{}), readerDone: make(chan struct{})}
	c.session = s
	go func() {
		defer close(s.writerDone)
		c.mu.Lock()
		defer c.mu.Unlock()
		for {
			for !s.stopped && s.pos >= int64(len(c.retained)) && !c.upstreamEOF {
				c.cond.Wait()
			}
			if s.stopped {
				return
			}
			if s.pos >= int64(len(c.retained)) {
				c.mu.Unlock()
				_ = conn.CloseWrite()
				c.mu.Lock()
				return
			}
			chunk := c.retained[s.pos:]
			c.mu.Unlock()
			n, err := conn.Write(chunk)
			c.mu.Lock()
			s.pos += int64(n)
			if err != nil {
				return
			}
		}
	}()
	go func() {
		defer close(s.readerDone)
		buf := make([]byte, 32<<10)
		for {
			n, err := br.Read(buf)
			if n > 0 {
				if _, werr := c.upstream.Write(buf[:n]); werr != nil {
					return
				}
				c.mu.Lock()
				c.upRecv += int64(n)
				c.mu.Unlock()
			}
			if err != nil {
				c.mu.Lock()
				stopped := s.stopped
				c.mu.Unlock()
				if !stopped {
					// A data conn that ends while not parked is a real close.
					if errors.Is(err, io.EOF) {
						_ = c.upstream.CloseWrite()
					} else {
						_ = c.upstream.Close()
					}
				}
				return
			}
		}
	}()
}
