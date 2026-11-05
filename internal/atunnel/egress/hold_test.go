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
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"
)

const holdTestDestination = "192.0.2.10:80"

// fakeHolder implements the holder side of the hold protocol in process.
type fakeHolder struct {
	t    *testing.T
	addr string
	// dial opens the upstream for a destination.
	dial func(destination string) (net.Conn, error)

	mu    sync.Mutex
	conns map[string]*fakeHeldConn
	ops   []fakeHolderOp
}

type fakeHolderOp struct {
	op, id, destination string
	header, respHeader  http.Header
	status              int
}

type fakeHeldConn struct {
	id, destination string
	upstream        *net.TCPConn

	mu          sync.Mutex
	cond        *sync.Cond
	retained    []byte
	upstreamEOF bool
	upRecv      int64
	parked      bool
	session     *fakeSession
	// endErr is how a data conn ended while not parked.
	endErr error
}

type fakeSession struct {
	conn       net.Conn
	pos        int64
	stopped    bool
	writerDone chan struct{}
	readerDone chan struct{}
}

func newFakeHolder(t *testing.T, ca *testCA, dial func(string) (net.Conn, error)) *fakeHolder {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	clientCAs := x509.NewCertPool()
	clientCAs.AppendCertsFromPEM(ca.certPEM)
	tlsListener := tls.NewListener(listener, &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{issueDNSCertificate(t, ca, "egress.test")},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    clientCAs,
		NextProtos:   []string{"http/1.1"},
	})
	h := &fakeHolder{t: t, addr: listener.Addr().String(), dial: dial, conns: map[string]*fakeHeldConn{}}
	t.Cleanup(func() {
		_ = tlsListener.Close()
		h.mu.Lock()
		defer h.mu.Unlock()
		for _, c := range h.conns {
			_ = c.upstream.Close()
			c.mu.Lock()
			if c.session != nil {
				_ = c.session.conn.Close()
			}
			c.mu.Unlock()
		}
	})
	go func() {
		for {
			conn, err := tlsListener.Accept()
			if err != nil {
				return
			}
			go h.serve(conn)
		}
	}()
	return h
}

func (h *fakeHolder) record(req *http.Request, status int, respHeader http.Header) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ops = append(h.ops, fakeHolderOp{
		op: req.Header.Get(holderOpHeader), id: req.Header.Get(holderConnIDHeader),
		destination: req.Host, header: req.Header.Clone(), respHeader: respHeader, status: status,
	})
}

func (h *fakeHolder) opsSnapshot() []fakeHolderOp {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]fakeHolderOp(nil), h.ops...)
}

func (h *fakeHolder) conn(id string) *fakeHeldConn {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.conns[id]
}

func (h *fakeHolder) reply(conn net.Conn, req *http.Request, status int, header http.Header) {
	h.record(req, status, header)
	var b bytes.Buffer
	fmt.Fprintf(&b, "HTTP/1.1 %d %s\r\n", status, http.StatusText(status))
	_ = header.Write(&b)
	b.WriteString("\r\n")
	_, _ = conn.Write(b.Bytes())
}

func (h *fakeHolder) serve(conn net.Conn) {
	br := bufio.NewReader(conn)
	req, err := http.ReadRequest(br)
	if err != nil {
		_ = conn.Close()
		return
	}
	if req.Method != http.MethodConnect {
		h.reply(conn, req, http.StatusMethodNotAllowed, nil)
		_ = conn.Close()
		return
	}
	id := req.Header.Get(holderConnIDHeader)
	switch req.Header.Get(holderOpHeader) {
	case holderOpOpen:
		upstream, err := h.dial(req.Host)
		if err != nil {
			h.reply(conn, req, http.StatusBadGateway, nil)
			_ = conn.Close()
			return
		}
		c := &fakeHeldConn{id: id, destination: req.Host, upstream: upstream.(*net.TCPConn)}
		c.cond = sync.NewCond(&c.mu)
		h.mu.Lock()
		h.conns[id] = c
		h.mu.Unlock()
		h.reply(conn, req, http.StatusOK, nil)
		go c.readUpstream()
		c.mu.Lock()
		c.startSessionLocked(conn, br, 0)
		c.mu.Unlock()
	case holderOpPark:
		c := h.conn(id)
		if c == nil {
			h.reply(conn, req, http.StatusNotFound, nil)
			_ = conn.Close()
			return
		}
		upOffset, _ := strconv.ParseInt(req.Header.Get(holderUpOffsetHeader), 10, 64)
		deadline := time.Now().Add(5 * time.Second)
		for {
			c.mu.Lock()
			got := c.upRecv
			c.mu.Unlock()
			if got >= upOffset || time.Now().After(deadline) {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		c.mu.Lock()
		down := c.parkLocked()
		matched := c.upRecv == upOffset
		c.mu.Unlock()
		status := http.StatusOK
		if !matched {
			status = http.StatusConflict
		}
		h.reply(conn, req, status, http.Header{holderDownOffsetHeader: {strconv.FormatInt(down, 10)}})
		_ = conn.Close()
	case holderOpAttach:
		c := h.conn(id)
		if c == nil {
			h.reply(conn, req, http.StatusNotFound, nil)
			_ = conn.Close()
			return
		}
		downOffset, err1 := strconv.ParseInt(req.Header.Get(holderDownOffsetHeader), 10, 64)
		upOffset, err2 := strconv.ParseInt(req.Header.Get(holderUpOffsetHeader), 10, 64)
		c.mu.Lock()
		c.parkLocked()
		if err1 != nil || err2 != nil || upOffset != c.upRecv || downOffset > int64(len(c.retained)) {
			upRecv := c.upRecv
			c.mu.Unlock()
			h.reply(conn, req, http.StatusConflict, http.Header{holderUpOffsetHeader: {strconv.FormatInt(upRecv, 10)}})
			_ = conn.Close()
			return
		}
		h.reply(conn, req, http.StatusOK, http.Header{holderUpOffsetHeader: {strconv.FormatInt(c.upRecv, 10)}})
		c.parked = false
		c.startSessionLocked(conn, br, downOffset)
		c.mu.Unlock()
	case holderOpDrop:
		c := h.conn(id)
		if c == nil {
			h.reply(conn, req, http.StatusNotFound, nil)
			_ = conn.Close()
			return
		}
		// Upstream first: it unblocks a session reader stuck writing to it.
		_ = c.upstream.Close()
		c.mu.Lock()
		c.parkLocked()
		c.mu.Unlock()
		h.mu.Lock()
		delete(h.conns, id)
		h.mu.Unlock()
		h.reply(conn, req, http.StatusOK, nil)
		_ = conn.Close()
	default:
		h.reply(conn, req, http.StatusBadRequest, nil)
		_ = conn.Close()
	}
}

func (c *fakeHeldConn) readUpstream() {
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
func (c *fakeHeldConn) parkLocked() int64 {
	c.parked = true
	s := c.session
	if s == nil {
		return 0
	}
	c.session = nil
	s.stopped = true
	c.cond.Broadcast()
	c.mu.Unlock()
	_ = s.conn.(*tls.Conn).NetConn().Close()
	<-s.writerDone
	<-s.readerDone
	c.mu.Lock()
	return s.pos
}

func (c *fakeHeldConn) startSessionLocked(conn net.Conn, br *bufio.Reader, from int64) {
	s := &fakeSession{conn: conn, pos: from, writerDone: make(chan struct{}), readerDone: make(chan struct{})}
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
				// Upstream EOF and everything written.
				c.mu.Unlock()
				_ = conn.(*tls.Conn).CloseWrite()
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
				if !stopped {
					c.endErr = err
				}
				c.mu.Unlock()
				if stopped {
					return
				}
				// A data conn that ends while not parked is a real close.
				if errors.Is(err, io.EOF) {
					_ = c.upstream.CloseWrite()
				} else {
					_ = c.upstream.Close()
				}
				return
			}
		}
	}()
}

type holdTestEnv struct {
	ca         *testCA
	holder     *fakeHolder
	upstreamLn net.Listener
	trustPath  string
	actorCert  tls.Certificate
}

func newHoldTestEnv(t *testing.T) *holdTestEnv {
	t.Helper()
	ca := newTestCA(t)
	upstreamLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = upstreamLn.Close() })
	trustPath := filepath.Join(t.TempDir(), "trust.pem")
	if err := os.WriteFile(trustPath, ca.certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	env := &holdTestEnv{
		ca:         ca,
		upstreamLn: upstreamLn,
		trustPath:  trustPath,
		actorCert: ca.issue(t, "spiffe://substrate-actor.local/worker-for-actor/team/actor",
			[]x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}),
	}
	env.holder = newFakeHolder(t, ca, func(string) (net.Conn, error) {
		return net.Dial("tcp", upstreamLn.Addr().String())
	})
	return env
}

// startProxy starts a Proxy in hold mode with its own actor listener, like a
// worker hosting the actor.
func (env *holdTestEnv) startProxy(t *testing.T) (*Proxy, net.Listener) {
	t.Helper()
	proxy, err := New(func(conn net.Conn) (string, error) {
		// Small buffers fill the actor's window quickly.
		_ = conn.(*net.TCPConn).SetWriteBuffer(16 << 10)
		return holdTestDestination, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serve, err := proxy.Bind(testActorUID)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = serve(ctx, listener) }()

	holder, err := NewHolderClient(HolderConfig{
		Address:              env.holder.addr,
		ServerName:           "egress.test",
		TrustBundlePath:      env.trustPath,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &env.actorCert, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	gateway := tunnelDialerFunc(func(context.Context, string) (net.Conn, error) {
		t.Error("hold mode dialed the gateway")
		return nil, errors.New("hold mode must not use the gateway")
	})
	source := fakeActorCertificateSource{expiresAt: time.Now().Add(time.Hour)}
	if err := proxy.ActivateWithHolder(testActorUID, gateway, holder, source, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = proxy.Deactivate(context.Background(), testActorUID) })
	return proxy, listener
}

// dialActor connects an "actor app" socket with a small receive buffer.
func dialActor(t *testing.T, address string) *net.TCPConn {
	t.Helper()
	d := net.Dialer{Control: func(_, _ string, raw syscall.RawConn) error {
		var serr error
		if err := raw.Control(func(fd uintptr) {
			serr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, 16<<10)
		}); err != nil {
			return err
		}
		return serr
	}}
	conn, err := d.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn.(*net.TCPConn)
}

// socketPair returns two ends of a loopback TCP connection: the atunnel side
// and the actor side, standing in for a restored connection.
func socketPair(t *testing.T) (atunnelSide, actorSide *net.TCPConn) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	actorSide = dialActor(t, listener.Addr().String())
	conn, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn.(*net.TCPConn), actorSide
}

func (env *holdTestEnv) acceptUpstream(t *testing.T) *net.TCPConn {
	t.Helper()
	type result struct {
		conn net.Conn
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		conn, err := env.upstreamLn.Accept()
		ch <- result{conn, err}
	}()
	r := receiveWithin(t, ch, "the holder to dial the upstream")
	if r.err != nil {
		t.Fatal(r.err)
	}
	t.Cleanup(func() { _ = r.conn.Close() })
	return r.conn.(*net.TCPConn)
}

func holdConns(p *Proxy) []*holdConn {
	p.mu.Lock()
	defer p.mu.Unlock()
	active := p.active[testActorUID]
	if active == nil {
		return nil
	}
	var out []*holdConn
	for _, c := range active.conns {
		out = append(out, c)
	}
	return out
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func onlyHoldConn(t *testing.T, p *Proxy) *holdConn {
	t.Helper()
	var c *holdConn
	waitFor(t, "one registered hold connection", func() bool {
		conns := holdConns(p)
		if len(conns) == 1 {
			c = conns[0]
			return true
		}
		return false
	})
	return c
}

// waitStalled waits until the conn's down counter stops moving, which means
// the actor socket's window is full.
func waitStalled(t *testing.T, c *holdConn) int64 {
	t.Helper()
	last, since := c.downWritten.Load(), time.Now()
	deadline := time.Now().Add(10 * time.Second)
	for time.Since(since) < 500*time.Millisecond {
		if time.Now().After(deadline) {
			t.Fatal("down copy never stalled")
		}
		time.Sleep(20 * time.Millisecond)
		if n := c.downWritten.Load(); n != last {
			last, since = n, time.Now()
		}
	}
	return last
}

func readExactly(t *testing.T, conn net.Conn, n int) []byte {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("reading %d bytes: %v", n, err)
	}
	return buf
}

// expectOpen fails unless conn stays open with nothing more to read.
func expectOpen(t *testing.T, conn net.Conn, what string) {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(300 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	n, err := conn.Read(make([]byte, 1))
	if n != 0 || !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("%s: read = %d, %v; want the connection open and idle", what, n, err)
	}
}

func expectEOF(t *testing.T, conn net.Conn, what string) {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	n, err := conn.Read(make([]byte, 1))
	if n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("%s: read = %d, %v; want EOF", what, n, err)
	}
}

// expectReset fails unless reading conn reports a TCP reset.
func expectReset(t *testing.T, conn net.Conn, what string) {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	n, err := conn.Read(make([]byte, 1))
	if n != 0 || !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("%s: read = %d, %v; want a reset", what, n, err)
	}
}

func TestHoldEgressRequestResponseAndClose(t *testing.T) {
	env := newHoldTestEnv(t)
	proxy, listener := env.startProxy(t)

	app := dialActor(t, listener.Addr().String())
	if _, err := app.Write([]byte("hello upstream")); err != nil {
		t.Fatal(err)
	}
	upstream := env.acceptUpstream(t)
	if got := readExactly(t, upstream, len("hello upstream")); string(got) != "hello upstream" {
		t.Fatalf("upstream got %q", got)
	}
	if _, err := upstream.Write([]byte("hello actor")); err != nil {
		t.Fatal(err)
	}
	if got := readExactly(t, app, len("hello actor")); string(got) != "hello actor" {
		t.Fatalf("actor got %q", got)
	}

	ops := env.holder.opsSnapshot()
	if len(ops) != 1 || ops[0].op != holderOpOpen || ops[0].status != http.StatusOK || ops[0].destination != holdTestDestination {
		t.Fatalf("holder ops = %+v, want one open of %s", ops, holdTestDestination)
	}
	if !regexp.MustCompile(`^[0-9a-f]{32}$`).MatchString(ops[0].id) {
		t.Errorf("connection ID %q is not 128-bit hex", ops[0].id)
	}
	c := onlyHoldConn(t, proxy)
	if c.id != ops[0].id {
		t.Errorf("registered conn ID = %q, want %q", c.id, ops[0].id)
	}

	// Actor half-close reaches the upstream; the upstream's reply and close
	// reach the actor.
	if err := app.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	expectEOF(t, upstream, "upstream after actor CloseWrite")
	if _, err := upstream.Write([]byte("trailer")); err != nil {
		t.Fatal(err)
	}
	if err := upstream.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if got := readExactly(t, app, len("trailer")); string(got) != "trailer" {
		t.Fatalf("actor got %q", got)
	}
	expectEOF(t, app, "actor after upstream close")
	waitFor(t, "the closed conn to leave the registry", func() bool { return len(holdConns(proxy)) == 0 })
	if got := c.upSent.Load(); got != int64(len("hello upstream")) {
		t.Errorf("upSent = %d", got)
	}
	if got := c.downWritten.Load(); got != int64(len("hello actor")+len("trailer")) {
		t.Errorf("downWritten = %d", got)
	}
}

// An actor connection survives two freeze/restore cycles while the upstream
// is mid-response and the actor is not reading. The actor receives the whole
// response exactly once, in order, and the upstream the whole request.
func TestHoldEgressFreezeAndAdopt(t *testing.T) {
	const (
		reqLen1, reqLen2 = 1000, 500
		phase1           = 8 << 20
		phase2           = 1 << 20
		phase3           = 1 << 20
		total            = phase1 + phase2 + phase3
	)
	rng := rand.New(rand.NewChaCha8([32]byte{1}))
	request := make([]byte, reqLen1+reqLen2)
	response := make([]byte, total)
	for _, b := range [][]byte{request, response} {
		for i := range b {
			b[i] = byte(rng.Uint32())
		}
	}

	env := newHoldTestEnv(t)
	release2, release3 := make(chan struct{}), make(chan struct{})
	upstreamReq := make(chan []byte, 2)
	upstreamEOF := make(chan error, 1)
	phase1Written := make(chan struct{})
	go func() {
		conn, err := env.upstreamLn.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		read := func(n int) []byte {
			b := make([]byte, n)
			if _, err := io.ReadFull(conn, b); err != nil {
				return nil
			}
			return b
		}
		upstreamReq <- read(reqLen1)
		_, _ = conn.Write(response[:phase1])
		close(phase1Written)
		<-release2
		_, _ = conn.Write(response[phase1 : phase1+phase2])
		upstreamReq <- read(reqLen2)
		<-release3
		_, _ = conn.Write(response[phase1+phase2:])
		_ = conn.(*net.TCPConn).CloseWrite()
		rest, err := io.ReadAll(conn)
		if err == nil && len(rest) > 0 {
			err = fmt.Errorf("upstream got %d extra request bytes", len(rest))
		}
		upstreamEOF <- err
	}()

	// The bytes the actor app consumed, across all its sockets.
	var appGot []byte

	// Worker 1: the actor sends its request and stops reading mid-response.
	proxy1, listener1 := env.startProxy(t)
	app1 := dialActor(t, listener1.Addr().String())
	if _, err := app1.Write(request[:reqLen1]); err != nil {
		t.Fatal(err)
	}
	if got := receiveWithin(t, upstreamReq, "request part 1"); !bytes.Equal(got, request[:reqLen1]) {
		t.Fatal("upstream got a wrong request part 1")
	}
	receiveWithin(t, phase1Written, "phase 1 of the response")
	c1 := onlyHoldConn(t, proxy1)
	if stalled := waitStalled(t, c1); stalled >= phase1 {
		t.Fatalf("actor window never filled: %d bytes written", stalled)
	}

	frozen, err := proxy1.Freeze(context.Background(), testActorUID)
	if err != nil {
		t.Fatal(err)
	}
	if len(frozen) != 1 {
		t.Fatalf("Freeze returned %d conns, want 1", len(frozen))
	}
	fc := frozen[0]
	if fc.ID != c1.id || fc.Destination != holdTestDestination || fc.UpSent != reqLen1 || fc.Conn == nil {
		t.Fatalf("frozen conn = %+v", fc)
	}
	if fc.DownWritten <= 0 || fc.DownWritten >= phase1 {
		t.Fatalf("frozen DownWritten = %d", fc.DownWritten)
	}
	if len(holdConns(proxy1)) != 0 {
		t.Error("frozen conn is still registered")
	}
	park := env.holder.opsSnapshot()[1]
	if park.op != holderOpPark || park.id != fc.ID || park.status != http.StatusOK ||
		park.header.Get(holderUpOffsetHeader) != strconv.Itoa(reqLen1) ||
		park.header.Get(holderDownOffsetHeader) != strconv.FormatInt(fc.DownWritten, 10) {
		t.Fatalf("holder op = %+v, want park with up offset %d, down offset %d", park, reqLen1, fc.DownWritten)
	}
	t.Logf("freeze 1: actor socket accepted %d bytes, holder wrote %s", fc.DownWritten, park.respHeader.Get(holderDownOffsetHeader))

	// A frozen activation refuses new connections.
	refused := dialActor(t, listener1.Addr().String())
	expectEOF(t, refused, "connection opened during freeze")

	// Neither Freeze nor a later Deactivate closes the actor socket.
	if err := proxy1.Deactivate(context.Background(), testActorUID); err != nil {
		t.Fatal(err)
	}
	app1Got := readExactly(t, app1, int(fc.DownWritten))
	if !bytes.Equal(app1Got, response[:fc.DownWritten]) {
		t.Fatal("actor got wrong bytes before the freeze")
	}
	expectOpen(t, app1, "actor socket after Freeze and Deactivate")
	// The app writes more while frozen; it waits in the atunnel socket's
	// receive queue, which a dump would capture.
	if _, err := app1.Write(request[reqLen1:]); err != nil {
		t.Fatal(err)
	}
	recvQueue := readExactly(t, fc.Conn, reqLen2)
	expectOpen(t, fc.Conn, "atunnel socket after Freeze and Deactivate")
	for _, op := range env.holder.opsSnapshot() {
		if op.op == holderOpOpen && op.id != fc.ID {
			t.Fatal("a connection opened during freeze reached the holder")
		}
	}

	// The upstream continues while parked; the holder keeps it.
	close(release2)
	held := env.holder.conn(fc.ID)
	waitFor(t, "the holder to buffer phase 2", func() bool {
		held.mu.Lock()
		defer held.mu.Unlock()
		return len(held.retained) == phase1+phase2
	})

	// Restore 1 on worker 2. Of the bytes the old socket accepted, pretend the
	// last 96 KiB were still queued: half retransmitted from the repaired send
	// queue, half the unsent tail.
	queued := min(96<<10, fc.DownWritten/2)
	consumed1 := fc.DownWritten - queued
	appGot = append(appGot, app1Got[:consumed1]...)
	sentUnacked := app1Got[consumed1 : consumed1+queued/2]
	tail := app1Got[consumed1+queued/2:]
	_ = app1.Close()
	_ = fc.Conn.Close()

	proxy2, _ := env.startProxy(t)
	socket2, app2 := socketPair(t)
	if _, err := socket2.Write(sentUnacked); err != nil {
		t.Fatal(err)
	}
	if _, err := app2.Write(recvQueue); err != nil {
		t.Fatal(err)
	}
	if err := proxy2.Adopt(testActorUID, []AdoptedConn{{
		ID: fc.ID, Destination: fc.Destination, Conn: socket2,
		UpSent: fc.UpSent, DownWritten: fc.DownWritten, UnsentTail: tail,
	}}); err != nil {
		t.Fatal(err)
	}
	ops := env.holder.opsSnapshot()
	attach := ops[len(ops)-1]
	if attach.op != holderOpAttach || attach.status != http.StatusOK ||
		attach.header.Get(holderDownOffsetHeader) != strconv.FormatInt(fc.DownWritten, 10) ||
		attach.header.Get(holderUpOffsetHeader) != strconv.Itoa(reqLen1) {
		t.Fatalf("holder op = %+v, want attach at down %d, up %d", attach, fc.DownWritten, reqLen1)
	}
	if got := receiveWithin(t, upstreamReq, "request part 2"); !bytes.Equal(got, request[reqLen1:]) {
		t.Fatal("upstream got a wrong request part 2")
	}

	// The actor reads a little, stops again, and is frozen a second time.
	app2Got := readExactly(t, app2, 256<<10)
	c2 := onlyHoldConn(t, proxy2)
	if stalled := waitStalled(t, c2); stalled >= phase1+phase2 {
		t.Fatalf("actor window never filled after restore: %d", stalled)
	}
	frozen, err = proxy2.Freeze(context.Background(), testActorUID)
	if err != nil {
		t.Fatal(err)
	}
	if len(frozen) != 1 || frozen[0].ID != fc.ID || frozen[0].UpSent != reqLen1+reqLen2 {
		t.Fatalf("second Freeze = %+v", frozen)
	}
	fc2 := frozen[0]
	ops = env.holder.opsSnapshot()
	t.Logf("freeze 2: actor socket accepted %d bytes, holder wrote %s", fc2.DownWritten, ops[len(ops)-1].respHeader.Get(holderDownOffsetHeader))
	if err := proxy2.Deactivate(context.Background(), testActorUID); err != nil {
		t.Fatal(err)
	}
	app2Got = append(app2Got, readExactly(t, app2, int(fc2.DownWritten-consumed1)-len(app2Got))...)
	expectOpen(t, app2, "actor socket after the second freeze")
	if !bytes.Equal(app2Got, response[consumed1:fc2.DownWritten]) {
		t.Fatal("actor got wrong bytes between the freezes")
	}

	// The rest of the response and the upstream's EOF arrive while parked.
	close(release3)
	waitFor(t, "the holder to buffer the whole response", func() bool {
		held.mu.Lock()
		defer held.mu.Unlock()
		return len(held.retained) == total && held.upstreamEOF
	})

	// Restore 2 on worker 3, with only an unsent tail queued.
	const queued2 = 10000
	consumed2 := fc2.DownWritten - queued2
	appGot = append(appGot, app2Got[:consumed2-consumed1]...)
	tail2 := app2Got[consumed2-consumed1:]
	_ = app2.Close()
	_ = fc2.Conn.Close()

	proxy3, _ := env.startProxy(t)
	socket3, app3 := socketPair(t)
	if err := proxy3.Adopt(testActorUID, []AdoptedConn{{
		ID: fc2.ID, Destination: fc2.Destination, Conn: socket3,
		UpSent: fc2.UpSent, DownWritten: fc2.DownWritten, UnsentTail: tail2,
	}}); err != nil {
		t.Fatal(err)
	}
	if err := app3.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	app3Got, err := io.ReadAll(app3)
	if err != nil {
		t.Fatalf("reading the rest of the response: %v", err)
	}
	appGot = append(appGot, app3Got...)
	if len(appGot) != total || !bytes.Equal(appGot, response) {
		t.Fatalf("actor got %d bytes, want the %d-byte response exactly once", len(appGot), total)
	}

	// Normal close after a restore.
	if err := app3.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if err := receiveWithin(t, upstreamEOF, "upstream EOF"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the closed conn to leave the registry", func() bool { return len(holdConns(proxy3)) == 0 })
	held.mu.Lock()
	upRecv := held.upRecv
	held.mu.Unlock()
	if upRecv != reqLen1+reqLen2 {
		t.Errorf("holder received %d request bytes, want %d", upRecv, reqLen1+reqLen2)
	}
}

// Freeze is only for hold mode; without a holder it changes nothing.
func TestFreezeRequiresHoldMode(t *testing.T) {
	proxy, err := New(func(net.Conn) (string, error) { return holdTestDestination, nil })
	if err != nil {
		t.Fatal(err)
	}
	if _, err := proxy.Freeze(context.Background(), testActorUID); err == nil {
		t.Error("Freeze of an inactive actor succeeded")
	}
	dialer := tunnelDialerFunc(func(context.Context, string) (net.Conn, error) { return nil, errors.New("unused") })
	source := fakeActorCertificateSource{expiresAt: time.Now().Add(time.Hour)}
	if err := proxy.Activate(testActorUID, dialer, source, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := proxy.Freeze(context.Background(), testActorUID); err == nil {
		t.Error("Freeze without a holder succeeded")
	}
	if proxy.active[testActorUID].frozen {
		t.Error("Freeze without a holder froze the activation")
	}
	if err := proxy.Deactivate(context.Background(), testActorUID); err != nil {
		t.Fatal(err)
	}
}

// Deactivating a live conn resets the holder data conn, so the holder closes
// the upstream instead of taking it for the actor's half-close.
func TestHoldEgressDeactivateResetsHolder(t *testing.T) {
	env := newHoldTestEnv(t)
	proxy, listener := env.startProxy(t)
	app := dialActor(t, listener.Addr().String())
	if _, err := app.Write([]byte("req")); err != nil {
		t.Fatal(err)
	}
	upstream := env.acceptUpstream(t)
	readExactly(t, upstream, 3)
	held := env.holder.conn(onlyHoldConn(t, proxy).id)

	if err := proxy.Deactivate(context.Background(), testActorUID); err != nil {
		t.Fatal(err)
	}
	var endErr error
	waitFor(t, "the holder data conn to end", func() bool {
		held.mu.Lock()
		defer held.mu.Unlock()
		endErr = held.endErr
		return endErr != nil
	})
	if errors.Is(endErr, io.EOF) {
		t.Fatal("holder saw a clean EOF; want a reset")
	}
}

// A holder data conn reset, as the holder sends when the upstream resets,
// resets the actor socket instead of handing it a FIN that could pass for
// the end of a response.
func TestHoldEgressHolderResetResetsActor(t *testing.T) {
	env := newHoldTestEnv(t)
	proxy, listener := env.startProxy(t)
	app := dialActor(t, listener.Addr().String())
	if _, err := app.Write([]byte("req")); err != nil {
		t.Fatal(err)
	}
	upstream := env.acceptUpstream(t)
	readExactly(t, upstream, 3)
	if _, err := upstream.Write([]byte("partial")); err != nil {
		t.Fatal(err)
	}
	readExactly(t, app, len("partial"))

	held := env.holder.conn(onlyHoldConn(t, proxy).id)
	held.mu.Lock()
	raw := held.session.conn.(*tls.Conn).NetConn().(*net.TCPConn)
	held.mu.Unlock()
	_ = raw.SetLinger(0)
	_ = raw.Close()
	expectReset(t, app, "actor after the holder reset its data conn")
}

// A conn whose actor already half-closed is not handed off: Freeze closes it
// and drops it at the holder.
func TestFreezeSkipsHalfClosedConn(t *testing.T) {
	env := newHoldTestEnv(t)
	proxy, listener := env.startProxy(t)
	app := dialActor(t, listener.Addr().String())
	if _, err := app.Write([]byte("req")); err != nil {
		t.Fatal(err)
	}
	upstream := env.acceptUpstream(t)
	readExactly(t, upstream, 3)
	if err := app.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	expectEOF(t, upstream, "upstream after the actor's half-close")
	id := onlyHoldConn(t, proxy).id

	frozen, err := proxy.Freeze(context.Background(), testActorUID)
	if err != nil {
		t.Fatal(err)
	}
	if len(frozen) != 0 {
		t.Fatalf("Freeze handed off %+v, want nothing", frozen)
	}
	ops := env.holder.opsSnapshot()
	for _, op := range ops {
		if op.op == holderOpPark {
			t.Fatalf("a half-closed conn was parked: %+v", op)
		}
	}
	if last := ops[len(ops)-1]; last.op != holderOpDrop || last.id != id || last.status != http.StatusOK {
		t.Fatalf("last holder op = %+v, want a drop of %s", last, id)
	}
	expectReset(t, app, "actor after Freeze")
}

// An attach the holder refuses resets the socket, so the actor does not take
// an EOF for the end of the response, and drops the parked conn, so it does
// not wake the actor later.
func TestAdoptRefusedDropsParkedConn(t *testing.T) {
	env := newHoldTestEnv(t)
	proxy1, listener := env.startProxy(t)
	app := dialActor(t, listener.Addr().String())
	if _, err := app.Write([]byte("req")); err != nil {
		t.Fatal(err)
	}
	readExactly(t, env.acceptUpstream(t), 3)
	frozen, err := proxy1.Freeze(context.Background(), testActorUID)
	if err != nil {
		t.Fatal(err)
	}
	if len(frozen) != 1 {
		t.Fatalf("Freeze returned %d conns, want 1", len(frozen))
	}
	fc := frozen[0]
	_ = fc.Conn.Close()

	proxy2, _ := env.startProxy(t)
	socket, actorSide := socketPair(t)
	if err := proxy2.Adopt(testActorUID, []AdoptedConn{{
		ID: fc.ID, Destination: fc.Destination, Conn: socket, UpSent: fc.UpSent - 1, DownWritten: fc.DownWritten,
	}}); err == nil {
		t.Fatal("Adopt with a wrong up offset succeeded")
	}
	expectReset(t, actorSide, "socket of a failed Adopt")
	ops := env.holder.opsSnapshot()
	if attach := ops[len(ops)-2]; attach.op != holderOpAttach || attach.status != http.StatusConflict {
		t.Fatalf("holder op = %+v, want a refused attach", attach)
	}
	if last := ops[len(ops)-1]; last.op != holderOpDrop || last.id != fc.ID || last.status != http.StatusOK {
		t.Fatalf("last holder op = %+v, want a drop of %s", last, fc.ID)
	}
}

// One conn stuck writing to the holder does not cost the others their park.
func TestFreezeParksEachConnSeparately(t *testing.T) {
	env := newHoldTestEnv(t)
	proxy, listener := env.startProxy(t)

	// The stuck conn's upstream never reads, so its holder session stops
	// reading and atunnel's write to the holder blocks.
	stuckApp := dialActor(t, listener.Addr().String())
	if _, err := stuckApp.Write([]byte("a")); err != nil {
		t.Fatal(err)
	}
	readExactly(t, env.acceptUpstream(t), 1)
	stuck := onlyHoldConn(t, proxy)

	app := dialActor(t, listener.Addr().String())
	if _, err := app.Write([]byte("b")); err != nil {
		t.Fatal(err)
	}
	readExactly(t, env.acceptUpstream(t), 1)
	var healthy *holdConn
	waitFor(t, "the second hold connection", func() bool {
		for _, c := range holdConns(proxy) {
			if c != stuck {
				healthy = c
			}
		}
		return healthy != nil
	})

	go func() { _, _ = stuckApp.Write(make([]byte, 64<<20)) }()
	last, since := stuck.upSent.Load(), time.Now()
	for time.Since(since) < 500*time.Millisecond {
		time.Sleep(20 * time.Millisecond)
		if n := stuck.upSent.Load(); n != last {
			last, since = n, time.Now()
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	start := time.Now()
	frozen, err := proxy.Freeze(ctx, testActorUID)
	if err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Errorf("Freeze took %v", elapsed)
	}
	if len(frozen) != 1 || frozen[0].ID != healthy.id || frozen[0].UpSent != 1 {
		t.Fatalf("Freeze = %+v, want only conn %s with 1 byte sent", frozen, healthy.id)
	}
	_ = frozen[0].Conn.Close()
}

// Conns parked at a replica that is gone each fail after a short dial, all
// at once, so the restore is not held up once per conn.
func TestAdoptGivesUpOnAGoneReplicaQuickly(t *testing.T) {
	env := newHoldTestEnv(t)
	proxy, _ := env.startProxy(t)
	const goneAddr = "192.0.2.1:15443"
	proxy.mu.Lock()
	holder := proxy.active[testActorUID].holder
	proxy.mu.Unlock()
	holder.dialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		if address != goneAddr {
			t.Errorf("dialed %s, want only the replica %s", address, goneAddr)
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}

	var conns []AdoptedConn
	var apps []*net.TCPConn
	for i := range 3 {
		socket, app := socketPair(t)
		conns = append(conns, AdoptedConn{ID: strconv.Itoa(i), Destination: holdTestDestination, Conn: socket, HolderAddr: goneAddr})
		apps = append(apps, app)
	}
	start := time.Now()
	if err := proxy.Adopt(testActorUID, conns); err == nil {
		t.Fatal("Adopt at a gone replica succeeded")
	}
	if elapsed := time.Since(start); elapsed > 2*holderReplicaDialTimeout {
		t.Errorf("Adopt took %v", elapsed)
	}
	for _, app := range apps {
		expectReset(t, app, "socket of a failed Adopt")
	}
}

// The wake mode goes to the holder on open, and only a known one is accepted.
func TestHolderClientSendsWakeMode(t *testing.T) {
	env := newHoldTestEnv(t)
	cfg := HolderConfig{
		Address:              env.holder.addr,
		ServerName:           "egress.test",
		TrustBundlePath:      env.trustPath,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &env.actorCert, nil },
	}
	for _, wake := range []string{"", HolderWakeFirstByte, HolderWakeResponseEnd} {
		cfg.Wake = wake
		holder, err := NewHolderClient(cfg)
		if err != nil {
			t.Fatal(err)
		}
		conn, _, err := holder.open(context.Background(), newConnID(), holdTestDestination)
		if err != nil {
			t.Fatal(err)
		}
		_ = conn.Close()
		env.acceptUpstream(t)
		ops := env.holder.opsSnapshot()
		got, sent := ops[len(ops)-1].header[http.CanonicalHeaderKey(holderWakeHeader)]
		if wake == "" && sent {
			t.Errorf("open without a wake mode sent %s %q", holderWakeHeader, got)
		}
		if wake != "" && (len(got) != 1 || got[0] != wake) {
			t.Errorf("open sent %s %q, want %q", holderWakeHeader, got, wake)
		}
	}
	cfg.Wake = "on-ping"
	if _, err := NewHolderClient(cfg); err == nil {
		t.Error("NewHolderClient accepted an unknown wake mode")
	}
}
