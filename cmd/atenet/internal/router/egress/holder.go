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

// This file is the egress holder (POC): a TLS listener next to the ext_proc
// server that owns the upstream connections of hold-mode actors. It keeps an
// upstream open while the actor is suspended, buffers what arrives, resumes
// the actor, and replays the buffer when the restored atunnel attaches.
//
// Wire protocol: one HTTP/1.1 CONNECT per TLS connection, selected by the
// Ate-Holder-Op header (open, park, attach, drop). See the POC SPEC.

package egress

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/atenet/internal/router/extproc"
	"go.ate.dev/substrate/internal/credbundle"
	"go.ate.dev/substrate/internal/egresspolicy"
	"go.ate.dev/substrate/internal/resources"
)

const (
	holderOpHeader         = "Ate-Holder-Op"
	holderConnIDHeader     = "Ate-Conn-Id"
	holderUpOffsetHeader   = "Ate-Up-Offset"
	holderDownOffsetHeader = "Ate-Down-Offset"
	// holderAddrHeader on an open response names the replica that owns the
	// conn, so later requests for it reach that replica.
	holderAddrHeader = "Ate-Holder-Addr"

	holderOpOpen   = "open"
	holderOpPark   = "park"
	holderOpAttach = "attach"
	holderOpDrop   = "drop"

	// holderLeg names the holder in policy lookup logs.
	holderLeg = "holder"

	holderMaxConnIDLen = 128
	holderCopyBuffer   = 32 << 10
	// holderTrimStep batches retained-buffer trims so each one copies rarely.
	holderTrimStep = 1 << 20
)

// DefaultHolderParkedTTL is how long a parked conn waits for its actor.
const DefaultHolderParkedTTL = 30 * time.Minute

// HolderConfig configures a Holder.
type HolderConfig struct {
	// ServingCertPath is the credential bundle the holder serves.
	ServingCertPath string
	// AdvertiseAddress is this replica's holder address, sent on open. Empty
	// sends none, and atunnel keeps using the service address.
	AdvertiseAddress string
	// ParkedTTL is how long a parked conn waits for its actor; 0 means
	// DefaultHolderParkedTTL.
	ParkedTTL time.Duration
}

// Holder serves the holder protocol for hold-mode actors.
type Holder struct {
	handler       *Handler
	tlsConfig     *tls.Config
	advertiseAddr string

	// Tunables; NewHolder sets the SPEC values and tests shorten them.
	parkWait     time.Duration
	parkedTTL    time.Duration
	retainCap    int
	replayWindow int64
	// The resume retry delay starts at resumeBackoffInitial and doubles up to
	// resumeBackoffMax.
	resumeBackoffInitial time.Duration
	resumeBackoffMax     time.Duration
	resumeBudget         time.Duration
	resumeCallTimeout    time.Duration
	dialTimeout          time.Duration
	requestTimeout       time.Duration

	mu sync.Mutex
	// ctx is Serve's context; resume loops derive from it.
	ctx     context.Context
	conns   map[string]*heldConn
	resumes singleflight.Group
}

// NewHolder builds a holder that authenticates actors through handler.
func NewHolder(handler *Handler, cfg HolderConfig) *Holder {
	parkedTTL := cfg.ParkedTTL
	if parkedTTL <= 0 {
		parkedTTL = DefaultHolderParkedTTL
	}
	return &Holder{
		handler:       handler,
		advertiseAddr: cfg.AdvertiseAddress,
		tlsConfig: &tls.Config{
			MinVersion:     tls.VersionTLS12,
			GetCertificate: credbundle.Loader(cfg.ServingCertPath),
			// The actor certificate is verified per request by
			// verifyActorCertificate, against roots that may rotate.
			ClientAuth: tls.RequireAnyClientCert,
			NextProtos: []string{"http/1.1"},
		},
		parkWait:     5 * time.Second,
		parkedTTL:    parkedTTL,
		retainCap:    64 << 20,
		replayWindow: 32 << 20,
		// The first retry comes soon: a resume that races the end of the
		// checkpoint gets Aborted, and the checkpoint is about to finish.
		resumeBackoffInitial: 100 * time.Millisecond,
		resumeBackoffMax:     time.Second,
		resumeBudget:         10 * time.Minute,
		resumeCallTimeout:    3 * time.Minute,
		dialTimeout:          10 * time.Second,
		requestTimeout:       10 * time.Second,
		ctx:                  context.Background(),
		conns:                map[string]*heldConn{},
	}
}

// heldConn is one actor connection the holder owns the upstream of.
type heldConn struct {
	id       string
	ref      resources.ActorRef
	dest     string
	upstream *net.TCPConn

	// opMu serializes park and attach.
	opMu sync.Mutex

	mu   sync.Mutex
	cond *sync.Cond

	// down holds upstream bytes at offsets [downBase, downBase+len(down)).
	down     []byte
	downBase int64
	// upstreamDone is set once the upstream read ends; upstreamErr is nil on EOF.
	upstreamDone bool
	upstreamErr  error
	// downSent is the offset written to the current (or last) data conn.
	downSent int64
	// downEOFSent records the data conn got CloseWrite after the upstream EOF.
	downEOFSent bool
	// upRecv counts bytes read from data conns and written to the upstream.
	upRecv int64
	// upClosed records the upstream got CloseWrite after a data conn EOF.
	upClosed bool

	att             *attachment
	parked          bool
	parkGen         int
	ttlTimer        *time.Timer
	resumeRequested bool
	closed          bool
}

func (c *heldConn) downEnd() int64 { return c.downBase + int64(len(c.down)) }

// attachment is one data conn carrying a heldConn's bytes.
type attachment struct {
	tls        *tls.Conn
	raw        net.Conn
	r          *bufio.Reader
	readerDone chan struct{}
	writerDone chan struct{}
}

// Serve accepts holder connections on lis until ctx ends, then closes every
// held connection.
func (s *Holder) Serve(ctx context.Context, lis net.Listener) error {
	s.mu.Lock()
	s.ctx = ctx
	s.mu.Unlock()
	if _, err := s.tlsConfig.GetCertificate(nil); err != nil {
		slog.ErrorContext(ctx, "egress holder: serving certificate does not load yet; handshakes fail until it does", slog.Any("err", err))
	}
	stop := context.AfterFunc(ctx, func() { _ = lis.Close() })
	defer stop()
	slog.InfoContext(ctx, "egress holder serving", slog.String("address", lis.Addr().String()), slog.String("advertise", s.advertiseAddr))
	var backoff time.Duration
	for {
		raw, err := lis.Accept()
		if err != nil {
			if ctx.Err() != nil {
				s.closeAll()
				return nil
			}
			if errors.Is(err, net.ErrClosed) {
				s.closeAll()
				return fmt.Errorf("egress holder accept: %w", err)
			}
			// EMFILE and the like pass; held connections stay up meanwhile.
			backoff = min(max(2*backoff, 5*time.Millisecond), time.Second)
			slog.WarnContext(ctx, "egress holder: accept failed; retrying", slog.Duration("backoff", backoff), slog.Any("err", err))
			select {
			case <-ctx.Done():
			case <-time.After(backoff):
			}
			continue
		}
		backoff = 0
		go s.serveConn(ctx, raw)
	}
}

func (s *Holder) serveConn(ctx context.Context, raw net.Conn) {
	defer holderRecover("serveConn")
	tlsConn := tls.Server(raw, s.tlsConfig)
	hsCtx, cancel := context.WithTimeout(ctx, s.requestTimeout)
	err := tlsConn.HandshakeContext(hsCtx)
	cancel()
	if err != nil {
		slog.DebugContext(ctx, "egress holder: TLS handshake failed", slog.String("peer", raw.RemoteAddr().String()), slog.Any("err", err))
		_ = raw.Close()
		return
	}

	_ = raw.SetReadDeadline(time.Now().Add(s.requestTimeout))
	br := bufio.NewReader(tlsConn)
	req, err := http.ReadRequest(br)
	if err != nil {
		slog.DebugContext(ctx, "egress holder: reading request failed", slog.Any("err", err))
		_ = raw.Close()
		return
	}
	_ = raw.SetReadDeadline(time.Time{})

	op := req.Header.Get(holderOpHeader)
	id := req.Header.Get(holderConnIDHeader)
	if req.Method != http.MethodConnect || id == "" || len(id) > holderMaxConnIDLen {
		slog.WarnContext(ctx, "egress holder: malformed request", slog.String("method", req.Method), slog.String("op", op), slog.String("id", id))
		holderReject(tlsConn, http.StatusBadRequest)
		return
	}

	ref, code := s.authenticate(ctx, tlsConn)
	if code != http.StatusOK {
		holderReject(tlsConn, code)
		return
	}

	att := &attachment{tls: tlsConn, raw: raw, r: br, readerDone: make(chan struct{}), writerDone: make(chan struct{})}
	switch op {
	case holderOpOpen:
		s.open(ctx, att, req, id, ref)
	case holderOpPark:
		s.park(ctx, tlsConn, req, id, ref)
	case holderOpAttach:
		s.attach(ctx, att, req, id, ref)
	case holderOpDrop:
		s.drop(ctx, tlsConn, id, ref)
	default:
		slog.WarnContext(ctx, "egress holder: unknown op", slog.String("op", op), slog.String("id", id))
		holderReject(tlsConn, http.StatusBadRequest)
	}
}

// authenticate returns the actor certified by the peer certificate, or the
// HTTP status to refuse with.
func (s *Holder) authenticate(ctx context.Context, conn *tls.Conn) (resources.ActorRef, int) {
	roots, err := s.handler.loadActorIdentityRoots()
	if err != nil {
		slog.ErrorContext(ctx, "egress holder: actor-identity CA failed to load", slog.Any("err", err))
		return resources.ActorRef{}, http.StatusServiceUnavailable
	}
	chain := conn.ConnectionState().PeerCertificates
	if len(chain) == 0 {
		return resources.ActorRef{}, http.StatusForbidden
	}
	ref, err := verifyActorCertificate(chain, roots)
	if err != nil {
		slog.WarnContext(ctx, "egress holder: actor certificate rejected", slog.Any("err", err))
		return resources.ActorRef{}, http.StatusForbidden
	}
	return ref, http.StatusOK
}

func (s *Holder) open(ctx context.Context, att *attachment, req *http.Request, id string, ref resources.ActorRef) {
	log := slog.With(slog.String("id", id), slog.Any("actor", ref), slog.String("destination", req.Host))
	reqCtx, cancel := context.WithTimeout(ctx, s.requestTimeout)
	defer cancel()

	if err := s.handler.validateActor(reqCtx, ref, req.Host); err != nil {
		holderReject(att.tls, reqErrorStatus(err))
		return
	}
	dest, err := egresspolicy.NormalizeAuthority(req.Host)
	if err != nil || !dest.IP.IsValid() || dest.Port == 0 {
		log.WarnContext(ctx, "egress holder: open denied: authority is not an IP:port", slog.Any("err", err))
		holderReject(att.tls, http.StatusForbidden)
		return
	}
	policy, err := s.handler.lookupPolicy(reqCtx, holderLeg, ref)
	if err != nil {
		holderReject(att.tls, reqErrorStatus(err))
		return
	}
	allowed, err := s.policyCoversPort(reqCtx, ref, policy, dest)
	if err != nil {
		log.ErrorContext(ctx, "egress holder: policy fetch failed", slog.Any("err", err))
		holderReject(att.tls, http.StatusServiceUnavailable)
		return
	}
	if !allowed {
		log.WarnContext(ctx, "egress holder: open denied: no policy rule covers the port")
		holderReject(att.tls, http.StatusForbidden)
		return
	}

	s.mu.Lock()
	_, dup := s.conns[id]
	s.mu.Unlock()
	if dup {
		holderReject(att.tls, http.StatusConflict)
		return
	}

	// POC: dial the IP directly; no SNI check, no MITM, no credential injection.
	dialer := net.Dialer{Timeout: s.dialTimeout, KeepAlive: 30 * time.Second}
	upConn, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort(dest.IP.String(), strconv.Itoa(int(dest.Port))))
	if err != nil {
		log.WarnContext(ctx, "egress holder: upstream dial failed", slog.Any("err", err))
		holderReject(att.tls, http.StatusBadGateway)
		return
	}

	c := &heldConn{id: id, ref: ref, dest: req.Host, upstream: upConn.(*net.TCPConn), att: att}
	c.cond = sync.NewCond(&c.mu)
	s.mu.Lock()
	if _, dup := s.conns[id]; dup {
		s.mu.Unlock()
		_ = upConn.Close()
		holderReject(att.tls, http.StatusConflict)
		return
	}
	s.conns[id] = c
	s.mu.Unlock()

	go s.readUpstream(c)
	var respHeaders []string
	if s.advertiseAddr != "" {
		respHeaders = []string{holderAddrHeader, s.advertiseAddr}
	}
	if err := writeHolderResponse(att.tls, http.StatusOK, respHeaders...); err != nil {
		s.abort(c, "writing open response", err)
		att.abandon()
		return
	}
	log.InfoContext(ctx, "egress holder: connection opened")
	go s.readData(c, att)
	go s.writeDown(c, att)
}

// abandon marks the copy loops of an attachment that never started as done.
func (a *attachment) abandon() {
	close(a.readerDone)
	close(a.writerDone)
}

// policyCoversPort is the rough policy check: any rule on the dialed port
// allows the dial.
// POC: the holder never reads SNI or Host, so hostname patterns are not
// matched; an http rule naming hostnames is honored by its ports alone.
func (s *Holder) policyCoversPort(ctx context.Context, ref resources.ActorRef, policy *egresspolicy.Policy, dest egresspolicy.Destination) (bool, error) {
	if len(policy.SNIRules(dest.Port)) > 0 {
		return true, nil
	}
	if policy.EvaluateRequest(egresspolicy.Destination{IP: dest.IP, Port: dest.Port}, false).Allowed {
		return true, nil
	}
	raw, err := s.handler.apiClient.GetActorEgressPolicy(ctx, &ateapi.GetActorEgressPolicyRequest{Actor: ref.ToObjectRef(), Name: resources.SingletonName})
	if err != nil {
		return false, err
	}
	return rawPolicyCoversPort(raw, dest.Port), nil
}

// rawPolicyCoversPort reports whether any rule names port, with the defaults
// egresspolicy.Compile applies to rules that name none.
func rawPolicyCoversPort(policy *ateapi.EgressPolicy, port uint16) bool {
	for _, rule := range policy.GetRules() {
		var ports *ateapi.Ports
		var defaultPort uint16
		switch {
		case rule.GetHttp() != nil:
			ports, defaultPort = rule.GetHttp().GetPorts(), 80
		case rule.GetHttps() != nil:
			ports, defaultPort = rule.GetHttps().GetPorts(), 443
		case rule.GetTlsPassthrough() != nil:
			ports = rule.GetTlsPassthrough().GetPorts()
		default:
			continue
		}
		switch {
		case ports == nil:
			if defaultPort != 0 && defaultPort == port {
				return true
			}
		case ports.GetAll() != nil:
			return true
		case slices.Contains(ports.GetNumbers(), int32(port)):
			return true
		}
	}
	return false
}

func (s *Holder) park(ctx context.Context, conn *tls.Conn, req *http.Request, id string, ref resources.ActorRef) {
	log := slog.With(slog.String("id", id), slog.Any("actor", ref))
	upOffset, ok := holderOffset(req, holderUpOffsetHeader)
	if !ok {
		holderReject(conn, http.StatusBadRequest)
		return
	}
	// Optional: the down offset atunnel delivered to the actor. atunnel never
	// parks a conn whose EOF it passed on.
	actorDown, hasActorDown := holderOffset(req, holderDownOffsetHeader)

	// The actor is SUSPENDING here, so validateActor is not consulted; the
	// certificate and the ActorRef bound at open are enough.
	c, code := s.lookup(id, ref)
	if code != http.StatusOK {
		log.WarnContext(ctx, "egress holder: park refused", slog.Int("status", code))
		holderReject(conn, code)
		return
	}
	c.opMu.Lock()
	defer c.opMu.Unlock()

	// Wait for the up bytes atunnel already wrote to the old data conn.
	deadline := time.Now().Add(s.parkWait)
	wake := time.AfterFunc(s.parkWait, func() {
		c.mu.Lock()
		c.cond.Broadcast()
		c.mu.Unlock()
	})
	c.mu.Lock()
	for c.upRecv < upOffset && !c.parked && !c.closed && time.Now().Before(deadline) {
		c.cond.Wait()
	}
	c.mu.Unlock()
	wake.Stop()

	if !s.detach(c) {
		// Already parked: answer again, idempotently.
		log.InfoContext(ctx, "egress holder: park of a parked connection")
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		holderReject(conn, http.StatusNotFound)
		return
	}
	upRecv, downSent := c.upRecv, c.downSent
	// Bytes or the EOF written to the old data conn may never have reached
	// the actor; atunnel's offset says which.
	pending := c.downEnd() > c.downSent || (c.upstreamDone && !c.downEOFSent)
	if hasActorDown {
		pending = actorDown < c.downEnd() || c.upstreamDone
	}
	trigger := !c.resumeRequested && pending
	if trigger {
		c.resumeRequested = true
	}
	c.mu.Unlock()

	code = http.StatusOK
	if upRecv != upOffset {
		log.WarnContext(ctx, "egress holder: park up offset mismatch; parked anyway",
			slog.Int64("want", upOffset), slog.Int64("got", upRecv))
		code = http.StatusConflict
	}
	_ = conn.SetWriteDeadline(time.Now().Add(s.requestTimeout))
	_ = writeHolderResponse(conn, code, holderDownOffsetHeader, strconv.FormatInt(downSent, 10))
	_ = conn.Close()
	log.InfoContext(ctx, "egress holder: connection parked", slog.Int64("upRecv", upRecv), slog.Int64("downSent", downSent), slog.Bool("resume", trigger))
	if trigger {
		s.requestResume(ref)
	}
}

// detach parks c and closes its data conn. It returns false if c was
// already parked or closed.
func (s *Holder) detach(c *heldConn) bool {
	c.mu.Lock()
	if c.parked || c.closed {
		c.mu.Unlock()
		return false
	}
	c.parked = true
	c.parkGen++
	gen := c.parkGen
	c.resumeRequested = false
	c.ttlTimer = time.AfterFunc(s.parkedTTL, func() { s.expire(c, gen) })
	att := c.att
	c.cond.Broadcast()
	c.mu.Unlock()

	_ = att.raw.Close()
	<-att.writerDone
	// The reader exits on the close unless an upstream write blocks it.
	select {
	case <-att.readerDone:
	case <-time.After(s.parkWait):
	}
	return true
}

// drop aborts a connection atunnel will not hand off, so its upstream neither
// waits out the TTL nor wakes the actor.
func (s *Holder) drop(ctx context.Context, conn *tls.Conn, id string, ref resources.ActorRef) {
	c, code := s.lookup(id, ref)
	if code != http.StatusOK {
		holderReject(conn, code)
		return
	}
	s.abort(c, "dropped by atunnel", nil)
	_ = conn.SetWriteDeadline(time.Now().Add(s.requestTimeout))
	_ = writeHolderResponse(conn, http.StatusOK)
	_ = conn.Close()
	slog.InfoContext(ctx, "egress holder: connection dropped", slog.String("id", id), slog.Any("actor", ref))
}

func (s *Holder) expire(c *heldConn, gen int) {
	c.mu.Lock()
	expired := c.parked && c.parkGen == gen && !c.closed
	c.mu.Unlock()
	if expired {
		s.abort(c, "parked TTL expired", nil)
	}
}

func (s *Holder) attach(ctx context.Context, att *attachment, req *http.Request, id string, ref resources.ActorRef) {
	log := slog.With(slog.String("id", id), slog.Any("actor", ref))
	downOffset, ok1 := holderOffset(req, holderDownOffsetHeader)
	upOffset, ok2 := holderOffset(req, holderUpOffsetHeader)
	if !ok1 || !ok2 {
		holderReject(att.tls, http.StatusBadRequest)
		return
	}
	c, code := s.lookup(id, ref)
	if code != http.StatusOK {
		log.WarnContext(ctx, "egress holder: attach refused", slog.Int("status", code))
		holderReject(att.tls, code)
		return
	}
	reqCtx, cancel := context.WithTimeout(ctx, s.requestTimeout)
	err := s.handler.validateActor(reqCtx, ref, c.dest)
	cancel()
	if err != nil {
		holderReject(att.tls, reqErrorStatus(err))
		return
	}

	c.opMu.Lock()
	defer c.opMu.Unlock()
	// A park that never arrived: drop the stale data conn now.
	if s.detach(c) {
		log.WarnContext(ctx, "egress holder: attach to an unparked connection; detached the old data conn")
	}
	c.mu.Lock()
	old := c.att
	c.mu.Unlock()
	select {
	case <-old.readerDone:
	case <-time.After(s.parkWait):
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		holderReject(att.tls, http.StatusNotFound)
		return
	}
	if c.upRecv != upOffset || downOffset < c.downBase || downOffset > c.downEnd() {
		upRecv, base, end := c.upRecv, c.downBase, c.downEnd()
		c.mu.Unlock()
		log.WarnContext(ctx, "egress holder: attach offset mismatch",
			slog.Int64("upWant", upOffset), slog.Int64("upGot", upRecv),
			slog.Int64("down", downOffset), slog.Int64("downBase", base), slog.Int64("downEnd", end))
		holderReject(att.tls, http.StatusConflict)
		return
	}
	c.att = att
	c.parked = false
	c.downSent = downOffset
	c.downEOFSent = false
	c.resumeRequested = false
	if c.ttlTimer != nil {
		c.ttlTimer.Stop()
	}
	s.trimLocked(c, downOffset)
	pending := c.downEnd() - downOffset
	c.cond.Broadcast()
	c.mu.Unlock()

	if err := writeHolderResponse(att.tls, http.StatusOK, holderUpOffsetHeader, strconv.FormatInt(upOffset, 10)); err != nil {
		s.abort(c, "writing attach response", err)
		att.abandon()
		return
	}
	log.InfoContext(ctx, "egress holder: connection attached", slog.Int64("downOffset", downOffset), slog.Int64("upOffset", upOffset), slog.Int64("replay", pending))
	go s.readData(c, att)
	go s.writeDown(c, att)
}

// lookup returns the held connection for id if ref owns it.
func (s *Holder) lookup(id string, ref resources.ActorRef) (*heldConn, int) {
	s.mu.Lock()
	c, ok := s.conns[id]
	s.mu.Unlock()
	if !ok {
		return nil, http.StatusNotFound
	}
	if c.ref != ref {
		return nil, http.StatusForbidden
	}
	return c, http.StatusOK
}

// readUpstream retains every upstream byte and requests a resume for the
// first one, or the EOF, that arrives while parked.
func (s *Holder) readUpstream(c *heldConn) {
	defer holderRecover("readUpstream")
	buf := make([]byte, holderCopyBuffer)
	for {
		c.mu.Lock()
		for !c.closed && len(c.down) >= s.retainCap {
			c.cond.Wait()
		}
		closed := c.closed
		c.mu.Unlock()
		if closed {
			return
		}

		n, err := c.upstream.Read(buf)
		c.mu.Lock()
		if n > 0 {
			c.down = append(c.down, buf[:n]...)
		}
		if err != nil {
			c.upstreamDone = true
			if !errors.Is(err, io.EOF) {
				c.upstreamErr = err
			}
		}
		trigger := c.parked && !c.closed && !c.resumeRequested && (n > 0 || err != nil)
		if trigger {
			c.resumeRequested = true
		}
		c.cond.Broadcast()
		c.mu.Unlock()

		if trigger {
			slog.InfoContext(s.baseCtx(), "egress holder: upstream activity on a parked connection", slog.String("id", c.id), slog.Any("actor", c.ref))
			s.requestResume(c.ref)
		}
		if err != nil {
			return
		}
	}
}

// readData copies one data conn to the upstream.
func (s *Holder) readData(c *heldConn, att *attachment) {
	defer holderRecover("readData")
	defer close(att.readerDone)
	buf := make([]byte, holderCopyBuffer)
	for {
		n, err := att.r.Read(buf)
		if n > 0 {
			if _, werr := c.upstream.Write(buf[:n]); werr != nil {
				if !s.stale(c, att) {
					s.abort(c, "writing upstream", werr)
				}
				return
			}
			c.mu.Lock()
			c.upRecv += int64(n)
			c.cond.Broadcast()
			c.mu.Unlock()
		}
		if err == nil {
			continue
		}
		if s.stale(c, att) {
			return
		}
		if !errors.Is(err, io.EOF) {
			s.abort(c, "data conn failed", err)
			return
		}
		// A real half-close by the actor.
		_ = c.upstream.CloseWrite()
		c.mu.Lock()
		c.upClosed = true
		c.mu.Unlock()
		s.maybeFinish(c)
		return
	}
}

// writeDown copies retained upstream bytes from downSent to one data conn,
// then the EOF once the upstream has ended.
func (s *Holder) writeDown(c *heldConn, att *attachment) {
	defer holderRecover("writeDown")
	defer close(att.writerDone)
	for {
		c.mu.Lock()
		for c.att == att && !c.parked && !c.closed && c.downSent == c.downEnd() && !(c.upstreamDone && !c.downEOFSent) {
			c.cond.Wait()
		}
		if c.att != att || c.parked || c.closed {
			c.mu.Unlock()
			return
		}
		if c.downSent < c.downEnd() {
			start := int(c.downSent - c.downBase)
			chunk := c.down[start:min(len(c.down), start+holderCopyBuffer)]
			c.mu.Unlock()

			n, err := att.tls.Write(chunk)
			c.mu.Lock()
			c.downSent += int64(n)
			s.trimLocked(c, c.downSent-s.replayWindow)
			c.cond.Broadcast()
			stale := c.att != att || c.parked || c.closed
			c.mu.Unlock()
			if err != nil {
				if !stale {
					s.abort(c, "writing data conn", err)
				}
				return
			}
			continue
		}

		// Everything is delivered and the upstream has ended.
		upErr := c.upstreamErr
		c.mu.Unlock()
		if upErr != nil {
			s.abort(c, "upstream failed", upErr)
			return
		}
		_ = att.tls.CloseWrite()
		c.mu.Lock()
		c.downEOFSent = true
		c.mu.Unlock()
		s.maybeFinish(c)
		return
	}
}

// trimLocked drops retained bytes below off, in steps of holderTrimStep.
// POC: bytes more than replayWindow behind downSent are assumed delivered;
// socket buffers bound what atunnel can still be missing.
func (s *Holder) trimLocked(c *heldConn, off int64) {
	drop := off - c.downBase
	if drop <= 0 || (drop < holderTrimStep && off < c.downEnd()) {
		return
	}
	drop = min(drop, int64(len(c.down)))
	c.down = append([]byte(nil), c.down[drop:]...)
	c.downBase += drop
}

// stale reports whether att no longer carries c, so its end is not a close.
func (s *Holder) stale(c *heldConn, att *attachment) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.att != att || c.parked || c.closed
}

// maybeFinish closes c once both directions have ended cleanly.
func (s *Holder) maybeFinish(c *heldConn) {
	c.mu.Lock()
	if c.closed || c.parked || !c.upClosed || !c.downEOFSent {
		c.mu.Unlock()
		return
	}
	c.closed = true
	att := c.att
	c.cond.Broadcast()
	c.mu.Unlock()

	_ = att.tls.Close()
	_ = c.upstream.Close()
	s.remove(c)
	slog.InfoContext(s.baseCtx(), "egress holder: connection closed", slog.String("id", c.id), slog.Any("actor", c.ref))
}

// abort closes c and its data conn at once.
func (s *Holder) abort(c *heldConn, reason string, err error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	att := c.att
	if c.ttlTimer != nil {
		c.ttlTimer.Stop()
	}
	c.cond.Broadcast()
	c.mu.Unlock()

	if att != nil {
		_ = att.raw.Close()
	}
	_ = c.upstream.Close()
	s.remove(c)
	slog.InfoContext(s.baseCtx(), "egress holder: connection aborted", slog.String("id", c.id), slog.Any("actor", c.ref), slog.String("reason", reason), slog.Any("err", err))
}

func (s *Holder) baseCtx() context.Context {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ctx
}

func (s *Holder) remove(c *heldConn) {
	s.mu.Lock()
	if s.conns[c.id] == c {
		delete(s.conns, c.id)
	}
	s.mu.Unlock()
}

func (s *Holder) closeAll() {
	s.mu.Lock()
	conns := make([]*heldConn, 0, len(s.conns))
	for _, c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()
	for _, c := range conns {
		s.abort(c, "holder stopped", nil)
	}
}

// holds reports whether ref has any held connection.
func (s *Holder) holds(ref resources.ActorRef) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.conns {
		if c.ref == ref {
			return true
		}
	}
	return false
}

// closeParked closes ref's parked connections.
func (s *Holder) closeParked(ref resources.ActorRef, reason string) {
	s.mu.Lock()
	var conns []*heldConn
	for _, c := range s.conns {
		if c.ref == ref {
			conns = append(conns, c)
		}
	}
	s.mu.Unlock()
	for _, c := range conns {
		c.mu.Lock()
		parked := c.parked
		c.mu.Unlock()
		if parked {
			s.abort(c, reason, nil)
		}
	}
}

// requestResume starts the resume loop for ref unless one is running.
func (s *Holder) requestResume(ref resources.ActorRef) {
	s.resumes.DoChan(ref.String(), func() (any, error) {
		s.resumeLoop(ref)
		return nil, nil
	})
}

// resumeLoop calls ResumeActor until it succeeds, the actor is gone, or the
// budget runs out.
func (s *Holder) resumeLoop(ref resources.ActorRef) {
	defer holderRecover("resumeLoop")
	ctx := s.baseCtx()
	log := slog.With(slog.Any("actor", ref))
	deadline := time.Now().Add(s.resumeBudget)
	backoff := s.resumeBackoffInitial
	for attempt := 1; ; attempt++ {
		if !s.holds(ref) {
			// Every conn was dropped or expired; nothing to attach.
			log.InfoContext(ctx, "egress holder: actor has no held connections; not resuming it", slog.Int("attempt", attempt))
			return
		}
		start := time.Now()
		callCtx, cancel := context.WithTimeout(ctx, s.resumeCallTimeout)
		resp, err := s.handler.apiClient.ResumeActor(callCtx, &ateapi.ResumeActorRequest{Actor: ref.ToObjectRef()})
		cancel()
		code := status.Code(err)
		log.InfoContext(ctx, "egress holder resume attempt", slog.Int("attempt", attempt), slog.String("code", code.String()),
			slog.Duration("latency", time.Since(start)), slog.Any("err", err))
		switch code {
		case codes.OK:
			log.InfoContext(ctx, "egress holder: actor resumed", slog.Int("attempts", attempt), slog.Bool("resumed", resp.GetResumed()))
			return
		case codes.NotFound:
			log.WarnContext(ctx, "egress holder: actor to resume is gone", slog.Any("err", err))
			s.closeParked(ref, "actor not found")
			return
		case codes.Aborted, codes.FailedPrecondition, codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted:
			if !time.Now().Add(backoff).Before(deadline) {
				log.ErrorContext(ctx, "egress holder: giving up resuming actor", slog.Int("attempts", attempt), slog.Any("err", err))
				return
			}
		default:
			log.ErrorContext(ctx, "egress holder: resume failed", slog.Int("attempts", attempt), slog.Any("err", err))
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, s.resumeBackoffMax)
	}
}

// holderRecover logs a panic in a holder goroutine instead of crashing the
// router, so ext_proc keeps serving.
func holderRecover(where string) {
	if r := recover(); r != nil {
		slog.Error("egress holder: panic", slog.String("in", where), slog.Any("panic", r))
	}
}

// holderOffset parses a non-negative offset header.
func holderOffset(req *http.Request, name string) (int64, bool) {
	v := req.Header.Get(name)
	if v == "" {
		return 0, false
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

// reqErrorStatus maps a handler denial to its HTTP status.
func reqErrorStatus(err error) int {
	var re *extproc.ReqError
	if errors.As(err, &re) && re.StatusCode != 0 {
		return re.StatusCode
	}
	return http.StatusServiceUnavailable
}

// writeHolderResponse writes a status line and header pairs. A 2xx answer to
// CONNECT carries no Content-Length; anything else carries an empty body.
func writeHolderResponse(w io.Writer, code int, headerPairs ...string) error {
	var b strings.Builder
	fmt.Fprintf(&b, "HTTP/1.1 %d %s\r\n", code, http.StatusText(code))
	for i := 0; i+1 < len(headerPairs); i += 2 {
		fmt.Fprintf(&b, "%s: %s\r\n", headerPairs[i], headerPairs[i+1])
	}
	if code/100 != 2 {
		b.WriteString("Content-Length: 0\r\nConnection: close\r\n")
	}
	b.WriteString("\r\n")
	_, err := io.WriteString(w, b.String())
	return err
}

// holderReject answers with code and closes the connection.
func holderReject(conn *tls.Conn, code int) {
	_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	_ = writeHolderResponse(conn, code)
	_ = conn.Close()
}
