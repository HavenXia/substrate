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

// POC: client for the egress holder, which keeps an actor's upstream
// connections open while the actor is checkpointed.

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"time"
)

// Holder protocol headers. All offsets count bytes since op=open.
const (
	holderOpHeader         = "Ate-Holder-Op"
	holderConnIDHeader     = "Ate-Conn-Id"
	holderUpOffsetHeader   = "Ate-Up-Offset"
	holderDownOffsetHeader = "Ate-Down-Offset"
	// holderAddrHeader on an open response names the holder replica that owns
	// the conn; park, attach and drop for it go there.
	holderAddrHeader = "Ate-Holder-Addr"
	// holderWakeHeader on open selects when the holder resumes the parked
	// actor for this conn.
	holderWakeHeader = "Ate-Holder-Wake"

	holderOpOpen   = "open"
	holderOpPark   = "park"
	holderOpAttach = "attach"
	holderOpDrop   = "drop"

	// holderExchangeTimeout bounds one request/response exchange when the
	// caller's context has no deadline. The holder may wait 5s before it
	// answers park.
	holderExchangeTimeout = 15 * time.Second
	// holderDropTimeout bounds the best-effort drop after a failed park or adopt.
	holderDropTimeout = 5 * time.Second
	// holderReplicaDialTimeout bounds the TCP connect to a conn's replica.
	// A replica that is gone never answers, and its conns are lost anyway.
	holderReplicaDialTimeout = 2 * time.Second
)

// Holder wake modes for HolderConfig.Wake.
const (
	// HolderWakeFirstByte resumes the actor at the first upstream byte that
	// is not housekeeping. It is the holder's default.
	HolderWakeFirstByte = "first-byte"
	// HolderWakeResponseEnd resumes the actor once the response is complete.
	HolderWakeResponseEnd = "response-end"
)

// HolderConfig configures a HolderClient.
type HolderConfig struct {
	Address, ServerName, TrustBundlePath string
	GetClientCertificate                 func(*tls.CertificateRequestInfo) (*tls.Certificate, error)
	// Wake is the wake mode sent on open; "" leaves the holder's default.
	Wake string
}

// HolderClient talks to the egress holder: one TLS connection per request.
// Requests go to address unless the conn's replica address is known; the TLS
// ServerName stays the same either way.
type HolderClient struct {
	address     string
	wake        string
	tlsConfig   *tls.Config
	dialContext dialFunc
}

// NewHolderClient creates a holder client and validates its TLS material.
func NewHolderClient(cfg HolderConfig) (*HolderClient, error) {
	if _, _, err := net.SplitHostPort(cfg.Address); err != nil {
		return nil, fmt.Errorf("egress: invalid holder address %q: %w", cfg.Address, err)
	}
	if cfg.ServerName == "" {
		return nil, fmt.Errorf("egress: holder server name is required")
	}
	if cfg.GetClientCertificate == nil {
		return nil, fmt.Errorf("egress: client certificate source is required")
	}
	if cfg.TrustBundlePath == "" {
		return nil, fmt.Errorf("egress: trust bundle path is required")
	}
	switch cfg.Wake {
	case "", HolderWakeFirstByte, HolderWakeResponseEnd:
	default:
		return nil, fmt.Errorf("egress: unknown holder wake mode %q (want %s or %s)", cfg.Wake, HolderWakeFirstByte, HolderWakeResponseEnd)
	}
	trustPEM, err := os.ReadFile(cfg.TrustBundlePath)
	if err != nil {
		return nil, fmt.Errorf("egress: reading trust bundle: %w", err)
	}
	rootCAs := x509.NewCertPool()
	if !rootCAs.AppendCertsFromPEM(trustPEM) {
		return nil, fmt.Errorf("egress: trust bundle %q contains no certificates", cfg.TrustBundlePath)
	}
	return &HolderClient{
		address:     cfg.Address,
		wake:        cfg.Wake,
		dialContext: (&net.Dialer{}).DialContext,
		tlsConfig: &tls.Config{
			MinVersion:           tls.VersionTLS12,
			RootCAs:              rootCAs,
			ServerName:           cfg.ServerName,
			GetClientCertificate: cfg.GetClientCertificate,
			NextProtos:           []string{"http/1.1"},
		},
	}, nil
}

// newConnID returns a random 128-bit hex connection ID.
func newConnID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// open asks the holder to dial destination. It returns the data connection
// and the address of the replica that owns it, or "" if none was sent.
func (h *HolderClient) open(ctx context.Context, id, destination string) (net.Conn, string, error) {
	var headers map[string]string
	if h.wake != "" {
		headers = map[string]string{holderWakeHeader: h.wake}
	}
	conn, resp, err := h.exchange(ctx, "", holderOpOpen, id, destination, headers, true)
	if err != nil {
		return nil, "", err
	}
	holderAddr := resp.Header.Get(holderAddrHeader)
	if host, port, err := net.SplitHostPort(holderAddr); err != nil || host == "" || port == "" {
		// Unusable or absent: the service address reaches a single replica.
		holderAddr = ""
	}
	return conn, holderAddr, nil
}

// park asks the holder to keep the upstream open without a data connection.
// downWritten tells the holder which down bytes, and whether the upstream's
// EOF, never reached the actor, so it resumes the actor for them. It returns
// the holder's down offset, which is at least the bytes the actor socket
// accepted.
func (h *HolderClient) park(ctx context.Context, holderAddr, id, destination string, upSent, downWritten int64) (int64, error) {
	_, resp, err := h.exchange(ctx, holderAddr, holderOpPark, id, destination, map[string]string{
		holderUpOffsetHeader:   strconv.FormatInt(upSent, 10),
		holderDownOffsetHeader: strconv.FormatInt(downWritten, 10),
	}, false)
	if err != nil {
		return 0, err
	}
	return offsetHeader(resp, holderDownOffsetHeader)
}

// attach reconnects to a parked connection. The holder replays down bytes from
// downWritten; its up offset must equal upSent.
func (h *HolderClient) attach(ctx context.Context, holderAddr, id, destination string, downWritten, upSent int64) (net.Conn, error) {
	conn, resp, err := h.exchange(ctx, holderAddr, holderOpAttach, id, destination, map[string]string{
		holderDownOffsetHeader: strconv.FormatInt(downWritten, 10),
		holderUpOffsetHeader:   strconv.FormatInt(upSent, 10),
	}, true)
	if err != nil {
		return nil, err
	}
	holderUp, err := offsetHeader(resp, holderUpOffsetHeader)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	if holderUp != upSent {
		_ = conn.Close()
		return nil, fmt.Errorf("egress: holder received %d up bytes, atunnel sent %d", holderUp, upSent)
	}
	return conn, nil
}

// drop tells the holder a frozen connection will not be handed off, so it
// closes the upstream.
func (h *HolderClient) drop(ctx context.Context, holderAddr, id, destination string) error {
	_, _, err := h.exchange(ctx, holderAddr, holderOpDrop, id, destination, nil, false)
	return err
}

// exchange sends one holder request to holderAddr, or to the service address
// if it is empty. With keep, a 200 leaves the connection open as the data
// connection; otherwise it is closed.
func (h *HolderClient) exchange(ctx context.Context, holderAddr, op, id, destination string, headers map[string]string, keep bool) (net.Conn, *http.Response, error) {
	if err := validateDestination(destination); err != nil {
		return nil, nil, err
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, holderExchangeTimeout)
		defer cancel()
	}
	dialCtx := ctx
	if holderAddr == "" {
		holderAddr = h.address
	} else {
		var cancel context.CancelFunc
		dialCtx, cancel = context.WithTimeout(ctx, holderReplicaDialTimeout)
		defer cancel()
	}
	rawConn, err := h.dialContext(dialCtx, "tcp", holderAddr)
	if err != nil {
		return nil, nil, fmt.Errorf("egress: connecting to egress holder: %w", err)
	}
	tlsConn := tls.Client(rawConn, h.tlsConfig)
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		_ = rawConn.Close()
		return nil, nil, fmt.Errorf("%w: holder: %w", ErrGatewayHandshake, err)
	}
	deadline, _ := ctx.Deadline()
	_ = tlsConn.SetDeadline(deadline)
	stop := context.AfterFunc(ctx, func() { _ = tlsConn.SetDeadline(time.Unix(1, 0)) })
	defer stop()

	req := &http.Request{
		Method: http.MethodConnect,
		URL:    &url.URL{Host: destination},
		Host:   destination,
		Header: http.Header{},
	}
	req.Header.Set(holderOpHeader, op)
	req.Header.Set(holderConnIDHeader, id)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	if err := req.Write(tlsConn); err != nil {
		_ = tlsConn.Close()
		return nil, nil, fmt.Errorf("egress: holder %s: writing request: %w", op, err)
	}
	reader := bufio.NewReader(tlsConn)
	resp, err := http.ReadResponse(reader, req)
	if err != nil {
		_ = tlsConn.Close()
		return nil, nil, fmt.Errorf("egress: holder %s: reading response: %w", op, err)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		_ = tlsConn.Close()
		return nil, nil, fmt.Errorf("egress: holder %s %s: %w", op, id, newConnectRejectedError(resp, body))
	}
	if !keep {
		_ = tlsConn.Close()
		return nil, resp, nil
	}
	if !stop() {
		_ = tlsConn.Close()
		return nil, nil, fmt.Errorf("egress: holder %s: %w", op, ctx.Err())
	}
	_ = tlsConn.SetDeadline(time.Time{})
	return &bufferedConn{Conn: tlsConn, reader: reader}, resp, nil
}

func offsetHeader(resp *http.Response, name string) (int64, error) {
	v := resp.Header.Get(name)
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("egress: holder sent invalid %s %q", name, v)
	}
	return n, nil
}
