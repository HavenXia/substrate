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

// This file picks a held conn's upstream (POC). As Envoy dials the Host or
// SNI it decided on, the holder reads the host from the actor's first bytes,
// matches it against the actor's EgressPolicy for the dialed port, and dials
// that host, never the address the actor dialed.

package egress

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
	"net/netip"
	"time"

	"go.ate.dev/substrate/internal/egresspolicy"
)

// maxFirstUp bounds the up bytes buffered before they name a host.
const maxFirstUp = 64 << 10

var (
	// errNeedMore means the first up bytes may still name a host.
	errNeedMore = errors.New("need more bytes")
	// errPolicyDenied marks a host that resolves to no address holderMayDial
	// allows.
	errPolicyDenied = errors.New("holder policy denied")
)

// holderMayDial reports whether the holder may dial addr. Loopback and
// unspecified addresses reach the holder pod's own listeners, such as the
// Envoy admin port; link-local ones reach the metadata server.
func holderMayDial(addr netip.Addr) bool {
	addr = addr.Unmap()
	return !addr.IsLoopback() && !addr.IsUnspecified() && !addr.IsLinkLocalUnicast() && !addr.IsMulticast()
}

// firstUpHost returns the host the start of a connection names: the SNI of a
// TLS ClientHello, or the Host of an HTTP/1.x request.
func firstUpHost(p []byte) (host string, isTLS bool, err error) {
	proto, _ := sniff(p)
	switch {
	case len(p) > 0 && p[0] == 0x16:
		isTLS = true
		host, err = clientHelloSNI(p)
	case proto == protoHTTP:
		host, err = requestHost(p)
	case proto == protoOpaque:
		err = errors.New("neither a TLS ClientHello nor an HTTP/1.x request")
	default:
		err = errNeedMore
	}
	if errors.Is(err, errNeedMore) && len(p) >= maxFirstUp {
		err = fmt.Errorf("no host in the first %d bytes", maxFirstUp)
	}
	return host, isTLS, err
}

// requestHost returns the hostname of the HTTP/1.x request whose head starts
// p. A request that names an IP, or no host, names no hostname.
func requestHost(p []byte) (string, error) {
	end := headEnd(p)
	if end < 0 {
		return "", errNeedMore
	}
	req, err := http.ReadRequest(bufio.NewReader(bytes.NewReader(p[:end])))
	if err != nil {
		return "", fmt.Errorf("reading the request head: %w", err)
	}
	if req.Method == http.MethodConnect {
		return "", errors.New("CONNECT inside the tunnel")
	}
	// Go takes the host of an absolute-form target and drops the Host header,
	// which the upstream still reads: the holder forwards the bytes unchanged.
	if req.URL.IsAbs() {
		return "", fmt.Errorf("absolute-form request target %q", req.RequestURI)
	}
	dest, err := egresspolicy.NormalizeAuthority(req.Host)
	if err != nil || dest.Hostname == "" {
		return "", fmt.Errorf("request Host %q names no hostname", req.Host)
	}
	return dest.Hostname, nil
}

// headEnd returns the length of the message head at the start of p, through
// its empty line, or -1 if p does not hold all of it.
func headEnd(p []byte) int {
	for i := 0; i < len(p); {
		j := bytes.IndexByte(p[i:], '\n')
		if j < 0 {
			break
		}
		line := p[i : i+j]
		i += j + 1
		if len(line) == 0 || (len(line) == 1 && line[0] == '\r') {
			return i
		}
	}
	return -1
}

// clientHelloSNI returns the server name in the TLS ClientHello that starts
// p, parsed by crypto/tls.
func clientHelloSNI(p []byte) (string, error) {
	conn := &replayConn{r: bytes.NewReader(p)}
	var hello *tls.ClientHelloInfo
	errStop := errors.New("stop after the ClientHello")
	err := tls.Server(conn, &tls.Config{
		GetConfigForClient: func(chi *tls.ClientHelloInfo) (*tls.Config, error) {
			hello = chi
			return nil, errStop
		},
	}).Handshake()
	switch {
	case hello != nil:
	case conn.eof:
		return "", errNeedMore
	default:
		return "", fmt.Errorf("reading the ClientHello: %w", err)
	}
	name, ok := egresspolicy.NormalizeHostname(hello.ServerName)
	if !ok {
		return "", fmt.Errorf("ClientHello SNI %q names no hostname", hello.ServerName)
	}
	return name, nil
}

// replayConn is a net.Conn that reads the bytes it was given and discards
// writes. eof records a read past the end.
type replayConn struct {
	r   *bytes.Reader
	eof bool
}

func (c *replayConn) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if errors.Is(err, io.EOF) {
		c.eof = true
	}
	return n, err
}

func (c *replayConn) Write(p []byte) (int, error)      { return len(p), nil }
func (c *replayConn) Close() error                     { return nil }
func (c *replayConn) LocalAddr() net.Addr              { return &net.TCPAddr{} }
func (c *replayConn) RemoteAddr() net.Addr             { return &net.TCPAddr{} }
func (c *replayConn) SetDeadline(time.Time) error      { return nil }
func (c *replayConn) SetReadDeadline(time.Time) error  { return nil }
func (c *replayConn) SetWriteDeadline(time.Time) error { return nil }

// allows reports whether c's policy lets the actor reach host on the port it
// dialed: an http rule for a request, an https or tls_passthrough rule for
// TLS.
// POC: TLS under an https rule is passed through, not terminated, so the
// requests inside are neither decided nor given credentials.
func (c *heldConn) allows(host string, isTLS bool) bool {
	if !isTLS {
		return c.policy.EvaluateRequest(egresspolicy.Destination{Hostname: host, Port: c.port}, false).Allowed
	}
	for _, rule := range c.policy.SNIRules(c.port) {
		if pattern, err := egresspolicy.ParseHostnamePattern(rule.Pattern); err == nil && pattern.Matches(host) {
			return true
		}
	}
	return false
}

// dialApproved dials host on port, at addresses s.mayDial allows only.
func (s *Holder) dialApproved(ctx context.Context, host string, port uint16) (*net.TCPConn, error) {
	ctx, cancel := context.WithTimeout(ctx, s.dialTimeout)
	defer cancel()
	addrs, err := s.lookupIP(ctx, host)
	if err != nil {
		return nil, fmt.Errorf("resolving %s: %w", host, err)
	}
	dialer := net.Dialer{KeepAlive: 30 * time.Second}
	var errs []error
	for _, addr := range addrs {
		addr = addr.Unmap()
		if !s.mayDial(addr) {
			continue
		}
		conn, err := dialer.DialContext(ctx, "tcp", netip.AddrPortFrom(addr, port).String())
		if err == nil {
			return conn.(*net.TCPConn), nil
		}
		errs = append(errs, err)
	}
	if len(errs) == 0 {
		return nil, fmt.Errorf("%w: %s resolves to no address the holder may dial (%v)", errPolicyDenied, host, addrs)
	}
	return nil, errors.Join(errs...)
}
