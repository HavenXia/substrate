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
	"crypto/tls"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	atunnelegress "go.ate.dev/substrate/internal/atunnel/egress"
)

const replicaTestActorUID = "actor-uid"

// testService forwards each TCP connection to its current backend, like a
// ClusterIP, and counts connections per backend.
type testService struct {
	addr string

	mu      sync.Mutex
	backend string
	counts  map[string]int
}

func newTestService(t *testing.T, backend string) *testService {
	t.Helper()
	lis := listenLoopback(t)
	t.Cleanup(func() { _ = lis.Close() })
	s := &testService{addr: lis.Addr().String(), backend: backend, counts: map[string]int{}}
	go func() {
		for {
			conn, err := lis.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			backend := s.backend
			s.counts[backend]++
			s.mu.Unlock()
			go forward(conn.(*net.TCPConn), backend)
		}
	}()
	return s
}

func (s *testService) route(backend string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.backend = backend
}

func (s *testService) count(backend string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.counts[backend]
}

// forward relays both ways, passing on half-closes and resets.
func forward(client *net.TCPConn, backend string) {
	defer client.Close()
	conn, err := net.Dial("tcp", backend)
	if err != nil {
		return
	}
	server := conn.(*net.TCPConn)
	defer server.Close()
	relay := func(dst, src *net.TCPConn) {
		if _, err := io.Copy(dst, src); err != nil {
			_ = dst.SetLinger(0)
			_ = dst.Close()
			return
		}
		_ = dst.CloseWrite()
	}
	done := make(chan struct{})
	go func() {
		relay(server, client)
		close(done)
	}()
	relay(client, server)
	<-done
}

// replicaTestDialer stands in for the Envoy gateway, which hold mode never uses.
type replicaTestDialer struct{ t *testing.T }

func (d replicaTestDialer) DialContext(context.Context, string) (net.Conn, error) {
	d.t.Error("hold mode dialed the gateway")
	return nil, errors.New("hold mode must not use the gateway")
}

func (replicaTestDialer) Close() error { return nil }

type replicaTestCertSource struct{}

func (replicaTestCertSource) MintWorkerCertificate(context.Context) (time.Time, error) {
	return time.Now().Add(time.Hour), nil
}

// startWorkerProxy starts an atunnel hold-mode Proxy as a worker would, with
// holderService as the holder address. Actor connections to the returned
// listener are relayed to dest.
func startWorkerProxy(t *testing.T, env *holderTestEnv, holderService, dest string) (*atunnelegress.Proxy, net.Listener) {
	t.Helper()
	proxy, err := atunnelegress.New(func(net.Conn) (string, error) { return dest, nil })
	if err != nil {
		t.Fatal(err)
	}
	lis := listenLoopback(t)
	serve, err := proxy.Bind(replicaTestActorUID)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = serve(ctx, lis) }()

	trustPath := filepath.Join(t.TempDir(), "trust-bundle.pem")
	if err := os.WriteFile(trustPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: env.serverCA.cert.Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	cert := env.actorCA.actorCert(t, holderTestActor)
	holder, err := atunnelegress.NewHolderClient(atunnelegress.HolderConfig{
		Address:              holderService,
		ServerName:           holderTestServerName,
		TrustBundlePath:      trustPath,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &cert, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := proxy.ActivateWithHolder(replicaTestActorUID, replicaTestDialer{t}, holder, replicaTestCertSource{}, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = proxy.Deactivate(context.Background(), replicaTestActorUID) })
	return proxy, lis
}

func dialTCP(t *testing.T, address string) *net.TCPConn {
	t.Helper()
	conn, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn.(*net.TCPConn)
}

// Two holder replicas behind one service address. Connections open on A,
// then the service sends new connections to B. Park, attach and drop still
// reach A at the address A returned on open, and B, which does not own the
// connections, refuses them. The upstream answers with Connection: close
// while parked; after the restore the actor gets the whole answer and the EOF.
func TestHolderReplicasThroughAtunnel(t *testing.T) {
	const request = "GET /slow HTTP/1.1\r\nHost: upstream\r\n\r\n"
	const response = "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 5\r\n\r\nhello"

	linA, linB := listenLoopback(t), listenLoopback(t)
	a := newHolderTestEnvWith(t, HolderConfig{AdvertiseAddress: linA.Addr().String()}, linA)
	b := a.replica(t, HolderConfig{AdvertiseAddress: linB.Addr().String()}, linB)
	service := newTestService(t, a.addr)

	gotRequest := make(chan struct{}, 2)
	respond := make(chan struct{})
	dest := startUpstream(t, func(c *net.TCPConn) {
		defer c.Close()
		if _, err := io.ReadFull(c, make([]byte, len(request))); err != nil {
			return
		}
		gotRequest <- struct{}{}
		<-respond
		_, _ = io.WriteString(c, response)
	})

	// Worker 1: the actor opens two connections and sends its request on each.
	worker1, actorLis1 := startWorkerProxy(t, a, service.addr, dest)
	kept, dropped := dialTCP(t, actorLis1.Addr().String()), dialTCP(t, actorLis1.Addr().String())
	for _, app := range []*net.TCPConn{kept, dropped} {
		if _, err := io.WriteString(app, request); err != nil {
			t.Fatal(err)
		}
		select {
		case <-gotRequest:
		case <-time.After(5 * time.Second):
			t.Fatal("the upstream got no request")
		}
	}
	if n := a.holder.connCount(); n != 2 {
		t.Fatalf("replica A holds %d connections, want 2", n)
	}

	// The checkpoint starts after the service moved to B.
	service.route(b.addr)
	frozen, err := worker1.Freeze(context.Background(), replicaTestActorUID)
	if err != nil {
		t.Fatal(err)
	}
	if len(frozen) != 2 {
		t.Fatalf("Freeze returned %d connections, want 2", len(frozen))
	}
	var keptFC, droppedFC atunnelegress.FrozenConn
	for _, fc := range frozen {
		if fc.HolderAddr != a.addr {
			t.Errorf("frozen connection %s has HolderAddr %q, want replica A %s", fc.ID, fc.HolderAddr, a.addr)
		}
		if fc.Conn.RemoteAddr().String() == kept.LocalAddr().String() {
			keptFC = fc
		} else {
			droppedFC = fc
		}
	}
	t.Cleanup(func() { _ = keptFC.Conn.Close(); _ = droppedFC.Conn.Close() })
	if keptFC.UpSent != int64(len(request)) || keptFC.DownWritten != 0 {
		t.Fatalf("frozen connection = %+v, want %d bytes up and none down", keptFC, len(request))
	}
	if err := droppedFC.Drop(context.Background()); err != nil {
		t.Fatalf("Drop: %v", err)
	}
	if n := a.holder.connCount(); n != 1 {
		t.Fatalf("replica A holds %d connections after the drop, want 1", n)
	}

	// B does not own the connection.
	cert := a.actorCA.actorCert(t, holderTestActor)
	wantHolderStatus(t, b.do(t, cert, holderOpPark, keptFC.ID, dest, holderUpOffsetHeader, strconv.Itoa(len(request))), http.StatusNotFound)
	wantHolderStatus(t, b.do(t, cert, holderOpAttach, keptFC.ID, dest, offsets(0, int64(len(request)))...), http.StatusNotFound)

	// The upstream answers and closes while parked; A resumes the actor.
	close(respond)
	eventually(t, "a resume", func() bool { return a.client.resumeCalls.Load() == 1 })

	// Worker 2 restores the actor; its service address reaches B.
	worker2, _ := startWorkerProxy(t, a, service.addr, dest)
	lis := listenLoopback(t)
	t.Cleanup(func() { _ = lis.Close() })
	app := dialTCP(t, lis.Addr().String())
	restored, err := lis.Accept()
	if err != nil {
		t.Fatal(err)
	}
	if err := worker2.Adopt(replicaTestActorUID, []atunnelegress.AdoptedConn{{
		ID: keptFC.ID, Destination: keptFC.Destination, Conn: restored.(*net.TCPConn),
		UpSent: keptFC.UpSent, DownWritten: keptFC.DownWritten, HolderAddr: keptFC.HolderAddr,
	}}); err != nil {
		t.Fatalf("Adopt: %v", err)
	}
	_ = app.SetReadDeadline(time.Now().Add(5 * time.Second))
	got, err := io.ReadAll(app)
	if err != nil {
		t.Fatalf("actor read: %v (got %q)", err, got)
	}
	if string(got) != response {
		t.Fatalf("actor got %q, want %q", got, response)
	}
	_ = app.Close()
	eventually(t, "replica A to release the connection", func() bool { return a.holder.connCount() == 0 })

	if n := service.count(b.addr); n != 0 {
		t.Errorf("the service sent %d holder requests to replica B, want 0", n)
	}
	if n := b.holder.connCount(); n != 0 {
		t.Errorf("replica B holds %d connections, want 0", n)
	}
}
