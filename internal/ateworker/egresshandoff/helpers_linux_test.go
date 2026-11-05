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

package egresshandoff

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
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/google/nftables"
	"github.com/vishvananda/netlink"

	"go.ate.dev/substrate/internal/ateworker/actornet"
	"go.ate.dev/substrate/internal/atunnel/egress"
	"go.ate.dev/substrate/internal/linuxsys"
	"go.ate.dev/substrate/internal/netns"
	"go.ate.dev/substrate/internal/tcprepair"
	"go.ate.dev/substrate/internal/testcert"
	"golang.org/x/sys/unix"
)

const (
	testUID         = "e0000000-0000-0000-0000-00000000000e"
	testDestination = "93.184.216.34:443"
	testEgressPort  = 15001
)

// transcript records everything each side sent, so the other side can check
// it got every byte once and in order.
type transcript struct {
	t                       *testing.T
	up, down                bytes.Buffer
	actorRead, upstreamRead int
}

func (tr *transcript) sendUp(actor *net.TCPConn, data []byte) {
	tr.t.Helper()
	tr.up.Write(data)
	writeAll(tr.t, actor, data)
}

func (tr *transcript) sendDown(upstream *net.TCPConn, data []byte) {
	tr.t.Helper()
	tr.down.Write(data)
	writeAll(tr.t, upstream, data)
}

// expectDown reads n bytes at the actor; n < 0 means everything not yet read.
func (tr *transcript) expectDown(actor *net.TCPConn, n int, what string) {
	tr.t.Helper()
	expectNext(tr.t, actor, tr.down.Bytes(), &tr.actorRead, n, what)
}

func (tr *transcript) expectUp(upstream *net.TCPConn, n int, what string) {
	tr.t.Helper()
	expectNext(tr.t, upstream, tr.up.Bytes(), &tr.upstreamRead, n, what)
}

func expectNext(t *testing.T, conn *net.TCPConn, all []byte, read *int, n int, what string) {
	t.Helper()
	if n < 0 {
		n = len(all) - *read
	}
	got := readExactly(t, conn, n, what)
	if want := all[*read : *read+n]; !bytes.Equal(got, want) {
		t.Fatalf("%s: bytes %d-%d differ", what, *read, *read+n)
	}
	*read += n
}

// handshake is the start of an HTTP call.
func (tr *transcript) handshake(actor, upstream *net.TCPConn) {
	tr.t.Helper()
	tr.sendUp(actor, []byte("POST /v1/chat HTTP/1.1\r\n\r\n"))
	tr.expectUp(upstream, -1, "request")
	tr.sendDown(upstream, []byte("HTTP/1.1 200 OK\r\n\r\n"))
	tr.expectDown(actor, -1, "response head")
}

// pendBothWays leaves bytes in every buffer on the way: the actor reads only
// part of a large response, and has just sent more of its request.
func (tr *transcript) pendBothWays(cycle int, actor, upstream *net.TCPConn) {
	tr.t.Helper()
	tr.sendDown(upstream, pattern(cycle, 3<<20))
	tr.expectDown(actor, 64<<10, "response before suspend")
	tr.sendUp(actor, pattern(cycle+10, 4000))
	tr.expectUp(upstream, 4000, "request before suspend")
}

// drainAndGoLive checks everything sent so far arrives, then live traffic.
func (tr *transcript) drainAndGoLive(actor, upstream *net.TCPConn) {
	tr.t.Helper()
	tr.expectDown(actor, -1, "response after resume")
	tr.expectUp(upstream, -1, "request after resume")
	tr.sendDown(upstream, []byte("live down"))
	tr.expectDown(actor, -1, "live response")
	tr.sendUp(actor, []byte("live up"))
	tr.expectUp(upstream, -1, "live request")
}

// closeBothWays checks half-closes still go through.
func (tr *transcript) closeBothWays(actor, upstream *net.TCPConn) {
	tr.t.Helper()
	if err := upstream.CloseWrite(); err != nil {
		tr.t.Fatal(err)
	}
	expectEOF(tr.t, actor, "actor")
	if err := actor.CloseWrite(); err != nil {
		tr.t.Fatal(err)
	}
	expectEOF(tr.t, upstream, "upstream")
}

// checkFrozen checks Freeze took the actor's one connection, with keepalive
// off, and returns its socket.
func checkFrozen(t *testing.T, frozen *Frozen, cycle int) *net.TCPConn {
	t.Helper()
	if frozen == nil || len(frozen.conns) != 1 {
		t.Fatalf("cycle %d: Freeze returned %+v; want one connection", cycle, frozen)
	}
	conn := frozen.conns[0].Conn
	if v := socketInt(t, conn, func(fd int) (int, error) {
		return unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_KEEPALIVE)
	}); v != 0 {
		t.Fatalf("cycle %d: frozen socket keeps SO_KEEPALIVE=%d", cycle, v)
	}
	return conn
}

// sendAfterLock sends from the actor after Freeze: the bytes queue in the
// frozen socket and must travel in the dump.
func (tr *transcript) sendAfterLock(actor, frozenConn *net.TCPConn, cycle int) {
	tr.t.Helper()
	tr.sendUp(actor, pattern(cycle+20, 3000))
	waitUntil(tr.t, "the post-lock bytes to queue in the frozen socket", func() bool {
		return inQueue(tr.t, frozenConn) == 3000
	})
}

// atunnelSocket finds atunnel's socket for the actor's connection among this
// process's descriptors, while atunnel still owns it.
func atunnelSocket(t *testing.T, actor *net.TCPConn) int {
	t.Helper()
	actorAddr := tcpAddrPort(actor.LocalAddr())
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		fd, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		local, err1 := unix.Getsockname(fd)
		peer, err2 := unix.Getpeername(fd)
		if err1 != nil || err2 != nil {
			continue
		}
		if sockaddrPort(local).Port() == testEgressPort && sockaddrPort(peer) == actorAddr {
			return fd
		}
	}
	t.Fatalf("no atunnel socket for %s", actorAddr)
	return -1
}

// sockaddrPort unmaps the v4-mapped addresses of Go's dual-stack listeners.
func sockaddrPort(sa unix.Sockaddr) netip.AddrPort {
	switch sa := sa.(type) {
	case *unix.SockaddrInet4:
		return netip.AddrPortFrom(netip.AddrFrom4(sa.Addr), uint16(sa.Port))
	case *unix.SockaddrInet6:
		return netip.AddrPortFrom(netip.AddrFrom16(sa.Addr).Unmap(), uint16(sa.Port))
	}
	return netip.AddrPort{}
}

// sentUnacked is how many bytes fd sent that its peer has not acknowledged.
func sentUnacked(t *testing.T, fd int) int {
	t.Helper()
	outq, err1 := unix.IoctlGetInt(fd, unix.SIOCOUTQ)
	unsent, err2 := unix.IoctlGetInt(fd, unix.SIOCOUTQNSD)
	if err1 != nil || err2 != nil {
		t.Fatalf("send queue of fd %d: %v, %v", fd, err1, err2)
	}
	return outq - unsent
}

// sentOffset is how far into the down stream atunnel's socket fd has sent.
// It reads the acknowledged count first, so an ACK arriving meanwhile makes
// the result smaller, never larger.
func sentOffset(t *testing.T, fd int, ackedBase int64) int64 {
	t.Helper()
	info, err := unix.GetsockoptTCPInfo(fd, unix.IPPROTO_TCP, unix.TCP_INFO)
	if err != nil {
		t.Fatalf("TCP_INFO of fd %d: %v", fd, err)
	}
	return ackedBase + int64(info.Bytes_acked) + int64(sentUnacked(t, fd))
}

// readHandoff checks the handoff file holds the connection, the bytes the
// actor sent after the lock, and the holder replica that owns it. With
// wantInFlight, it also checks the dump holds sent but unacknowledged bytes.
func (tr *transcript) readHandoff(dir string, cycle int, holderAddr string, wantInFlight bool) *handoffFile {
	tr.t.Helper()
	handoff, err := readFile(dir)
	if err != nil || len(handoff.Conns) != 1 || handoff.Conns[0].TCP == nil {
		tr.t.Fatalf("cycle %d: handoff file %+v, %v", cycle, handoff, err)
	}
	c := handoff.Conns[0]
	tr.t.Logf("cycle %d: handed off conn %s (holder %s) up %d down %d, %s -> %s, send queue %d (sent but unacked %d), receive queue %d",
		cycle, c.ID, c.HolderAddr, c.UpSent, c.DownWritten, c.TCP.Local, c.TCP.Remote,
		len(c.TCP.SendQueue), len(c.TCP.SendQueue)-int(c.TCP.Unsent), len(c.TCP.RecvQueue))
	if wantInFlight && len(c.TCP.SendQueue) <= int(c.TCP.Unsent) {
		tr.t.Fatalf("cycle %d: the dump holds no sent but unacknowledged bytes", cycle)
	}
	if !bytes.Equal(c.TCP.RecvQueue, tr.up.Bytes()[tr.up.Len()-3000:]) {
		tr.t.Fatalf("cycle %d: receive queue of %d bytes is not what the actor sent after the lock", cycle, len(c.TCP.RecvQueue))
	}
	if c.HolderAddr != holderAddr {
		tr.t.Fatalf("cycle %d: handoff names holder %q, want the replica %q", cycle, c.HolderAddr, holderAddr)
	}
	return handoff
}

func inQueue(t *testing.T, conn *net.TCPConn) int {
	t.Helper()
	return socketInt(t, conn, func(fd int) (int, error) { return unix.IoctlGetInt(fd, unix.SIOCINQ) })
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
	deadline := time.Now().Add(20 * time.Second)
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

func hasTable(t *testing.T, ns netns.Handle, name string) bool {
	t.Helper()
	c, err := nftables.New(nftables.WithNetNSFd(int(ns)))
	if err != nil {
		t.Fatal(err)
	}
	tables, err := c.ListTablesOfFamily(nftables.TableFamilyIPv4)
	if err != nil {
		t.Fatal(err)
	}
	for _, table := range tables {
		if table.Name == name {
			return true
		}
	}
	return false
}

// dumpActor stands in for runsc checkpoint: the actor's side of the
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

func dialFrom(t *testing.T, ns netns.Handle) *net.TCPConn {
	t.Helper()
	var client *net.TCPConn
	if err := netns.Do(context.Background(), ns, func(context.Context) error {
		c, err := net.DialTimeout("tcp", testDestination, 10*time.Second)
		if err != nil {
			return err
		}
		client = c.(*net.TCPConn)
		return nil
	}); err != nil {
		t.Fatalf("dialing %s: %v", testDestination, err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

type testEnv struct {
	holder     *testHolder
	upstreamLn *net.TCPListener
	trustPath  string
	clientCert tls.Certificate
}

func newTestEnv(t *testing.T) *testEnv {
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
	env := &testEnv{upstreamLn: ln, trustPath: trustPath, clientCert: cert}
	env.holder = newTestHolder(t, cert, func() (net.Conn, error) { return net.Dial("tcp", ln.Addr().String()) })
	return env
}

func (env *testEnv) acceptUpstream(t *testing.T) *net.TCPConn {
	t.Helper()
	_ = env.upstreamLn.SetDeadline(time.Now().Add(30 * time.Second))
	conn, err := env.upstreamLn.AcceptTCP()
	if err != nil {
		t.Fatalf("accepting the holder's upstream connection: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// testWorker is one worker hosting the actor: its own Proxy and a fresh
// sandbox network, as hostActor builds them.
type testWorker struct {
	env     *testEnv
	proxy   *egress.Proxy
	session *actornet.SandboxSession
	// tap is the micro-VM's tap; cloud-hypervisor holds it until teardown.
	tap *os.File
}

// startWorker hosts the actor: with veth, as the gVisor worker does;
// without, as the micro-VM worker does, with atunnel next to the tap.
func (env *testEnv) startWorker(t *testing.T, veth bool) *testWorker {
	t.Helper()
	proxy, err := egress.New(linuxsys.TCPOriginalDestination)
	if err != nil {
		t.Fatal(err)
	}
	session, err := actornet.ServeSandbox(context.Background(), actornet.SandboxNetworkConfig{
		ActorUID: testUID, Veth: veth, EgressPort: testEgressPort,
	}, proxy, nil)
	if err != nil {
		t.Fatalf("ServeSandbox: %v", err)
	}
	w := &testWorker{env: env, proxy: proxy, session: session}
	t.Cleanup(w.stop)
	if !veth {
		w.tap = newWorkerTap(t, session.Network.GatewayNetNS)
	}
	return w
}

func (w *testWorker) gatewayNS() netns.Handle { return w.session.Network.GatewayNetNS }

// activate is tunnel.ActivateEgress in hold mode.
func (w *testWorker) activate(t *testing.T) {
	t.Helper()
	holder, err := egress.NewHolderClient(egress.HolderConfig{
		Address:              w.env.holder.serviceAddr,
		ServerName:           "127.0.0.1",
		TrustBundlePath:      w.env.trustPath,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &w.env.clientCert, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.proxy.ActivateWithHolder(testUID, noGateway{t}, holder, fixedCertificate{}, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
}

// stop is terminateWorkload: deactivate egress, stop the VMM, unhost.
func (w *testWorker) stop() {
	_ = w.proxy.Deactivate(context.Background(), testUID)
	if w.tap != nil {
		_ = w.tap.Close()
	}
	_ = w.session.Close(context.Background())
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

// The micro-VM worker's fixed MACs (cmd/ateworker-microvm/net.go): the
// guest's ARP entry for the gateway must stay valid on a new tap.
var (
	testGatewayMAC = net.HardwareAddr{0x02, 0xa8, 0x1e, 0, 0, 1}
	testGuestMAC   = net.HardwareAddr{0x02, 0xa8, 0x1e, 0, 0, 2}
)

// newTap creates a one-queue tap in ns the way setupActorTap does and
// returns its descriptor.
func newTap(t *testing.T, ns netns.Handle, name string, mac net.HardwareAddr, addr *netlink.Addr, gateway net.IP) *os.File {
	t.Helper()
	var file *os.File
	if err := netns.Do(context.Background(), ns, func(context.Context) error {
		tap := &netlink.Tuntap{
			LinkAttrs: netlink.LinkAttrs{Name: name, MTU: 1500},
			Mode:      netlink.TUNTAP_MODE_TAP,
			Flags:     netlink.TUNTAP_NO_PI | netlink.TUNTAP_VNET_HDR,
			Queues:    1,
		}
		if err := netlink.LinkAdd(tap); err != nil {
			return fmt.Errorf("creating tap %s: %w", name, err)
		}
		file = tap.Fds[0]
		link, err := netlink.LinkByName(name)
		if err != nil {
			return err
		}
		if err := netlink.LinkSetHardwareAddr(link, mac); err != nil {
			return err
		}
		if err := netlink.AddrReplace(link, addr); err != nil {
			return err
		}
		if err := netlink.LinkSetUp(link); err != nil {
			return err
		}
		if gateway != nil {
			return netlink.RouteReplace(&netlink.Route{LinkIndex: link.Attrs().Index, Gw: gateway})
		}
		return nil
	}); err != nil {
		t.Fatalf("setting up tap %s: %v", name, err)
	}
	return file
}

// newWorkerTap is the micro-VM worker's tap0_kata: the gateway address and
// MAC on the host side of the guest's virtio-net.
func newWorkerTap(t *testing.T, ns netns.Handle) *os.File {
	return newTap(t, ns, "tap0_kata", testGatewayMAC, actornet.HostVethAddr, nil)
}

// testVM stands in for cloud-hypervisor and its guest. The guest is a
// namespace whose eth0 is a tap the test holds, and "the VMM" copies frames
// between it and a worker's tap. Pausing stops the copy. The guest kernel
// keeps its TCP state throughout, as guest RAM does across a micro-VM
// snapshot.
type testVM struct {
	ns   netns.Handle
	eth0 *os.File

	mu sync.Mutex
	// host is the worker tap while the guest runs, nil while it is paused.
	host     *os.File
	hostDone chan struct{}
}

func newTestVM(t *testing.T) *testVM {
	t.Helper()
	const name = "egresshandoff-test-guest"
	ns, err := netns.CreateNamed(name)
	if err != nil {
		t.Fatalf("creating the guest namespace: %v", err)
	}
	vm := &testVM{ns: ns}
	vm.eth0 = newTap(t, ns, "eth0", testGuestMAC, actornet.ActorVethAddr, actornet.ActorVethGwIP)
	go vm.guestToHost()
	t.Cleanup(func() {
		vm.pause()
		_ = vm.eth0.Close()
		ns.Close()
		_ = netns.RemoveNamed(name)
	})
	return vm
}

// guestToHost forwards the guest's frames to the worker tap. While the guest
// is paused they are lost, as if it had not sent them.
func (vm *testVM) guestToHost() {
	buf := make([]byte, 64<<10)
	for {
		n, err := vm.eth0.Read(buf)
		if err != nil {
			return
		}
		vm.mu.Lock()
		host := vm.host
		vm.mu.Unlock()
		if host != nil {
			_, _ = host.Write(buf[:n])
		}
	}
}

// run starts or resumes the guest on a worker's tap.
func (vm *testVM) run(tap *os.File) {
	done := make(chan struct{})
	vm.mu.Lock()
	vm.host, vm.hostDone = tap, done
	vm.mu.Unlock()
	go func() {
		defer close(done)
		buf := make([]byte, 64<<10)
		for {
			n, err := tap.Read(buf)
			if err != nil {
				return
			}
			_, _ = vm.eth0.Write(buf[:n])
		}
	}()
}

// stallToGuest stops delivering frames to the guest, which still sends.
// Frames left in the tap when the guest pauses are lost.
func (vm *testVM) stallToGuest() {
	vm.mu.Lock()
	tap, done := vm.host, vm.hostDone
	vm.mu.Unlock()
	if tap != nil {
		_ = tap.SetReadDeadline(time.Unix(1, 0))
		<-done
	}
}

// pause stops the guest's network. The worker keeps its tap until teardown.
func (vm *testVM) pause() {
	vm.mu.Lock()
	tap, done := vm.host, vm.hostDone
	vm.host, vm.hostDone = nil, nil
	vm.mu.Unlock()
	if tap != nil {
		_ = tap.SetReadDeadline(time.Unix(1, 0))
		<-done
	}
}

// testHolder implements the holder side of the protocol in process,
// retaining every upstream byte. Opens go to its service address, and it
// answers them with its replica address, where every later op must go.
type testHolder struct {
	serviceAddr, replicaAddr string
	dial                     func() (net.Conn, error)

	mu    sync.Mutex
	conns map[string]*testHeldConn
	// ops counts requests by listener address and op.
	ops map[string]int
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
	h := &testHolder{dial: dial, conns: map[string]*testHeldConn{}, ops: map[string]int{}}
	listen := func() string {
		ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{cert},
			ClientAuth:   tls.RequireAnyClientCert,
			NextProtos:   []string{"http/1.1"},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ln.Close() })
		addr := ln.Addr().String()
		go func() {
			for {
				conn, err := ln.Accept()
				if err != nil {
					return
				}
				go h.serve(addr, conn.(*tls.Conn))
			}
		}()
		return addr
	}
	h.serviceAddr, h.replicaAddr = listen(), listen()
	t.Cleanup(func() {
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
	return h
}

// count returns how many op requests reached addr.
func (h *testHolder) count(addr, op string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.ops[addr+" "+op]
}

func reply(conn *tls.Conn, status int, header http.Header) {
	var b bytes.Buffer
	fmt.Fprintf(&b, "HTTP/1.1 %d %s\r\n", status, http.StatusText(status))
	_ = header.Write(&b)
	b.WriteString("\r\n")
	_, _ = conn.Write(b.Bytes())
}

func (h *testHolder) serve(addr string, conn *tls.Conn) {
	br := bufio.NewReader(conn)
	req, err := http.ReadRequest(br)
	if err != nil || req.Method != http.MethodConnect {
		_ = conn.Close()
		return
	}
	id := req.Header.Get("Ate-Conn-Id")
	op := req.Header.Get("Ate-Holder-Op")
	h.mu.Lock()
	c := h.conns[id]
	h.ops[addr+" "+op]++
	h.mu.Unlock()
	switch {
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
		reply(conn, http.StatusOK, http.Header{"Ate-Holder-Addr": {h.replicaAddr}})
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
	case op == "drop":
		_ = c.upstream.Close()
		c.mu.Lock()
		c.parkLocked()
		c.mu.Unlock()
		h.mu.Lock()
		delete(h.conns, id)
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
