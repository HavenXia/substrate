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

package actornet

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/vishvananda/netlink"
	"golang.org/x/sys/unix"

	"go.ate.dev/substrate/internal/linuxsys"
	"go.ate.dev/substrate/internal/netns"
	"go.ate.dev/substrate/internal/roottest"
	"go.ate.dev/substrate/internal/tcprepair"
)

const handoffDestination = "93.184.216.34:443"

// An actor egress connection survives the gateway namespace being destroyed
// and rebuilt: atunnel's socket is dumped with data in every queue and
// restored into the new namespace, and neither side sees a reset. The client
// socket in the runtime namespace plays the actor; the lock plays its frozen
// sandbox.
func TestHandoffRestoresEgressConnection(t *testing.T) {
	roottest.Require(t, "creates network namespaces and uses TCP_REPAIR")

	t.Run("pending-both-ways", func(t *testing.T) {
		f := newHandoffFixture(t, "a0000000-0000-0000-0000-00000000000a")
		f.fillQueues(t, true)
		st := f.dump(t)
		f.rebuildGateway(t)
		rc, tail := f.restore(t, st, true)
		// RestoreWorkload's order: unlock, kick, then atunnel writes the tail.
		f.unlock(t)
		if err := tcprepair.Kick(rc); err != nil {
			t.Fatalf("Kick: %v", err)
		}
		writeString(t, rc, string(tail))

		expectRead(t, f.client, "S1bS2")
		// C3 comes from the client's retransmission timer, through the
		// stateless NAT.
		expectRead(t, rc, "C2-unreadC3")
		writeString(t, f.client, "C4")
		expectRead(t, rc, "C4")
		writeString(t, rc, "S4")
		expectRead(t, f.client, "S4")
		// Full-size segments, so checksum fixes on offloaded packets count.
		bulkBothWays(t, f.client, rc, 4<<20)
		f.checkNoResets(t)
	})

	// The actor stays idle, as one waiting for an HTTP response does, so the
	// first packet after the unlock comes from the restored socket.
	t.Run("restored-side-sends-first", func(t *testing.T) {
		f := newHandoffFixture(t, "b0000000-0000-0000-0000-00000000000b")
		f.fillQueues(t, false)
		st := f.dump(t)
		f.rebuildGateway(t)
		rc, tail := f.restore(t, st, true)
		f.unlock(t)
		writeString(t, rc, string(tail)+"S3")

		expectRead(t, f.client, "S1bS2S3")
		writeString(t, f.client, "C4")
		expectRead(t, rc, "C2-unreadC4")
		writeString(t, rc, "S4")
		expectRead(t, f.client, "S4")
		f.checkNoResets(t)
	})

	// With transmit checksum offload off on both veth ends, every packet
	// crosses with a complete checksum that the receiver verifies, so the
	// rewrite must fix the IP and TCP checksums exactly.
	t.Run("verified-checksums", func(t *testing.T) {
		f := newHandoffFixture(t, "d0000000-0000-0000-0000-00000000000d")
		f.fillQueues(t, true)
		st := f.dump(t)
		f.rebuildGateway(t)
		disableTxChecksum(t, f.n.GatewayNetNS, gatewayVethName)
		disableTxChecksum(t, f.n.RuntimeNetNS, ActorVethName)
		csumErrors := tcpCounter(t, f.n.RuntimeNetNS, "InCsumErrors")
		rc, tail := f.restore(t, st, true)
		f.unlock(t)
		if err := tcprepair.Kick(rc); err != nil {
			t.Fatalf("Kick: %v", err)
		}
		writeString(t, rc, string(tail))

		expectRead(t, f.client, "S1bS2")
		expectRead(t, rc, "C2-unreadC3")
		bulkBothWays(t, f.client, rc, 1<<20)
		if got := tcpCounter(t, f.n.GatewayNetNS, "InCsumErrors"); got != 0 {
			t.Errorf("gateway saw %d bad TCP checksums", got)
		}
		if got := tcpCounter(t, f.n.RuntimeNetNS, "InCsumErrors"); got != csumErrors {
			t.Errorf("runtime InCsumErrors went from %d to %d", csumErrors, got)
		}
		f.checkNoResets(t)
	})

	// Without the stateless NAT the restored socket's packets leave with the
	// gateway's own address, the actor's kernel finds no socket for them and
	// resets the restored side.
	t.Run("no-handoff-nat-resets", func(t *testing.T) {
		f := newHandoffFixture(t, "c0000000-0000-0000-0000-00000000000c")
		f.fillQueues(t, false)
		st := f.dump(t)
		f.rebuildGateway(t)
		rc, tail := f.restore(t, st, false)
		f.unlock(t)
		writeString(t, rc, string(tail)+"S3")

		_ = rc.SetReadDeadline(time.Now().Add(30 * time.Second))
		buf := make([]byte, len("C2-unread"))
		if _, err := io.ReadFull(rc, buf); err != nil {
			t.Fatalf("reading the restored receive queue: %v", err)
		}
		if _, err := rc.Read(buf); !errors.Is(err, syscall.ECONNRESET) {
			t.Fatalf("restored socket read after the actor's reset: got %v, want ECONNRESET", err)
		}
		if got := outRsts(t, f.n.RuntimeNetNS); got <= f.runtimeRsts {
			t.Errorf("runtime OutRsts stayed at %d; expected the actor side to reset", got)
		}
	})
}

type handoffFixture struct {
	uid      string
	cfg      SandboxNetworkConfig
	n        *SandboxNetwork
	listener net.Listener
	client   *net.TCPConn // in the runtime namespace
	server   *net.TCPConn // atunnel's accepted socket
	tuple    HandoffTuple

	gatewayMAC, actorMAC net.HardwareAddr
	runtimeRsts          uint64
}

func newHandoffFixture(t *testing.T, uid string) *handoffFixture {
	t.Helper()
	ctx := context.Background()
	f := &handoffFixture{uid: uid, cfg: SandboxNetworkConfig{ActorUID: uid, Veth: true, EgressPort: testEgressPort}}
	n, err := SetupSandboxNetwork(ctx, f.cfg)
	if err != nil {
		t.Fatalf("SetupSandboxNetwork: %v", err)
	}
	f.n = n
	// n.GatewayNetNS is replaced by rebuildGateway; this closes whichever is current.
	t.Cleanup(func() { _ = CleanupSandboxNetwork(n) })

	listeners, err := netns.Listen(ctx, n.GatewayNetNS, []uint16{testEgressPort})
	if err != nil {
		t.Fatalf("netns.Listen: %v", err)
	}
	f.listener = listeners[0]
	t.Cleanup(func() { _ = f.listener.Close() })

	accepted := make(chan net.Conn, 1)
	go func() {
		c, err := f.listener.Accept()
		if err != nil {
			close(accepted)
			return
		}
		accepted <- c
	}()
	if err := netns.Do(ctx, n.RuntimeNetNS, func(context.Context) error {
		c, err := net.DialTimeout("tcp", handoffDestination, 10*time.Second)
		if err != nil {
			return err
		}
		f.client = c.(*net.TCPConn)
		return nil
	}); err != nil {
		t.Fatalf("dialing %s from the runtime namespace: %v", handoffDestination, err)
	}
	t.Cleanup(func() { _ = f.client.Close() })
	c, ok := <-accepted
	if !ok {
		t.Fatal("atunnel's listener accepted nothing")
	}
	f.server = c.(*net.TCPConn)
	if dst, err := linuxsys.TCPOriginalDestination(f.server); err != nil || dst != handoffDestination {
		t.Fatalf("original destination %q, %v; want %s", dst, err, handoffDestination)
	}
	f.tuple = HandoffTuple{
		ActorPort: uint16(f.client.LocalAddr().(*net.TCPAddr).Port),
		LocalPort: uint16(f.server.LocalAddr().(*net.TCPAddr).Port),
		Original:  netip.MustParseAddrPort(handoffDestination),
	}
	f.gatewayMAC, f.actorMAC = linkMACs(t, f.n)
	return f
}

// fillQueues leaves "C2-unread" in atunnel's receive queue, "S1b" sent but
// unacked and "S2" unsent, under a full lock. With clientPending, "C3" sits
// in the client's retransmit queue.
func (f *handoffFixture) fillQueues(t *testing.T, clientPending bool) {
	t.Helper()
	writeString(t, f.client, "C1")
	expectRead(t, f.server, "C1")
	writeString(t, f.server, "S1")
	expectRead(t, f.client, "S1")
	writeString(t, f.client, "C2-unread")
	waitFor(t, "C2 to be acked", func() bool {
		return sockIoctl(t, f.server, unix.SIOCINQ) == len("C2-unread") && sockIoctl(t, f.client, unix.SIOCOUTQ) == 0
	})

	// Only the actor's packets are dropped, so S1b arrives but its ACK does not.
	if err := lockHandoff(f.n.GatewayNetNS, []HandoffTuple{f.tuple}, true, false); err != nil {
		t.Fatalf("lockHandoff from the actor: %v", err)
	}
	clientSegs := tcpCounter(t, f.n.RuntimeNetNS, "OutSegs")
	writeString(t, f.server, "S1b")
	waitFor(t, "S1b to arrive unacked", func() bool {
		return sockIoctl(t, f.client, unix.SIOCINQ) == len("S1b") &&
			sockIoctl(t, f.server, unix.SIOCOUTQ) == len("S1b") && sockIoctl(t, f.server, unix.SIOCOUTQNSD) == 0
	})
	// Wait out the client's delayed ACK, so this lock drops it. Sent after the
	// rebuild, it would create a REDIRECT conntrack entry that maps the
	// restored socket's packets even without the handoff NAT.
	waitFor(t, "the client to ack S1b", func() bool {
		return tcpCounter(t, f.n.RuntimeNetNS, "OutSegs") > clientSegs
	})

	if err := LockHandoff(f.n.GatewayNetNS, []HandoffTuple{f.tuple}); err != nil {
		t.Fatalf("LockHandoff: %v", err)
	}
	writeString(t, f.server, "S2")
	if clientPending {
		writeString(t, f.client, "C3")
	}
	waitFor(t, "S2 to stay unsent", func() bool {
		ok := sockIoctl(t, f.server, unix.SIOCOUTQNSD) == len("S2")
		if clientPending {
			ok = ok && sockIoctl(t, f.client, unix.SIOCOUTQ) == len("C3")
		}
		return ok
	})
}

func (f *handoffFixture) dump(t *testing.T) *tcprepair.State {
	t.Helper()
	gatewayRsts := outRsts(t, f.n.GatewayNetNS)
	f.runtimeRsts = outRsts(t, f.n.RuntimeNetNS)
	st, err := tcprepair.DumpConn(f.server)
	if err != nil {
		t.Fatalf("DumpConn: %v", err)
	}
	if got := string(st.RecvQueue); got != "C2-unread" {
		t.Errorf("dumped receive queue %q, want C2-unread", got)
	}
	if got := string(st.SendQueue); got != "S1bS2" || st.Unsent != uint32(len("S2")) {
		t.Errorf("dumped send queue %q with %d unsent, want S1bS2 with 2", got, st.Unsent)
	}
	wantLocal := netip.AddrPortFrom(handoffGatewayIP, testEgressPort)
	wantRemote := netip.AddrPortFrom(handoffActorIP, f.tuple.ActorPort)
	if st.Local != wantLocal || st.Remote != wantRemote {
		t.Errorf("dumped %s->%s, want %s->%s", st.Local, st.Remote, wantLocal, wantRemote)
	}
	// Nothing in the dump or the silent close may reach the wire.
	if got := outRsts(t, f.n.GatewayNetNS); got != gatewayRsts {
		t.Errorf("gateway OutRsts went from %d to %d across the dump", gatewayRsts, got)
	}
	return st
}

// rebuildGateway destroys the gateway namespace, waits for the kernel to tear
// it down with the veth pair, and builds a new one as SetupSandboxNetwork does:
// same addresses, empty conntrack, atunnel listening on the egress port.
func (f *handoffFixture) rebuildGateway(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	_ = f.listener.Close()
	if err := f.n.GatewayNetNS.Close(); err != nil {
		t.Fatal(err)
	}
	if err := netns.RemoveNamed(SandboxGatewayNetNSName(f.uid)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the old veth to go", func() bool {
		gone := false
		if err := netns.Do(ctx, f.n.RuntimeNetNS, func(context.Context) error {
			_, err := netlink.LinkByName(ActorVethName)
			gone = errors.As(err, &netlink.LinkNotFoundError{})
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return gone
	})

	outer, err := setupVethPair(ctx, f.cfg, f.n.RuntimeNetNS)
	if err != nil {
		t.Fatalf("setupVethPair: %v", err)
	}
	f.n.GatewayNetNS = outer
	if err := installEgressRules(outer, testEgressPort); err != nil {
		t.Fatalf("installEgressRules: %v", err)
	}
	// The restored socket must bind next to this.
	listeners, err := netns.Listen(ctx, outer, []uint16{testEgressPort})
	if err != nil {
		t.Fatalf("netns.Listen: %v", err)
	}
	f.listener = listeners[0]

	gatewayMAC, actorMAC := linkMACs(t, f.n)
	if !bytes.Equal(gatewayMAC, f.gatewayMAC) || !bytes.Equal(actorMAC, f.actorMAC) {
		t.Errorf("veth MACs changed from %s/%s to %s/%s", f.gatewayMAC, f.actorMAC, gatewayMAC, actorMAC)
	}
}

// restore locks the new namespace and restores the socket into it, as
// RestoreWorkload does before runsc runs.
func (f *handoffFixture) restore(t *testing.T, st *tcprepair.State, nat bool) (*net.TCPConn, []byte) {
	t.Helper()
	ns := f.n.GatewayNetNS
	ts := []HandoffTuple{f.tuple}
	if err := LockHandoff(ns, ts); err != nil {
		t.Fatalf("LockHandoff: %v", err)
	}
	if nat {
		if err := InstallHandoffNAT(ns, ts); err != nil {
			t.Fatalf("InstallHandoffNAT: %v", err)
		}
	}
	rc, tail, err := tcprepair.Restore(context.Background(), ns, st)
	if err != nil {
		t.Fatalf("Restore: %v", err)
	}
	t.Cleanup(func() { _ = rc.Close() })
	if got, want := rc.LocalAddr().String(), net.JoinHostPort(ActorVethGateway, strconv.Itoa(testEgressPort)); got != want {
		t.Errorf("restored local address %s, want %s", got, want)
	}
	if got, want := rc.RemoteAddr().String(), net.JoinHostPort(ActorVethIP, strconv.Itoa(int(f.tuple.ActorPort))); got != want {
		t.Errorf("restored remote address %s, want %s", got, want)
	}
	if string(tail) != "S2" {
		t.Errorf("unsent tail %q, want S2", tail)
	}
	return rc, tail
}

func (f *handoffFixture) unlock(t *testing.T) {
	t.Helper()
	if err := UnlockHandoff(f.n.GatewayNetNS); err != nil {
		t.Fatalf("UnlockHandoff: %v", err)
	}
	// A second unlock finds nothing to remove.
	if err := UnlockHandoff(f.n.GatewayNetNS); err != nil {
		t.Fatalf("UnlockHandoff again: %v", err)
	}
}

// bulkBothWays streams n patterned bytes each way at once and checks them.
func bulkBothWays(t *testing.T, a, b net.Conn, n int) {
	t.Helper()
	data := make([]byte, n)
	for i := range data {
		data[i] = byte(i*13) + byte(i>>11)
	}
	errs := make(chan error, 4)
	for _, pair := range [][2]net.Conn{{a, b}, {b, a}} {
		go func() {
			_ = pair[0].SetWriteDeadline(time.Now().Add(60 * time.Second))
			_, err := pair[0].Write(data)
			errs <- err
		}()
		go func() {
			_ = pair[1].SetReadDeadline(time.Now().Add(60 * time.Second))
			got := make([]byte, n)
			if _, err := io.ReadFull(pair[1], got); err != nil {
				errs <- err
				return
			}
			if !bytes.Equal(got, data) {
				errs <- errors.New("bulk data differs")
				return
			}
			errs <- nil
		}()
	}
	for range 4 {
		if err := <-errs; err != nil {
			t.Fatalf("bulk transfer: %v", err)
		}
	}
}

func (f *handoffFixture) checkNoResets(t *testing.T) {
	t.Helper()
	if got := outRsts(t, f.n.GatewayNetNS); got != 0 {
		t.Errorf("the new gateway namespace sent %d resets", got)
	}
	if got := outRsts(t, f.n.RuntimeNetNS); got != f.runtimeRsts {
		t.Errorf("runtime OutRsts went from %d to %d", f.runtimeRsts, got)
	}
}

func linkMACs(t *testing.T, n *SandboxNetwork) (gateway, actor net.HardwareAddr) {
	t.Helper()
	ctx := context.Background()
	for _, side := range []struct {
		ns   netns.Handle
		name string
		mac  *net.HardwareAddr
	}{{n.GatewayNetNS, gatewayVethName, &gateway}, {n.RuntimeNetNS, ActorVethName, &actor}} {
		if err := netns.Do(ctx, side.ns, func(context.Context) error {
			link, err := netlink.LinkByName(side.name)
			if err != nil {
				return err
			}
			*side.mac = link.Attrs().HardwareAddr
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	return gateway, actor
}

func TestVethMACs(t *testing.T) {
	gateway, actor := vethMACs("a0000000-0000-0000-0000-00000000000a")
	again, _ := vethMACs("a0000000-0000-0000-0000-00000000000a")
	other, _ := vethMACs("b0000000-0000-0000-0000-00000000000b")
	if !bytes.Equal(gateway, again) || bytes.Equal(gateway, other) || bytes.Equal(gateway, actor) {
		t.Errorf("MACs not fixed per actor and distinct: %s %s %s %s", gateway, again, other, actor)
	}
	for _, mac := range []net.HardwareAddr{gateway, actor} {
		if mac[0]&0x01 != 0 || mac[0]&0x02 == 0 {
			t.Errorf("%s is not a locally administered unicast MAC", mac)
		}
	}
}

func writeString(t *testing.T, c net.Conn, s string) {
	t.Helper()
	if _, err := io.WriteString(c, s); err != nil {
		t.Fatalf("write %q: %v", s, err)
	}
}

func expectRead(t *testing.T, c net.Conn, want string) {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(30 * time.Second))
	buf := make([]byte, len(want))
	if n, err := io.ReadFull(c, buf); err != nil {
		t.Fatalf("reading %q, got %q: %v", want, buf[:n], err)
	}
	if string(buf) != want {
		t.Fatalf("read %q, want %q", buf, want)
	}
}

func sockIoctl(t *testing.T, c *net.TCPConn, req uint) int {
	t.Helper()
	raw, err := c.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var v int
	var ioErr error
	if err := raw.Control(func(fd uintptr) { v, ioErr = unix.IoctlGetInt(int(fd), req) }); err != nil {
		t.Fatal(err)
	}
	if ioErr != nil {
		t.Fatal(ioErr)
	}
	return v
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// outRsts reads Tcp OutRsts for ns.
func outRsts(t *testing.T, ns netns.Handle) uint64 {
	t.Helper()
	return tcpCounter(t, ns, "OutRsts")
}

// tcpCounter reads one Tcp counter from ns's /proc/net/snmp.
func tcpCounter(t *testing.T, ns netns.Handle, name string) uint64 {
	t.Helper()
	var n uint64
	if err := netns.Do(context.Background(), ns, func(context.Context) error {
		f, err := os.Open("/proc/thread-self/net/snmp")
		if err != nil {
			return err
		}
		defer f.Close()
		var header []string
		scanner := bufio.NewScanner(f)
		for scanner.Scan() {
			fields := strings.Fields(scanner.Text())
			if len(fields) == 0 || fields[0] != "Tcp:" {
				continue
			}
			if header == nil {
				header = fields
				continue
			}
			for i, h := range header {
				if h == name {
					n, err = strconv.ParseUint(fields[i], 10, 64)
					return err
				}
			}
		}
		return fmt.Errorf("no Tcp %s in snmp", name)
	}); err != nil {
		t.Fatal(err)
	}
	return n
}

// disableTxChecksum is "ethtool -K <link> tx off" in ns.
func disableTxChecksum(t *testing.T, ns netns.Handle, link string) {
	t.Helper()
	if err := netns.Do(context.Background(), ns, func(context.Context) error {
		fd, err := unix.Socket(unix.AF_INET, unix.SOCK_DGRAM|unix.SOCK_CLOEXEC, 0)
		if err != nil {
			return err
		}
		defer unix.Close(fd)
		value := struct{ cmd, data uint32 }{cmd: unix.ETHTOOL_STXCSUM}
		var ifr struct {
			name [unix.IFNAMSIZ]byte
			data uintptr
			_    [16]byte
		}
		copy(ifr.name[:], link)
		ifr.data = uintptr(unsafe.Pointer(&value))
		if _, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(fd), unix.SIOCETHTOOL, uintptr(unsafe.Pointer(&ifr))); errno != 0 {
			return errno
		}
		return nil
	}); err != nil {
		t.Fatalf("turning off tx checksumming on %s: %v", link, err)
	}
}
