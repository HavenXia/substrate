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

package tcprepair

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/nftables"
	"github.com/google/nftables/binaryutil"
	"github.com/google/nftables/expr"
	"github.com/vishvananda/netlink"
	"golang.org/x/sys/unix"

	"go.ate.dev/substrate/internal/netns"
	"go.ate.dev/substrate/internal/roottest"
)

// Dumps the server side of a loopback connection with data in every queue,
// restores it in the same namespace, and checks both byte streams.
func TestTCPRepairLoopback(t *testing.T) {
	roottest.Require(t, "creates a network namespace and uses TCP_REPAIR")
	ctx := context.Background()
	ns, client, server := loopbackPair(t, "smoke")
	clientPort := uint16(client.LocalAddr().(*net.TCPAddr).Port)
	serverPort := uint16(server.LocalAddr().(*net.TCPAddr).Port)

	write(t, client, "C1")
	expectRead(t, server, "C1")
	write(t, server, "S1")
	expectRead(t, client, "S1")

	// The server never reads this before the dump: its receive queue.
	write(t, client, "C2-unread")
	waitFor(t, "C2 acked", func() bool { return ioctl(t, server, unix.SIOCINQ) == 9 && ioctl(t, client, unix.SIOCOUTQ) == 0 })

	// Drop the client's ACKs: S1b is sent but unacked.
	lockPorts(t, ns, portDrop{nftables.ChainHookPrerouting, clientPort, serverPort})
	write(t, server, "S1b")
	waitFor(t, "S1b delivered", func() bool {
		return ioctl(t, client, unix.SIOCINQ) == 3 && ioctl(t, server, unix.SIOCOUTQ) == 3 && ioctl(t, server, unix.SIOCOUTQNSD) == 0
	})
	// Drop the server's output too: S2 is never transmitted, and C3 sits in
	// the client's retransmit queue.
	lockPorts(t, ns,
		portDrop{nftables.ChainHookPrerouting, clientPort, serverPort},
		portDrop{nftables.ChainHookOutput, serverPort, clientPort})
	write(t, server, "S2")
	write(t, client, "C3")
	waitFor(t, "S2 unsent", func() bool { return ioctl(t, server, unix.SIOCOUTQNSD) == 2 && ioctl(t, client, unix.SIOCOUTQ) == 2 })

	rstBefore := outRsts(t, ns)
	st, err := DumpConn(server)
	if err != nil {
		t.Fatalf("DumpConn: %v", err)
	}
	if got := string(st.RecvQueue); got != "C2-unread" {
		t.Errorf("RecvQueue = %q, want C2-unread", got)
	}
	if got := string(st.SendQueue); got != "S1bS2" || st.Unsent != 2 {
		t.Errorf("SendQueue = %q with %d unsent, want S1bS2 with 2", got, st.Unsent)
	}
	if st.Local.Port() != serverPort || st.Remote.Port() != clientPort {
		t.Errorf("dumped %s->%s, want ports %d->%d", st.Local, st.Remote, serverPort, clientPort)
	}
	// The state travels as JSON.
	encoded, err := json.Marshal(st)
	if err != nil {
		t.Fatal(err)
	}
	var decoded State
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}

	restored, tail, err := Restore(ctx, ns, &decoded)
	if err != nil {
		t.Fatalf("Restore: %v", err)
	}
	defer restored.Close()
	if string(tail) != "S2" {
		t.Errorf("unsent tail = %q, want S2", tail)
	}
	// The buffer sizes carry over instead of doubling on every handoff.
	if got := sockoptInt(t, restored, unix.SO_SNDBUF); got != decoded.SndBuf/2*2 {
		t.Errorf("restored SO_SNDBUF = %d, want %d", got, decoded.SndBuf)
	}
	if got := sockoptInt(t, restored, unix.SO_RCVBUF); got != decoded.RcvBuf/2*2 {
		t.Errorf("restored SO_RCVBUF = %d, want %d", got, decoded.RcvBuf)
	}
	write(t, restored, string(tail))
	unlockPorts(t, ns)
	if err := Kick(restored); err != nil {
		t.Fatalf("Kick: %v", err)
	}

	expectRead(t, client, "S1bS2")
	expectRead(t, restored, "C2-unreadC3")
	write(t, client, "C4")
	expectRead(t, restored, "C4")
	write(t, restored, "S4")
	expectRead(t, client, "S4")
	if got := outRsts(t, ns); got != rstBefore {
		t.Errorf("OutRsts went from %d to %d", rstBefore, got)
	}
}

// Queues spanning many skbs, more than one receive-queue write takes, with
// both directions still streaming after the restore.
func TestTCPRepairLoopbackLargeQueues(t *testing.T) {
	roottest.Require(t, "creates a network namespace and uses TCP_REPAIR")
	ctx := context.Background()
	ns, client, server := loopbackPair(t, "large")
	clientPort := uint16(client.LocalAddr().(*net.TCPAddr).Port)
	serverPort := uint16(server.LocalAddr().(*net.TCPAddr).Port)
	up, down := pattern(4<<20, 1), pattern(8<<20, 2)

	// The server reads nothing, so up fills its receive queue.
	upWritten := make(chan int, 1)
	go func() { n, _ := client.Write(up); upWritten <- n }()
	waitStable(t, "the server's receive queue to fill", func() int { return ioctl(t, server, unix.SIOCINQ) })

	lockPorts(t, ns, portDrop{nftables.ChainHookPrerouting, clientPort, serverPort})
	downWritten := make(chan int, 1)
	go func() { n, _ := server.Write(down); downWritten <- n }()
	waitStable(t, "the server's send queue to fill", func() int { return ioctl(t, server, unix.SIOCOUTQ) })
	lockPorts(t, ns,
		portDrop{nftables.ChainHookPrerouting, clientPort, serverPort},
		portDrop{nftables.ChainHookOutput, serverPort, clientPort})
	_ = server.SetWriteDeadline(time.Now())
	_ = client.SetWriteDeadline(time.Now())
	nDown, nUp := <-downWritten, <-upWritten
	_ = client.SetWriteDeadline(time.Time{})

	rstBefore := outRsts(t, ns)
	st, err := DumpConn(server)
	if err != nil {
		t.Fatalf("DumpConn: %v", err)
	}
	t.Logf("receive queue %d, send queue %d (%d unsent), options %#x wscale %d/%d mss %d window %+v",
		len(st.RecvQueue), len(st.SendQueue), st.Unsent, st.Options, st.SndWscale, st.RcvWscale, st.MSSClamp, st.Window)
	if len(st.RecvQueue) < 64<<10 || !bytes.Equal(st.RecvQueue, up[:len(st.RecvQueue)]) {
		t.Fatalf("receive queue of %d bytes is not a large prefix of what the client wrote", len(st.RecvQueue))
	}
	// Nothing the server wrote was acked.
	if !bytes.Equal(st.SendQueue, down[:nDown]) || st.Unsent == 0 || int(st.Unsent) == len(st.SendQueue) {
		t.Fatalf("send queue of %d bytes (%d unsent) does not match the %d written", len(st.SendQueue), st.Unsent, nDown)
	}

	restored, tail, err := Restore(ctx, ns, st)
	if err != nil {
		t.Fatalf("Restore: %v", err)
	}
	defer restored.Close()
	unlockPorts(t, ns)
	if err := Kick(restored); err != nil {
		t.Fatalf("Kick: %v", err)
	}

	errs := make(chan error, 4)
	go func() { errs <- readAll(client, down) }()
	go func() { errs <- readAll(restored, up) }()
	go func() { errs <- writeAll(restored, tail, down[nDown:]) }()
	go func() { errs <- writeAll(client, up[nUp:]) }()
	for range 4 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	if got := outRsts(t, ns); got != rstBefore {
		t.Errorf("OutRsts went from %d to %d", rstBefore, got)
	}
}

func pattern(n int, seed byte) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*7) + byte(i>>12) + seed
	}
	return b
}

// waitStable waits for a positive value that stops changing.
func waitStable(t *testing.T, what string, value func() int) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	last, since := -1, time.Now()
	for {
		v := value()
		if v != last {
			last, since = v, time.Now()
		} else if v > 0 && time.Since(since) > 500*time.Millisecond {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s (at %d)", what, v)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func readAll(c net.Conn, want []byte) error {
	_ = c.SetReadDeadline(time.Now().Add(60 * time.Second))
	got := make([]byte, len(want))
	n, err := io.ReadFull(c, got)
	if err != nil {
		return fmt.Errorf("read %d of %d bytes: %w", n, len(want), err)
	}
	if i := mismatch(got, want); i >= 0 {
		return fmt.Errorf("byte %d differs", i)
	}
	return nil
}

func mismatch(a, b []byte) int {
	for i := range a {
		if a[i] != b[i] {
			return i
		}
	}
	return -1
}

func writeAll(c net.Conn, chunks ...[]byte) error {
	_ = c.SetWriteDeadline(time.Now().Add(60 * time.Second))
	for _, chunk := range chunks {
		if _, err := c.Write(chunk); err != nil {
			return err
		}
	}
	return nil
}

// loopbackPair connects two sockets over lo in a new namespace.
func loopbackPair(t *testing.T, label string) (ns netns.Handle, client, server *net.TCPConn) {
	t.Helper()
	ctx := context.Background()
	name := fmt.Sprintf("tcprepair-%s-%d", label, os.Getpid())
	ns, err := netns.CreateNamed(name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ns.Close()
		_ = netns.RemoveNamed(name)
	})

	var listener net.Listener
	if err := netns.Do(ctx, ns, func(context.Context) error {
		lo, err := netlink.LinkByName("lo")
		if err != nil {
			return err
		}
		if err := netlink.LinkSetUp(lo); err != nil {
			return err
		}
		listener, err = net.Listen("tcp4", "127.0.0.1:0")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	accepted := make(chan net.Conn, 1)
	go func() {
		c, err := listener.Accept()
		if err != nil {
			close(accepted)
			return
		}
		accepted <- c
	}()
	if err := netns.Do(ctx, ns, func(context.Context) error {
		c, err := net.Dial("tcp4", listener.Addr().String())
		if err != nil {
			return err
		}
		client = c.(*net.TCPConn)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	c, ok := <-accepted
	if !ok {
		t.Fatal("accept failed")
	}
	server = c.(*net.TCPConn)
	t.Cleanup(func() { _ = server.Close() })
	return ns, client, server
}

func write(t *testing.T, c net.Conn, s string) {
	t.Helper()
	if _, err := io.WriteString(c, s); err != nil {
		t.Fatalf("write %q: %v", s, err)
	}
}

func expectRead(t *testing.T, c net.Conn, want string) {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(30 * time.Second))
	buf := make([]byte, len(want))
	if _, err := io.ReadFull(c, buf); err != nil {
		t.Fatalf("reading %q, got %q: %v", want, buf, err)
	}
	if string(buf) != want {
		t.Fatalf("read %q, want %q", buf, want)
	}
}

func ioctl(t *testing.T, c *net.TCPConn, req uint) int {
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

func sockoptInt(t *testing.T, c *net.TCPConn, opt int) int {
	t.Helper()
	raw, err := c.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var v int
	var optErr error
	if err := raw.Control(func(fd uintptr) { v, optErr = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, opt) }); err != nil {
		t.Fatal(err)
	}
	if optErr != nil {
		t.Fatal(optErr)
	}
	return v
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

// outRsts reads Tcp OutRsts from the namespace's /proc/net/snmp.
func outRsts(t *testing.T, ns netns.Handle) uint64 {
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
				if h == "OutRsts" {
					n, err = strconv.ParseUint(fields[i], 10, 64)
					return err
				}
			}
		}
		return fmt.Errorf("no Tcp OutRsts in snmp")
	}); err != nil {
		t.Fatal(err)
	}
	return n
}

type portDrop struct {
	hook         *nftables.ChainHook
	sport, dport uint16
}

const smokeLockTable = "tcprepair-smoke-lock"

// lockPorts replaces the drop rules with drops.
func lockPorts(t *testing.T, ns netns.Handle, drops ...portDrop) {
	t.Helper()
	c, err := nftables.New(nftables.WithNetNSFd(int(ns)))
	if err != nil {
		t.Fatal(err)
	}
	table := &nftables.Table{Family: nftables.TableFamilyIPv4, Name: smokeLockTable}
	c.AddTable(table)
	c.DelTable(table)
	c.AddTable(table)
	chains := map[*nftables.ChainHook]*nftables.Chain{}
	for _, d := range drops {
		chain := chains[d.hook]
		if chain == nil {
			chain = c.AddChain(&nftables.Chain{
				Name: fmt.Sprintf("hook%d", *d.hook), Table: table, Type: nftables.ChainTypeFilter,
				Hooknum: d.hook, Priority: nftables.ChainPriorityRef(-400),
			})
			chains[d.hook] = chain
		}
		c.AddRule(&nftables.Rule{Table: table, Chain: chain, Exprs: []expr.Any{
			&expr.Meta{Key: expr.MetaKeyL4PROTO, Register: 1},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{unix.IPPROTO_TCP}},
			&expr.Payload{DestRegister: 1, Base: expr.PayloadBaseTransportHeader, Offset: 0, Len: 2},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: binaryutil.BigEndian.PutUint16(d.sport)},
			&expr.Payload{DestRegister: 1, Base: expr.PayloadBaseTransportHeader, Offset: 2, Len: 2},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: binaryutil.BigEndian.PutUint16(d.dport)},
			&expr.Verdict{Kind: expr.VerdictDrop},
		}})
	}
	if err := c.Flush(); err != nil {
		t.Fatalf("installing the lock: %v", err)
	}
}

func unlockPorts(t *testing.T, ns netns.Handle) {
	t.Helper()
	lockPorts(t, ns)
}
