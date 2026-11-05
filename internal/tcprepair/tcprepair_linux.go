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
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"unsafe"

	"go.ate.dev/substrate/internal/netns"

	"golang.org/x/sys/unix"
)

// From uapi linux/tcp.h; x/sys does not define them.
const (
	tcpNoQueue   = 0
	tcpRecvQueue = 1
	tcpSendQueue = 2

	tcpiOptTimestamps = 1
	tcpiOptSACK       = 2
	tcpiOptWscale     = 4
)

// DumpConn reads c's state in repair mode, then closes c. A close in repair
// mode sends neither FIN nor RST, so the peer sees nothing. On error c is
// left open and out of repair mode.
//
// The caller must stop all other use of c first, and nothing else may hold a
// duplicate of its descriptor, or the close does not reach the kernel.
func DumpConn(c *net.TCPConn) (*State, error) {
	raw, err := c.SyscallConn()
	if err != nil {
		return nil, fmt.Errorf("tcprepair: %w", err)
	}
	var st *State
	var dumpErr error
	if err := raw.Control(func(fd uintptr) {
		st, dumpErr = dump(int(fd))
		if dumpErr != nil {
			// A close still in repair mode would leave the peer hanging.
			_ = setTCP(int(fd), unix.TCP_REPAIR, unix.TCP_REPAIR_OFF_NO_WP)
		}
	}); err != nil {
		return nil, fmt.Errorf("tcprepair: %w", err)
	}
	if dumpErr != nil {
		return nil, fmt.Errorf("tcprepair: dumping %s->%s: %w", c.LocalAddr(), c.RemoteAddr(), dumpErr)
	}
	if err := c.Close(); err != nil {
		return nil, fmt.Errorf("tcprepair: closing the dumped socket: %w", err)
	}
	return st, nil
}

func dump(fd int) (*State, error) {
	if err := setTCP(fd, unix.TCP_REPAIR, unix.TCP_REPAIR_ON); err != nil {
		return nil, fmt.Errorf("TCP_REPAIR on: %w", err)
	}
	info, err := unix.GetsockoptTCPInfo(fd, unix.SOL_TCP, unix.TCP_INFO)
	if err != nil {
		return nil, fmt.Errorf("TCP_INFO: %w", err)
	}
	if info.State != unix.BPF_TCP_ESTABLISHED {
		// POC: half-closed and closing sockets are not handled.
		return nil, fmt.Errorf("socket is in TCP state %d, only ESTABLISHED is supported", info.State)
	}
	// tcpi_snd_wscale:4 and tcpi_rcv_wscale:4 share the byte x/sys leaves
	// unnamed after Options.
	wscale := (*[8]byte)(unsafe.Pointer(info))[6]
	st := &State{Options: info.Options, SndWscale: wscale & 0xf, RcvWscale: wscale >> 4}

	outq, err := unix.IoctlGetInt(fd, unix.SIOCOUTQ)
	if err != nil {
		return nil, fmt.Errorf("SIOCOUTQ: %w", err)
	}
	unsent, err := unix.IoctlGetInt(fd, unix.SIOCOUTQNSD)
	if err != nil {
		return nil, fmt.Errorf("SIOCOUTQNSD: %w", err)
	}
	inq, err := unix.IoctlGetInt(fd, unix.SIOCINQ)
	if err != nil {
		return nil, fmt.Errorf("SIOCINQ: %w", err)
	}
	if unsent < 0 || unsent > outq {
		return nil, fmt.Errorf("unsent %d exceeds the send queue %d", unsent, outq)
	}
	// In repair mode this is rx_opt.mss_clamp, the peer's MSS.
	mss, err := unix.GetsockoptInt(fd, unix.SOL_TCP, unix.TCP_MAXSEG)
	if err != nil {
		return nil, fmt.Errorf("TCP_MAXSEG: %w", err)
	}
	if st.Options&tcpiOptTimestamps != 0 {
		ts, err := unix.GetsockoptInt(fd, unix.SOL_TCP, unix.TCP_TIMESTAMP)
		if err != nil {
			return nil, fmt.Errorf("TCP_TIMESTAMP: %w", err)
		}
		st.Timestamp = uint32(ts)
	}
	if st.Window, err = getWindow(fd); err != nil {
		return nil, fmt.Errorf("TCP_REPAIR_WINDOW: %w", err)
	}
	if st.SndBuf, err = unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_SNDBUF); err != nil {
		return nil, fmt.Errorf("SO_SNDBUF: %w", err)
	}
	if st.RcvBuf, err = unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_RCVBUF); err != nil {
		return nil, fmt.Errorf("SO_RCVBUF: %w", err)
	}
	if st.RecvSeq, st.RecvQueue, err = peekQueue(fd, tcpRecvQueue, inq); err != nil {
		return nil, fmt.Errorf("receive queue: %w", err)
	}
	if st.SendSeq, st.SendQueue, err = peekQueue(fd, tcpSendQueue, outq); err != nil {
		return nil, fmt.Errorf("send queue: %w", err)
	}
	if err := setTCP(fd, unix.TCP_REPAIR_QUEUE, tcpNoQueue); err != nil {
		return nil, fmt.Errorf("TCP_REPAIR_QUEUE: %w", err)
	}
	st.MSSClamp, st.Unsent = uint32(mss), uint32(unsent)

	local, err := unix.Getsockname(fd)
	if err != nil {
		return nil, fmt.Errorf("getsockname: %w", err)
	}
	peer, err := unix.Getpeername(fd)
	if err != nil {
		return nil, fmt.Errorf("getpeername: %w", err)
	}
	if st.Local, err = addrPort(local); err != nil {
		return nil, err
	}
	if st.Remote, err = addrPort(peer); err != nil {
		return nil, err
	}
	return st, nil
}

// peekQueue returns a queue's sequence number and its n bytes. The receive
// queue reports rcv_nxt, the send queue write_seq; both queues end there.
func peekQueue(fd, queue, n int) (uint32, []byte, error) {
	if err := setTCP(fd, unix.TCP_REPAIR_QUEUE, queue); err != nil {
		return 0, nil, fmt.Errorf("TCP_REPAIR_QUEUE: %w", err)
	}
	seq, err := unix.GetsockoptInt(fd, unix.SOL_TCP, unix.TCP_QUEUE_SEQ)
	if err != nil {
		return 0, nil, fmt.Errorf("TCP_QUEUE_SEQ: %w", err)
	}
	if n == 0 {
		// A peek of an empty queue fails with EAGAIN.
		return uint32(seq), nil, nil
	}
	// The send queue is copied in whole skbs, so the buffer must hold all
	// of it. One spare byte shows whether the queue grew.
	buf := make([]byte, n+1)
	var got int
	for {
		got, _, err = unix.Recvfrom(fd, buf, unix.MSG_PEEK|unix.MSG_DONTWAIT)
		if !errors.Is(err, unix.EINTR) {
			break
		}
	}
	if err != nil {
		return 0, nil, fmt.Errorf("peek: %w", err)
	}
	if got != n {
		return 0, nil, fmt.Errorf("peeked %d bytes, want %d", got, n)
	}
	return uint32(seq), buf[:n], nil
}

func addrPort(sa unix.Sockaddr) (netip.AddrPort, error) {
	switch sa := sa.(type) {
	case *unix.SockaddrInet4:
		return netip.AddrPortFrom(netip.AddrFrom4(sa.Addr), uint16(sa.Port)), nil
	case *unix.SockaddrInet6:
		// Go's wildcard listeners are dual-stack, so IPv4 peers show up
		// v4-mapped.
		addr := netip.AddrFrom16(sa.Addr).Unmap()
		if !addr.Is4() {
			return netip.AddrPort{}, fmt.Errorf("address %s: only IPv4 is supported", addr)
		}
		return netip.AddrPortFrom(addr, uint16(sa.Port)), nil
	}
	return netip.AddrPort{}, fmt.Errorf("unsupported socket address %T", sa)
}

// Restore recreates st as a socket in ns, established with no handshake and
// nothing transmitted. It returns the unsent tail of the send queue, which
// the caller writes to the socket normally.
//
// The caller must keep the connection's packets blocked until the peer is
// ready (actornet.LockHandoff), then may call Kick.
func Restore(ctx context.Context, ns netns.Handle, st *State) (*net.TCPConn, []byte, error) {
	if st == nil {
		return nil, nil, errors.New("tcprepair: nil state")
	}
	if !st.Local.Addr().Is4() || !st.Remote.Addr().Is4() {
		return nil, nil, fmt.Errorf("tcprepair: only IPv4 is supported, got %s->%s", st.Local, st.Remote)
	}
	if int(st.Unsent) > len(st.SendQueue) {
		return nil, nil, fmt.Errorf("tcprepair: unsent %d exceeds the send queue %d", st.Unsent, len(st.SendQueue))
	}
	fd := -1
	// Only socket() has to run in the namespace; the socket keeps it.
	if err := netns.Do(ctx, ns, func(context.Context) error {
		var err error
		fd, err = unix.Socket(unix.AF_INET, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, unix.IPPROTO_TCP)
		return err
	}); err != nil {
		return nil, nil, fmt.Errorf("tcprepair: creating the socket: %w", err)
	}
	sentLen := len(st.SendQueue) - int(st.Unsent)
	if err := restore(fd, st, st.SendQueue[:sentLen]); err != nil {
		// Still in repair mode, so this close is silent.
		_ = unix.Close(fd)
		return nil, nil, fmt.Errorf("tcprepair: restoring %s->%s: %w", st.Local, st.Remote, err)
	}

	f := os.NewFile(uintptr(fd), "tcprepair")
	conn, err := net.FileConn(f)
	// FileConn holds its own duplicate. While in repair mode this close, or
	// the one on its error path, sends nothing.
	_ = f.Close()
	if err != nil {
		return nil, nil, fmt.Errorf("tcprepair: %w", err)
	}
	tcpConn, ok := conn.(*net.TCPConn)
	if !ok {
		_ = conn.Close()
		return nil, nil, fmt.Errorf("tcprepair: restored a %T", conn)
	}
	if err := control(tcpConn, func(fd int) error {
		// NO_WP: the window is already restored, and the probe that plain OFF
		// sends would make this side speak first.
		return setTCP(fd, unix.TCP_REPAIR, unix.TCP_REPAIR_OFF_NO_WP)
	}); err != nil {
		_ = tcpConn.Close()
		return nil, nil, fmt.Errorf("tcprepair: TCP_REPAIR off: %w", err)
	}
	return tcpConn, append([]byte(nil), st.SendQueue[sentLen:]...), nil
}

// restore runs the libsoccr sequence on a fresh socket and leaves it in repair
// mode with no queue selected.
func restore(fd int, st *State, sent []byte) error {
	// Before bind: repair mode sets SK_FORCE_REUSE, which lets the socket bind
	// next to the egress listener on the same port.
	if err := setTCP(fd, unix.TCP_REPAIR, unix.TCP_REPAIR_ON); err != nil {
		return fmt.Errorf("TCP_REPAIR on: %w", err)
	}
	// Queue writes in repair mode are charged to these buffers. getsockopt
	// returned the doubled sizes and setsockopt doubles again, so halve them.
	// POC: forcing them also locks them, which turns off buffer autotuning.
	for _, buf := range []struct {
		opt, size int
	}{
		{unix.SO_SNDBUFFORCE, max(st.SndBuf/2, len(st.SendQueue))},
		{unix.SO_RCVBUFFORCE, max(st.RcvBuf/2, len(st.RecvQueue))},
	} {
		if buf.size <= 0 {
			continue
		}
		if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, buf.opt, buf.size); err != nil {
			return fmt.Errorf("setsockopt %#x: %w", buf.opt, err)
		}
	}
	if err := unix.Bind(fd, &unix.SockaddrInet4{Addr: st.Local.Addr().As4(), Port: int(st.Local.Port())}); err != nil {
		return fmt.Errorf("bind %s: %w", st.Local, err)
	}
	// Sequence numbers can only be set while the socket is still closed.
	if err := setTCP(fd, unix.TCP_REPAIR_QUEUE, tcpRecvQueue); err != nil {
		return fmt.Errorf("TCP_REPAIR_QUEUE: %w", err)
	}
	if err := setTCP(fd, unix.TCP_QUEUE_SEQ, int(st.RecvSeq-uint32(len(st.RecvQueue)))); err != nil {
		return fmt.Errorf("TCP_QUEUE_SEQ recv: %w", err)
	}
	if err := setTCP(fd, unix.TCP_REPAIR_QUEUE, tcpSendQueue); err != nil {
		return fmt.Errorf("TCP_REPAIR_QUEUE: %w", err)
	}
	if err := setTCP(fd, unix.TCP_QUEUE_SEQ, int(st.SendSeq-uint32(len(st.SendQueue)))); err != nil {
		return fmt.Errorf("TCP_QUEUE_SEQ send: %w", err)
	}
	// In repair mode connect sends no SYN and goes straight to ESTABLISHED.
	if err := unix.Connect(fd, &unix.SockaddrInet4{Addr: st.Remote.Addr().As4(), Port: int(st.Remote.Port())}); err != nil {
		return fmt.Errorf("connect %s: %w", st.Remote, err)
	}
	// Options are only accepted before the socket has sent anything.
	var opts []unix.TCPRepairOpt
	if st.Options&tcpiOptSACK != 0 {
		opts = append(opts, unix.TCPRepairOpt{Code: unix.TCPOPT_SACK_PERMITTED})
	}
	if st.Options&tcpiOptWscale != 0 {
		opts = append(opts, unix.TCPRepairOpt{Code: unix.TCPOPT_WINDOW, Val: uint32(st.SndWscale) | uint32(st.RcvWscale)<<16})
	}
	if st.Options&tcpiOptTimestamps != 0 {
		opts = append(opts, unix.TCPRepairOpt{Code: unix.TCPOPT_TIMESTAMP})
	}
	opts = append(opts, unix.TCPRepairOpt{Code: unix.TCPOPT_MAXSEG, Val: st.MSSClamp})
	if err := unix.SetsockoptTCPRepairOpt(fd, unix.SOL_TCP, unix.TCP_REPAIR_OPTIONS, opts); err != nil {
		return fmt.Errorf("TCP_REPAIR_OPTIONS: %w", err)
	}
	if st.Options&tcpiOptTimestamps != 0 {
		// Continues TSval from the dumped clock.
		if err := setTCP(fd, unix.TCP_TIMESTAMP, int(st.Timestamp)); err != nil {
			return fmt.Errorf("TCP_TIMESTAMP: %w", err)
		}
	}
	// Writes to the receive queue advance rcv_nxt.
	if err := writeQueue(fd, tcpRecvQueue, st.RecvQueue); err != nil {
		return fmt.Errorf("receive queue: %w", err)
	}
	// After the receive queue: the kernel checks the window against rcv_nxt.
	w := st.Window
	if limit := st.RecvSeq + w.RcvWnd; int32(w.SndWl1-limit) > 0 {
		w.SndWl1 = limit
	}
	if err := setWindow(fd, w); err != nil {
		return fmt.Errorf("TCP_REPAIR_WINDOW: %w", err)
	}
	// Writes to the send queue are marked sent without being transmitted and
	// arm the retransmission timer.
	if err := writeQueue(fd, tcpSendQueue, sent); err != nil {
		return fmt.Errorf("send queue: %w", err)
	}
	if err := setTCP(fd, unix.TCP_REPAIR_QUEUE, tcpNoQueue); err != nil {
		return fmt.Errorf("TCP_REPAIR_QUEUE: %w", err)
	}
	return checkRestored(fd, st, len(sent))
}

// checkRestored confirms the kernel took every queued byte as sent.
func checkRestored(fd int, st *State, sent int) error {
	outq, err := unix.IoctlGetInt(fd, unix.SIOCOUTQ)
	if err != nil {
		return fmt.Errorf("SIOCOUTQ: %w", err)
	}
	unsent, err := unix.IoctlGetInt(fd, unix.SIOCOUTQNSD)
	if err != nil {
		return fmt.Errorf("SIOCOUTQNSD: %w", err)
	}
	inq, err := unix.IoctlGetInt(fd, unix.SIOCINQ)
	if err != nil {
		return fmt.Errorf("SIOCINQ: %w", err)
	}
	if outq != sent || unsent != 0 || inq != len(st.RecvQueue) {
		return fmt.Errorf("restored queues outq=%d unsent=%d inq=%d, want %d, 0, %d", outq, unsent, inq, sent, len(st.RecvQueue))
	}
	return nil
}

// writeQueue writes data into a repair queue. The receive queue takes at
// most MAX_SKB_FRAGS pages per write and fails with ENOMEM when the buffer
// is short, so chunks shrink on ENOMEM as libsoccr does.
func writeQueue(fd, queue int, data []byte) error {
	if len(data) == 0 {
		return nil
	}
	if err := setTCP(fd, unix.TCP_REPAIR_QUEUE, queue); err != nil {
		return fmt.Errorf("TCP_REPAIR_QUEUE: %w", err)
	}
	chunk := len(data)
	for len(data) > 0 {
		n, err := unix.Write(fd, data[:min(chunk, len(data))])
		switch {
		case errors.Is(err, unix.EINTR):
			continue
		case errors.Is(err, unix.ENOMEM) && chunk > 1:
			chunk /= 2
			continue
		case err != nil:
			return err
		case n <= 0:
			return fmt.Errorf("write returned %d", n)
		}
		data = data[n:]
	}
	return nil
}

// Kick makes the peer acknowledge now, rather than when the backed-off
// retransmission timer next fires: leaving repair mode with TCP_REPAIR_OFF
// sends a window probe. Call it before anything else uses c; a write while
// repair mode is on fails.
func Kick(c *net.TCPConn) error {
	return control(c, func(fd int) error {
		if err := setTCP(fd, unix.TCP_REPAIR, unix.TCP_REPAIR_ON); err != nil {
			return fmt.Errorf("tcprepair: TCP_REPAIR on: %w", err)
		}
		if err := setTCP(fd, unix.TCP_REPAIR, unix.TCP_REPAIR_OFF); err != nil {
			return fmt.Errorf("tcprepair: TCP_REPAIR off: %w", err)
		}
		return nil
	})
}

func control(c *net.TCPConn, fn func(fd int) error) error {
	raw, err := c.SyscallConn()
	if err != nil {
		return err
	}
	var fnErr error
	if err := raw.Control(func(fd uintptr) { fnErr = fn(int(fd)) }); err != nil {
		return err
	}
	return fnErr
}

func setTCP(fd, opt, value int) error {
	return unix.SetsockoptInt(fd, unix.SOL_TCP, opt, value)
}

// The kernel requires optlen to be exactly sizeof(struct tcp_repair_window).
func getWindow(fd int) (Window, error) {
	var w Window
	size := uint32(unsafe.Sizeof(w))
	_, _, errno := unix.Syscall6(unix.SYS_GETSOCKOPT, uintptr(fd), unix.SOL_TCP, unix.TCP_REPAIR_WINDOW,
		uintptr(unsafe.Pointer(&w)), uintptr(unsafe.Pointer(&size)), 0)
	if errno != 0 {
		return Window{}, errno
	}
	if size != uint32(unsafe.Sizeof(w)) {
		return Window{}, fmt.Errorf("got %d bytes, want %d", size, unsafe.Sizeof(w))
	}
	return w, nil
}

func setWindow(fd int, w Window) error {
	_, _, errno := unix.Syscall6(unix.SYS_SETSOCKOPT, uintptr(fd), unix.SOL_TCP, unix.TCP_REPAIR_WINDOW,
		uintptr(unsafe.Pointer(&w)), unsafe.Sizeof(w), 0)
	if errno != 0 {
		return errno
	}
	return nil
}
