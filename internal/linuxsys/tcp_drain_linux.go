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

//go:build linux

package linuxsys

import (
	"net"
	"time"

	"golang.org/x/sys/unix"
)

// POC: used by the egress holder and atunnel's hold mode.

const drainPoll = 10 * time.Millisecond

// DrainTCP waits until conn's peer has acknowledged everything written to
// it, a FIN included, so a reset or a NAT change that follows loses nothing.
// It gives up once the send queue has not shrunk for stall, or stop reports
// true. It returns at once if conn is closed, reset, or not TCP.
func DrainTCP(conn net.Conn, stall time.Duration, stop func() bool) {
	tcpConn, ok := conn.(*net.TCPConn)
	if !ok {
		return
	}
	rawConn, err := tcpConn.SyscallConn()
	if err != nil {
		return
	}
	last, since := -1, time.Now()
	for !stop() {
		queued := 0
		if err := rawConn.Control(func(fd uintptr) {
			// A reset leaves the queue count as it was; nothing more is acked.
			if info, err := unix.GetsockoptTCPInfo(int(fd), unix.SOL_TCP, unix.TCP_INFO); err != nil || info.State == unix.BPF_TCP_CLOSE {
				return
			}
			if n, err := unix.IoctlGetInt(int(fd), unix.SIOCOUTQ); err == nil {
				queued = n
			}
		}); err != nil || queued == 0 {
			return
		}
		if last < 0 || queued < last {
			last, since = queued, time.Now()
		} else if time.Since(since) >= stall {
			return
		}
		time.Sleep(drainPoll)
	}
}
