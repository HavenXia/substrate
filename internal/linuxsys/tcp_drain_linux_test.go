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

package linuxsys

import (
	"errors"
	"net"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// DrainTCP gives up while the peer does not read, and returns once the peer
// has every byte, so a reset right after it loses none.
func TestDrainTCP(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	// A small window keeps most bytes in the writer's send queue.
	d := net.Dialer{Control: func(_, _ string, raw syscall.RawConn) error {
		var serr error
		if err := raw.Control(func(fd uintptr) {
			serr = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_RCVBUF, 16<<10)
		}); err != nil {
			return err
		}
		return serr
	}}
	reader, err := d.Dial("tcp", lis.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	accepted, err := lis.Accept()
	if err != nil {
		t.Fatal(err)
	}
	writer := accepted.(*net.TCPConn)
	defer writer.Close()
	if err := writer.SetWriteBuffer(1 << 20); err != nil {
		t.Fatal(err)
	}
	const total = 256 << 10
	if _, err := writer.Write(make([]byte, total)); err != nil {
		t.Fatal(err)
	}

	never := func() bool { return false }
	start := time.Now()
	DrainTCP(writer, 200*time.Millisecond, never)
	if elapsed := time.Since(start); elapsed < 200*time.Millisecond {
		t.Fatalf("DrainTCP returned after %v with the peer not reading", elapsed)
	}

	got := make(chan int, 1)
	readErr := make(chan error, 1)
	go func() {
		n, buf := 0, make([]byte, 4<<10)
		_ = reader.SetReadDeadline(time.Now().Add(10 * time.Second))
		for {
			k, err := reader.Read(buf)
			n += k
			if err != nil {
				got <- n
				readErr <- err
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	DrainTCP(writer, 2*time.Second, never)
	_ = writer.SetLinger(0)
	_ = writer.Close()
	if n := <-got; n != total {
		t.Errorf("reader got %d of %d bytes before the reset", n, total)
	}
	if err := <-readErr; !errors.Is(err, syscall.ECONNRESET) {
		t.Errorf("reader ended with %v, want a reset", err)
	}
}
