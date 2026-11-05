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
	"context"
	"errors"
	"io"
	"net/netip"
	"syscall"
	"testing"
	"time"

	"go.ate.dev/substrate/internal/ateworker/actornet"
	"go.ate.dev/substrate/internal/roottest"
)

func TestHandoffTuple(t *testing.T) {
	actor := netip.MustParseAddrPort("169.254.17.2:40000")
	local := netip.MustParseAddrPort("169.254.17.1:15001")
	got, err := handoffTuple(actor, local, "[::ffff:10.96.1.2]:80")
	want := actornet.HandoffTuple{ActorPort: 40000, LocalPort: 15001, Original: netip.MustParseAddrPort("10.96.1.2:80")}
	if err != nil || got != want {
		t.Fatalf("v4-mapped destination: got %+v, %v; want %+v", got, err, want)
	}
	for _, tc := range []struct {
		name         string
		actor, local netip.AddrPort
		destination  string
	}{
		{"IPv6 destination", actor, local, "[2001:db8::1]:443"},
		{"no actor port", netip.MustParseAddrPort("169.254.17.2:0"), local, "10.96.1.2:80"},
		{"unparsable destination", actor, local, "example.com:80"},
	} {
		if _, err := handoffTuple(tc.actor, tc.local, tc.destination); err == nil {
			t.Errorf("%s: no error", tc.name)
		}
	}
}

// Restore treats a missing file as nothing to do, before touching the
// namespace, and nil handoffs do nothing, so callers need no checks.
func TestNothingToHandOff(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if r := Restore(ctx, "uid", -1, dir); r != nil {
		t.Fatalf("Restore without a file returned %+v", r)
	}
	if r := RestoreUnlocked(ctx, "uid", -1, dir); r != nil {
		t.Fatalf("RestoreUnlocked without a file returned %+v", r)
	}
	var f *Frozen
	f.Dump(ctx, dir)
	f.Abort(ctx)
	f.Release()
	var r *Restored
	r.Kick(ctx)
	r.Adopt(ctx, nil)
	r.Close(ctx)
}

// gVisor shape: an actor's egress connection survives two suspend/resume
// cycles, each onto a new worker, with real veth sandbox networks, hold-mode
// atunnel, TCP_REPAIR and the handoff file, and a fake holder. The actor is a
// kernel socket in the runtime namespace; its sandbox save and restore are a
// TCP_REPAIR dump and restore into the next worker's runtime namespace. Data
// is pending in both directions at every suspend and must arrive exactly
// once, in order.
func TestHandoffAcrossWorkersGVisor(t *testing.T) {
	roottest.Require(t, "creates network namespaces and uses TCP_REPAIR")
	ctx := context.Background()
	env := newTestEnv(t)
	w := env.startWorker(t, true)
	w.activate(t)
	actor := dialFrom(t, w.session.Network.RuntimeNetNS)
	upstream := env.acceptUpstream(t)
	tr := &transcript{t: t}
	tr.handshake(actor, upstream)

	for cycle := 1; cycle <= 2; cycle++ {
		tr.pendBothWays(cycle, actor, upstream)

		// CheckpointWorkload: Freeze and lock, Deactivate, runsc checkpoint,
		// dump, terminate.
		dir := t.TempDir()
		frozen := Freeze(ctx, w.proxy, testUID, w.gatewayNS())
		frozenConn := checkFrozen(t, frozen, cycle)
		// gVisor restores its TCP timers disabled, so what it sends after the
		// lock has to travel in the dump.
		tr.sendAfterLock(actor, frozenConn, cycle)
		if err := w.proxy.Deactivate(ctx, testUID); err != nil {
			t.Fatal(err)
		}
		actorState := dumpActor(t, actor)
		frozen.Dump(ctx, dir)
		w.stop()
		frozen.Release()
		tr.readHandoff(dir, cycle, env.holder.replicaAddr, false)

		// The upstream keeps answering while the actor is suspended.
		tr.sendDown(upstream, pattern(cycle+30, 500<<10))

		// RestoreWorkload on another worker: ActivateEgress, restore and lock
		// before runsc, runsc restore, then adopt.
		w = env.startWorker(t, true)
		w.activate(t)
		restored := Restore(ctx, testUID, w.gatewayNS(), dir)
		if restored == nil || len(restored.conns) != 1 {
			t.Fatalf("cycle %d: Restore returned %+v; want one connection", cycle, restored)
		}
		if !hasTable(t, w.gatewayNS(), "egress-handoff-lock") {
			t.Fatalf("cycle %d: Restore installed no lock", cycle)
		}
		actor = restoreActor(t, w.session.Network.RuntimeNetNS, actorState)
		restored.Adopt(ctx, w.proxy)
		if hasTable(t, w.gatewayNS(), "egress-handoff-lock") {
			t.Fatalf("cycle %d: the lock outlived Adopt", cycle)
		}

		tr.drainAndGoLive(actor, upstream)
	}

	tr.closeBothWays(actor, upstream)
	if n := env.holder.count(env.holder.replicaAddr, "attach"); n != 2 {
		t.Errorf("holder replica saw %d attaches, want 2", n)
	}
}

// Micro-VM shape: the same two cycles with one namespace per worker, atunnel
// next to the guest's tap, and a guest whose kernel keeps its TCP state while
// it is paused. The restore follows restoreMemoryFidelity: tap, sockets with
// no lock, Resume, Kick, then the guest runs before egress is active, then
// ActivateEgress and Adopt.
func TestHandoffAcrossWorkersMicroVM(t *testing.T) {
	roottest.Require(t, "creates network namespaces and taps and uses TCP_REPAIR")
	ctx := context.Background()
	env := newTestEnv(t)
	vm := newTestVM(t)
	// coldBootActor activates egress before the guest boots.
	w := env.startWorker(t, false)
	w.activate(t)
	vm.run(w.tap)
	actor := dialFrom(t, vm.ns)
	upstream := env.acceptUpstream(t)
	tr := &transcript{t: t}
	tr.handshake(actor, upstream)
	// ackedBase is where atunnel's socket starts counting acknowledged down
	// bytes: 0 for the socket it accepted, the dump's acknowledged offset
	// for a restored one.
	var ackedBase int64

	for cycle := 1; cycle <= 2; cycle++ {
		tr.pendBothWays(cycle, actor, upstream)
		// The read below runs while no frames reach the guest.
		waitUntil(t, "the guest to buffer 32 KiB", func() bool { return inQueue(t, actor) >= 32<<10 })
		// Frames to the guest still in the tap when it pauses are lost, so
		// the dump holds sent but unacknowledged bytes. The restored socket
		// retransmits them into the new tap, before Resume if its timer
		// fires, since nothing locks it.
		vm.stallToGuest()
		fd := atunnelSocket(t, actor)
		tr.expectDown(actor, 32<<10, "response read while frames to the guest stall")
		// Both offsets only grow; reading atunnel's first means a pass shows
		// bytes the guest can no longer receive.
		waitUntil(t, "atunnel to send past what the guest received", func() bool {
			sent := sentOffset(t, fd, ackedBase)
			return sent > int64(tr.actorRead+inQueue(t, actor))
		})

		// CheckpointWorkload: Freeze and lock, Deactivate, Pause, snapshot,
		// dump, terminate.
		dir := t.TempDir()
		frozen := Freeze(ctx, w.proxy, testUID, w.gatewayNS())
		frozenConn := checkFrozen(t, frozen, cycle)
		// The tap path has the same addresses as the veth: atunnel's socket
		// is the gateway's 15001, the peer is the guest's own socket.
		wantLocal := netip.AddrPortFrom(netip.MustParseAddr(actornet.ActorVethGateway), testEgressPort)
		wantRemote := netip.AddrPortFrom(netip.MustParseAddr(actornet.ActorVethIP), tcpAddrPort(actor.LocalAddr()).Port())
		if local, remote := tcpAddrPort(frozenConn.LocalAddr()), tcpAddrPort(frozenConn.RemoteAddr()); local != wantLocal || remote != wantRemote {
			t.Fatalf("cycle %d: atunnel socket %s <-> %s, want %s <-> %s", cycle, local, remote, wantLocal, wantRemote)
		}
		tr.sendAfterLock(actor, frozenConn, cycle)
		if err := w.proxy.Deactivate(ctx, testUID); err != nil {
			t.Fatal(err)
		}
		vm.pause()
		frozen.Dump(ctx, dir)
		w.stop()
		frozen.Release()
		handoff := tr.readHandoff(dir, cycle, env.holder.replicaAddr, true)
		ackedBase = handoff.Conns[0].DownWritten - int64(len(handoff.Conns[0].TCP.SendQueue))

		tr.sendDown(upstream, pattern(cycle+30, 500<<10))

		w = env.startWorker(t, false)
		restored := RestoreUnlocked(ctx, testUID, w.gatewayNS(), dir)
		if restored == nil || len(restored.conns) != 1 {
			t.Fatalf("cycle %d: RestoreUnlocked returned %+v; want one connection", cycle, restored)
		}
		if hasTable(t, w.gatewayNS(), "egress-handoff-lock") {
			t.Fatalf("cycle %d: RestoreUnlocked installed a lock", cycle)
		}
		vm.run(w.tap)
		restored.Kick(ctx)
		// Before ActivateEgress the guest runs: what it sends queues in the
		// restored socket behind the bytes from the dump.
		restoredConn := restored.conns[0].Conn
		tr.sendUp(actor, pattern(cycle+40, 2000))
		waitUntil(t, "the guest's bytes to queue in the restored socket", func() bool {
			return inQueue(t, restoredConn) == 3000+2000
		})
		w.activate(t)
		restored.Adopt(ctx, w.proxy)

		tr.drainAndGoLive(actor, upstream)
	}

	tr.closeBothWays(actor, upstream)
	if n := env.holder.count(env.holder.replicaAddr, "attach"); n != 2 {
		t.Errorf("holder replica saw %d attaches, want 2", n)
	}
	if n := env.holder.count(env.holder.serviceAddr, "attach"); n != 0 {
		t.Errorf("holder service address saw %d attaches, want 0", n)
	}
}

// A failed checkpoint leaves the actor running: its frozen connection is
// unlocked and closed, so the actor sees it end instead of hanging, and the
// holder drops its upstream.
func TestAbortClosesConnections(t *testing.T) {
	roottest.Require(t, "creates network namespaces and uses TCP_REPAIR")
	ctx := context.Background()
	env := newTestEnv(t)
	w := env.startWorker(t, true)
	w.activate(t)
	actor := dialFrom(t, w.session.Network.RuntimeNetNS)
	upstream := env.acceptUpstream(t)
	writeAll(t, upstream, []byte("hello"))
	readExactly(t, actor, 5, "hello")

	frozen := Freeze(ctx, w.proxy, testUID, w.gatewayNS())
	checkFrozen(t, frozen, 1)
	frozen.Abort(ctx)
	frozen.Release()
	_ = actor.SetReadDeadline(time.Now().Add(30 * time.Second))
	_, err := actor.Read(make([]byte, 1))
	if !errors.Is(err, io.EOF) && !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("actor read after abort: got %v, want EOF or a reset", err)
	}
	if n := env.holder.count(env.holder.replicaAddr, "drop"); n != 1 {
		t.Errorf("holder replica saw %d drops, want 1", n)
	}
	_ = upstream.SetReadDeadline(time.Now().Add(30 * time.Second))
	if _, err := io.ReadAll(upstream); err != nil && !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("upstream after the drop: %v, want it closed", err)
	}
}
