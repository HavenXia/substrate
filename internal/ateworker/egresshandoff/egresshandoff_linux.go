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
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"sync"
	"time"

	"go.ate.dev/substrate/internal/ateworker/actornet"
	"go.ate.dev/substrate/internal/atunnel/egress"
	"go.ate.dev/substrate/internal/netns"
	"go.ate.dev/substrate/internal/tcprepair"
	"golang.org/x/sys/unix"
)

const (
	// freezeTimeout bounds Freeze's wait for in-flight writes to the holder;
	// each park reply has its own timeout.
	freezeTimeout = 30 * time.Second
	// dropTimeout bounds telling the holder about connections that are not
	// handed off.
	dropTimeout = 5 * time.Second
)

// handoffTuple is the tuple LockHandoff and InstallHandoffNAT match. actor
// and local are the ends of atunnel's socket.
func handoffTuple(actor, local netip.AddrPort, destination string) (actornet.HandoffTuple, error) {
	if actor.Port() == 0 || local.Port() == 0 {
		return actornet.HandoffTuple{}, fmt.Errorf("socket %s->%s has no ports", local, actor)
	}
	original, err := netip.ParseAddrPort(destination)
	if err != nil {
		return actornet.HandoffTuple{}, fmt.Errorf("destination %q: %w", destination, err)
	}
	original = netip.AddrPortFrom(original.Addr().Unmap(), original.Port())
	if !original.Addr().Is4() {
		// POC: actor egress is redirected for IPv4 only.
		return actornet.HandoffTuple{}, fmt.Errorf("destination %s is not IPv4", original)
	}
	return actornet.HandoffTuple{ActorPort: actor.Port(), LocalPort: local.Port(), Original: original}, nil
}

func tcpAddrPort(addr net.Addr) netip.AddrPort {
	if tcp, ok := addr.(*net.TCPAddr); ok {
		ap := tcp.AddrPort()
		return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port())
	}
	return netip.AddrPort{}
}

func tupleAttr(t actornet.HandoffTuple) slog.Attr {
	return slog.String("tuple", fmt.Sprintf("%s:%d->%s (atunnel %s:%d)",
		actornet.ActorVethIP, t.ActorPort, t.Original, actornet.ActorVethGateway, t.LocalPort))
}

// Frozen holds an actor's frozen egress connections from Freeze until they
// are dumped after the sandbox checkpoint. A nil *Frozen does nothing.
type Frozen struct {
	actorUID string
	// gatewayNS duplicates the gateway namespace handle, so it stays valid
	// after the actor is unhosted.
	gatewayNS netns.Handle
	// conns are the frozen sockets not yet dumped or closed.
	conns []egress.FrozenConn
}

// Freeze parks the actor's hold-mode connections at the holder and drops
// atunnel's packets for them in the gateway namespace, so the kernel sockets
// and the sandbox stay in step while the sandbox is saved. The actor's
// packets still arrive and queue in the frozen sockets. Call it before
// tunnel.Deactivate. It returns nil if there is nothing to hand off; on any
// failure the connections close as usual.
func Freeze(ctx context.Context, proxy *egress.Proxy, actorUID string, gatewayNS netns.Handle) *Frozen {
	start := time.Now()
	freezeCtx, cancel := context.WithTimeout(ctx, freezeTimeout)
	conns, err := proxy.Freeze(freezeCtx, actorUID)
	cancel()
	if err != nil {
		slog.WarnContext(ctx, "egress-handoff: freeze failed; egress connections close as usual",
			slog.String("actorUID", actorUID), slog.Any("err", err))
		return nil
	}
	slog.InfoContext(ctx, "egress-handoff: froze egress connections",
		slog.String("actorUID", actorUID), slog.Int("conns", len(conns)), slog.Duration("elapsed", time.Since(start)))
	f := &Frozen{actorUID: actorUID, gatewayNS: -1}
	var tuples []actornet.HandoffTuple
	var failed []egress.FrozenConn
	for _, c := range conns {
		tuple, err := handoffTuple(tcpAddrPort(c.Conn.RemoteAddr()), tcpAddrPort(c.Conn.LocalAddr()), c.Destination)
		if err != nil {
			slog.WarnContext(ctx, "egress-handoff: cannot hand off connection; closing it",
				slog.String("actorUID", actorUID), slog.String("connID", c.ID), slog.Any("err", err))
			failed = append(failed, c)
			continue
		}
		// Unanswered keepalive probes would abort the socket before the dump
		// if the lock lasts a few minutes.
		if err := c.Conn.SetKeepAlive(false); err != nil {
			slog.WarnContext(ctx, "egress-handoff: cannot turn off keepalive",
				slog.String("actorUID", actorUID), slog.String("connID", c.ID), slog.Any("err", err))
		}
		slog.InfoContext(ctx, "egress-handoff: frozen connection",
			slog.String("actorUID", actorUID), slog.String("connID", c.ID), slog.String("destination", c.Destination),
			slog.String("holderAddr", c.HolderAddr),
			slog.Int64("upSent", c.UpSent), slog.Int64("downWritten", c.DownWritten), tupleAttr(tuple))
		f.conns = append(f.conns, c)
		tuples = append(tuples, tuple)
	}
	closeAndDrop(ctx, actorUID, failed)
	if len(f.conns) == 0 {
		return nil
	}
	fd, err := unix.FcntlInt(uintptr(gatewayNS), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		slog.WarnContext(ctx, "egress-handoff: cannot hold the gateway namespace; closing connections",
			slog.String("actorUID", actorUID), slog.Any("err", err))
		f.closeConns(ctx)
		return nil
	}
	f.gatewayNS = netns.Handle(fd)
	if err := actornet.LockHandoffFromGateway(f.gatewayNS, tuples); err != nil {
		slog.WarnContext(ctx, "egress-handoff: lock failed; closing connections",
			slog.String("actorUID", actorUID), slog.Any("err", err))
		f.closeConns(ctx)
		f.Release()
		return nil
	}
	slog.InfoContext(ctx, "egress-handoff: locked connections in the gateway namespace",
		slog.String("actorUID", actorUID), slog.Int("conns", len(tuples)))
	return f
}

// Dump runs once the sandbox is saved and can no longer send. It dumps every
// frozen socket, which closes it silently, and writes the handoff file into
// dir. A socket that cannot be dumped is closed as usual and left out.
func (f *Frozen) Dump(ctx context.Context, dir string) {
	if f == nil {
		return
	}
	start := time.Now()
	handoff := handoffFile{Version: fileVersion, ActorUID: f.actorUID}
	var failed, dumped []egress.FrozenConn
	defer func() { closeAndDrop(ctx, f.actorUID, failed) }()
	for _, c := range f.conns {
		st, err := tcprepair.DumpConn(c.Conn)
		if err != nil {
			slog.WarnContext(ctx, "egress-handoff: dump failed; closing connection",
				slog.String("actorUID", f.actorUID), slog.String("connID", c.ID), slog.Any("err", err))
			failed = append(failed, c)
			continue
		}
		slog.InfoContext(ctx, "egress-handoff: dumped connection",
			slog.String("actorUID", f.actorUID), slog.String("connID", c.ID), slog.String("destination", c.Destination),
			slog.Int64("upSent", c.UpSent), slog.Int64("downWritten", c.DownWritten),
			slog.String("local", st.Local.String()), slog.String("remote", st.Remote.String()),
			slog.Uint64("sendSeq", uint64(st.SendSeq)), slog.Uint64("recvSeq", uint64(st.RecvSeq)),
			slog.Int("sendQueue", len(st.SendQueue)), slog.Uint64("unsent", uint64(st.Unsent)),
			slog.Int("recvQueue", len(st.RecvQueue)))
		handoff.Conns = append(handoff.Conns, handoffConn{
			ID: c.ID, Destination: c.Destination, HolderAddr: c.HolderAddr,
			UpSent: c.UpSent, DownWritten: c.DownWritten, TCP: st,
		})
		dumped = append(dumped, c)
	}
	f.conns = nil
	if len(handoff.Conns) == 0 {
		slog.WarnContext(ctx, "egress-handoff: no connection dumped; writing no handoff file",
			slog.String("actorUID", f.actorUID))
		return
	}
	if err := writeFile(dir, &handoff); err != nil {
		// POC: the sandbox is already saved; its connections reset after restore.
		slog.WarnContext(ctx, "egress-handoff: writing the handoff file failed",
			slog.String("actorUID", f.actorUID), slog.Any("err", err))
		failed = append(failed, dumped...)
		return
	}
	for _, c := range dumped {
		c.Release()
	}
	slog.InfoContext(ctx, "egress-handoff: wrote handoff file",
		slog.String("actorUID", f.actorUID), slog.String("path", filepath.Join(dir, FileName)),
		slog.Int("conns", len(handoff.Conns)), slog.Duration("elapsed", time.Since(start)))
}

// Abort undoes Freeze after a failed checkpoint: the actor may keep running,
// so its connections close as usual.
func (f *Frozen) Abort(ctx context.Context) {
	if f == nil || len(f.conns) == 0 {
		return
	}
	if err := actornet.UnlockHandoff(f.gatewayNS); err != nil {
		slog.WarnContext(ctx, "egress-handoff: unlock after a failed checkpoint failed",
			slog.String("actorUID", f.actorUID), slog.Any("err", err))
	}
	slog.InfoContext(ctx, "egress-handoff: checkpoint failed; closing frozen connections",
		slog.String("actorUID", f.actorUID), slog.Int("conns", len(f.conns)))
	f.closeConns(ctx)
}

// Release closes the duplicated gateway namespace handle.
func (f *Frozen) Release() {
	if f != nil && f.gatewayNS >= 0 {
		_ = f.gatewayNS.Close()
		f.gatewayNS = -1
	}
}

func (f *Frozen) closeConns(ctx context.Context) {
	for _, c := range f.conns {
		slog.InfoContext(ctx, "egress-handoff: closing frozen connection",
			slog.String("actorUID", f.actorUID), slog.String("connID", c.ID))
	}
	closeAndDrop(ctx, f.actorUID, f.conns)
	f.conns = nil
}

// closeAndDrop resets frozen connections that are not handed off and tells
// the holder, so their upstreams close instead of waking the actor. The
// reset keeps the actor from taking an EOF for the end of a response.
func closeAndDrop(ctx context.Context, actorUID string, conns []egress.FrozenConn) {
	if len(conns) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), dropTimeout)
	defer cancel()
	var wg sync.WaitGroup
	for _, c := range conns {
		_ = c.Conn.SetLinger(0)
		_ = c.Conn.Close()
		c.Release()
		wg.Go(func() {
			if err := c.Drop(ctx); err != nil {
				slog.WarnContext(ctx, "egress-handoff: holder did not drop the connection; it stays parked until its TTL",
					slog.String("actorUID", actorUID), slog.String("connID", c.ID), slog.Any("err", err))
			}
		})
	}
	wg.Wait()
}

// Restored holds sockets recreated from a handoff file until atunnel adopts
// them. A nil *Restored does nothing.
type Restored struct {
	actorUID  string
	gatewayNS netns.Handle
	// locked means the handoff lock drops the connections' packets.
	locked bool
	kicked bool
	conns  []egress.AdoptedConn
	// drop are the connections in the file that are not restored; Adopt has
	// the holder drop them.
	drop []egress.AdoptedConn
}

// Restore recreates the sockets in dir's handoff file in the new gateway
// namespace, with their packets dropped until Kick or Adopt. Use it when the
// actor address belongs to the host kernel until the sandbox takes it over
// (gVisor's eth0), which would reset the connections. It returns nil if there
// is no file or nothing could be restored. A connection that cannot be
// restored is left out; the actor sees it reset.
func Restore(ctx context.Context, actorUID string, gatewayNS netns.Handle, dir string) *Restored {
	return restore(ctx, actorUID, gatewayNS, dir, true)
}

// RestoreUnlocked is Restore without the lock, for a micro-VM: its guest owns
// the actor address behind a tap, and sends and receives nothing until it is
// resumed. Call it before resuming the guest, whose TCP timers fire as soon
// as it runs; Kick once it runs; Adopt once its egress is active.
func RestoreUnlocked(ctx context.Context, actorUID string, gatewayNS netns.Handle, dir string) *Restored {
	return restore(ctx, actorUID, gatewayNS, dir, false)
}

func restore(ctx context.Context, actorUID string, gatewayNS netns.Handle, dir string, lock bool) *Restored {
	start := time.Now()
	handoff, err := readFile(dir)
	if errors.Is(err, os.ErrNotExist) {
		slog.InfoContext(ctx, "egress-handoff: no handoff file", slog.String("actorUID", actorUID))
		return nil
	}
	if err != nil {
		slog.WarnContext(ctx, "egress-handoff: unreadable handoff file; its connections reset",
			slog.String("actorUID", actorUID), slog.Any("err", err))
		return dropOnly(actorUID, handoff)
	}
	if handoff.ActorUID != actorUID {
		slog.WarnContext(ctx, "egress-handoff: handoff file belongs to another actor; its connections reset",
			slog.String("actorUID", actorUID), slog.String("owner", handoff.ActorUID))
		return dropOnly(actorUID, handoff)
	}
	r := &Restored{actorUID: actorUID, gatewayNS: gatewayNS}
	var conns []handoffConn
	var tuples []actornet.HandoffTuple
	for _, c := range handoff.Conns {
		if c.TCP == nil {
			slog.WarnContext(ctx, "egress-handoff: handoff entry has no TCP state; skipping it",
				slog.String("actorUID", actorUID), slog.String("connID", c.ID))
			r.drop = append(r.drop, c.parked())
			continue
		}
		tuple, err := handoffTuple(c.TCP.Remote, c.TCP.Local, c.Destination)
		if err != nil {
			slog.WarnContext(ctx, "egress-handoff: cannot restore connection; skipping it",
				slog.String("actorUID", actorUID), slog.String("connID", c.ID), slog.Any("err", err))
			r.drop = append(r.drop, c.parked())
			continue
		}
		conns = append(conns, c)
		tuples = append(tuples, tuple)
	}
	if len(conns) == 0 {
		return r.orNil()
	}
	dropAll := func() *Restored {
		for _, c := range conns {
			r.drop = append(r.drop, c.parked())
		}
		return r
	}
	if lock {
		if err := actornet.LockHandoff(gatewayNS, tuples); err != nil {
			slog.WarnContext(ctx, "egress-handoff: lock failed; connections reset",
				slog.String("actorUID", actorUID), slog.Any("err", err))
			return dropAll()
		}
	}
	if err := actornet.InstallHandoffNAT(gatewayNS, tuples); err != nil {
		slog.WarnContext(ctx, "egress-handoff: NAT failed; connections reset",
			slog.String("actorUID", actorUID), slog.Any("err", err))
		if lock {
			if err := actornet.UnlockHandoff(gatewayNS); err != nil {
				slog.WarnContext(ctx, "egress-handoff: unlock failed", slog.String("actorUID", actorUID), slog.Any("err", err))
			}
		}
		return dropAll()
	}
	msg := "egress-handoff: installed NAT in the gateway namespace"
	if lock {
		msg = "egress-handoff: locked connections and installed NAT in the gateway namespace"
	}
	slog.InfoContext(ctx, msg, slog.String("actorUID", actorUID), slog.Int("conns", len(tuples)))
	r.locked = lock
	var restored []actornet.HandoffTuple
	for i, c := range conns {
		conn, tail, err := tcprepair.Restore(ctx, gatewayNS, c.TCP)
		if err != nil {
			slog.WarnContext(ctx, "egress-handoff: socket restore failed; connection resets",
				slog.String("actorUID", actorUID), slog.String("connID", c.ID), tupleAttr(tuples[i]), slog.Any("err", err))
			r.drop = append(r.drop, c.parked())
			if err := actornet.RemoveHandoffNAT(gatewayNS, tuples[i]); err != nil {
				slog.WarnContext(ctx, "egress-handoff: removing NAT rules failed", slog.String("actorUID", actorUID), tupleAttr(tuples[i]), slog.Any("err", err))
			}
			continue
		}
		slog.InfoContext(ctx, "egress-handoff: restored connection",
			slog.String("actorUID", actorUID), slog.String("connID", c.ID), slog.String("destination", c.Destination),
			slog.String("holderAddr", c.HolderAddr),
			slog.Int64("upSent", c.UpSent), slog.Int64("downWritten", c.DownWritten), tupleAttr(tuples[i]),
			slog.Uint64("sendSeq", uint64(c.TCP.SendSeq)), slog.Uint64("recvSeq", uint64(c.TCP.RecvSeq)),
			slog.Int("sendQueue", len(c.TCP.SendQueue)), slog.Int("unsentTail", len(tail)),
			slog.Int("recvQueue", len(c.TCP.RecvQueue)))
		r.conns = append(r.conns, egress.AdoptedConn{
			ID: c.ID, Destination: c.Destination, HolderAddr: c.HolderAddr, Conn: conn,
			UpSent: c.UpSent, DownWritten: c.DownWritten, UnsentTail: tail,
		})
		restored = append(restored, tuples[i])
	}
	r.removeNATOnClose(ctx, restored)
	slog.InfoContext(ctx, "egress-handoff: restored sockets",
		slog.String("actorUID", actorUID), slog.Int("restored", len(r.conns)), slog.Int("inFile", len(handoff.Conns)),
		slog.Duration("elapsed", time.Since(start)))
	// Returned even if empty, so Kick removes the lock.
	return r
}

// Discard reads dir's handoff file for a restore that does not bring the
// actor's sockets back (below MEMORY fidelity). Adopt, once the actor's
// egress is active, has the holder drop the connections rather than wake the
// actor for them. It returns nil if there is no file.
func Discard(ctx context.Context, actorUID, dir string) *Restored {
	handoff, err := readFile(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		slog.WarnContext(ctx, "egress-handoff: unreadable handoff file", slog.String("actorUID", actorUID), slog.Any("err", err))
	}
	r := dropOnly(actorUID, handoff)
	if r != nil {
		slog.InfoContext(ctx, "egress-handoff: this restore does not bring connections back; they will be dropped",
			slog.String("actorUID", actorUID), slog.Int("conns", len(r.drop)))
	}
	return r
}

// dropOnly returns a Restored that only drops handoff's connections, or nil
// if it names none.
func dropOnly(actorUID string, handoff *handoffFile) *Restored {
	r := &Restored{actorUID: actorUID, gatewayNS: -1}
	if handoff != nil {
		for _, c := range handoff.Conns {
			r.drop = append(r.drop, c.parked())
		}
	}
	return r.orNil()
}

func (r *Restored) orNil() *Restored {
	if len(r.conns) == 0 && len(r.drop) == 0 {
		return nil
	}
	return r
}

// parked is c as Proxy.DropParked reads it.
func (c handoffConn) parked() egress.AdoptedConn {
	return egress.AdoptedConn{ID: c.ID, Destination: c.Destination, HolderAddr: c.HolderAddr}
}

// removeNATOnClose has each restored connection remove its NAT rules once it
// closes. A duplicate of the namespace handle stays valid until the last one
// has.
func (r *Restored) removeNATOnClose(ctx context.Context, tuples []actornet.HandoffTuple) {
	if len(r.conns) == 0 {
		return
	}
	fd, err := unix.FcntlInt(uintptr(r.gatewayNS), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		slog.WarnContext(ctx, "egress-handoff: cannot hold the gateway namespace; NAT rules stay until it goes",
			slog.String("actorUID", r.actorUID), slog.Any("err", err))
		return
	}
	nat := &natRules{actorUID: r.actorUID, ns: netns.Handle(fd), open: len(r.conns)}
	for i := range r.conns {
		r.conns[i].OnClose = nat.remover(tuples[i])
	}
}

// natRules removes restored connections' NAT rules as they close, and closes
// its namespace handle after the last.
type natRules struct {
	actorUID string
	ns       netns.Handle

	mu   sync.Mutex
	open int
}

func (n *natRules) remover(t actornet.HandoffTuple) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			if err := actornet.RemoveHandoffNAT(n.ns, t); err != nil {
				slog.Warn("egress-handoff: removing NAT rules of a closed connection failed",
					slog.String("actorUID", n.actorUID), tupleAttr(t), slog.Any("err", err))
			} else {
				slog.Info("egress-handoff: removed NAT rules of a closed connection", slog.String("actorUID", n.actorUID), tupleAttr(t))
			}
			n.mu.Lock()
			n.open--
			last := n.open == 0
			n.mu.Unlock()
			if last {
				_ = n.ns.Close()
			}
		})
	}
}

// Kick runs once the sandbox owns the actor's side again: it lets the
// connections' packets through and makes the actor acknowledge right away.
// Adopt calls it if the caller has not.
func (r *Restored) Kick(ctx context.Context) {
	if r == nil || r.kicked {
		return
	}
	r.kicked = true
	if r.locked {
		if err := actornet.UnlockHandoff(r.gatewayNS); err != nil {
			slog.WarnContext(ctx, "egress-handoff: unlock failed", slog.String("actorUID", r.actorUID), slog.Any("err", err))
		} else {
			slog.InfoContext(ctx, "egress-handoff: unlocked connections", slog.String("actorUID", r.actorUID))
		}
		r.locked = false
	}
	// Before Adopt: a write while Kick has repair mode on fails.
	for _, c := range r.conns {
		if err := tcprepair.Kick(c.Conn); err != nil {
			slog.WarnContext(ctx, "egress-handoff: kick failed",
				slog.String("actorUID", r.actorUID), slog.String("connID", c.ID), slog.Any("err", err))
			continue
		}
		slog.InfoContext(ctx, "egress-handoff: kicked connection", slog.String("actorUID", r.actorUID), slog.String("connID", c.ID))
	}
}

// Adopt runs once the sandbox is restored and its egress is active: it has
// the holder drop the connections not restored, and hands the sockets to
// atunnel, which attaches them to the holder.
func (r *Restored) Adopt(ctx context.Context, proxy *egress.Proxy) {
	if r == nil {
		return
	}
	r.Kick(ctx)
	if len(r.drop) > 0 {
		if err := proxy.DropParked(r.actorUID, r.drop); err != nil {
			slog.WarnContext(ctx, "egress-handoff: cannot drop the connections not restored; they stay parked until their TTL",
				slog.String("actorUID", r.actorUID), slog.Any("err", err))
		} else {
			slog.InfoContext(ctx, "egress-handoff: dropped the connections not restored", slog.String("actorUID", r.actorUID), slog.Int("conns", len(r.drop)))
		}
		r.drop = nil
	}
	conns := r.conns
	r.conns = nil
	if len(conns) == 0 {
		return
	}
	for _, c := range conns {
		slog.InfoContext(ctx, "egress-handoff: adopting connection",
			slog.String("actorUID", r.actorUID), slog.String("connID", c.ID),
			slog.Int64("upSent", c.UpSent), slog.Int64("downWritten", c.DownWritten), slog.Int("unsentTail", len(c.UnsentTail)))
	}
	if err := proxy.Adopt(r.actorUID, conns); err != nil {
		slog.WarnContext(ctx, "egress-handoff: adopt failed for some connections; they are closed",
			slog.String("actorUID", r.actorUID), slog.Any("err", err))
		return
	}
	slog.InfoContext(ctx, "egress-handoff: adopted connections", slog.String("actorUID", r.actorUID), slog.Int("conns", len(conns)))
}

// Close closes the sockets Adopt never took, after a failed restore. The
// holder keeps the connections parked for a retry.
func (r *Restored) Close(ctx context.Context) {
	if r == nil {
		return
	}
	for _, c := range r.conns {
		slog.InfoContext(ctx, "egress-handoff: restore failed; closing restored connection",
			slog.String("actorUID", r.actorUID), slog.String("connID", c.ID))
		_ = c.Conn.Close()
		if c.OnClose != nil {
			c.OnClose()
		}
	}
	r.conns = nil
}
