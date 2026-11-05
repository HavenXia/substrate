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

package main

// POC: suspend-on-egress. For an actor that opts in, a MEMORY checkpoint
// parks its egress connections at the holder and dumps atunnel's actor-side
// sockets with TCP_REPAIR into egress-handoff.json; restore recreates them in
// the new gateway namespace and reattaches them to the holder.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"go.ate.dev/substrate/internal/ateworker/actornet"
	"go.ate.dev/substrate/internal/atunnel/egress"
	"go.ate.dev/substrate/internal/netns"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.ate.dev/substrate/internal/tcprepair"
	"golang.org/x/sys/unix"
)

const (
	// holdEgressEnv opts an actor in when any template container sets it to 1.
	holdEgressEnv         = "ATE_POC_HOLD_EGRESS"
	egressHandoffFileName = "egress-handoff.json"
	egressHandoffVersion  = 1
	// egressFreezeTimeout bounds Freeze's wait for in-flight writes to the
	// holder; each park reply has its own timeout.
	egressFreezeTimeout = 30 * time.Second
	// egressDropTimeout bounds telling the holder about connections that are
	// not handed off.
	egressDropTimeout = 5 * time.Second
)

// holdEgressRequested reports whether any container's env has
// ATE_POC_HOLD_EGRESS=1.
func holdEgressRequested(spec *ateworkerpb.WorkloadSpec) bool {
	for _, container := range spec.GetContainers() {
		for _, env := range container.GetContainerSpec().GetEnv() {
			if name, value, ok := strings.Cut(env, "="); ok && name == holdEgressEnv && value == "1" {
				return true
			}
		}
	}
	return false
}

// egressHandoff is the content of egress-handoff.json.
type egressHandoff struct {
	Version int                 `json:"version"`
	Conns   []egressHandoffConn `json:"conns"`
}

type egressHandoffConn struct {
	ID          string           `json:"id"`
	Destination string           `json:"destination"`
	UpSent      int64            `json:"upSent"`
	DownWritten int64            `json:"downWritten"`
	TCP         *tcprepair.State `json:"tcp"`
}

func writeEgressHandoff(dir string, handoff *egressHandoff) error {
	data, err := json.Marshal(handoff)
	if err != nil {
		return err
	}
	path := filepath.Join(dir, egressHandoffFileName)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		// a torn file must not ship
		_ = os.Remove(path)
		return err
	}
	return nil
}

// readEgressHandoff returns an error wrapping os.ErrNotExist if dir has no
// handoff file.
func readEgressHandoff(dir string) (*egressHandoff, error) {
	data, err := os.ReadFile(filepath.Join(dir, egressHandoffFileName))
	if err != nil {
		return nil, err
	}
	var handoff egressHandoff
	if err := json.Unmarshal(data, &handoff); err != nil {
		return nil, fmt.Errorf("while parsing %s: %w", egressHandoffFileName, err)
	}
	if handoff.Version != egressHandoffVersion {
		return nil, fmt.Errorf("%s has version %d, want %d", egressHandoffFileName, handoff.Version, egressHandoffVersion)
	}
	return &handoff, nil
}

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

// frozenEgress holds an actor's frozen egress connections from Freeze until
// they are dumped after the sandbox checkpoint.
type frozenEgress struct {
	actorUID string
	// gatewayNS duplicates the gateway namespace handle, so it stays valid
	// after the actor is unhosted.
	gatewayNS netns.Handle
	// conns are the frozen sockets not yet dumped or closed.
	conns []egress.FrozenConn
}

// freezeEgress parks the actor's hold-mode connections at the holder and
// drops atunnel's packets for them in the gateway namespace, so the kernel
// sockets and the sandbox stay in step while the sandbox is saved. The
// actor's packets still arrive and queue in the frozen sockets. It returns
// nil if there is nothing to hand off; on any failure the connections close
// as usual.
func freezeEgress(ctx context.Context, proxy *egress.Proxy, actorUID string, gatewayNS netns.Handle) *frozenEgress {
	start := time.Now()
	freezeCtx, cancel := context.WithTimeout(ctx, egressFreezeTimeout)
	conns, err := proxy.Freeze(freezeCtx, actorUID)
	cancel()
	if err != nil {
		slog.WarnContext(ctx, "egress-handoff: freeze failed; egress connections close as usual",
			slog.String("actorUID", actorUID), slog.Any("err", err))
		return nil
	}
	slog.InfoContext(ctx, "egress-handoff: froze egress connections",
		slog.String("actorUID", actorUID), slog.Int("conns", len(conns)), slog.Duration("elapsed", time.Since(start)))
	f := &frozenEgress{actorUID: actorUID, gatewayNS: -1}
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
		f.release()
		return nil
	}
	slog.InfoContext(ctx, "egress-handoff: locked connections in the gateway namespace",
		slog.String("actorUID", actorUID), slog.Int("conns", len(tuples)))
	return f
}

// dump runs once the sandbox is gone. It dumps every frozen socket, which
// closes it silently, and writes the handoff file into dir. A socket that
// cannot be dumped is closed as usual and left out.
func (f *frozenEgress) dump(ctx context.Context, dir string) {
	start := time.Now()
	handoff := egressHandoff{Version: egressHandoffVersion}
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
		handoff.Conns = append(handoff.Conns, egressHandoffConn{
			ID: c.ID, Destination: c.Destination, UpSent: c.UpSent, DownWritten: c.DownWritten, TCP: st,
		})
		dumped = append(dumped, c)
	}
	f.conns = nil
	if len(handoff.Conns) == 0 {
		slog.WarnContext(ctx, "egress-handoff: no connection dumped; writing no handoff file",
			slog.String("actorUID", f.actorUID))
		return
	}
	if err := writeEgressHandoff(dir, &handoff); err != nil {
		// POC: the sandbox is already saved; its connections reset after restore.
		slog.WarnContext(ctx, "egress-handoff: writing the handoff file failed",
			slog.String("actorUID", f.actorUID), slog.Any("err", err))
		failed = append(failed, dumped...)
		return
	}
	slog.InfoContext(ctx, "egress-handoff: wrote handoff file",
		slog.String("actorUID", f.actorUID), slog.String("path", filepath.Join(dir, egressHandoffFileName)),
		slog.Int("conns", len(handoff.Conns)), slog.Duration("elapsed", time.Since(start)))
}

// abort undoes freezeEgress after a failed checkpoint: the actor may keep
// running, so its connections close as usual.
func (f *frozenEgress) abort(ctx context.Context) {
	if len(f.conns) == 0 {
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

func (f *frozenEgress) closeConns(ctx context.Context) {
	for _, c := range f.conns {
		slog.InfoContext(ctx, "egress-handoff: closing frozen connection",
			slog.String("actorUID", f.actorUID), slog.String("connID", c.ID))
	}
	closeAndDrop(ctx, f.actorUID, f.conns)
	f.conns = nil
}

// closeAndDrop closes frozen connections that are not handed off and tells
// the holder, so their upstreams close instead of waking the actor.
func closeAndDrop(ctx context.Context, actorUID string, conns []egress.FrozenConn) {
	if len(conns) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), egressDropTimeout)
	defer cancel()
	var wg sync.WaitGroup
	for _, c := range conns {
		_ = c.Conn.Close()
		wg.Go(func() {
			if err := c.Drop(ctx); err != nil {
				slog.WarnContext(ctx, "egress-handoff: holder did not drop the connection; it stays parked until its TTL",
					slog.String("actorUID", actorUID), slog.String("connID", c.ID), slog.Any("err", err))
			}
		})
	}
	wg.Wait()
}

func (f *frozenEgress) release() {
	if f.gatewayNS >= 0 {
		_ = f.gatewayNS.Close()
		f.gatewayNS = -1
	}
}

// restoredEgress holds sockets recreated from a handoff file until atunnel
// adopts them.
type restoredEgress struct {
	actorUID  string
	gatewayNS netns.Handle
	conns     []egress.AdoptedConn
}

// restoreEgress recreates the sockets in dir's handoff file in the new
// gateway namespace, with their packets dropped until adopt. It returns nil
// if there is no file or nothing could be restored. A connection that cannot
// be restored is left out; the actor sees it reset.
func restoreEgress(ctx context.Context, actorUID string, gatewayNS netns.Handle, dir string) *restoredEgress {
	start := time.Now()
	handoff, err := readEgressHandoff(dir)
	if errors.Is(err, os.ErrNotExist) {
		slog.InfoContext(ctx, "egress-handoff: no handoff file", slog.String("actorUID", actorUID))
		return nil
	}
	if err != nil {
		slog.WarnContext(ctx, "egress-handoff: unreadable handoff file; its connections reset",
			slog.String("actorUID", actorUID), slog.Any("err", err))
		return nil
	}
	var conns []egressHandoffConn
	var tuples []actornet.HandoffTuple
	for _, c := range handoff.Conns {
		if c.TCP == nil {
			slog.WarnContext(ctx, "egress-handoff: handoff entry has no TCP state; skipping it",
				slog.String("actorUID", actorUID), slog.String("connID", c.ID))
			continue
		}
		tuple, err := handoffTuple(c.TCP.Remote, c.TCP.Local, c.Destination)
		if err != nil {
			slog.WarnContext(ctx, "egress-handoff: cannot restore connection; skipping it",
				slog.String("actorUID", actorUID), slog.String("connID", c.ID), slog.Any("err", err))
			continue
		}
		conns = append(conns, c)
		tuples = append(tuples, tuple)
	}
	if len(conns) == 0 {
		return nil
	}
	if err := actornet.LockHandoff(gatewayNS, tuples); err != nil {
		slog.WarnContext(ctx, "egress-handoff: lock failed; connections reset",
			slog.String("actorUID", actorUID), slog.Any("err", err))
		return nil
	}
	if err := actornet.InstallHandoffNAT(gatewayNS, tuples); err != nil {
		slog.WarnContext(ctx, "egress-handoff: NAT failed; connections reset",
			slog.String("actorUID", actorUID), slog.Any("err", err))
		if err := actornet.UnlockHandoff(gatewayNS); err != nil {
			slog.WarnContext(ctx, "egress-handoff: unlock failed", slog.String("actorUID", actorUID), slog.Any("err", err))
		}
		return nil
	}
	slog.InfoContext(ctx, "egress-handoff: locked connections and installed NAT in the gateway namespace",
		slog.String("actorUID", actorUID), slog.Int("conns", len(tuples)))
	r := &restoredEgress{actorUID: actorUID, gatewayNS: gatewayNS}
	for i, c := range conns {
		conn, tail, err := tcprepair.Restore(ctx, gatewayNS, c.TCP)
		if err != nil {
			slog.WarnContext(ctx, "egress-handoff: socket restore failed; connection resets",
				slog.String("actorUID", actorUID), slog.String("connID", c.ID), tupleAttr(tuples[i]), slog.Any("err", err))
			continue
		}
		slog.InfoContext(ctx, "egress-handoff: restored connection",
			slog.String("actorUID", actorUID), slog.String("connID", c.ID), slog.String("destination", c.Destination),
			slog.Int64("upSent", c.UpSent), slog.Int64("downWritten", c.DownWritten), tupleAttr(tuples[i]),
			slog.Uint64("sendSeq", uint64(c.TCP.SendSeq)), slog.Uint64("recvSeq", uint64(c.TCP.RecvSeq)),
			slog.Int("sendQueue", len(c.TCP.SendQueue)), slog.Int("unsentTail", len(tail)),
			slog.Int("recvQueue", len(c.TCP.RecvQueue)))
		r.conns = append(r.conns, egress.AdoptedConn{
			ID: c.ID, Destination: c.Destination, Conn: conn,
			UpSent: c.UpSent, DownWritten: c.DownWritten, UnsentTail: tail,
		})
	}
	slog.InfoContext(ctx, "egress-handoff: restored sockets",
		slog.String("actorUID", actorUID), slog.Int("restored", len(r.conns)), slog.Int("inFile", len(handoff.Conns)),
		slog.Duration("elapsed", time.Since(start)))
	// Returned even if empty, so adopt removes the lock.
	return r
}

// adopt runs once the sandbox is restored: it lets the connections' packets
// through, makes the actor acknowledge right away, and hands the sockets to
// atunnel, which attaches them to the holder.
func (r *restoredEgress) adopt(ctx context.Context, proxy *egress.Proxy) {
	if err := actornet.UnlockHandoff(r.gatewayNS); err != nil {
		slog.WarnContext(ctx, "egress-handoff: unlock failed", slog.String("actorUID", r.actorUID), slog.Any("err", err))
	} else {
		slog.InfoContext(ctx, "egress-handoff: unlocked connections", slog.String("actorUID", r.actorUID))
	}
	conns := r.conns
	r.conns = nil
	if len(conns) == 0 {
		return
	}
	// Before Adopt: a write while Kick has repair mode on fails.
	for _, c := range conns {
		if err := tcprepair.Kick(c.Conn); err != nil {
			slog.WarnContext(ctx, "egress-handoff: kick failed",
				slog.String("actorUID", r.actorUID), slog.String("connID", c.ID), slog.Any("err", err))
			continue
		}
		slog.InfoContext(ctx, "egress-handoff: kicked connection", slog.String("actorUID", r.actorUID), slog.String("connID", c.ID))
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

// close closes the sockets adopt never took, after a failed restore.
func (r *restoredEgress) close(ctx context.Context) {
	for _, c := range r.conns {
		slog.InfoContext(ctx, "egress-handoff: restore failed; closing restored connection",
			slog.String("actorUID", r.actorUID), slog.String("connID", c.ID))
		_ = c.Conn.Close()
	}
	r.conns = nil
}
