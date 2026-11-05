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
	"fmt"
	"net/netip"

	"go.ate.dev/substrate/internal/netns"

	"github.com/google/nftables"
	"github.com/google/nftables/binaryutil"
	"github.com/google/nftables/expr"
	"github.com/google/nftables/userdata"
	"golang.org/x/sys/unix"
)

// HandoffTuple is one actor egress connection whose atunnel socket moves to
// another gateway namespace. On the wire, on the gVisor veth or the micro-VM
// tap, it is ActorVethIP:ActorPort -> Original; atunnel's socket is
// ActorVethGateway:LocalPort -> ActorVethIP:ActorPort.
type HandoffTuple struct {
	ActorPort, LocalPort uint16
	Original             netip.AddrPort
}

const (
	handoffLockTable = "egress-handoff-lock"
	handoffNATTable  = "egress-handoff"
)

// Ahead of conntrack (-200), so notrack takes effect; the lock runs first
// and also sees the pre-rewrite tuples.
var (
	handoffLockPriority = nftables.ChainPriorityRef(-400)
	handoffNATPriority  = nftables.ChainPriorityRef(-350)
)

var (
	handoffActorIP   = netip.MustParseAddr(ActorVethIP)
	handoffGatewayIP = netip.MustParseAddr(ActorVethGateway)
)

// LockHandoff drops every packet of these connections in ns, both from the
// actor and from atunnel's sockets, replacing any earlier lock. It stands in
// for the frozen sandbox while a socket is dumped or restored.
func LockHandoff(ns netns.Handle, ts []HandoffTuple) error {
	return lockHandoff(ns, ts, true, true)
}

// LockHandoffFromGateway drops only atunnel's packets of these connections,
// replacing any earlier lock. At checkpoint the actor's packets still reach
// the frozen sockets, whose receive queues the dump keeps: gVisor restores its
// TCP timers disabled, so it would not resend data the lock dropped.
func LockHandoffFromGateway(ns netns.Handle, ts []HandoffTuple) error {
	return lockHandoff(ns, ts, false, true)
}

func lockHandoff(ns netns.Handle, ts []HandoffTuple, fromActor, fromGateway bool) error {
	if err := checkHandoffTuples(ts); err != nil {
		return err
	}
	c, err := nftables.New(nftables.WithNetNSFd(int(ns)))
	if err != nil {
		return fmt.Errorf("while opening nftables in the gateway namespace: %w", err)
	}
	table := replaceTable(c, handoffLockTable)
	if fromActor {
		chain := addHookChain(c, table, nftables.ChainHookPrerouting, handoffLockPriority)
		for _, t := range ts {
			c.AddRule(&nftables.Rule{Table: table, Chain: chain, Exprs: append(
				fromActorMatch(t), &expr.Verdict{Kind: expr.VerdictDrop})})
		}
	}
	if fromGateway {
		chain := addHookChain(c, table, nftables.ChainHookOutput, handoffLockPriority)
		for _, t := range ts {
			c.AddRule(&nftables.Rule{Table: table, Chain: chain, Exprs: append(
				fromGatewayMatch(t), &expr.Verdict{Kind: expr.VerdictDrop})})
		}
	}
	if err := c.Flush(); err != nil {
		return fmt.Errorf("while installing the handoff lock: %w", err)
	}
	return nil
}

// UnlockHandoff removes the lock from ns. It is not an error if there is none.
func UnlockHandoff(ns netns.Handle) error {
	c, err := nftables.New(nftables.WithNetNSFd(int(ns)))
	if err != nil {
		return fmt.Errorf("while opening nftables in the gateway namespace: %w", err)
	}
	table := &nftables.Table{Family: nftables.TableFamilyIPv4, Name: handoffLockTable}
	// Adding first makes the delete succeed when the table is missing.
	c.AddTable(table)
	c.DelTable(table)
	if err := c.Flush(); err != nil {
		return fmt.Errorf("while removing the handoff lock: %w", err)
	}
	return nil
}

// InstallHandoffNAT maps restored connections without conntrack, replacing
// any earlier set. The new namespace has no conntrack entry for them, so the
// REDIRECT mapping is gone: atunnel's first packet would leave from the
// gateway address and draw a reset. Remove each connection's rules with
// RemoveHandoffNAT once it closes.
//
// POC: SO_ORIGINAL_DST does not work on these flows; atunnel must keep the
// destination itself.
func InstallHandoffNAT(ns netns.Handle, ts []HandoffTuple) error {
	if err := checkHandoffTuples(ts); err != nil {
		return err
	}
	c, err := nftables.New(nftables.WithNetNSFd(int(ns)))
	if err != nil {
		return fmt.Errorf("while opening nftables in the gateway namespace: %w", err)
	}
	table := replaceTable(c, handoffNATTable)
	prerouting := addHookChain(c, table, nftables.ChainHookPrerouting, handoffNATPriority)
	output := addHookChain(c, table, nftables.ChainHookOutput, handoffNATPriority)
	for _, t := range ts {
		original := t.Original.Addr().Unmap()
		tag := userdata.AppendString(nil, userdata.TypeComment, handoffRuleComment(t))
		// Actor -> Original becomes actor -> atunnel's socket.
		pre := append(fromActorMatch(t), &expr.Notrack{})
		pre = append(pre, setAddress(ipv4HeaderDstOffset, handoffGatewayIP)...)
		pre = append(pre, setPort(tcpHeaderDstOffset, t.LocalPort)...)
		c.AddRule(&nftables.Rule{Table: table, Chain: prerouting, Exprs: pre, UserData: tag})
		// atunnel's socket -> actor becomes Original -> actor.
		out := append(fromGatewayMatch(t), &expr.Notrack{})
		out = append(out, setAddress(ipv4HeaderSrcOffset, original)...)
		out = append(out, setPort(tcpHeaderSrcOffset, t.Original.Port())...)
		c.AddRule(&nftables.Rule{Table: table, Chain: output, Exprs: out, UserData: tag})
	}
	if err := c.Flush(); err != nil {
		return fmt.Errorf("while installing the handoff NAT: %w", err)
	}
	return nil
}

// RemoveHandoffNAT removes t's rules from ns once its connection has closed.
// The rules match on the tuple alone, so a new connection from the same actor
// port to the same destination would be rewritten too, bypass conntrack, and
// fail atunnel's SO_ORIGINAL_DST lookup.
func RemoveHandoffNAT(ns netns.Handle, t HandoffTuple) error {
	c, err := nftables.New(nftables.WithNetNSFd(int(ns)))
	if err != nil {
		return fmt.Errorf("while opening nftables in the gateway namespace: %w", err)
	}
	table := &nftables.Table{Family: nftables.TableFamilyIPv4, Name: handoffNATTable}
	comment := handoffRuleComment(t)
	for _, name := range []string{"prerouting", "output"} {
		rules, err := c.GetRules(table, &nftables.Chain{Name: name, Table: table})
		if err != nil {
			return fmt.Errorf("while listing the handoff NAT rules: %w", err)
		}
		for _, rule := range rules {
			if got, ok := userdata.GetString(rule.UserData, userdata.TypeComment); ok && got == comment {
				if err := c.DelRule(rule); err != nil {
					return fmt.Errorf("while removing a handoff NAT rule: %w", err)
				}
			}
		}
	}
	if err := c.Flush(); err != nil {
		return fmt.Errorf("while removing the handoff NAT rules: %w", err)
	}
	return nil
}

// handoffRuleComment names t's rules, as their nft comment.
func handoffRuleComment(t HandoffTuple) string {
	return fmt.Sprintf("actor port %d to %s via %d", t.ActorPort, t.Original, t.LocalPort)
}

const (
	ipv4HeaderSrcOffset = 12
	ipv4HeaderDstOffset = 16
	ipv4HeaderCsum      = 10
	tcpHeaderSrcOffset  = 0
	tcpHeaderDstOffset  = 2
	tcpHeaderCsum       = 16
)

func checkHandoffTuples(ts []HandoffTuple) error {
	for _, t := range ts {
		if !t.Original.Addr().Unmap().Is4() || t.ActorPort == 0 || t.LocalPort == 0 || t.Original.Port() == 0 {
			// POC: the sandbox has no IPv6 egress redirect either.
			return fmt.Errorf("actornet: unsupported handoff tuple %+v", t)
		}
	}
	return nil
}

// replaceTable queues an atomic replacement of an IPv4 table: adding an
// existing table is a no-op, so the delete always has something to remove.
func replaceTable(c *nftables.Conn, name string) *nftables.Table {
	table := &nftables.Table{Family: nftables.TableFamilyIPv4, Name: name}
	c.AddTable(table)
	c.DelTable(table)
	return c.AddTable(table)
}

func addHookChain(c *nftables.Conn, table *nftables.Table, hook *nftables.ChainHook, priority *nftables.ChainPriority) *nftables.Chain {
	name := "prerouting"
	if hook == nftables.ChainHookOutput {
		name = "output"
	}
	return c.AddChain(&nftables.Chain{
		Name: name, Table: table, Type: nftables.ChainTypeFilter,
		Hooknum: hook, Priority: priority,
	})
}

// fromActorMatch matches the actor's packets as they arrive on the veth or tap.
func fromActorMatch(t HandoffTuple) []expr.Any {
	return tcpTupleMatch(handoffActorIP, t.Original.Addr().Unmap(), t.ActorPort, t.Original.Port())
}

// fromGatewayMatch matches atunnel's packets before any rewrite.
func fromGatewayMatch(t HandoffTuple) []expr.Any {
	return tcpTupleMatch(handoffGatewayIP, handoffActorIP, t.LocalPort, t.ActorPort)
}

func tcpTupleMatch(src, dst netip.Addr, sport, dport uint16) []expr.Any {
	exprs := l4ProtocolEqual(unix.IPPROTO_TCP)
	for _, field := range []struct {
		base         expr.PayloadBase
		offset, size uint32
		value        []byte
	}{
		{expr.PayloadBaseNetworkHeader, ipv4HeaderSrcOffset, 4, src.AsSlice()},
		{expr.PayloadBaseNetworkHeader, ipv4HeaderDstOffset, 4, dst.AsSlice()},
		{expr.PayloadBaseTransportHeader, tcpHeaderSrcOffset, 2, binaryutil.BigEndian.PutUint16(sport)},
		{expr.PayloadBaseTransportHeader, tcpHeaderDstOffset, 2, binaryutil.BigEndian.PutUint16(dport)},
	} {
		exprs = append(exprs,
			&expr.Payload{DestRegister: 1, Base: field.base, Offset: field.offset, Len: field.size},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: field.value},
		)
	}
	return exprs
}

// setAddress rewrites an IPv4 address, fixing the IP checksum and the TCP
// checksum's pseudo-header.
func setAddress(offset uint32, addr netip.Addr) []expr.Any {
	return []expr.Any{
		&expr.Immediate{Register: 1, Data: addr.AsSlice()},
		&expr.Payload{
			OperationType: expr.PayloadWrite, SourceRegister: 1,
			Base: expr.PayloadBaseNetworkHeader, Offset: offset, Len: 4,
			CsumType: expr.CsumTypeInet, CsumOffset: ipv4HeaderCsum, CsumFlags: unix.NFT_PAYLOAD_L4CSUM_PSEUDOHDR,
		},
	}
}

// setPort rewrites a TCP port and fixes the TCP checksum.
func setPort(offset uint32, port uint16) []expr.Any {
	return []expr.Any{
		&expr.Immediate{Register: 1, Data: binaryutil.BigEndian.PutUint16(port)},
		&expr.Payload{
			OperationType: expr.PayloadWrite, SourceRegister: 1,
			Base: expr.PayloadBaseTransportHeader, Offset: offset, Len: 2,
			CsumType: expr.CsumTypeInet, CsumOffset: tcpHeaderCsum,
		},
	}
}
