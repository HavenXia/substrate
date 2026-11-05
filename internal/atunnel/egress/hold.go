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

package egress

// POC: hold mode. Actor connections go to the egress holder, which can park
// them while the actor is checkpointed; Freeze and Adopt hand the actor-side
// sockets to the worker and back.

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"go.ate.dev/substrate/internal/linuxsys"
)

const (
	holdCopyBufSize = 32 << 10
	// holdDrainStall bounds the wait for the actor to take the last bytes
	// before a reset or a NAT removal, once it stops taking them.
	holdDrainStall = 2 * time.Second
)

// FrozenConn is an actor connection stopped by Freeze and parked at the holder.
type FrozenConn struct {
	ID, Destination string
	Conn            *net.TCPConn // actor-side socket; caller owns it now
	UpSent          int64        // bytes written to the holder (confirmed by park)
	DownWritten     int64        // bytes accepted by the actor socket (kernel), holder -> actor
	HolderAddr      string       // holder replica that owns the conn; "" means the service address

	holder *HolderClient
	// onClose is the AdoptedConn.OnClose of a conn adopted earlier.
	onClose func()
}

// Release runs once the caller has closed or dumped Conn. For a conn that
// was adopted, it runs its OnClose.
func (fc FrozenConn) Release() {
	if fc.onClose != nil {
		fc.onClose()
	}
}

// Drop tells the holder this conn will not be handed off, so it closes the
// upstream now instead of waking the actor for it. The caller still closes
// Conn.
func (fc FrozenConn) Drop(ctx context.Context) error {
	if fc.holder == nil {
		return fmt.Errorf("egress: connection %s has no holder", fc.ID)
	}
	return fc.holder.drop(ctx, fc.HolderAddr, fc.ID, fc.Destination)
}

// AdoptedConn is a restored actor connection to attach to its parked upstream.
type AdoptedConn struct {
	ID, Destination     string
	Conn                *net.TCPConn
	UpSent, DownWritten int64
	UnsentTail          []byte // from tcprepair.Restore; written to Conn before new holder bytes
	HolderAddr          string // FrozenConn.HolderAddr
	// OnClose, if set, runs once Conn is closed for good: Adopt fails, the
	// conn ends, or a later Freeze closes it. If that Freeze hands it off
	// instead, FrozenConn.Release runs it.
	OnClose func()
}

// closeAdopted resets a conn Adopt does not take.
func closeAdopted(ac AdoptedConn) {
	resetActor(ac.Conn)
	if ac.OnClose != nil {
		ac.OnClose()
	}
}

// holdConn is one actor connection relayed through the holder.
type holdConn struct {
	id, destination string
	// holderAddr is the holder replica that owns the conn, or "".
	holderAddr string
	actor      *net.TCPConn
	holder     net.Conn
	// onClose is AdoptedConn.OnClose for an adopted conn.
	onClose func()

	upSent      atomic.Int64
	downWritten atomic.Int64
	freezing    atomic.Bool
	// upErr records a failed holder write; the up offset is then unknown.
	upErr atomic.Bool

	mu sync.Mutex
	// detached means Freeze owns the sockets and nothing else may close them.
	detached bool

	// done is closed once both copy loops have exited. frozen and halfClosed
	// are set before that: whether Freeze stopped a loop, and whether a loop
	// ended on its own.
	done       chan struct{}
	frozen     bool
	halfClosed bool
}

func newHoldConn(id, destination, holderAddr string, actor *net.TCPConn, holder net.Conn) *holdConn {
	return &holdConn{id: id, destination: destination, holderAddr: holderAddr, actor: actor, holder: holder, done: make(chan struct{})}
}

func (c *holdConn) close() {
	_ = c.actor.Close()
	closeRaw(c.holder)
}

func (c *holdConn) runOnClose() {
	if c.onClose != nil {
		c.onClose()
	}
}

// abort is close for a conn that did not end on its own: both ends see a
// reset. The holder then closes the upstream rather than take a FIN for the
// actor's half-close, and the actor does not take an EOF for the end of a
// response.
func (c *holdConn) abort() {
	// Holder first: closing the actor ends copyUp, which would send a
	// close_notify.
	resetRaw(c.holder)
	resetActor(c.actor)
}

// closeRaw closes a holder data conn without sending a TLS close_notify,
// which can block for seconds on a full window.
func closeRaw(conn net.Conn) {
	_ = rawConn(conn).Close()
}

// resetRaw closes a holder data conn with a TCP reset.
func resetRaw(conn net.Conn) {
	raw := rawConn(conn)
	if tcp, ok := raw.(*net.TCPConn); ok {
		_ = tcp.SetLinger(0)
	}
	_ = raw.Close()
}

func rawConn(conn net.Conn) net.Conn {
	if b, ok := conn.(*bufferedConn); ok {
		conn = b.Conn
	}
	if t, ok := conn.(*tls.Conn); ok {
		conn = t.NetConn()
	}
	return conn
}

func (c *holdConn) closeIfAttached() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.detached {
		c.abort()
	}
}

// beginFreeze detaches the conn and unblocks both copy loops without closing
// or half-closing either socket.
func (c *holdConn) beginFreeze() {
	c.mu.Lock()
	c.detached = true
	c.mu.Unlock()
	c.freezing.Store(true)
	past := time.Unix(1, 0)
	_ = c.actor.SetReadDeadline(past)
	_ = c.actor.SetWriteDeadline(past)
	_ = c.holder.SetReadDeadline(past)
}

// pump runs both copy loops until they exit; prefix goes to the actor before
// any holder byte. frozen reports that Freeze stopped a loop, halfClosed that
// a loop ended on its own.
func (c *holdConn) pump(prefix []byte) (frozen, halfClosed bool) {
	results := make(chan bool, 2)
	go func() { results <- c.copyUp() }()
	go func() { results <- c.copyDown(prefix) }()
	a, b := <-results, <-results
	return a || b, !a || !b
}

// copyUp copies actor -> holder. A write to the holder always completes or
// fails before the loop exits, so upSent is what the holder was sent.
func (c *holdConn) copyUp() (frozen bool) {
	buf := make([]byte, holdCopyBufSize)
	for {
		n, readErr := c.actor.Read(buf)
		if n > 0 {
			w, err := c.holder.Write(buf[:n])
			c.upSent.Add(int64(w))
			if err != nil {
				c.upErr.Store(true)
				if c.freezing.Load() {
					return true
				}
				closeWrite(c.holder)
				return false
			}
		}
		if readErr != nil {
			// A FIN from the actor is not replayed after a restore, so pass it
			// on even while freezing.
			if errors.Is(readErr, io.EOF) || !c.freezing.Load() {
				closeWrite(c.holder)
				return false
			}
			return true
		}
	}
}

// copyDown copies holder -> actor. While freezing, bytes the actor socket did
// not accept are dropped; the holder resends them from downWritten.
func (c *holdConn) copyDown(prefix []byte) (frozen bool) {
	write := func(p []byte) (stop, frozen bool) {
		if c.freezing.Load() {
			return true, true
		}
		w, err := c.actor.Write(p)
		c.downWritten.Add(int64(w))
		if err != nil {
			if c.freezing.Load() {
				return true, true
			}
			closeWrite(c.actor)
			return true, false
		}
		return false, false
	}
	if len(prefix) > 0 {
		if stop, frozen := write(prefix); stop {
			return frozen
		}
	}
	buf := make([]byte, holdCopyBufSize)
	for {
		n, readErr := c.holder.Read(buf)
		if n > 0 {
			if stop, frozen := write(buf[:n]); stop {
				return frozen
			}
		}
		if readErr != nil {
			// The holder repeats an upstream EOF on attach, so a freeze
			// does not pass it on.
			if c.freezing.Load() {
				return true
			}
			if !errors.Is(readErr, io.EOF) {
				// The holder resets the data conn when the upstream resets
				// or the conn is aborted; a FIN could pass for the end of a
				// response.
				c.resetActorIfAttached()
				return false
			}
			closeWrite(c.actor)
			return false
		}
	}
}

// resetActorIfAttached resets the actor socket unless Freeze owns it, once
// the actor has acknowledged the bytes the reset would discard.
func (c *holdConn) resetActorIfAttached() {
	linuxsys.DrainTCP(c.actor, holdDrainStall, c.freezing.Load)
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.detached {
		resetActor(c.actor)
	}
}

// openHold opens a holder connection for a newly accepted actor connection.
// The caller has added it to active.wg.
func (e *Proxy) openHold(active *activation, downstream *net.TCPConn) {
	defer active.wg.Done()
	destination, err := e.originalDestination(downstream)
	if err != nil {
		slog.WarnContext(active.ctx, "atunnel failed to resolve original egress destination", slog.Any("err", err))
		_ = downstream.Close()
		return
	}
	id := newConnID()
	dialCtx, cancelDial := context.WithTimeout(active.ctx, e.tunnelOpenTimeout)
	holder, holderAddr, err := active.holder.open(dialCtx, id, destination)
	cancelDial()
	if err != nil {
		slog.WarnContext(active.ctx, "atunnel failed to open egress holder connection", slog.String("destination", destination), slog.Any("err", err))
		_ = downstream.Close()
		return
	}
	c := newHoldConn(id, destination, holderAddr, downstream, holder)
	if !e.registerHold(active, c) {
		// POC: a conn still opening when Freeze ran is closed.
		c.abort()
		return
	}
	e.runHold(active, c, nil)
}

func (e *Proxy) registerHold(active *activation, c *holdConn) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if active.ctx.Err() != nil || active.frozen {
		return false
	}
	if active.conns == nil {
		active.conns = map[string]*holdConn{}
	}
	active.conns[c.id] = c
	return true
}

func (e *Proxy) unregisterHold(active *activation, c *holdConn) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if active.conns[c.id] == c {
		delete(active.conns, c.id)
	}
}

// runHold copies until the conn ends or is frozen. A frozen conn is left
// open for Freeze.
func (e *Proxy) runHold(active *activation, c *holdConn, prefix []byte) {
	stop := context.AfterFunc(active.ctx, c.closeIfAttached)
	defer stop()
	c.frozen, c.halfClosed = c.pump(prefix)
	close(c.done)
	if c.frozen {
		return
	}
	e.unregisterHold(active, c)
	if c.onClose != nil {
		// An adopted conn's OnClose removes the NAT rules its last bytes and
		// FIN still need.
		linuxsys.DrainTCP(c.actor, holdDrainStall, func() bool { return active.ctx.Err() != nil })
	}
	c.close()
	c.runOnClose()
}

// Freeze stops the actor's hold-mode connections without closing them, parks
// each at the holder, and hands the actor-side sockets to the caller. New
// connections are refused from now on. A conn that cannot be parked is
// closed and left out of the result.
//
// ctx bounds the wait for the copy loops; each park then gets its own
// holderExchangeTimeout, so one stuck conn does not fail the others.
func (e *Proxy) Freeze(ctx context.Context, actorUID string) ([]FrozenConn, error) {
	e.mu.Lock()
	active := e.active[actorUID]
	switch {
	case active == nil || active.ctx.Err() != nil:
		e.mu.Unlock()
		return nil, fmt.Errorf("egress: actor %s has no active egress", actorUID)
	case active.holder == nil:
		e.mu.Unlock()
		return nil, fmt.Errorf("egress: actor %s egress is not in hold mode", actorUID)
	case active.frozen:
		e.mu.Unlock()
		return nil, fmt.Errorf("egress: actor %s egress is already frozen", actorUID)
	}
	active.frozen = true
	conns := make([]*holdConn, 0, len(active.conns))
	for _, c := range active.conns {
		conns = append(conns, c)
	}
	e.mu.Unlock()

	for _, c := range conns {
		c.beginFreeze()
	}
	results := make([]*FrozenConn, len(conns))
	var wg sync.WaitGroup
	for i, c := range conns {
		wg.Go(func() {
			select {
			case <-c.done:
			case <-ctx.Done():
				// An up write into a holder that stopped reading; give up on it.
				_ = c.holder.SetWriteDeadline(time.Unix(1, 0))
				<-c.done
			}
			if !c.frozen {
				// It ended on its own and runHold closed it.
				return
			}
			parkCtx := context.WithoutCancel(ctx)
			fc, err := e.park(parkCtx, active, c)
			e.unregisterHold(active, c)
			if err != nil {
				slog.WarnContext(ctx, "atunnel could not freeze an egress connection; closing it",
					slog.String("actorUID", actorUID), slog.String("connID", c.id), slog.Any("err", err))
				c.abort()
				c.runOnClose()
				// Best effort, in case the holder parked it anyway.
				dropCtx, cancel := context.WithTimeout(parkCtx, holderDropTimeout)
				_ = active.holder.drop(dropCtx, c.holderAddr, c.id, c.destination)
				cancel()
				return
			}
			results[i] = &fc
		})
	}
	wg.Wait()
	var frozen []FrozenConn
	for _, fc := range results {
		if fc != nil {
			frozen = append(frozen, *fc)
		}
	}
	return frozen, nil
}

func (e *Proxy) park(ctx context.Context, active *activation, c *holdConn) (FrozenConn, error) {
	if c.upErr.Load() {
		return FrozenConn{}, fmt.Errorf("egress: write to holder failed; up offset unknown")
	}
	if c.halfClosed {
		// The socket is past ESTABLISHED, which tcprepair cannot dump, and
		// the holder may not have read a FIN atunnel passed on.
		// POC: half-closed connections are not handed off.
		return FrozenConn{}, fmt.Errorf("egress: connection is half-closed")
	}
	upSent, downWritten := c.upSent.Load(), c.downWritten.Load()
	holderDown, err := active.holder.park(ctx, c.holderAddr, c.id, c.destination, upSent, downWritten)
	if err != nil {
		return FrozenConn{}, err
	}
	if holderDown < downWritten {
		return FrozenConn{}, fmt.Errorf("egress: holder wrote %d down bytes, actor accepted %d", holderDown, downWritten)
	}
	// The holder has closed its side already.
	closeRaw(c.holder)
	if err := c.actor.SetDeadline(time.Time{}); err != nil {
		return FrozenConn{}, fmt.Errorf("egress: clearing actor socket deadline: %w", err)
	}
	return FrozenConn{ID: c.id, Destination: c.destination, Conn: c.actor, UpSent: upSent, DownWritten: downWritten, HolderAddr: c.holderAddr, holder: active.holder, onClose: c.onClose}, nil
}

// Adopt attaches restored actor sockets to their parked holder connections
// and resumes copying, so they can be frozen again. It takes ownership of
// every conn and resets the ones it cannot attach. Conns attach in parallel,
// so a holder replica that is gone costs one dial timeout, not one per conn.
func (e *Proxy) Adopt(actorUID string, conns []AdoptedConn) error {
	e.mu.Lock()
	active := e.active[actorUID]
	var err error
	switch {
	case active == nil || active.ctx.Err() != nil || active.dialer == nil:
		err = fmt.Errorf("egress: actor %s has no active egress", actorUID)
	case active.holder == nil:
		err = fmt.Errorf("egress: actor %s egress is not in hold mode", actorUID)
	case active.frozen:
		err = fmt.Errorf("egress: actor %s egress is frozen", actorUID)
	}
	e.mu.Unlock()
	if err != nil {
		var holder *HolderClient
		if active != nil {
			holder = active.holder
		}
		var wg sync.WaitGroup
		for _, ac := range conns {
			closeAdopted(ac)
			if holder != nil {
				wg.Go(func() { dropParked(holder, ac) })
			}
		}
		wg.Wait()
		return err
	}

	errs := make([]error, len(conns))
	var wg sync.WaitGroup
	for i, ac := range conns {
		wg.Go(func() {
			if err := e.adoptOne(active, ac); err != nil {
				closeAdopted(ac)
				errs[i] = fmt.Errorf("egress: adopting connection %s: %w", ac.ID, err)
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

// resetActor closes a restored actor socket with a TCP reset, so the actor
// sees an error rather than an EOF that could pass for a complete response.
func resetActor(conn *net.TCPConn) {
	if conn == nil {
		return
	}
	_ = conn.SetLinger(0)
	_ = conn.Close()
}

// DropParked tells the holder, best effort, to close parked conns the actor
// will not get back, so they neither wake it nor wait out their TTL. Only
// ID, Destination and HolderAddr are read. The actor's egress must be active
// in hold mode.
func (e *Proxy) DropParked(actorUID string, conns []AdoptedConn) error {
	e.mu.Lock()
	var holder *HolderClient
	if active := e.active[actorUID]; active != nil && active.ctx.Err() == nil {
		holder = active.holder
	}
	e.mu.Unlock()
	if holder == nil {
		return fmt.Errorf("egress: actor %s has no active hold-mode egress", actorUID)
	}
	var wg sync.WaitGroup
	for _, ac := range conns {
		wg.Go(func() { dropParked(holder, ac) })
	}
	wg.Wait()
	return nil
}

// dropParked tells the holder, best effort, to close a parked conn the
// actor no longer has, so it neither wakes the actor nor waits out its TTL.
func dropParked(holder *HolderClient, ac AdoptedConn) {
	ctx, cancel := context.WithTimeout(context.Background(), holderDropTimeout)
	defer cancel()
	if err := holder.drop(ctx, ac.HolderAddr, ac.ID, ac.Destination); err != nil {
		slog.Warn("atunnel could not drop a parked egress connection; it stays parked until its TTL",
			slog.String("connID", ac.ID), slog.Any("err", err))
	}
}

func (e *Proxy) adoptOne(active *activation, ac AdoptedConn) error {
	var err error
	switch {
	case ac.Conn == nil:
		err = fmt.Errorf("no socket")
	case ac.UpSent < 0 || ac.DownWritten < int64(len(ac.UnsentTail)):
		err = fmt.Errorf("invalid offsets: up %d, down %d, unsent tail %d", ac.UpSent, ac.DownWritten, len(ac.UnsentTail))
	}
	if err != nil {
		dropParked(active.holder, ac)
		return err
	}
	ctx, cancel := context.WithTimeout(active.ctx, e.tunnelOpenTimeout)
	holder, err := active.holder.attach(ctx, ac.HolderAddr, ac.ID, ac.Destination, ac.DownWritten, ac.UpSent)
	cancel()
	if err != nil {
		// A refusal other than 404 leaves the conn parked at the holder.
		var rejected *ConnectRejectedError
		if errors.As(err, &rejected) && rejected.StatusCode != http.StatusNotFound {
			dropParked(active.holder, ac)
		}
		return err
	}
	// A later freeze parks at the same replica.
	c := newHoldConn(ac.ID, ac.Destination, ac.HolderAddr, ac.Conn, holder)
	c.onClose = ac.OnClose
	c.upSent.Store(ac.UpSent)
	// The unsent tail is already counted in DownWritten; count it again as it
	// is written so a second freeze reports what the socket accepted.
	c.downWritten.Store(ac.DownWritten - int64(len(ac.UnsentTail)))
	e.mu.Lock()
	ok := active.ctx.Err() == nil && !active.frozen
	if ok {
		if active.conns == nil {
			active.conns = map[string]*holdConn{}
		}
		active.conns[c.id] = c
		active.wg.Add(1)
	}
	e.mu.Unlock()
	if !ok {
		resetRaw(holder)
		return fmt.Errorf("actor egress was deactivated or frozen")
	}
	tail := append([]byte(nil), ac.UnsentTail...)
	go func() {
		defer active.wg.Done()
		e.runHold(active, c, tail)
	}()
	return nil
}
