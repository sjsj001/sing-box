package group

import (
	"context"
	"errors"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/sagernet/sing-box/protocol/naive"
	"github.com/sagernet/sing/common"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

// A backup dialed beside a connection whose proxy is slow to answer.
//
// A connection to a decided destination goes out through one group, and until
// that group's proxy answers the CONNECT nothing else is tried. Three things
// keep the answer from coming, and each held the connection for as long as it
// lasted: a leg to the proxy that has gone dark under a session already open
// (nothing fails, the member is condemned seconds later, and the connections
// already waiting on it waited out the whole settle bound all the same); an
// exit whose own dial to the destination hangs until its connect timeout; and
// a path that is merely having a bad moment. The failover covers none of
// them, because it needs the tunnel to fail first.
//
// So once the answer is overdue by a margin derived from what this group has
// been costing, the next best group is dialed with the same opening, and
// whichever proxy answers first carries the connection. Only an opening that
// may reach the destination twice is hedged: exactly one ClientHello offering
// no early data, the opening a race already sends to every group at once (see
// classifyHello). Anything else waits as before.
//
// The tunnel that lost is not dropped on the spot. It is listened to for what
// it would have said: a refusal cools the group down for the port as it always
// did, a late answer is a reading far worse than the snapshot and joins the
// streak that re-races the destination, and a leg that never comes up
// condemns its member. Without that, a hedge would hide the very failures
// that move a destination off a group, and every later connection would pay
// the wait again.
//
// What it costs is what a race costs: when the hedge fires, the destination
// sees the same ClientHello from a second exit, and if the backup wins, this
// one connection leaves from a different address than the destination's
// other connections. That is the price of not hanging, paid only when the
// group in use is several times slower than it has been.

const (
	// hedgeFactor and hedgeSlack size the wait from the round trip the group
	// is expected to take, and hedgeFloor and hedgeCeiling bound it. Three
	// round trips and the slack leave room for a session that has to be opened
	// first and for one retransmission on the way; the floor keeps a near
	// group from hedging on a scheduler hiccup or a single lost packet, whose
	// retransmission alone takes a fifth of a second; the ceiling is where
	// waiting longer stops telling a slow path from a dead one.
	hedgeFactor  = 3
	hedgeSlack   = 100 * time.Millisecond
	hedgeFloor   = 300 * time.Millisecond
	hedgeCeiling = 2 * time.Second
	// hedgeUnknownRemote stands for a destination leg nothing has measured.
	hedgeUnknownRemote = 200 * time.Millisecond
)

// errHedged ends the wait on a tunnel whose backup answered first.
var errHedged = errors.New("another group answered first")

type hedge struct {
	conn  *replayConn
	timer *time.Timer

	access sync.Mutex
	// over is set when the connection settled without the backup, or closed:
	// whatever the hedge has dialed is nobody's.
	over bool
	// pending is the backup while its proxy has not answered, and backup once
	// it has. cancelDial calls off a dial still in progress.
	pending    *replayConn
	backup     *replayConn
	cancelDial context.CancelFunc
}

// hedgeDelay is how long the proxy may take to answer before a backup is
// dialed, and whether this connection hedges at all.
func (c *replayConn) hedgeDelay() (time.Duration, bool) {
	s := c.smart
	if s.hedgeAfter < 0 || len(s.groups) < 2 {
		return 0, false
	}
	if s.hedgeAfter > 0 {
		return s.hedgeAfter, true
	}
	local, _ := c.member.local()
	remote := hedgeUnknownRemote
	if entry := s.cache.load(c.key); entry != nil {
		if measured, found := entry.remoteFor(c.group.tag); found {
			remote = measured
		}
		if local == 0 {
			local, _ = entry.pathFor(c.group.tag)
		}
	}
	return min(max(hedgeFactor*(local+remote)+hedgeSlack, hedgeFloor), hedgeCeiling), true
}

// armHedge starts the wait, once per connection: it runs from the first settle
// attempt like every other bound here, so a caller polling with short read
// deadlines neither restarts it nor dials a backup per attempt.
func (c *replayConn) armHedge() {
	delay, hedges := c.hedgeDelay()
	if !hedges {
		return
	}
	c.access.Lock()
	defer c.access.Unlock()
	if c.hedge != nil || c.hedged || c.closed || c.settled {
		return
	}
	h := &hedge{conn: c}
	c.hedge, c.hedged = h, true
	h.timer = time.AfterFunc(max(time.Until(c.settleStart.Add(delay)), 0), h.fire)
}

// fire dials the backup, hands it the opening and waits for its proxy.
func (h *hedge) fire() {
	c := h.conn
	c.access.Lock()
	eligible := c.hedge == h && !c.closed && !c.settled && !c.failingOver && !c.overflowed
	var hello []byte
	if eligible {
		n, verdict := classifyHello(c.replay)
		eligible = verdict == helloCarriable && n == len(c.replay)
		hello = slices.Clone(c.replay)
	}
	if eligible {
		// From here a write calls the hedge off; see replayConn.Write. A
		// client that has sent a whole ClientHello is waiting for the answer
		// to it, so in practice there are none.
		c.hedging = true
	}
	exclude := []string{c.group.tag}
	for tag := range c.exclude {
		exclude = append(exclude, tag)
	}
	c.access.Unlock()
	if !eligible {
		return
	}
	slices.Sort(exclude)
	exclude = slices.Compact(exclude)

	ctx, cancel := context.WithCancel(c.smart.ctx)
	defer cancel()
	h.access.Lock()
	if h.over {
		h.access.Unlock()
		return
	}
	h.cancelDial = cancel
	h.access.Unlock()

	backup, err := c.smart.dialAnotherGroup(ctx, c.destination, c.key, c.group.tag, nil, true, exclude...)
	if err != nil {
		return
	}
	h.access.Lock()
	if h.over {
		h.access.Unlock()
		backup.Close()
		return
	}
	h.pending = backup
	h.access.Unlock()

	if _, err = backup.Write(hello); err == nil {
		// The backup settles like any connection: it fails over if its proxy
		// refuses, and hedges in turn if that one is slow as well.
		err = backup.settle()
	}
	h.access.Lock()
	h.pending = nil
	if err != nil || h.over {
		h.access.Unlock()
		backup.Close()
		return
	}
	h.backup = backup
	h.access.Unlock()

	// A settle attempt waiting on the first tunnel is told; with none waiting,
	// the next one finds the backup before it waits at all.
	c.access.Lock()
	if c.hedge == h && c.waiting != nil {
		c.waiting.cancel(errHedged)
	}
	c.access.Unlock()
}

// endHedge calls the hedge off: the first tunnel settled the connection one
// way or the other, or the caller closed it.
func (c *replayConn) endHedge() {
	c.access.Lock()
	h := c.hedge
	c.hedge, c.hedging = nil, false
	c.access.Unlock()
	if h != nil {
		h.stop()
	}
}

func (h *hedge) stop() {
	h.timer.Stop()
	h.access.Lock()
	h.over = true
	pending, backup, cancel := h.pending, h.backup, h.cancelDial
	h.pending, h.backup = nil, nil
	h.access.Unlock()
	if cancel != nil {
		cancel()
	}
	if pending != nil {
		pending.Close()
	}
	if backup != nil {
		backup.Close()
	}
}

// adoptHedge moves the connection onto a backup whose proxy has answered, and
// reports whether there was one. failure is what the first tunnel ended with,
// or nil when it is still unanswered. The settle lock is held.
func (c *replayConn) adoptHedge(failure error) bool {
	c.access.Lock()
	h := c.hedge
	if h == nil || c.closed {
		c.access.Unlock()
		return false
	}
	h.access.Lock()
	backup := h.backup
	if backup != nil {
		h.backup, h.over = nil, true
	}
	h.access.Unlock()
	if backup == nil {
		c.access.Unlock()
		return false
	}
	loser, member, parked := c.Conn, c.member, c.parked > 0
	if !c.readBy.IsZero() {
		_ = backup.SetReadDeadline(c.readBy)
	}
	if !c.writeBy.IsZero() {
		_ = backup.SetWriteDeadline(c.writeBy)
	}
	// Nothing to flush: the backup was given the whole opening, and a write
	// after that would have called the hedge off.
	c.Conn = backup
	c.hedge, c.hedging = nil, false
	c.settled, c.failingOver, c.replay = true, false, nil
	c.access.Unlock()

	s := c.smart
	if _, movedOn := backup.current().(*replayConn); !movedOn {
		// One that failed over in turn was counted where it ended up.
		s.countRequest(c.key, backup.group, backup.member, reasonHedge, N.NetworkTCP)
	}
	if failure != nil {
		// Already reported and closed by the settle that found it.
		s.logger.Info("hedged ", c.destination, " from ", c.group.tag, " to ", backup.group.tag,
			" by=", reasonHedge, ": ", failure)
		return true
	}
	if parked {
		// The caller's write of the opening is still inside the first
		// tunnel, whose stream never came up (a session that was not open
		// when the leg went quiet). It would stay there for as long as the
		// tunnel was listened to, and with it everything the client sends
		// next, on a connection whose server has already answered through
		// the backup. Closing the tunnel returns the write, which finds the
		// connection moved and reports its bytes sent, as the backup was
		// sent them. Nothing is heard from a tunnel closed here, so the hold
		// below runs to its end.
		loser.Close()
	}
	waited := time.Since(c.settleStart)
	s.logger.Info("hedged ", c.destination, " from ", c.group.tag, " to ", backup.group.tag,
		" by=", reasonHedge, ": ", c.group.tag, "/", member.tag, " left the CONNECT unanswered for ",
		waited.Round(time.Millisecond))
	// Unanswered for several times what it has been costing is what a member
	// gone dark looks like from one connection, long before the settle
	// suspicion would ask. The probe decides, at most once per window.
	s.suspectOf(member, "a CONNECT a backup answered first, unanswered for ", waited)
	held := c.settleStart.Add(raceDialTimeout)
	if entry := s.cache.load(c.key); entry != nil {
		entry.holdAfterHedge(c.group.tag, c.destination.Port, member, held)
	}
	if !parked {
		s.hearLoser(loser, c.key, c.destination, c.group, member, c.settleStart)
	}
	return true
}

// hedgeHold is one group passed over on one port after a hedge: until when,
// and for which member.
type hedgeHold struct {
	until time.Time
	by    *smartMember
}

// holdAfterHedge passes a group over on a port while the tunnel a hedge left
// behind is still being listened to.
//
// What made the first connection wait is, as far as anything knows, still
// there for the second: without this every connection to the destination went
// to the same group and paid the same wait before its own backup answered,
// until the member was condemned or the late refusal arrived — four or five
// seconds of a page load's connections, each a third of a second late. The
// hold ends when that tunnel says something, since from then on its answer
// decides (a refusal cools the group, a late answer is a reading), and at the
// end of the listening otherwise. It is soft, as a set-aside for silence is:
// with no other group to offer, the group is offered. And it is narrow: only a
// decided destination's next dial consults it (see withoutHeld), so a refresh
// that runs meanwhile races the group as usual and cannot move the destination
// on the strength of a hold.
func (e *destinationEntry) holdAfterHedge(tag string, port uint16, member *smartMember, until time.Time) {
	e.access.Lock()
	defer e.access.Unlock()
	key := cooldownKey{tag, port}
	if _, held := e.hedged[key]; !held && len(e.hedged) >= cooldownKeysCap {
		now := time.Now()
		for stale, hold := range e.hedged {
			if !now.Before(hold.until) {
				delete(e.hedged, stale)
			}
		}
		if len(e.hedged) >= cooldownKeysCap {
			return
		}
	}
	if e.hedged == nil {
		e.hedged = make(map[cooldownKey]hedgeHold, 1)
	}
	if hold, held := e.hedged[key]; !held || hold.by != member || until.After(hold.until) {
		e.hedged[key] = hedgeHold{until: until, by: member}
	}
}

// releaseHedge ends the hold made for the tunnel listened to until until. A
// later hedge's hold, which runs longer, stays.
func (e *destinationEntry) releaseHedge(tag string, port uint16, until time.Time) {
	e.access.Lock()
	defer e.access.Unlock()
	key := cooldownKey{tag, port}
	if hold, held := e.hedged[key]; held && !hold.until.After(until) {
		delete(e.hedged, key)
	}
}

// heldAfterHedge reports whether a group is being passed over on this port,
// judged for the member the group would use, as a refusal is.
func (e *destinationEntry) heldAfterHedge(tag string, port uint16, member *smartMember, now time.Time) bool {
	e.access.Lock()
	defer e.access.Unlock()
	hold, held := e.hedged[cooldownKey{tag, port}]
	return held && hold.by == member && now.Before(hold.until)
}

// withoutHeld is candidates less the groups held on this port, or candidates
// itself when none is held or nothing else would be left.
func (e *destinationEntry) withoutHeld(candidates []candidate, port uint16, now time.Time) []candidate {
	e.access.Lock()
	defer e.access.Unlock()
	if len(e.hedged) == 0 {
		return candidates
	}
	var kept []candidate
	for _, c := range candidates {
		hold, held := e.hedged[cooldownKey{c.tag, port}]
		if held && !now.Before(hold.until) {
			delete(e.hedged, cooldownKey{c.tag, port})
			held = false
		}
		if !held || hold.by.tag != c.member {
			kept = append(kept, c)
		}
	}
	if len(kept) == 0 {
		return candidates
	}
	return kept
}

// hearLoser waits, off the connection's path, for what the tunnel a hedge left
// behind would have answered, and files it exactly as that connection's own
// settle would have: a refusal against the group and port, a failed leg
// against the member, an answer as a reading of the path. Then it closes it.
//
// Bounded like a race's dial. A deadline running out says nothing, as it never
// does; a member that has gone dark is the suspicion's to find.
func (s *Smart) hearLoser(conn net.Conn, key string, destination M.Socksaddr, group *smartGroup, member *smartMember, since time.Time) {
	measured, isMeasured := common.Cast[naive.MeasuredConn](conn)
	if !isMeasured || s.closed.Load() {
		conn.Close()
		return
	}
	go func() {
		defer conn.Close()
		ctx, cancel := context.WithDeadline(s.ctx, since.Add(raceDialTimeout))
		defer cancel()
		err := s.awaitReadySince(ctx, member, conn, since)
		var measurement naive.ConnMeasurement
		if err == nil {
			measurement, err = measured.Measure(ctx)
		}
		if ctx.Err() != nil {
			return
		}
		// It has spoken, so what it said decides from here.
		if entry := s.cache.load(key); entry != nil {
			entry.releaseHedge(group.tag, destination.Port, since.Add(raceDialTimeout))
		}
		if err != nil {
			s.reportFailure(key, destination, group, member, err)
			return
		}
		s.record(member, measurement)
		if measurement.HasRemote {
			s.observeScore(key, destination, group, member, measurement)
		}
	}()
}
