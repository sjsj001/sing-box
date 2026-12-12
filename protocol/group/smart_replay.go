package group

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing-box/protocol/naive"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/buf"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

// A connection handed to the caller before the proxy has said whether it could
// reach the destination.
//
// Waiting for that answer would cost a round trip on every connection, and it
// is not needed: the payload can go onto the tunnel immediately, and if the
// answer turns out to be no, another group is dialed and the opening write is
// replayed onto it. The caller sees one continuous connection and never learns
// the first attempt happened.

// replayBufferLimit caps how much of the opening write is held for a possible
// replay. A TLS ClientHello or an HTTP request head fits easily; past that the
// connection is committed and the buffer is dropped.
const replayBufferLimit = 64 * 1024

// replayConn defers judgement on a connection until the proxy has answered.
//
// Writes pass through immediately and are copied aside; the first read waits for
// the answer, which it would have done anyway since nothing can come back before
// the destination is connected. If the answer says the tunnel never reached the
// destination, another group is dialed and the copied opening write is replayed
// onto it — the caller sees one continuous connection and never learns that the
// first attempt happened.
//
// It deliberately does not expose Upstream(). Doing so would let common.Cast
// reach past it to the tunnel underneath and copy directly onto that, and the
// decision this type exists to defer would be skipped along with the Read and
// Write that carry it. The cost is that the optimisations reached that way stay
// off for the life of the connection, which for a cronet-backed tunnel is small:
// it is not a file descriptor, so there was no splice to lose.
type replayConn struct {
	net.Conn
	smart       *Smart
	destination M.Socksaddr
	key         string
	group       *smartGroup
	member      *smartMember
	// exclude is every group this connection has been dialed on, or nil for a
	// first dial, which has been dialed on its own group only.
	exclude       map[string]bool
	failoverFrom  string
	failoverCause error

	// Serialize opening writes so a retryable failure can retract its own unwritten suffix.
	writeMu sync.Mutex
	access  sync.Mutex
	settled bool
	replay  []byte
	// overflowed is sticky. Once more has been written than the buffer holds,
	// the buffer is no longer the whole of what was said, and a later write
	// that happens to fit must not make it look replayable again — replaying
	// it would deliver the opening with a hole in it.
	overflowed bool
	// failingOver is set once the tunnel has been condemned and before the
	// replacement is dialed. While it is set the buffer belongs to the settler:
	// a write arriving in that window must join the replay rather than go onto a
	// connection that is already being abandoned, or it is written to the doomed
	// tunnel, reported as sent, and never replayed.
	failingOver bool
	// closed records that the caller is done, so a failover that completes after
	// Close does not install a replacement nothing will ever close.
	closed          bool
	readBy, writeBy time.Time
	waiting         *settleWait

	// A caller's read timeout is retryable. Only a transport verdict is final.
	settleMu   sync.Mutex
	settleDone atomic.Bool
	settleErr  error
	// settleStart is when the first settle attempt began, and suspicionSpent
	// that its suspicion timer has fired. Both are owned by settleMu. The
	// settle bound, the suspicion and the leg budget all run from settleStart,
	// so a caller that retries after short read deadlines cannot restart them.
	settleStart    time.Time
	suspicionSpent bool
	// silence watches for the first byte once the tunnel has settled, when
	// the opening was a lone ClientHello. See armSilence.
	silence atomic.Pointer[silenceWatch]
	// hedge is the backup dialed beside this connection while its proxy has
	// not answered, and hedged that one was ever armed: a connection hedges
	// once. hedging is set from the moment the backup is given the opening,
	// and a write arriving after that calls the hedge off, since the two
	// tunnels would no longer have been sent the same thing. All three are
	// guarded by access. See smart_hedge.go.
	hedge   *hedge
	hedged  bool
	hedging bool
	// rescue is the backup dialed for a handshake the destination has left
	// unanswered through this tunnel, while it is out. Guarded by access.
	// See smart_rescue.go.
	rescue *rescue
	// backup marks the tunnel a rescue dialed, which is not rescued in turn.
	// Set before the connection is used.
	backup bool
	// parked counts the writes that are inside the tunnel's Write before the
	// proxy has answered, where a tunnel whose stream is not up yet holds
	// them. Guarded by access. See adoptHedge.
	parked int
	// behind is set while the tunnel had more waiting than the last read
	// took: that read was handed a full buffer without waiting for it. What
	// a read returns then may have arrived long before, and says nothing
	// about the member now. A client slower than the leg to the proxy leaves
	// megabytes waiting on this side (the session window is 128 MB), and
	// reading that backlog out after the leg had gone dark stamped the
	// member as delivering for as long as it lasted: every confirming probe
	// was excused as congestion, and a dead member stayed in service.
	// Measured on a loopback chain with one such download
	// (test/e2e_chain_test.go, S12): condemned after 20.7 s and 39.4 s in
	// two runs and not within 50 s in a third, where a member with no such
	// download took 4.5 s.
	//
	// Both halves are needed. Full alone is what a reader that keeps up
	// sees on a busy path as well: the transport holds a read that is out
	// until the buffer is full or a millisecond passes with nothing more,
	// and reads 64 KiB ahead for a caller with a smaller one. There the
	// read that fetched it waited, and the ones after it are handed its
	// rest at once. Measured over the same chain, per second of a backlog
	// being read out: some seventy reads, every one full and at once, none
	// short and none that waited. See Read, and readWaited.
	behind atomic.Bool
	// readAt is when the last read that returned anything did, in
	// nanoseconds: the earliest that what the next one returns can have
	// arrived, when this one emptied the tunnel. See Read.
	readAt atomic.Int64
	// waitingSince is when the read now out on the tunnel began, in
	// nanoseconds, and zero while none is: the caller is then busy with
	// what the last one returned, writing it to a client slower than the
	// tunnel, and a connection still handing its client data is not one a
	// condemnation ends. See endQuiet.
	waitingSince atomic.Int64
	// writingSince is when the write now out on the tunnel began, in
	// nanoseconds, and zero while none is. pushedAt is when a write last
	// returned that the tunnel had made wait for room. See Write and
	// endQuiet.
	writingSince atomic.Int64
	pushedAt     atomic.Int64
	// unanswered counts what was written into the tunnel since a read last
	// returned anything. See bulkUnanswered.
	unanswered atomic.Int64
	// carried is set while the member holds this connection among the ones
	// it carries. Guarded by access. See carry.
	carried bool
	// ended is set when the member's condemnation closed the tunnel under
	// the caller. See endQuiet.
	ended atomic.Bool
	// saidMore is set by the first write after the proxy's answer: the
	// tunnel has been sent more than the opening a rescue's backup is sent,
	// so the connection can no longer be moved onto one. Set before the
	// write reads which tunnel to use, and read by adopt under access, so a
	// write either lands on the backup after the move or forbids it.
	saidMore atomic.Bool
}

// bufferReplay copies p aside for a possible replay. The lock must be held.
func (c *replayConn) bufferReplay(p []byte) {
	if c.overflowed || len(c.replay)+len(p) > replayBufferLimit {
		// Too much has been said to repeat it; the connection is committed.
		c.overflowed, c.replay = true, nil
		return
	}
	c.replay = append(c.replay, p...)
}

func (c *replayConn) Write(p []byte) (int, error) {
	if c.settleDone.Load() {
		if len(p) > 0 && !c.saidMore.Load() {
			c.saidMore.Store(true)
		}
		conn := c.current()
		if len(p) == 0 {
			return conn.Write(p)
		}
		switch conn.(type) {
		case *replayConn, *rescuedConn:
			// Moved: the tunnel written to is another member's, and its
			// own Write says so.
			return conn.Write(p)
		}
		c.smart.expect(c.member)
		began := time.Now().UnixNano()
		c.writingSince.Store(began)
		n, err := conn.Write(p)
		c.writingSince.Store(0)
		if n > 0 {
			// A write the tunnel took at once says nothing: it has room,
			// which a leg gone dark has too until its buffers are full. One
			// it made wait and then took was given the room by what went
			// before it leaving, and that is the leg at work. See
			// writeWaited.
			now := time.Now().UnixNano()
			if now-began >= int64(writeWaited) {
				c.pushedAt.Store(now)
				c.member.noteTaken(now)
			}
			// Taken at once or not, that much said with nothing heard back
			// may be sitting in a queue ahead of the member's probes.
			if c.unanswered.Add(int64(n)) >= bulkUnanswered {
				c.member.noteQueued(now)
			}
		}
		return n, err
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	c.access.Lock()
	settled, failingOver := c.settled, c.failingOver
	if !settled {
		c.bufferReplay(p)
	} else if len(p) > 0 {
		c.saidMore.Store(true)
	}
	var calledOff *hedge
	if c.hedging && !settled && len(p) > 0 {
		// The backup was sent a ClientHello and nothing else. More is being
		// said now, so the first tunnel is the only one that can carry it.
		calledOff, c.hedge, c.hedging = c.hedge, nil, false
	}
	conn := c.Conn
	counted := !settled && !failingOver
	if counted {
		c.parked++
	}
	c.access.Unlock()
	if calledOff != nil {
		calledOff.stop()
	}

	if failingOver {
		// The settler owns the buffer and will flush it onto the replacement, so
		// this write has already been delivered by joining it. Waiting for the
		// settle keeps the caller's ordering honest: it must not be told the
		// bytes are gone before they are.
		if err := c.settle(); err != nil {
			return 0, err
		}
		return len(p), nil
	}

	written, err := conn.Write(p)
	if counted {
		// Out of the tunnel, whatever it returned: what follows may wait on
		// the settle, and is not a write a tunnel is holding.
		c.access.Lock()
		c.parked--
		c.access.Unlock()
	}
	if written < len(p) && err == nil {
		err = io.ErrShortWrite
	}
	if err == nil || settled {
		return written, err
	}
	if errors.Is(err, os.ErrDeadlineExceeded) {
		c.access.Lock()
		if !c.failingOver && !c.settled {
			c.retractUnwritten(len(p) - written)
			c.access.Unlock()
			return written, err
		}
		c.access.Unlock()
	}
	// The write is usually the first thing to notice a proxy that has gone away,
	// and it runs concurrently with the read that would otherwise settle the
	// connection. Left alone it reports the error upwards and the whole thing is
	// torn down before the failover can happen, so it settles here as well. The
	// payload is already in the replay buffer, so settling *is* the retry.
	c.settleMu.Lock()
	defer c.settleMu.Unlock()
	if settleErr := c.settleLocked(); settleErr != nil {
		if settleErr == errSettleReadDeadline {
			c.access.Lock()
			c.retractUnwritten(len(p) - written)
			c.access.Unlock()
		}
		return written, err
	}
	c.access.Lock()
	replaced := c.Conn != conn
	c.access.Unlock()
	if !replaced {
		return written, err
	}
	return len(p), nil
}

// Both access and writeMu are held. Close and overflow discard the whole buffer.
func (c *replayConn) retractUnwritten(n int) {
	if !c.closed && !c.overflowed {
		c.replay = c.replay[:len(c.replay)-n]
	}
}

func (c *replayConn) Read(p []byte) (int, error) {
	if err := c.settle(); err != nil {
		return 0, err
	}
	for {
		c.access.Lock()
		conn := c.Conn
		c.access.Unlock()
		began := time.Now().UnixNano()
		c.waitingSince.Store(began)
		n, err := conn.Read(p)
		c.waitingSince.Store(0)
		watch := c.silence.Load()
		if watch == rescuedWatch {
			// A rescue moved the connection while a read was out, or just
			// before this one; see silenceWatch.rescue. Whatever a read of
			// the tunnel left behind returned — the error of its closing, or
			// bytes that lost to the rescue by a moment — is not part of the
			// stream the caller is on now.
			if conn != c.current() {
				continue
			}
			c.silence.CompareAndSwap(rescuedWatch, nil)
			watch = nil
		}
		if n > 0 {
			// Payload arriving is the one thing a congested member and a dead
			// one do not share; see Smart.congested. Arriving: a read that
			// follows one which filled its buffer is still taking what was
			// already waiting; see behind. After a failover the tunnel read
			// is the replacement, itself a replayConn, which stamps the
			// member it was dialed through — stamping c.member here as well
			// would credit the member this connection just left.
			returned := time.Now().UnixNano()
			waited := returned-began >= int64(readWaited)
			caughtUp := !c.behind.Load()
			if behind := n == len(p) && !waited; behind == caughtUp {
				c.behind.Store(behind)
			}
			// A read that waited for what it returns has it as it arrives.
			// One that came back at once found it there: arrived at some
			// point since the read before, when that one left nothing
			// waiting, which for a caller slow to come back (its client is
			// the slow one) can be seconds ago; and before that, for all
			// this read can tell, when it did not.
			arrived := returned
			if !waited {
				if arrived = c.readAt.Load(); arrived == 0 {
					arrived = began
				}
			}
			c.readAt.Store(returned)
			if c.unanswered.Load() != 0 {
				c.unanswered.Store(0)
			}
			switch conn.(type) {
			case *replayConn, *rescuedConn:
			default:
				if waited || caughtUp {
					c.member.noteDeliveredAt(arrived)
				}
			}
			if watch != nil {
				// The swap is what decides between this answer and a rescue
				// landing at the same moment: whichever takes the watch has
				// the connection.
				if c.silence.CompareAndSwap(watch, nil) {
					watch.answered()
				} else if c.silence.Load() == rescuedWatch {
					continue
				}
			}
		} else if err != nil && c.ended.Load() {
			// Closed under the caller because its member was condemned;
			// see endQuiet. Not this end giving the connection up, which
			// is what the tunnel's own error says.
			err = fmt.Errorf("%w: %w", naive.ErrNextHopUnreachable, errMemberGone)
		} else if err != nil && watch != nil && !errors.Is(err, os.ErrDeadlineExceeded) {
			// A deadline is the caller's, and leaves the tunnel as it was.
			// Anything else ended it with the handshake unanswered, and
			// whether that is the destination's doing is the watch's to judge.
			if c.silence.CompareAndSwap(watch, nil) {
				watch.cut(err)
			} else if c.silence.Load() == rescuedWatch {
				continue
			}
		}
		return n, err
	}
}

// dropWatch takes the silence watch off a connection the caller has given up,
// leaving a rescue's mark for the read that has yet to see it.
func (c *replayConn) dropWatch() {
	if watch := c.silence.Load(); watch != nil && watch != rescuedWatch && c.silence.CompareAndSwap(watch, nil) {
		watch.abandon()
	}
}

// readWaited is how long a read takes at least when what it returns was not
// there as it began: the transport holds a read that is out for a millisecond
// after the first byte arrives, to return more than a packet of it. One
// served from what was waiting comes back in a tenth of that.
const readWaited = time.Millisecond

// writeWaited is how long a write is out before it counts as one the tunnel
// made wait for room.
//
// The transport stages what it is given and hands it on 64 KiB at a time,
// and a write waits when that much is already out and not yet taken (or for
// a write of its own that large, or for another writer on the connection).
// On a leg slow enough for what is queued on it to hold a probe up for its
// budget, that takes tens of milliseconds and more; on one that keeps up,
// well under one. The limit sits between, above what a busy process alone
// adds to a write.
const writeWaited = 10 * time.Millisecond

// bulkUnanswered is how much a connection writes with nothing heard back
// before it counts as an upload whose queue a probe may wait behind (see
// smartMember.queuedAt): what the transport stages at a time. A client
// saying something now and then, and a request with its answer, stay below
// it.
const bulkUnanswered = 64 << 10

// backlogged reports whether the tunnel holds more than the caller has taken:
// its last read was handed a full buffer at once, and no read of its is out
// waiting now, which is what a caller that has caught up does.
func (c *replayConn) backlogged(now int64) bool {
	if !c.behind.Load() {
		return false
	}
	since := c.waitingSince.Load()
	return since == 0 || now-since < int64(readWaited)
}

// idleReadBuffer is the pool tier a download waits on while its tunnel is
// quiet. The copy loop otherwise takes its full buffer, 32 KiB for a snell
// client, before it blocks in Read, and a cronet tunnel is no file descriptor
// it could wait on without one: every idle connection held that buffer for as
// long as it stayed idle. 16 KiB still takes a 16383-byte snell record in one
// read; at 4 KiB the core spent 14% more CPU on mid-sized responses (B25).
const idleReadBuffer = 16 * 1024

// CreateReadWaiter lets the copy loop wait on a small buffer. Reads still go
// through Read, so settling and the delivery stamp are unchanged.
func (c *replayConn) CreateReadWaiter() (N.ReadWaiter, bool) {
	return &replayReadWaiter{conn: c}, true
}

type replayReadWaiter struct {
	conn    io.Reader
	options N.ReadWaitOptions
	// full records that the last read filled its buffer: a burst is under way,
	// and the next read takes the full size again.
	full bool
}

func (w *replayReadWaiter) InitializeReadWaiter(options N.ReadWaitOptions) (needCopy bool) {
	w.options = options
	return false
}

func (w *replayReadWaiter) WaitReadBuffer() (*buf.Buffer, error) {
	for {
		var buffer *buf.Buffer
		if w.full {
			buffer = w.options.NewBuffer()
		} else {
			buffer = w.options.NewBufferSize(max(idleReadBuffer-w.options.FrontHeadroom-w.options.RearHeadroom, 1024))
		}
		free := buffer.FreeBytes()
		n, err := w.conn.Read(free)
		w.full = n == len(free)
		if n > 0 && (err == nil || errors.Is(err, io.EOF)) {
			buffer.Truncate(n)
			w.options.PostReturn(buffer)
			return buffer, nil
		}
		buffer.Release()
		if err != nil {
			return nil, err
		}
	}
}

// settle waits for the proxy's answer and, if it refused, moves the connection
// to another group. Concurrent callers all wait for the first one's outcome.
func (c *replayConn) settle() error {
	if c.settleDone.Load() {
		return c.settleErr
	}
	c.settleMu.Lock()
	defer c.settleMu.Unlock()
	return c.settleLocked()
}

func (c *replayConn) settleLocked() error {
	if !c.settleDone.Load() {
		err := c.doSettle()
		if err == errSettleReadDeadline {
			return err
		}
		c.settleErr = err
		c.settleDone.Store(true)
		// Whatever a hedge still has in hand is nobody's now.
		c.endHedge()
	}
	return c.settleErr
}

func (c *replayConn) doSettle() error {
	c.access.Lock()
	if c.settled {
		c.access.Unlock()
		return nil
	}
	conn, member := c.Conn, c.member
	c.access.Unlock()

	measured, isMeasured := common.Cast[naive.MeasuredConn](conn)
	if !isMeasured {
		c.logFailover()
		c.finish()
		c.carry()
		return nil
	}

	// Bounded by the caller's read deadline when it set one, and by
	// settleTimeout from the first attempt when it did not. A read deadline
	// before that bound ends only this attempt, and a later Read resumes the
	// wait; one at or past it ends the wait for good, as the bound does. Without
	// a bound the wait runs on the outbound's lifetime context, which makes
	// SetReadDeadline silently do nothing on the first read of every connection
	// — and leaves a proxy that accepts the stream but never answers the CONNECT
	// holding that read open forever.
	if c.settleStart.IsZero() {
		c.settleStart = time.Now()
	}
	// A backup that answered between two attempts of a caller polling with
	// short read deadlines is taken before waiting again.
	c.armHedge()
	if c.adoptHedge(nil) {
		return nil
	}
	ctx, cancel := c.settleContext()
	defer cancel()
	// The wait for the answer has a context of its own, which a condemnation
	// of the member ends; see smartMember.endWaits. It is registered for the
	// wait and no longer: the failover below dials on ctx, and reporting this
	// tunnel's failure can itself condemn the member.
	waitCtx, endWait := context.WithCancelCause(ctx)
	defer endWait(nil)
	waiting := member.addWait(endWait)
	if !member.healthy.Load() && member.downAt.Load() > c.settleStart.UnixNano() && c.smart.elsewhere(member) {
		// Condemned between two attempts of a caller polling with short read
		// deadlines, when no wait was registered to be ended.
		endWait(errMemberCondemned)
	}

	// A proxy that has silently stopped answering leaves this wait to run
	// into the settle timeout, and every new connection to the member does the
	// same until something checks it. The connection's own wait is left
	// exactly as it is — a slow destination is still a working one — and the
	// member is checked beside it; see Smart.suspect.
	var suspicion *time.Timer
	if !c.suspicionSpent {
		suspectAt := c.settleStart.Add(cmp.Or(c.smart.suspectAfter, settleSuspicion))
		if delay := time.Until(suspectAt); delay > 0 {
			suspicion = time.AfterFunc(delay, func() { c.smart.suspect(member) })
		} else {
			// A response may have arrived between reads. Inspect the published
			// headers before spending the overdue probe.
			ack, ok := common.Cast[interface{ ConnectAnswered() bool }](conn)
			if !ok || !ack.ConnectAnswered() {
				c.smart.suspect(member)
			}
			c.suspicionSpent = true
		}
	}
	err := c.smart.awaitReadySince(waitCtx, member, conn, c.settleStart)
	var measurement naive.ConnMeasurement
	if err == nil {
		measurement, err = measured.Measure(waitCtx)
	}
	member.removeWait(waiting)
	if suspicion != nil && !suspicion.Stop() {
		c.suspicionSpent = true
	}
	cause := context.Cause(waitCtx)
	if err != nil && cause == errMemberCondemned {
		// The answer and the verdict can arrive together, and which of the
		// two the wait reports is then chance. A proxy that has answered is
		// read for what it said.
		if ack, ok := common.Cast[interface{ ConnectAnswered() bool }](conn); ok && ack.ConnectAnswered() {
			cause = nil
			if err = c.smart.awaitReadySince(ctx, member, conn, c.settleStart); err == nil {
				measurement, err = measured.Measure(ctx)
			}
			if err != nil {
				cause = context.Cause(ctx)
			}
		}
	}
	if errors.Is(err, context.Canceled) || cause == errMemberCondemned {
		switch cause {
		case errHedged:
			if c.adoptHedge(nil) {
				return nil
			}
			// Called off by a write between its answer and here. The wait on
			// the first tunnel resumes, on the bounds it had.
			cancel()
			return c.doSettle()
		case errSettleReadDeadline:
			// Waiting for an answer consumes no stream data. Keep the same
			// tunnel and replay buffer for a read after the deadline is reset.
			return errSettleReadDeadline
		case context.DeadlineExceeded:
			err = fmt.Errorf("%w: %w", naive.ErrNextHopUnreachable, context.DeadlineExceeded)
		case errMemberCondemned:
			// A verdict on the member, not the caller losing interest: the
			// tunnel is judged below as one that failed.
			err = fmt.Errorf("%w: %w", naive.ErrNextHopUnreachable, errMemberCondemned)
		}
	}
	if err == nil {
		c.smart.record(member, measurement)
		c.logFailover()
		if measurement.HasRemote {
			c.smart.observeScore(c.key, c.destination, c.group, member, measurement)
		}
		// After record, so that this connection's own answer is not what
		// later shows the member working; see silenceWatch.armedAt.
		c.armSilence(measurement)
		c.finish()
		c.carry()
		return nil
	}

	if !errors.Is(err, errMemberCondemned) {
		// That one is the report's own outcome, and has nothing to add to it.
		c.smart.reportFailure(c.key, c.destination, c.group, member, err)
	}

	// A failed settle is remembered, so no caller will ever use this tunnel
	// again — and closing it right here, before anything acts on the failure,
	// is load-bearing twice over. It pins the tunnel's testimony: after Close
	// no write can reach the stream, so what CarriedPayload answers below is
	// what it will ever answer. And on a relay it pins the tunnel before the
	// failure is reported upstream through RemoteAck: a write still blocked on
	// the establishment gate must not be able to slip onto the wire after the
	// hop downstream has already acted on the report.
	conn.Close()

	// A backup whose proxy has already answered holds the same ClientHello
	// this tunnel was given, and is the failover.
	if c.adoptHedge(err) {
		return nil
	}
	c.endHedge()

	c.access.Lock()
	replayable := !c.overflowed && !c.closed
	// A ClientHello with no early data asks for nothing but a handshake and
	// may reach the destination twice (see classifyHello), so it needs no
	// proof that it went nowhere. Judged on the buffer as the closed tunnel
	// left it: a write joining it later failed on that tunnel.
	n, verdict := classifyHello(c.replay)
	onlyHello := verdict == helloCarriable && n == len(c.replay)
	c.access.Unlock()
	replayable = replayable && definiteFailure(err) && (onlyHello || provenUndelivered(err, conn))

	c.access.Lock()
	if c.closed {
		replayable = false
	}
	if replayable {
		// From here the tunnel is condemned: writes stop going onto it and start
		// joining the buffer the flush below owns.
		c.failingOver = true
	}
	c.access.Unlock()
	if !replayable {
		c.finish()
		return err
	}

	var exclude []string
	for tag := range c.exclude {
		exclude = append(exclude, tag)
	}
	if c.exclude == nil {
		exclude = []string{c.group.tag}
	}
	slices.Sort(exclude)
	replacement, dialErr := c.smart.replayOnAnotherGroup(ctx, c.destination, c.key, c.group.tag, err, exclude...)
	if dialErr != nil {
		c.finish()
		// Every replacement refused too. The error is the last group's, and
		// without the list it reads as that group alone having failed.
		return E.Cause(err, "tried ", strings.Join(exclude, ","))
	}

	// The buffer is taken under the same lock that installs the replacement,
	// and only now — taking it before the dial would drop every write that
	// arrived while it was in progress, having already reported them as sent.
	c.access.Lock()
	if c.closed || c.overflowed {
		// Either the caller gave up while the replacement was being dialed, or
		// the writes that arrived in that window pushed the buffer past what can
		// be repeated. Nothing may be handed back a connection it cannot use.
		c.settled, c.failingOver, c.replay = true, false, nil
		c.access.Unlock()
		replacement.Close()
		return err
	}
	if !c.readBy.IsZero() {
		_ = replacement.SetReadDeadline(c.readBy)
	}
	if !c.writeBy.IsZero() {
		_ = replacement.SetWriteDeadline(c.writeBy)
	}
	// Installed before the flush, and the flush runs unlocked. A write onto a
	// leg that is still coming up takes as long as the leg does, and with the
	// lock held through it Close, the deadlines and every write waited too —
	// for minutes when the replacement could not connect either. Installed
	// first, Close reaches the replacement and the stuck write returns.
	// failingOver stays set, so writes arriving meanwhile still join the
	// buffer, and the loop sends them after what is already on its way.
	c.Conn = replacement
	for len(c.replay) > 0 {
		buffered := c.replay
		c.replay = nil
		c.access.Unlock()
		_, writeErr := replacement.Write(buffered)
		c.access.Lock()
		if writeErr != nil || c.closed || c.overflowed {
			c.settled, c.failingOver, c.replay = true, false, nil
			c.access.Unlock()
			replacement.Close()
			return err
		}
	}
	c.settled, c.failingOver = true, false
	c.access.Unlock()
	// The condemned tunnel was closed before it was judged, above.
	return nil
}

func (c *replayConn) logFailover() {
	if c.failoverFrom != "" {
		c.smart.logger.Info("failed over ", c.destination, " from ", c.failoverFrom, " to ", c.group.tag,
			" by=", reasonFailover, ": ", c.failoverCause)
	}
}

// finish marks the connection settled without a swap.
func (c *replayConn) finish() {
	c.access.Lock()
	c.settled, c.failingOver, c.replay = true, false, nil
	c.access.Unlock()
}

// carry hands the connection to its member as one it is carrying, now that
// its proxy has answered, until it is closed or moved to another tunnel.
func (c *replayConn) carry() {
	if c.member == nil {
		return
	}
	c.access.Lock()
	defer c.access.Unlock()
	if c.closed || c.carried {
		return
	}
	switch c.Conn.(type) {
	case *replayConn, *rescuedConn:
		// Moved before it was answered: the tunnel it is on is another
		// member's, and that connection is the one its member carries.
		return
	}
	c.carried = true
	c.member.addTunnel(c)
}

// drop takes the connection back from its member. The lock must be held.
func (c *replayConn) drop() {
	if c.carried {
		c.carried = false
		c.member.removeTunnel(c)
	}
}

// endQuiet closes the tunnel under a connection whose read has been waiting
// on it since before, and reports whether it did. The connection itself is
// left to its caller, whose read returns the member's condemnation.
//
// A read waiting is what quiet means here, not how long ago one returned: a
// caller writing what it read to a client slower than the tunnel comes back
// for more every second or two, finds megabytes waiting, and is neither quiet
// nor, when the member turns out to be working after all, a connection that
// had to end.
//
// Nor is an upload: a connection with a write out on the tunnel for less than
// settleTimeout, or one the tunnel made wait for room within that and has not
// answered since.
// It hears nothing for as long as it lasts and then until what it wrote has
// arrived, and all that time it keeps the member's probes waiting behind
// it. Smart.congested excuses the member for that when it can tell; when it
// cannot, a member taken out of service for a while costs little, and an
// upload ended with its last megabytes on the way costs all of it. A client
// only saying something now and then is not spared by this: the tunnel takes
// that at once, dark or not. An upload into a tunnel that has gone dark is,
// until its write has been out for as long as anything is waited for here,
// or the transport gives the session up first.
//
// One whose handshake is being watched is left to the watch: its opening is a
// ClientHello another group can be sent, which is better than an error. See
// smart_rescue.go.
func (c *replayConn) endQuiet(now int64) bool {
	if since := c.waitingSince.Load(); since == 0 || since > now-int64(congestionGrace) || c.silence.Load() != nil {
		return false
	}
	patient := now - int64(settleTimeout)
	if c.writingSince.Load() > patient || c.pushedAt.Load() > max(patient, c.readAt.Load()) {
		return false
	}
	c.access.Lock()
	conn, carried := c.Conn, c.carried
	c.access.Unlock()
	if !carried {
		return false
	}
	switch conn.(type) {
	case *replayConn, *rescuedConn:
		return false
	}
	c.ended.Store(true)
	conn.Close()
	return true
}

// settleTimeout bounds settling when the caller set no deadline of its own. It
// is generous because what is being waited for is the proxy dialing the
// destination, and a distant destination is slow rather than broken — the point
// is only that the wait ends.
const settleTimeout = 30 * time.Second

var errSettleReadDeadline = fmt.Errorf("waiting for CONNECT: %w", os.ErrDeadlineExceeded)

type settleWait struct {
	fallback time.Time
	cancel   context.CancelCauseFunc
	timer    *time.Timer
}

func (c *replayConn) settleContext() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancelCause(c.smart.ctx)
	wait := &settleWait{fallback: c.settleStart.Add(settleTimeout), cancel: cancel}
	c.access.Lock()
	c.waiting = wait
	if c.closed {
		cancel(context.Canceled)
	} else {
		c.updateSettleDeadlineLocked()
	}
	c.access.Unlock()
	return ctx, func() {
		c.access.Lock()
		c.waiting = nil
		if wait.timer != nil {
			wait.timer.Stop()
		}
		c.access.Unlock()
		cancel(context.Canceled)
	}
}

func (c *replayConn) updateSettleDeadlineLocked() {
	wait := c.waiting
	if wait == nil {
		return
	}
	if wait.timer != nil {
		wait.timer.Stop()
	}
	// A read deadline governs the wait, but only one before the fallback leaves
	// it retryable. One at or past it ends the wait for good: a caller polling
	// with short deadlines is bounded by the fallback plus one interval, and one
	// that asked for longer than the fallback still gets the whole of it.
	readBy := c.readBy
	deadline, cause := wait.fallback, error(context.DeadlineExceeded)
	if !readBy.IsZero() {
		deadline = readBy
		if readBy.Before(wait.fallback) {
			cause = errSettleReadDeadline
		}
	}
	delay := time.Until(deadline)
	if delay <= 0 {
		wait.cancel(cause)
		return
	}
	wait.timer = time.AfterFunc(delay, func() {
		c.access.Lock()
		defer c.access.Unlock()
		// Stop cannot recall a callback already waiting for this lock.
		if c.waiting == wait && c.readBy.Equal(readBy) {
			wait.cancel(cause)
		}
	})
}

func (c *replayConn) SetDeadline(t time.Time) error {
	c.access.Lock()
	defer c.access.Unlock()
	c.readBy, c.writeBy = t, t
	c.updateSettleDeadlineLocked()
	return c.Conn.SetDeadline(t)
}

func (c *replayConn) SetReadDeadline(t time.Time) error {
	c.access.Lock()
	defer c.access.Unlock()
	c.readBy = t
	c.updateSettleDeadlineLocked()
	return c.Conn.SetReadDeadline(t)
}

func (c *replayConn) SetWriteDeadline(t time.Time) error {
	c.access.Lock()
	defer c.access.Unlock()
	c.writeBy = t
	return c.Conn.SetWriteDeadline(t)
}

// The remaining net.Conn methods are intercepted only to read the tunnel under
// the lock. Left to promotion they read the embedded field directly, and that
// read races the swap a failover performs — an interface value is two words,
// and a torn one is not a stale answer but a crash.
func (c *replayConn) current() net.Conn {
	c.access.Lock()
	defer c.access.Unlock()
	return c.Conn
}

func (c *replayConn) LocalAddr() net.Addr  { return c.current().LocalAddr() }
func (c *replayConn) RemoteAddr() net.Addr { return c.current().RemoteAddr() }

// CloseWrite half-closes the tunnel the caller ends up holding, which only
// settling decides. Before it, the end of the request could land on a tunnel
// about to be condemned, and a failover would replay the opening onto a
// replacement whose request stream never ends. Waiting also orders it after
// writes still joining the replay. A tunnel that cannot half-close reports an
// error, which the copy loop answers by closing it outright.
func (c *replayConn) CloseWrite() error {
	if err := c.settle(); err != nil {
		return err
	}
	// The caller has finished sending without waiting for an answer, which
	// is a client giving the connection up as surely as closing it, whether
	// or not the tunnel can pass the half-close on. A destination closing in
	// turn is then the ordinary reply to that, and would otherwise read as
	// one that ended the connection on a ClientHello.
	c.dropWatch()
	closer, isCloser := c.current().(N.WriteCloser)
	if !isCloser {
		return errors.ErrUnsupported
	}
	return closer.CloseWrite()
}

// RemoteAck reports what the proxy answered, for a relay whose outbound is this
// smart group: without it the relay cannot pass the innermost connect time
// through, its own ack never carries one, and the next smart client inward
// drops every group behind this relay as unrankable — on exactly the chained
// topology the measurements exist for. Settling first is what makes the answer
// exist; when settling failed over, the answer is the replacement tunnel's,
// which is the tunnel the caller is now holding.
func (c *replayConn) RemoteAck(ctx context.Context) (naive.ConnectAck, bool, error) {
	if err := c.settle(); err != nil {
		return naive.ConnectAck{}, false, err
	}
	reporter, isReporter := common.Cast[naive.RemoteDialReporter](c.current())
	if !isReporter {
		return naive.ConnectAck{}, false, nil
	}
	return reporter.RemoteAck(ctx)
}

// definiteFailure reports whether a failure's class claims the destination
// received nothing. The claim alone is not proof — see provenUndelivered,
// which a replay additionally requires. Anything less certain than both risks
// a request arriving twice, which is a worse outcome than a connection the
// caller retries itself.
//
// A deadline expiring is exactly that less-certain case, and it arrives here
// wearing the ErrNextHopUnreachable wrap: awaitReady and the handshake
// classifier put it on every failure, including a settle bounded by the
// caller's own read deadline running out while a slow destination was still
// being dialed. The proxy may deliver the payload moments later, so replaying
// it risks the double arrival this predicate exists to rule out — and the
// failover would be dialed with a context that has already expired anyway. The
// one deadline exempt from this is errLegTimedOut, the derived bound on
// establishing the leg to the proxy: it is this outbound's own verdict rather
// than the caller losing interest.
func definiteFailure(err error) bool {
	if !errors.Is(err, errLegTimedOut) &&
		(errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		return false
	}
	return errors.Is(err, naive.ErrDestinationUnreachable) ||
		errors.Is(err, naive.ErrNextHopUnreachable)
}

// provenUndelivered reports whether the failure proves the destination
// received nothing, which is what makes replaying the opening write safe.
//
// The proof cannot come from the error's name alone. The tunnel carries the
// opening write as early data — it goes onto the stream as soon as the leg to
// the proxy is up, before the proxy has answered the CONNECT — and
// ErrNextHopUnreachable is the classifier's catch-all: it covers a stream
// that never came up and equally one that came up, carried that write, and
// then broke before the answer arrived. In the second case the proxy may
// already have forwarded the payload, and only the tunnel itself knows which
// case happened. It must be closed before it is asked: its answer is final
// once Close has returned, so no write still blocked on the establishment
// gate can slip onto the wire afterwards and invalidate it.
//
// The one wrap that is proof by itself is ErrDestinationUnreachable: the
// proxy answered that it could not reach the destination, so anything it was
// holding died there. Across a chain that status propagates from the hop that
// failed, so it stays proof on a relay too — but only because every hop is
// fail-closed about producing it: a 502 comes from an explicit
// destination-unreachable classification and never from a default branch (see
// statusForError and settleFromNextHop on the inbound side). A hop that
// answered 502 for an error it merely failed to classify would be handing out
// replay licences for payload still sitting on one of its own legs.
func provenUndelivered(err error, conn net.Conn) bool {
	if errors.Is(err, naive.ErrDestinationUnreachable) || errors.Is(err, naive.ErrStreamRefused) {
		return true
	}
	if carrier, isCarrier := common.Cast[naive.PayloadCarrier](conn); isCarrier {
		return !carrier.CarriedPayload()
	}
	// A tunnel that cannot testify. The one failure still provably before any
	// payload is the derived establishment bound: writes gate on the leg
	// coming up, and it never did. That reasoning is only as good as the
	// gating — a future MeasuredConn whose writes buffer locally instead of
	// gating on establishment must implement PayloadCarrier or lose replay,
	// not fall through to here.
	return errors.Is(err, errLegTimedOut)
}

func (c *replayConn) Close() error {
	c.access.Lock()
	conn := c.Conn
	// closed is what a failover still in flight checks before installing its
	// replacement. Without it, closing during a settle closes the tunnel being
	// abandoned and leaves the one dialed to replace it open with no owner.
	c.closed, c.settled, c.replay = true, true, nil
	c.drop()
	if c.waiting != nil {
		c.waiting.cancel(context.Canceled)
	}
	hedge := c.hedge
	c.hedge, c.hedging = nil, false
	rescue := c.rescue
	c.rescue = nil
	c.access.Unlock()
	if hedge != nil {
		hedge.stop()
	}
	if rescue != nil {
		rescue.stop()
	}
	c.dropWatch()
	return conn.Close()
}
