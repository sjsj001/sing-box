package group

// The state a group and a member carry between decisions: which member a group
// is using, what each member's path has been measured at, and how much each has
// carried. The decision core in smart_decision.go turns these into a choice;
// nothing here talks to the network.

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/interrupt"
	"github.com/sagernet/sing-box/protocol/naive"
	"github.com/sagernet/sing/common"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

type smartGroup struct {
	tag           string
	bonus         time.Duration
	selectFastest bool
	members       []*smartMember
	selected      atomic.Pointer[smartMember]
	// guessed is the member last picked with nothing measured, which
	// "fastest" does not hold in place for having been picked. A member rather
	// than a flag, so it cannot come apart from selected under concurrent
	// callers: whatever ends up selected, it is held unless it is this one.
	// See current.
	guessed atomic.Pointer[smartMember]
	// onMemberChange is how a member swap reaches the audit trail. It is a
	// callback rather than a back-reference so the group stays something the
	// decision tests can build on its own.
	onMemberChange func(group string, from string, to string, reason string)
	// reasons counts what this group carried, by what put it here. The
	// breakdown is the useful half: a group carrying everything because it keeps
	// winning races reads very differently from one carrying everything because
	// the rest keep failing over onto it.
	reasons [reasonCount]counter
}

// Why a request went where it did, as an index rather than the string the logs
// carry, so counting one costs an atomic add rather than a map write on every
// connection.
const (
	usageScore = iota
	usageSticky
	usageFallback
	usageRaced
	usageFailover
	usageHedge
	usageRescue
	usageRideAlong
	usageOther
	reasonCount
)

var usageReasonNames = [reasonCount]string{
	usageScore: reasonScore, usageSticky: reasonSticky, usageFallback: reasonFallback,
	usageRaced: reasonRaced, usageFailover: reasonFailover, usageHedge: reasonHedge, usageRescue: reasonRescue, usageRideAlong: reasonRideAlong,
	usageOther: "other",
}

// counter is a running total that can also be read as what has happened since
// it was last read. Both are wanted: the total is what the process has carried,
// and the difference is what a window carried — and a trail written in windows
// can be added up across a restart, which one written in totals cannot.
type counter struct {
	total    atomic.Int64
	reported atomic.Int64
}

func (c *counter) Add(delta int64) {
	c.total.Add(delta)
}

func (c *counter) delta() int64 {
	total := c.total.Load()
	return total - c.reported.Swap(total)
}

// errMemberCondemned ends a settle whose member was taken out of service
// while its proxy had not answered.
var errMemberCondemned = errors.New("member condemned with the CONNECT unanswered")

// errMemberGone ends a connection whose member was taken out of service while
// carrying it. See Smart.endCarried.
var errMemberGone = errors.New("member condemned while carrying the connection")

// memberWait is one settle's wait for this member's proxy to answer.
type memberWait struct {
	cancel context.CancelCauseFunc
}

// addWait registers a wait for the answer, to be ended by cancel if the
// member is condemned during it. The caller removes it as soon as the wait is
// over: what a settle does after that, a failover's dial above all, is not
// the member's to end.
func (m *smartMember) addWait(cancel context.CancelCauseFunc) *memberWait {
	wait := &memberWait{cancel: cancel}
	m.waitAccess.Lock()
	if m.waiting == nil {
		m.waiting = make(map[*memberWait]struct{})
	}
	m.waiting[wait] = struct{}{}
	m.waitAccess.Unlock()
	return wait
}

func (m *smartMember) removeWait(wait *memberWait) {
	m.waitAccess.Lock()
	delete(m.waiting, wait)
	m.waitAccess.Unlock()
}

// endWaits ends every settle still waiting on this member, at the moment it
// is condemned.
//
// A condemnation is the verdict that the member answers nothing, reached by
// a probe of two real addresses, and a connection whose CONNECT it has left
// unanswered is waiting on exactly that. Left alone it waited out the whole
// settle bound, thirty seconds, on a member already out of service (measured:
// a plain HTTP connection, which no hedge covers, hung for 30.0 s through a
// member condemned at 3.7 s). Ended here it is judged as any failed tunnel is:
// moved to another group when nothing can arrive twice, failed at once
// otherwise, for the client to retry onto a group that works.
func (m *smartMember) endWaits() {
	m.waitAccess.Lock()
	waits := make([]*memberWait, 0, len(m.waiting))
	for wait := range m.waiting {
		waits = append(waits, wait)
	}
	m.waitAccess.Unlock()
	for _, wait := range waits {
		wait.cancel(errMemberCondemned)
	}
}

func reasonIndex(reason string) int {
	switch reason {
	case reasonScore:
		return usageScore
	case reasonSticky:
		return usageSticky
	case reasonFallback:
		return usageFallback
	case reasonRaced:
		return usageRaced
	case reasonFailover:
		return usageFailover
	case reasonHedge:
		return usageHedge
	case reasonRescue:
		return usageRescue
	case reasonRideAlong:
		return usageRideAlong
	default:
		return usageOther
	}
}

type smartMember struct {
	tag      string
	outbound adapter.Outbound
	access   sync.Mutex
	window   rollingMin
	// setupWindow is the rolling minimum of the establishment costs that
	// actually contained a handshake. It is what bounds establishment, kept
	// apart from window because the two measure different things: window is how
	// far away the proxy is, setupWindow is what reaching it from cold costs.
	setupWindow rollingMin
	// roundTripWindow is the rolling minimum of the round trips observed here.
	// It is the ceiling on how far away this member can be: local is the round
	// trip minus the proxy's own span, and a span is never negative.
	roundTripWindow rollingMin
	// chainWindow is what the interior of this member's chain costs — the part
	// of its span that is neither this client's leg nor the innermost connect.
	// Zero on a proxy that dials destinations itself; on a relay it is the leg
	// that nothing else here measures.
	//
	// A cost rather than a minimum, deliberately: see rollingCost. It is also
	// the one window that survives resetPath, for the reason given there.
	chainWindow rollingCost
	// chained records whether this member has been measured to have an interior
	// worth watching, which decides what its heartbeat has to reach. Sticky
	// across the classification's own hysteresis so a member sitting on the
	// line does not alternate between two kinds of probe.
	chained atomic.Bool
	healthy atomic.Bool
	// refused records that this member answered 502 for a real destination
	// since its last heartbeat. A 502 is filed against the destination, but an
	// exit whose own egress is gone answers 502 for everything — and its probe
	// address keeps answering, so only a real address can tell the two apart.
	// The next heartbeat consumes it; see probeTarget.
	refused atomic.Bool
	// downAt is when this member was last condemned, in nanoseconds. See
	// Smart.refusedByCondemned.
	downAt atomic.Int64
	// previousDownAt is the condemnation before downAt, which is all the
	// history the flap hold needs: two condemnations close together. See
	// smartMember.heldDown. Written before downAt, so a reader that sees a new
	// downAt also sees the previousDownAt that goes with it.
	previousDownAt atomic.Int64
	// deliveredAt is when payload last arrived through this member, in
	// nanoseconds. It is what tells a congested member from a dead one: a
	// path saturated by a bulk download leaves new streams unanswered for tens
	// of seconds while the download itself keeps arriving. Arrived, not read:
	// see replayConn.behind for the difference and what it cost. See
	// Smart.congested.
	deliveredAt atomic.Int64
	// tookAt is when this member's leg last took what a connection sent
	// after making the write wait for room, in nanoseconds. A leg that
	// makes room is acknowledging what it was sent before, which one gone
	// dark stops doing once its buffers are full; so this is the same
	// evidence for an upload that deliveredAt is for a download, of the leg
	// only and not of what lies past it. See replayConn.Write and moving.
	tookAt atomic.Int64
	// excusedAt is when a probe of this member was last excused as waiting
	// behind an upload its leg was taking, in nanoseconds. See queueing.
	excusedAt atomic.Int64
	// queuedAt is when a connection through this member last had more than
	// bulkUnanswered written into its tunnel since it last heard anything,
	// in nanoseconds. Unlike tookAt it is no evidence that the leg works: a
	// leg with a deep queue takes megabytes at once whether it works or not.
	// It is evidence that a probe may be waiting behind what was written,
	// which is all tailing asks. See replayConn.Write.
	queuedAt atomic.Int64
	// sentAt is when a client last sent something into a connection or flow
	// this member carries, in nanoseconds, to sendStampInterval. See
	// Smart.expect.
	sentAt atomic.Int64
	// congested keeps "congested, not condemning" to one line per episode. Set
	// when a probe's silence is excused, cleared when a probe is answered again
	// or the member is condemned.
	congested atomic.Bool
	// suspectedAt is when a settle that hung last spent a confirming probe on
	// this member, in nanoseconds. See Smart.suspect.
	suspectedAt atomic.Int64
	// suspicionQueued is set while a suspicion that arrived inside the window
	// of the last one waits for the window's end. See Smart.suspectOf.
	suspicionQueued atomic.Bool
	// waitAccess guards waiting, the settles waiting on this member's proxy
	// to answer a CONNECT. See endWaits.
	waitAccess sync.Mutex
	waiting    map[*memberWait]struct{}
	// tunnelAccess guards tunnels, the connections this member is carrying
	// past its proxy's answer, so that a condemnation can end the ones that
	// went quiet with it. See Smart.endCarried.
	tunnelAccess sync.Mutex
	tunnels      map[*replayConn]struct{}
	// ending is set while another member is being asked whether this end's
	// own network works, before this member's tunnels are ended. See
	// Smart.endCarried.
	ending atomic.Bool
	// expecting is set while something sent into a connection this member
	// carries is being given time to be answered. See Smart.expect.
	expecting atomic.Bool
	// legCheckedAt is when what this member left unanswered last had its
	// leg checked, in nanoseconds, and checking is set while that check is
	// out. See Smart.checkLeg.
	legCheckedAt atomic.Int64
	checking     atomic.Bool
	// refusalProbedAt is when a run of refusals last spent a confirming probe
	// on this member, in nanoseconds. See Smart.reportFailure.
	refusalProbedAt atomic.Int64
	// refusedKeys are the destinations this member has refused since anything
	// went through it, newest last, guarded by access. See
	// smartMember.noteRefusal.
	refusedKeys []refusal
	// udp holds the UDP flows this member carries, so condemning it can end
	// them. A UDP flow is not re-decided per packet: an application sending on
	// one socket — WireGuard, a call, a game — stayed on a member that had
	// been condemned for as long as it kept sending, and only a new flow
	// would be placed elsewhere.
	udp interrupt.Group
	// lastUsed is when this member last completed a measurement for traffic —
	// a race probe or a connection the caller is holding. It is what lets the
	// heartbeat skip busy members, so a heartbeat's own measurement is
	// deliberately not counted here; see smartMember.recordProbe.
	lastUsed atomic.Int64
	// lastSetup is the most recent connection-establishment cost, in
	// nanoseconds. It is what a race hands back to a group whose pool went cold.
	lastSetup atomic.Int64
	// requestsTCP and requestsUDP count what this member actually carried, as
	// distinct from what it was measured against. Probes and heartbeats are
	// excluded: they are this outbound's own traffic, and counting them would
	// make an idle member look busy.
	requestsTCP counter
	requestsUDP counter
	// probing is set while a confirming probe of this member is in flight, so a
	// node dying under load produces one probe rather than one per connection
	// that noticed. See Smart.confirmDown.
	probing atomic.Bool
	// outwaiting is probing for the long probe a congestion episode starts.
	// Its own flag, so the thirty seconds it may take hold up no confirming
	// probe. See Smart.outwait.
	outwaiting atomic.Bool
	// outlasting is probing for the long probe of a member condemned while a
	// connection it carries had data waiting. Not outwaiting, which an
	// outwait still running holds when its own verdict hands over to this.
	// See Smart.outlast.
	outlasting atomic.Bool
	// tailWaiting is set while a member that is down waits for an upload's
	// tail to end before it is asked again. See Smart.afterTail.
	tailWaiting atomic.Bool
	// unsupported keeps the "this server has no smart extension" warning to one
	// line rather than one per heartbeat, forever.
	unsupported sync.Once
	// egressCheck is the confirming probe silences are waiting on, guarded by
	// egressAccess, and egressProvenAt when one last answered, in
	// nanoseconds. See Smart.workingSince.
	egressAccess   sync.Mutex
	egressCheck    *egressCheck
	egressProvenAt atomic.Int64
}

// refusal is one destination a member refused, and when.
type refusal struct {
	key string
	at  int64
}

// noteDelivered stamps that payload just arrived through this member. The
// reads of every connection land here, so the store is skipped while the
// stamp is fresher than deliveryStampInterval: the reads of a busy member
// would otherwise contend on one cache line for a reading that only has to be
// good to a fraction of congestionGrace.
func (m *smartMember) noteDelivered() {
	m.noteDeliveredAt(time.Now().UnixNano())
}

func (m *smartMember) noteDeliveredAt(now int64) {
	if now-m.deliveredAt.Load() >= int64(deliveryStampInterval) {
		m.deliveredAt.Store(now)
	}
}

// addTunnel and removeTunnel keep the connections this member carries; the
// caller holds the connection's lock, so one that is closing is never added
// after it was removed.
func (m *smartMember) addTunnel(conn *replayConn) {
	m.tunnelAccess.Lock()
	if m.tunnels == nil {
		m.tunnels = make(map[*replayConn]struct{})
	}
	m.tunnels[conn] = struct{}{}
	m.tunnelAccess.Unlock()
}

func (m *smartMember) removeTunnel(conn *replayConn) {
	m.tunnelAccess.Lock()
	delete(m.tunnels, conn)
	m.tunnelAccess.Unlock()
}

// carried is the connections this member is carrying now.
func (m *smartMember) carried() []*replayConn {
	m.tunnelAccess.Lock()
	defer m.tunnelAccess.Unlock()
	if len(m.tunnels) == 0 {
		return nil
	}
	conns := make([]*replayConn, 0, len(m.tunnels))
	for conn := range m.tunnels {
		conns = append(conns, conn)
	}
	return conns
}

// delivering reports whether payload arrived through this member within
// congestionGrace.
func (m *smartMember) delivering(now time.Time) bool {
	return now.UnixNano()-m.deliveredAt.Load() < int64(congestionGrace)
}

// noteTaken stamps that this member's leg just made room for a write that
// had been waiting for it. See tookAt.
func (m *smartMember) noteTaken(now int64) {
	if now-m.tookAt.Load() >= int64(deliveryStampInterval) {
		m.tookAt.Store(now)
	}
}

// moving reports whether anything went through this member's leg within
// congestionGrace, in either direction: payload that arrived, or payload the
// leg had to make room for.
//
// A probe left unanswered by such a member is waiting behind what is moving.
// For a download that was seen in production (see Smart.congested). An
// upload does the same from the other end: what it has written sits in this
// end's socket ahead of the probe's CONNECT, a megabyte of it on a 150 KB/s
// uplink is seven seconds, and nothing comes back while it lasts for
// delivering to see.
func (m *smartMember) moving(now time.Time) bool {
	return m.delivering(now) || m.taking(now)
}

// taking reports whether this member's leg made room for a write within
// congestionGrace. See tookAt.
func (m *smartMember) taking(now time.Time) bool {
	return now.UnixNano()-m.tookAt.Load() < int64(congestionGrace)
}

// writeHeld reports how long the write that has been out longest on a
// tunnel this member carries has been out, and zero when none is.
func (m *smartMember) writeHeld(now int64) time.Duration {
	m.tunnelAccess.Lock()
	defer m.tunnelAccess.Unlock()
	var longest int64
	for conn := range m.tunnels {
		if since := conn.writingSince.Load(); since != 0 && now-since > longest {
			longest = now - since
		}
	}
	return time.Duration(longest)
}

// stalled reports whether this member's leg has held a write for as long as
// a CONNECT is left before its member is suspected (the constant, whatever a
// test has set the wait to). A leg that is taking an upload takes each write
// in a fraction of that, down to some twenty kilobytes a second, so a write
// out that long is an upload into a leg that has stopped, not one that is
// slow.
func (m *smartMember) stalled(now time.Time) bool {
	return m.writeHeld(now.UnixNano()) >= settleSuspicion
}

// tailing reports whether what is asked of this member now may be waiting
// behind an upload: one was seen within settleTimeout (see uploadedAt), and
// the leg is holding no write it has stopped taking.
//
// A download's queue is seen draining, since what it holds arrives here. An
// upload's is not: after the last write there is nothing to see until the
// answer, while everything asked of the member waits behind what was written
// as it did before. So for that long a silence is not read as the leg gone
// dark by what would act on it without asking twice: the connections the
// member carries are not ended (see gone), and a client left unanswered
// has its check of the leg put off until then (see Smart.expectWithin), as
// is the next probe of a member already down (see Smart.afterTail). What it
// costs is a member that does die in the half minute after an upload: it is
// noticed, and what it carried in silence told, when the half minute is over
// and not at once.
func (m *smartMember) tailing(now time.Time) bool {
	return now.UnixNano()-m.uploadedAt() < int64(settleTimeout) && !m.stalled(now)
}

// uploadedAt is when an upload through this member was last seen: taken by
// a leg that made it wait (tookAt), or written in bulk into a tunnel that has
// not answered (queuedAt). The second is what a leg with a deep queue shows:
// it takes the first megabytes at once, the probes behind them go unanswered,
// and nothing is ever made to wait. Measured on a loopback chain with a 4 MB
// queue on a 1 MB/s uplink: the member was condemned 3.4 s into an 8 MB
// upload and the upload, with every connection beside it, was ended
// (test/e2e_chain_test.go, S12afterBusy).
func (m *smartMember) uploadedAt() int64 {
	return max(m.tookAt.Load(), m.queuedAt.Load())
}

// noteQueued stamps that a connection through this member has written
// bulkUnanswered or more since it last heard anything. See queuedAt.
func (m *smartMember) noteQueued(now int64) {
	if now-m.queuedAt.Load() >= int64(deliveryStampInterval) {
		m.queuedAt.Store(now)
	}
}

// queueing reports whether a probe left unanswered now is excused as still
// behind an upload that has stopped being written: the member is tailing,
// and a probe has been excused for waiting behind that upload already.
//
// Measured on a loopback chain, 32 MB up a 1 MB/s uplink with one session:
// the probe asked three seconds after the last write found the queue still
// there, the member was condemned, and the upload was ended with its last
// megabytes on the way (test/e2e_chain_test.go, S13up). Such a probe is given
// what the queue was given while it was being filled, and a member that dies
// in that time is kept for as long: 32.5 s from the last write in a unit run.
//
// Only once a probe has shown the queue, by being excused while the leg was
// taking: the leg making one write wait says little, and a member that dies
// within the half minute after is otherwise condemned on the first probe as
// any other is. And only for an upload that has ended, or is still being
// taken. One whose write the leg has stopped taking is not waiting behind a
// queue (see stalled), and its member is judged as a quiet one is: measured
// on the same chain with the leg stalled under the upload, the member was
// condemned 5.1 s after the stall, against 15.3 s when the excuse held until
// the session itself gave out (test/e2e_chain_test.go, S12upload).
func (m *smartMember) queueing(now time.Time) bool {
	return now.UnixNano()-m.excusedAt.Load() < int64(settleTimeout) && m.tailing(now)
}

// draining reports whether a connection this member carries has more waiting
// in its tunnel than its client has taken; see replayConn.backlogged. Without
// delivering, that is all the member is known to be doing: it may have gone
// dark behind what is waiting, or be adding to it as fast as ever, and
// nothing on this side of the transport can tell which. See Smart.outlast.
//
// Asked of the connections and not of a clock, because such a client does
// not read evenly. One slower than the leg takes what it is given in bursts,
// as its own window opens, and on a loopback chain those came more than a
// second apart.
func (m *smartMember) draining() bool {
	now := time.Now().UnixNano()
	m.tunnelAccess.Lock()
	defer m.tunnelAccess.Unlock()
	for conn := range m.tunnels {
		if conn.backlogged(now) {
			return true
		}
	}
	return false
}

// heldDown reports whether this member is serving a flap hold: condemned at
// least twice within flapWindow, and the latest less than hold ago.
//
// Two stamps are enough to answer that, because the question is only ever
// whether the condemnation that took it out came soon after the one before.
// Read downAt first: previousDownAt is written first, so the pair read this
// way is never a new downAt with a stale predecessor.
func (m *smartMember) heldDown(now time.Time, hold time.Duration) bool {
	downAt := m.downAt.Load()
	previous := m.previousDownAt.Load()
	return previous != 0 && downAt-previous <= int64(flapWindow) && now.UnixNano() < downAt+int64(hold)
}

// noteRefusal records that this member refused a destination, and reports
// when it has now refused refusalBurst different ones within refusalWindow
// with nothing getting through in between — which is what an exit that has
// lost its own egress looks like, and nothing else does for long. The run
// starts over once it has been reported, and whenever traffic gets through
// (see recordMeasurement).
func (m *smartMember) noteRefusal(key string, now time.Time) bool {
	at := now.UnixNano()
	m.access.Lock()
	defer m.access.Unlock()
	kept := m.refusedKeys[:0]
	for _, refused := range m.refusedKeys {
		if refused.key != key && at-refused.at < int64(refusalWindow) {
			kept = append(kept, refused)
		}
	}
	m.refusedKeys = append(kept, refusal{key: key, at: at})
	if len(m.refusedKeys) < refusalBurst {
		return false
	}
	m.refusedKeys = nil
	return true
}

// supportsUDP reports whether this member can carry UDP at all — naive only
// does when UDP-over-TCP is enabled on it.
func (m *smartMember) supportsUDP() bool {
	return m.outbound != nil && common.Contains(m.outbound.Network(), N.NetworkUDP)
}

func (m *smartMember) setup() time.Duration {
	return time.Duration(m.lastSetup.Load())
}

// local is this client to the innermost proxy: the near hop plus whatever the
// chain costs in between. It is what the documentation has always called
// local, and what a ranking needs — the round trip with the one leg that
// belongs to the destination taken out.
//
// An unmeasured interior counts as none. Refusing to rank a member for it
// would drop it from current, selectGroup and fallbackGroup at once, which is
// a far worse answer than treating a member nothing has crossed as the single
// hop it appears to be.
func (m *smartMember) local() (time.Duration, bool) {
	m.access.Lock()
	defer m.access.Unlock()
	near, ok := m.window.value()
	if !ok {
		return 0, false
	}
	chain, _ := m.chainWindow.value()
	return near + chain, true
}

// near is the leg to the first proxy on its own, which is what a heartbeat
// the first proxy answers itself measures and what the locally-timed
// handshake can bound. Separate
// from local because the two stop being the same thing on a relay.
func (m *smartMember) near() (time.Duration, bool) {
	m.access.Lock()
	defer m.access.Unlock()
	return m.window.value()
}

// chain is what the interior of this member's chain costs. Absent rather than
// zero when nothing has crossed it: a member nothing has measured this way is
// not a member known to have no interior.
func (m *smartMember) chain() (time.Duration, bool) {
	m.access.Lock()
	defer m.access.Unlock()
	return m.chainWindow.value()
}

// chainProbeFloor and chainProbeCeiling classify a member by the interior it
// has been measured to have, which decides what its heartbeat has to reach.
// The gap between them is hysteresis: a member sitting on the line would
// otherwise alternate between two kinds of probe, and the kind it gets is what
// produces the samples the classification reads.
//
// The floor comes from measurement. Members that dial destinations themselves
// put the middle of their interior at half a millisecond, the ninetieth
// percentile at 1.3ms and the worst of two hours at 4.4ms; twenty is more than
// four times that worst case. It also sits below the point where an interior
// starts changing which member a group picks, so nothing that could move a
// selection goes unmeasured.
//
// Those numbers describe an interior with the exit's name resolution taken out
// of it, which is what the wire now reports separately. Against an exit too old
// to report it the interior carries its lookups, four cold ones in a window of
// eight are enough to cross this floor, and such a member is classified as a
// relay until they age out — a bounded misreading whose only consequence is
// which address its heartbeat asks for.
const (
	chainProbeFloor   = 20 * time.Millisecond
	chainProbeCeiling = 10 * time.Millisecond
)

// relayed reports whether this member has an interior worth watching. Sticky:
// once a member has been seen to have one, only measuring a small one takes it
// back, and a member with no measurement at all keeps whatever it was.
func (m *smartMember) relayed() bool {
	chain, measured := m.chain()
	if !measured {
		return m.chained.Load()
	}
	if chain > chainProbeFloor {
		m.chained.Store(true)
	} else if chain < chainProbeCeiling {
		m.chained.Store(false)
	}
	return m.chained.Load()
}

// resetPath forgets everything measured about the path to this member.
//
// Called when the network underneath changed: every rolling window here is a
// minimum, and a minimum never recovers from a floor that no longer exists. The
// concrete failure is the establishment bound — 3× the cheapest handshake ever
// seen — surviving a move from a fast network to a slow one: every cold
// handshake on the new network overruns the old bound, each overrun condemns
// the member and fails the connection that paid for it, and the samples that
// would raise the bound are exactly the ones being cut short. Warm reconnects
// sit below coldSetupFloor and never enter the window, so nothing corrects it.
// Forgetting returns the member to the cold state, where the bound is not
// derived at all until the new network has been measured.
func (m *smartMember) resetPath() {
	m.lastSetup.Store(0)
	// Payload that arrived over the old path says nothing about the new one,
	// and left standing it would excuse a member the new network cannot reach
	// from the first probe round after the change; see Smart.congested.
	m.deliveredAt.Store(0)
	m.tookAt.Store(0)
	m.excusedAt.Store(0)
	m.queuedAt.Store(0)
	// Condemnations on the old path say nothing about flapping on this one: a
	// phone condemned twice on a bad Wi-Fi was held out for a minute after
	// moving to cellular.
	m.previousDownAt.Store(0)
	m.access.Lock()
	defer m.access.Unlock()
	m.window = rollingMin{}
	m.setupWindow = rollingMin{}
	m.roundTripWindow = rollingMin{}
	// chainWindow deliberately survives, and it is the only one that does.
	// Every window above is a minimum, and the reason they are dropped is that
	// a minimum never recovers from a floor that no longer exists. This one is
	// neither: it is a mean, and what it measures — the first proxy onwards —
	// is on the far side of the change. Clearing it would also put every relay
	// back on the heartbeat address after each network switch, which is the
	// blind state this measurement exists to leave.
}

// readyTimeout bounds how long establishing the connection to this member may
// take before the leg is called broken.
//
// It is derived from the establishment cost observed for this member rather
// than from its round trip. The round trip is deliberately kept as a rolling
// *minimum* — the floor of what the path can do — and a small multiple of a
// floor is not a bound on a path that jitters: on a lossy link the typical round
// trip is already several times the minimum, so a bound built from it fires on
// members that are perfectly healthy, and firing takes the whole node out of
// service. The setup cost is measured on this side, cannot be misreported, and
// is the very quantity being bounded.
func (m *smartMember) readyTimeout() (time.Duration, bool) {
	m.access.Lock()
	setup, hasSetup := m.setupWindow.value()
	// The near window, deliberately, not local(). What this bounds is the
	// connection to the first proxy coming up, and nothing beyond that proxy is
	// inside it — a relay with a slow interior would otherwise buy itself a
	// wider blackhole budget for the one leg the interior has nothing to do
	// with.
	near, hasNear := m.window.value()
	m.access.Unlock()
	switch {
	case hasSetup:
		return setup*readyTimeoutFactor + readyTimeoutFloor, true
	case hasNear:
		// Nothing has paid for a handshake yet — every stream so far landed on a
		// warm pool. The round trip at least scales with distance, which is
		// better than a fixed number.
		return near*readyTimeoutFactor + readyTimeoutFloor, true
	default:
		return 0, false
	}
}

// record banks a measurement and says so when the floor had to override what
// the proxy reported.
func (s *Smart) record(member *smartMember, measurement naive.ConnMeasurement) {
	s.markUp(member)
	reported, floor, corrected := member.record(measurement)
	s.reportCorrection(member, reported, floor, corrected)
}

// recordProbe is record for a heartbeat's own measurement. See
// smartMember.recordProbe for why the two cannot be the same call.
func (s *Smart) recordProbe(member *smartMember, destination M.Socksaddr, measurement naive.ConnMeasurement) {
	// The heartbeat address is answered at the end of the member's chain
	// without dialing a destination, so it has nothing to say about what lies
	// beyond the exit. Anything else the probe was pointed at does.
	s.markUp(member)
	// A probe answered in time, so whatever silence was excused as congestion
	// is over; the next one excused starts a new episode, and says so. Not one
	// to the heartbeat address: the exit answers it without dialing, so it
	// says nothing about the exit's egress whose silence began the episode, and ending
	// the episode on it dropped the long probe's verdict on an exit that had
	// stopped answering new connections.
	if member.congested.Load() && !naive.IsProbe(destination) {
		member.congested.Store(false)
	}
	reported, floor, corrected := member.recordProbe(measurement, !naive.IsProbe(destination))
	s.reportCorrection(member, reported, floor, corrected)
}

// markUp says so when a measurement lets a condemned member back in. Every way
// back goes through record or recordProbe — traffic, a race, a retake, a
// heartbeat — and said only by the heartbeat, a run of "is unreachable" from an
// outage stood unanswered in the log after traffic had quietly brought every
// member back. The swap is what makes it once, and it is the only way back:
// a second store after it would let a heartbeat condemning the member in
// between be undone without a word.
//
// Being the only way back, it is also where the flap hold is kept. A member
// that has been condemned twice within flapWindow is not let back in until
// flapHold has passed since the latest condemnation, whatever answers in the
// meantime: every readmission moves each destination on its group to a
// different exit address and back again, and a node that keeps dropping out
// was doing that to them every few minutes. condemn lands a probe at the end
// of the hold, so the hold is what it costs and not the heartbeat after it.
// See holding for when it applies.
func (s *Smart) markUp(member *smartMember) {
	if member.healthy.Load() {
		return
	}
	if s.holding(member, time.Now()) {
		return
	}
	if member.healthy.CompareAndSwap(false, true) {
		s.logger.Info("member ", member.tag, " is reachable again")
		s.auditHealth(member, "up", nil)
	}
}

// holding reports whether the flap hold keeps member out now.
//
// It applies to traffic as much as to probes, with two exceptions that cover
// both. It is lifted when nothing else in this outbound is up. Traffic only
// reaches a condemned member then anyway — candidates offers what is down when
// nothing is up — and with nothing to fall back on there is no flap to damp.
// Keeping it down there would cost more than availability: a group whose
// members are all down hands out its first member, so a held member that is
// answering would sit behind a dead one for the whole hold.
//
// Nor does it apply when a member of another group was condemned within
// flapCommonCause of this one's latest condemnation. Two groups' exits do not
// fail together; this end's uplink dropping takes out every member carrying
// traffic at once. Read as flapping, a second short outage within ten minutes
// held all of them out but the first one back, or all but an idle backup the
// outage had missed, and moved every destination to another exit and back —
// the very thing the hold exists to prevent.
func (s *Smart) holding(member *smartMember, now time.Time) bool {
	if !member.heldDown(now, s.flapHold()) || !s.anotherUp(member) {
		return false
	}
	downAt := member.downAt.Load()
	for _, group := range s.groups {
		if slices.Contains(group.members, member) {
			continue
		}
		for _, other := range group.members {
			if gap := other.downAt.Load() - downAt; gap > -int64(flapCommonCause) && gap < int64(flapCommonCause) {
				return false
			}
		}
	}
	return true
}

// anotherUp reports whether any member other than this one is up.
func (s *Smart) anotherUp(member *smartMember) bool {
	for _, group := range s.groups {
		for _, other := range group.members {
			if other != member && other.healthy.Load() {
				return true
			}
		}
	}
	return false
}

func (s *Smart) reportCorrection(member *smartMember, reported time.Duration, floor time.Duration, corrected bool) {
	if !corrected {
		return
	}
	s.logger.Debug("member ", member.tag, " reported local=", short(reported),
		", raised to ", short(floor), ": its own handshake and round trip put it no closer")
}

// localFloorLocked is the closest this member could honestly be, from the two
// quantities the proxy has no say in. access must be held.
//
// The handshake gives the estimate: TCP plus TLS costs several round trips, so
// a fraction of the cheapest one ever seen is a conservative distance. On its
// own that estimate is not safe, because a handshake can be slow for reasons
// that have nothing to do with distance — a burst of them competing for the
// same cores will do it — and a starved one reads as a node much further away
// than it is. Seen in production: eight members warming at once produced
// handshakes from 78ms to 1.5s in an order that tracked scheduling rather than
// geography, and the member that drew the longest was recorded at twice its
// real distance and lost every race for the rest of the run.
//
// The round trip bounds it. Local is the round trip minus the span the proxy
// claimed, and a span is never negative, so local never exceeds the round trip
// that contained it — which is timed on this side. A floor above the smallest
// round trip ever observed is therefore provably too high, whatever the
// handshake suggested.
func (m *smartMember) localFloorLocked() (time.Duration, bool) {
	setup, hasSetup := m.setupWindow.value()
	if !hasSetup {
		return 0, false
	}
	floor := setup / localFloorDivisor
	if roundTrip, hasRoundTrip := m.roundTripWindow.value(); hasRoundTrip && floor > roundTrip {
		floor = roundTrip
	}
	return floor, true
}

// record banks a measurement, reporting the reading it rejected when the floor
// had to correct one. Silent correction is what let a floor built from a
// contended handshake go unnoticed while it took a node out of service.
func (m *smartMember) record(measurement naive.ConnMeasurement) (reported time.Duration, floor time.Duration, corrected bool) {
	// Traffic always crosses the whole chain, so what it says about the
	// interior is always worth keeping.
	return m.recordMeasurement(measurement, true, true)
}

// recordProbe banks a heartbeat's measurement. Everything a measurement teaches
// is kept — health, the windows, the setup cost — except that lastUsed is left
// alone, because a heartbeat is not the member being used.
//
// lastUsed is what heartbeatRound reads to skip members that carried traffic
// recently. Stamped by the heartbeat itself, it suppressed the round after a
// probe about half the time when the skip window was the whole interval, so an
// idle member ended up probed at around 90s instead of 60s — cold for exactly
// the failover that reaches for it. The request counters already exclude
// probes for the same reason: this outbound's own traffic must not make a
// member look busy. Every probe path shares this — warmup, the probe round
// after a network change, and the confirming probe all land here too.
func (m *smartMember) recordProbe(measurement naive.ConnMeasurement, traversed bool) (reported time.Duration, floor time.Duration, corrected bool) {
	return m.recordMeasurement(measurement, false, traversed)
}

func (m *smartMember) recordMeasurement(measurement naive.ConnMeasurement, used bool, traversed bool) (reported time.Duration, floor time.Duration, corrected bool) {
	// Reaching the proxy at all proves it is alive, whatever it chose to report;
	// Smart.markUp, on the way in, is what says so.
	m.lastSetup.Store(int64(measurement.Setup))
	if used {
		m.lastUsed.Store(time.Now().UnixNano())
	}
	m.access.Lock()
	defer m.access.Unlock()
	if used && len(m.refusedKeys) > 0 {
		// Something got through, so whatever was refused before it was about
		// those destinations and not about this exit's egress.
		m.refusedKeys = nil
	}
	if measurement.Setup >= coldSetupFloor {
		m.setupWindow.add(measurement.Setup)
	}
	if measurement.RoundTrip > 0 {
		m.roundTripWindow.add(measurement.RoundTrip)
	}
	if !measurement.HasSpan {
		// A proxy that did not say what its own work cost leaves a round trip
		// that cannot be split. Recording it as the client-to-proxy leg would
		// file the distance to the destination against the node itself, and the
		// node is then judged on destinations it happened to be asked for.
		return 0, 0, false
	}
	if traversed {
		// Only a measurement that actually crossed the chain says anything
		// about its interior. The heartbeat address does not: a first proxy
		// that answers it itself reports a span of zero, which computes an
		// interior of zero — and zero here is a claim, not an absence. Left
		// unguarded, every heartbeat would push one into this window and eight
		// of them would flush a relay's interior out of sight entirely. A relay
		// that forwards the heartbeat reports a real span, but whether it did
		// depends on its version, so heartbeats are kept out all the same.
		if chain, ok := measurement.ChainSpan(); ok {
			m.chainWindow.add(chain)
		}
	}
	local := measurement.Local()
	bound, hasBound := m.localFloorLocked()
	if hasBound && local < bound {
		// The proxy's account puts it closer than it can honestly be. Either its
		// clock is wrong or it is claiming more of the round trip as its own
		// work than it spent, and the two are indistinguishable from here — so
		// the leg is recorded at the closest it can be rather than dropped,
		// which would take a working node out of the ranking on a suspicion.
		m.window.add(bound)
		return local, bound, true
	}
	m.window.add(local)
	return local, 0, false
}

// current reports the member a group uses, and records it.
//
// Exactly one member is used at a time, never a rotation: two connections to the
// same destination leaving from different addresses is precisely what breaks
// logged-in sessions and trips risk checks. For the same reason the choice is
// held in place by the same hysteresis that governs the groups themselves —
// members of one group still have different exit addresses, so letting the two
// nearest ones trade back and forth on a millisecond of jitter would reintroduce
// exactly the problem the group was supposed to remove.
func (g *smartGroup) current() *smartMember {
	if !g.selectFastest {
		// Configured order, and it only moves when a member fails.
		return g.record(g.firstHealthy(), reasonFailover)
	}

	var (
		best      *smartMember
		bestLocal time.Duration
	)
	for _, member := range g.members {
		if !member.healthy.Load() {
			continue
		}
		local, measured := member.local()
		if !measured {
			continue
		}
		if best == nil || local < bestLocal {
			best, bestLocal = member, local
		}
	}
	// After a network change every member is unmeasured again, and the member
	// in use is still the one that won on measurement. Falling back to the
	// first member then moved every destination's exit address, and once both
	// were measured again the hysteresis held the group on whichever had been
	// picked blind. So a healthy incumbent that won on a measurement is kept
	// until it has been measured again; one that was itself picked blind holds
	// nothing — a member that can never be measured would otherwise keep it
	// for good.
	incumbent := g.selected.Load()
	held := incumbent != nil && incumbent.healthy.Load() && incumbent != g.guessed.Load()
	if best == nil {
		if held {
			return incumbent
		}
		// Nothing measured yet: fall back rather than refuse to dial.
		first := g.firstHealthy()
		g.guessed.Store(first)
		return g.record(first, reasonFallback)
	}
	// Picked on a measurement now, whatever it was picked on before.
	g.guessed.CompareAndSwap(best, nil)

	if incumbent != nil && incumbent != best {
		if !incumbent.healthy.Load() {
			// Not a change of mind. The member in use was condemned and this is
			// what is left, which is a failover however it is reached — and the
			// hysteresis below deliberately does not apply, because there is
			// nothing to hold on to. Recording it as a score change puts "the
			// other one measured faster" in the trail for what was an outage,
			// and that is the reading that sends an audit looking in the wrong
			// place: it did that here before this line existed.
			return g.record(best, reasonFailover)
		}
		if local, measured := incumbent.local(); held && (!measured || bestLocal > local-switchHysteresis) {
			return incumbent
		}
	}
	return g.record(best, reasonScore)
}

// firstHealthy returns the first member believed to be up, or — when none is —
// the first member anyway.
//
// Offering a member that is believed to be down looks wrong until you follow
// what happens next: dialing it either works, which marks it healthy again, or
// fails, which schedules an immediate confirming probe. Either way the group
// recovers on the next request. Returning nothing instead would make recovery
// wait for the next heartbeat round, so a blip that briefly knocked out every
// member would keep failing traffic long after the network came back. Since
// candidates leaves a group like this out while another is up, this now only
// decides anything when nothing is.
func (g *smartGroup) firstHealthy() *smartMember {
	for _, member := range g.members {
		if member.healthy.Load() {
			return member
		}
	}
	if len(g.members) > 0 {
		return g.members[0]
	}
	return nil
}

// down reports whether every member of the group is condemned.
func (g *smartGroup) down() bool {
	for _, member := range g.members {
		if member.healthy.Load() {
			return false
		}
	}
	return true
}

// record notes the member the group is using, announcing it when that is a
// change.
//
// A member change moves every destination on this group to a different exit
// address without any of them changing group, so it is exactly as visible to a
// site as a group change and exactly as invisible in a log that only records
// group choices.
func (g *smartGroup) record(member *smartMember, reason string) *smartMember {
	if member == nil || g.selected.Load() == member {
		// Swapping in the member already there changes nothing and announces
		// nothing, so it is a load; the swap wrote a shared line on every
		// connection.
		return member
	}
	previous := g.selected.Swap(member)
	if previous != nil && previous != member && g.onMemberChange != nil {
		g.onMemberChange(g.tag, previous.tag, member.tag, reason)
	}
	return member
}
