package group

import (
	"context"
	"errors"
	"math/rand/v2"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/sagernet/sing-box/protocol/naive"
	"github.com/sagernet/sing/common"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

// warmup reaches every member once before serving traffic, which is what
// produces the first measurements and opens each member's first pool.
//
// It used to make a second pass to open the rest of a member's pools. With
// streams placed on the least busy pool rather than in rotation, those dials
// landed on pools already open — an adaptive member has one at start anyway —
// and what they did open the server closed after two idle minutes.
//
// It does go round again for a member whose interior is still unmeasured,
// up to medianQuorum rounds, since that is what it takes to count. Left to
// the heartbeat, which comes round a minute later, every relay read as
// adjacent for the first minute or two, and UDP to a host with no TCP
// snapshot went to the nearest leg — on a core whose legs are all loopback,
// any group. A member the round condemned is left to its rechecks: against
// a dead one each round costs two cold probe budgets.
func (s *Smart) warmup(ctx context.Context) {
	var members []*smartMember
	for _, group := range s.groups {
		members = append(members, group.members...)
	}
	for range medianQuorum {
		s.probeMembers(ctx, members)
		members = slices.DeleteFunc(members, func(member *smartMember) bool {
			_, measured := member.chain()
			return measured || !member.healthy.Load()
		})
		if len(members) == 0 || ctx.Err() != nil {
			return
		}
	}
}

// probeMembers dials the given members, a few at a time.
//
// The bound is the point: all of them at once is dozens of TLS handshakes
// competing for the same cores, and the handshake time that comes back then
// measures the contention rather than the distance. Since the handshake is what
// bounds how close a member may claim to be, a starved one is filed as further
// away than it is — see smartMember.localFloorLocked.
func (s *Smart) probeMembers(ctx context.Context, members []*smartMember) {
	s.probeEach(ctx, members, probeTarget)
}

// probeTarget is what a routine heartbeat has to reach, from what this member
// has been measured to be.
//
// The default is the heartbeat address, which the last naive proxy of the
// member's chain answers without dialing a destination: nothing leaves the end
// of the chain, so an idle member can be kept warm and measured as often as we
// like without being visible to anyone downstream. When the first proxy is the
// exit, the round trip that comes back is purely the leg to it. Through a
// relay it crosses the chain — relays forward the heartbeat to the end for
// clients at smart version 2 — so a hop gone behind the relay fails it.
//
// A member with no interior has nothing a real address could tell us that the
// heartbeat address cannot, so it keeps that one and keeps emitting nothing. A
// member with an interior large enough to rank on has what only a real dial
// can settle: what that interior currently costs to a destination. And an exit
// whose own egress has died still answers the heartbeat address perfectly,
// every time — it never dials for it.
//
// Two more cases need the real address for the same reason. A member that
// refused real traffic since its last heartbeat may have lost its egress, and
// a member that is down must not be let back in by the probe address — which
// is what an interface change used to do, probing every member this way.
//
// So does a member whose interior has not been measured yet, which is every
// member after a start: the chain window lives in memory only. Unmeasured, a
// relay reads as adjacent, and on a core whose members all dial a leg on
// loopback that sent the fallback and UDP with no snapshot to the furthest
// group until it had won three races. Three rounds settle it, and warmup runs
// all three; a member found to have no interior then goes back to the probe
// address.
func probeTarget(member *smartMember) M.Socksaddr {
	if member.relayed() || member.refused.Swap(false) || !member.healthy.Load() {
		return reachabilityDestinations[0]
	}
	if _, measured := member.chain(); !measured {
		return reachabilityDestinations[0]
	}
	return naive.ProbeDestination()
}

// confirmMembers probes members whose reachability is in doubt, which is a
// different question from the one a heartbeat asks — see proveReachable.
func (s *Smart) confirmMembers(ctx context.Context, members []*smartMember) {
	s.probeEach(ctx, members, proveReachable)
}

// proveReachable asks for somewhere real, because there is a failure the
// heartbeat address cannot see. An exit whose own egress is broken still
// answers that address perfectly — it never dials for it — so it stays healthy
// through a heartbeat while refusing every destination anyone actually wants.
// Measured on a relay whose next hop had stalled, before relays forwarded the
// heartbeat: real traffic failing in the same second as a heartbeat coming
// back in 128ms, over and over, with the member never once condemned.
//
// The address is an IP literal so a broken resolver at the proxy cannot answer
// the question the wrong way, and anycast so it is near wherever the exit is.
// Reaching it is not proof that everything works, and it does not need to be:
// this only ever runs alongside a real failure that already happened, so it is
// a second, independent reading rather than a lone canary.
func proveReachable(*smartMember) M.Socksaddr { return reachabilityDestinations[0] }

// reachabilityDestinations are what a probe dials when the question needs the
// whole chain crossed, and there are two of them, run by different operators,
// on purpose.
//
// One address cannot carry a verdict about a member. Whatever an exit does to a
// particular address — a provider firewall rule, a null route, a ruleset that
// filters one vendor — it does every round, so a member judged on a single
// address is either condemned for the life of the process or, if that refusal
// is forgiven, never condemnable at all. Neither reading is about the member.
// Two independent addresses separate the two cases: one refused while the other
// answers is a verdict about the address, both refused is a verdict about the
// exit.
//
// Both are IP literals so a broken resolver at the proxy cannot answer the
// question the wrong way, and both are anycast so they are near wherever the
// exit is. Port 443 because we never send a payload and close immediately: at
// 443 that is indistinguishable from the interrupted TLS attempts every device
// makes by the hundred, where on 80 a bare connect that says nothing stands out.
//
// The residue, stated rather than hidden: an exit filtering both is condemned
// while healthy. That is a far smaller target than filtering either one, and it
// fails in the direction that keeps traffic off a node we cannot confirm.
var reachabilityDestinations = [2]M.Socksaddr{
	M.ParseSocksaddr("1.1.1.1:443"),
	M.ParseSocksaddr("9.9.9.9:443"),
}

// alternateReachability is the other real address to cross-check a refusal
// against, when the one that failed was a real address at all.
//
// A failure against the heartbeat address has no destination inside it, only
// the member's own proxies, so it is already a reading about the member and
// there is nothing to cross-check it with.
func alternateReachability(destination M.Socksaddr) (M.Socksaddr, bool) {
	switch destination.String() {
	case reachabilityDestinations[0].String():
		return reachabilityDestinations[1], true
	case reachabilityDestinations[1].String():
		return reachabilityDestinations[0], true
	}
	return M.Socksaddr{}, false
}

func (s *Smart) probeEach(ctx context.Context, members []*smartMember, destination func(*smartMember) M.Socksaddr) {
	slots := s.slots()
	var wg sync.WaitGroup
	for _, member := range members {
		if member.outbound == nil {
			// Nothing to dial, so it would take a slot to do nothing with it.
			// Filtered here rather than in each caller, since every one of them
			// has to.
			continue
		}
		wg.Add(1)
		go func(member *smartMember) {
			defer wg.Done()
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return
			}
			// Released only on the path that took a slot; the branch above
			// returns before this is registered.
			defer func() { <-slots }()
			if ctx.Err() != nil {
				// A free slot and a cancelled round can be ready together, and
				// select picks between them at random.
				return
			}
			s.probeMember(ctx, member, destination(member))
		}(member)
	}
	wg.Wait()
}

// slots hands out the shared probe bound, creating it if this outbound was
// assembled without NewSmart.
//
// The alternative is a nil channel, and a send on one of those blocks for ever
// rather than failing — the kind of mistake that costs a hang instead of an
// error, and that only the paths nothing exercises would hit.
func (s *Smart) slots() chan struct{} {
	s.probeSlotsOnce.Do(func() {
		if s.probeSlots == nil {
			s.probeSlots = make(chan struct{}, probeConcurrency)
		}
	})
	return s.probeSlots
}

// loop runs the two periodic jobs: keeping idle members measured and reachable,
// and getting decisions onto disk.
func (s *Smart) loop(ctx context.Context) {
	heartbeat := time.NewTimer(nextHeartbeat())
	defer heartbeat.Stop()
	flush := time.NewTicker(cacheFlushInterval)
	defer flush.Stop()
	state := time.NewTicker(auditStateInterval)
	defer state.Stop()
	usage := time.NewTicker(auditUsageInterval)
	defer usage.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-heartbeat.C:
			s.heartbeatRound(ctx)
			heartbeat.Reset(nextHeartbeat())
		case <-flush.C:
			if err := s.cache.flush(); err != nil {
				s.logger.Debug("flush smart cache: ", err)
			}
		case <-state.C:
			// Periodically as well as at shutdown, so a process that is killed
			// still leaves the trail able to answer what it thought at the time.
			s.auditState()
		case <-usage.C:
			s.auditUsage()
		}
	}
}

// nextHeartbeat scatters the interval so idle connections carry no period.
//
// What crosses the wire is encrypted, but its timing is not: a small request
// and a small response arriving on an otherwise silent connection exactly every
// sixty seconds is something anyone watching the flow can pick out without
// decrypting a byte. Nothing here is time-critical, so the moment is free to
// move.
func nextHeartbeat() time.Duration {
	return heartbeatInterval - heartbeatJitter + rand.N(2*heartbeatJitter)
}

// heartbeatRound pings the members that need it.
//
// A member that carried real traffic within heartbeatSkipWindow is skipped: it
// has just proved both things a heartbeat checks. What is left is the idle members — and
// those are exactly the ones a failover will reach for, and the ones whose
// connection pool would otherwise have gone cold. The traffic therefore scales
// with idleness, not with the size of the configuration.
func (s *Smart) heartbeatRound(ctx context.Context) {
	if s.paused() {
		// The device is asleep and the network under it is torn down. A probe
		// now wakes the radio to collect a timeout, and markDown reads that
		// timeout as the member having died — a wake would then start from
		// everything condemned at once. The members' health simply stays as it
		// was until the device is back.
		return
	}
	// Bounded for the same reason warmup is: after a network change every pool
	// is cold at once, and a round that measures its own contention poisons the
	// estimates it exists to keep fresh.
	//
	// Split by what each member's probe has to settle. A healthy idle one is
	// only being kept warm, and the probe address does that without emitting
	// anything. A member that is down has to be *let back in*, and reaching the
	// proxy is not enough to earn that: an exit whose egress is broken
	// answers the heartbeat address every time, so a heartbeat against it would
	// lift a condemnation that is still true — and, because any successful
	// measurement clears the flag, it would do so within a minute, every
	// minute, for as long as the outage lasted.
	warm, down := split(s.dueForHeartbeat(time.Now()), func(member *smartMember) bool {
		return member.healthy.Load()
	})
	s.probeMembers(ctx, warm)
	s.confirmMembers(ctx, down)
}

// split partitions members by a predicate, keeping the order of each side.
func split(members []*smartMember, yes func(*smartMember) bool) (matched, rest []*smartMember) {
	for _, member := range members {
		if yes(member) {
			matched = append(matched, member)
		} else {
			rest = append(rest, member)
		}
	}
	return matched, rest
}

// dueForHeartbeat is who a round would probe: every member that has not carried
// traffic within heartbeatSkipWindow, plus every member currently marked down —
// for those the heartbeat is the only thing that can discover they came back.
func (s *Smart) dueForHeartbeat(now time.Time) []*smartMember {
	deadline := now.Add(-heartbeatSkipWindow).UnixNano()
	var due []*smartMember
	for _, group := range s.groups {
		for _, member := range group.members {
			if member.outbound == nil {
				continue
			}
			if member.healthy.Load() && member.lastUsed.Load() > deadline {
				continue
			}
			due = append(due, member)
		}
	}
	return due
}

// probeMember measures one member against the address the caller chose, and
// settles its health on the answer — see probeTarget and proveReachable for what
// the choice decides.
func (s *Smart) probeMember(ctx context.Context, member *smartMember, destination M.Socksaddr) {
	if err := s.probeVerdict(ctx, member, destination, 0); err != nil {
		s.markDown(member, err)
	}
}

// probeVerdict is the failure a probe of member ends in, nil when the member
// answered. Each dial gets budget, or one derived from the member when that is
// zero; see probeOnce.
//
// A real address is cross-checked against the other one, since a refusal, a
// timeout and a blackhole look the same whether the exit cannot reach anything
// or cannot reach this one address. The second is asked when the first has
// failed, or beside it once the first is overdue by probeStagger: asked only
// after the first had run out its whole budget, a member gone dark took two
// budgets to condemn, during which everything a hedge does not cover kept
// waiting on it (4.5 s on a loopback chain, 2.9 s now; test/e2e_chain_test.go,
// S12), where the answer of a member that works comes back in a round trip
// and still costs one dial.
func (s *Smart) probeVerdict(ctx context.Context, member *smartMember, destination M.Socksaddr, budget time.Duration) error {
	if member.outbound == nil {
		return nil
	}
	alternate, hasAlternate := alternateReachability(destination)
	if !hasAlternate {
		// A failure against the heartbeat address has no destination inside
		// it, so it is already a reading about the member.
		return s.probeAddress(ctx, member, destination, budget)
	}
	// calledOff restores what probeTarget consumed: a real address may have
	// been asked because the member refused traffic, and without putting
	// that back a burst of interface changes erases it and the member must
	// refuse again before anything checks its egress.
	calledOff := func(err error) bool {
		if errors.Is(err, context.Canceled) || errors.Is(err, naive.ErrClosedLocally) {
			// Shutting down, or the round was called off by an interface
			// change, or the tunnel was closed from this side again. Not a
			// reading about anything. A long probe called off because its
			// member went quiet came through no probeTarget and consumed
			// nothing; see verdictWhile.
			if context.Cause(ctx) != errWentQuiet {
				member.refused.Store(true)
			}
			return true
		}
		return false
	}
	// final is a failure the second address has nothing to add to: the proxy
	// answered, and what it said was that its own next hop is gone. That
	// refusal is already about the member, the one leg no choice of
	// destination can route around.
	//
	// Both halves of the condition are load-bearing. Everything that is not
	// a 502 is filed under this error, silence included, so without the
	// second half a probe that simply timed out would be read as the proxy
	// having spoken, and a blackholed address is precisely the case the
	// cross-check exists for, and precisely the one that repeats every
	// round.
	final := func(err error) bool {
		return errors.Is(err, naive.ErrNextHopUnreachable) && errors.Is(err, naive.ErrProxyAnswered)
	}
	firstCtx, cancelFirst := context.WithCancel(ctx)
	defer cancelFirst()
	first := make(chan error, 1)
	go func() { first <- s.probeAddress(firstCtx, member, destination, budget) }()
	stagger := time.NewTimer(s.probeStagger(member))
	defer stagger.Stop()
	var (
		err      error
		answered bool
	)
	select {
	case err = <-first:
		answered = true
		if err == nil || calledOff(err) || final(err) {
			return err
		}
	case <-stagger.C:
	}
	secondCtx, cancelSecond := context.WithCancel(ctx)
	defer cancelSecond()
	second := make(chan error, 1)
	// Through probeAddress as well: beside the first, a session that goes
	// away takes both with it, and the first is the one that may be
	// blackholed.
	go func() { second <- s.probeAddress(secondCtx, member, alternate, budget) }()
	var secondErr error
	if !answered {
		select {
		case err = <-first:
			if err == nil || calledOff(err) || final(err) {
				return err
			}
			secondErr = <-second
		case secondErr = <-second:
			if secondErr == nil {
				s.logger.Debug("member ", member.tag, " reached ", alternate, " while ", destination, " was still unanswered")
				return nil
			}
			if err = <-first; err == nil || final(err) {
				return err
			}
			if calledOff(err) {
				return err
			}
		}
	} else {
		secondErr = <-second
	}
	if secondErr != nil {
		if calledOff(secondErr) {
			return secondErr
		}
		// Both failed. A proxy that answered either of them is reachable,
		// whichever of the two answered first: read as silence, a refusal
		// from the first beside a blackholed second had what the member
		// carries ended (see gone), and the same two answers the other way
		// round kept it.
		if errors.Is(err, naive.ErrProxyAnswered) && !errors.Is(secondErr, naive.ErrProxyAnswered) {
			return err
		}
		return secondErr
	}
	s.logger.Debug("member ", member.tag, " could not reach ", destination,
		" but reached ", alternate, ": ", err)
	return nil
}

// probeStagger is how long the first reachability address may leave a probe
// unanswered before the second is asked beside it: four times the leg, which
// covers a session that has to be opened first, and the slack for the exit's
// own connect.
func (s *Smart) probeStagger(member *smartMember) time.Duration {
	local, measured := member.local()
	if !measured {
		return probeStaggerCold
	}
	return max(probeStaggerFactor*local+probeStaggerSlack, probeStaggerFloor)
}

// probeAddress is probeOnce, tried once more when the session it was on went
// away under it.
func (s *Smart) probeAddress(ctx context.Context, member *smartMember, destination M.Socksaddr, budget time.Duration) error {
	err := s.probeOnce(ctx, member, destination, budget)
	if errors.Is(err, net.ErrClosed) && ctx.Err() == nil {
		// The session the probe was on went away under it. On a network
		// change the member drops its own sessions just after this round
		// starts whenever this group comes first in the configuration, and
		// the streams in flight get one of two answers: ERR_ABORTED, which is
		// naive.ErrClosedLocally, or ERR_CONNECTION_CLOSED for a stream placed
		// on a session already draining — three to five of eight resets
		// condemned a healthy member that way. The second is also what a
		// server's FIN reads as, so it is not excused, only tried again: the
		// attempt lands on a fresh session, and its outcome is judged
		// like any other. net.ErrClosed is what every "session gone" answer
		// matches, ErrClosedLocally included; a refusal or a timeout does not,
		// so a node that is dead is not dialed twice for it.
		err = s.probeOnce(ctx, member, destination, budget)
	}
	return err
}

// probeOnce measures one member against one address, banking what comes back.
//
// The budget is derived from the member's own latency unless the caller gives
// one: a fixed budget either starves the distant nodes, whose cold handshake
// alone can exceed it, or waits far too long on the near ones.
func (s *Smart) probeOnce(ctx context.Context, member *smartMember, destination M.Socksaddr, budget time.Duration) error {
	derived := budget == 0
	if derived {
		budget = s.probeTimeout(member, destination)
	}
	probeCtx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()

	conn, err := member.outbound.DialContext(naive.WithProbe(probeCtx), N.NetworkTCP, destination)
	if err != nil {
		return err
	}
	defer conn.Close()

	measured, isMeasured := common.Cast[naive.MeasuredConn](conn)
	if !isMeasured {
		return nil
	}
	measurement, err := measured.Measure(probeCtx)
	if err != nil {
		return err
	}
	if !measurement.HasSpan {
		// A server that understands the extension always reports a span, for
		// its own probe address and for anywhere else. One that does not is a
		// stock naiveproxy: it tunnels perfectly well, but it cannot be ranked,
		// and every heartbeat against it will keep looking like a fault. Saying
		// so once is the difference between a diagnosable configuration and a
		// node that is mysteriously always unreachable.
		member.unsupported.Do(func() {
			s.logger.Warn("member ", member.tag,
				" does not report connect timings; the server does not support the smart extension")
		})
	}
	if !derived {
		// Given long enough to wait out a queue, so what it timed is the
		// queue: banked, ten seconds of it would sit in the chain window as
		// distance, and the window drops only its worst sample of eight.
		return nil
	}
	s.recordProbe(member, destination, measurement)
	return nil
}

// probeTimeout budgets a heartbeat: a cold connection costs a handshake on top
// of the round trip, and both scale with how far away the member is.
func (s *Smart) probeTimeout(member *smartMember, _ M.Socksaddr) time.Duration {
	// Budgeted for the legs this probe crosses, which is every leg up to the
	// last proxy whatever the address: a real one is dialed by the last proxy,
	// and the heartbeat address is answered by it — relays forward it to the
	// end of their chain for clients that say they budget it this way (smart
	// version 2; see protocol/naive). Budgeting a crossing on the near hop
	// alone is how a member whose interior had grown to three seconds would be
	// condemned every round for missing a deadline derived from its 132ms near
	// hop. A first proxy that answers the heartbeat itself — a direct exit, or
	// one that predates forwarding — costs nothing here: its interior is its
	// own routing, under a millisecond.
	leg, measured := member.local()
	if !measured {
		return probeTimeoutCold
	}
	local := leg
	timeout := local*probeTimeoutFactor + probeTimeoutFloor
	if timeout < probeTimeoutFloor {
		return probeTimeoutFloor
	}
	return timeout
}

func (s *Smart) markDown(member *smartMember, err error) {
	if calledOff(err) {
		return
	}
	// A refusal about one address is deliberately *not* filtered out here.
	// It was, briefly, and the cure was worse: forgiving every 502 means an
	// exit whose egress is gone answers "cannot reach it" for every destination
	// in the world and stays healthy for the life of the process, holding the
	// traffic of a group whose other members are fine. Which of the two a
	// refusal is cannot be told from the refusal — it is told by asking a second
	// independent address, which probeMember has already done by the time
	// anything reaches here. See reachabilityDestinations.
	if s.congested(member, err) {
		return
	}
	s.condemn(member, err)
	// A probe has now failed on a member that is down, whichever door
	// condemned it: this one, or reportFailure on sight a moment ago.
	s.settleCarried(member, err)
}

// settleCarried decides what becomes of the connections a member is carrying
// when a probe of it has failed and it is down.
//
// While something is still arriving through it they are left alone: its
// proxy answers nothing new, and what it carried before is none the worse
// for that. An exit whose connection table is full looks like this for as
// long as its old downloads last.
//
// So are they when the proxy answered the probe, with a refusal: an exit
// that can reach neither real address, a relay whose next hop is gone. The
// leg to it works, so a connection it can no longer carry it can end
// itself, and one it still can is not this end's to end.
//
// While one of them still has data waiting that its client has not taken,
// nobody can say; see outlast.
//
// Otherwise nothing is coming through it at all, and what it carries in
// silence is ended; see endCarried.
func (s *Smart) settleCarried(member *smartMember, err error) {
	switch {
	case !gone(member, err):
		s.afterTail(member, err)
	case unanswered(err) && member.draining():
		s.outlast(member)
	default:
		s.endCarried(member)
	}
}

// afterTail asks a member that is down again when the upload whose tail kept
// what it carries from being ended is over, if only that tail did (see
// smartMember.tailing). Left to the rechecks instead, a member condemned in
// the tail kept the connections it carried in silence until the next one
// came round: 42 s after its leg went dark on a loopback chain, where the
// tail ended at 23 s (test/e2e_chain_test.go, S12afterbusy). A member still
// moving data, or whose proxy answered, is left as it is.
func (s *Smart) afterTail(member *smartMember, err error) {
	now := time.Now()
	if member.outbound == nil || member.moving(now) || errors.Is(err, naive.ErrProxyAnswered) || !member.tailing(now) ||
		!member.tailWaiting.CompareAndSwap(false, true) {
		return
	}
	tail := time.Duration(member.uploadedAt() + int64(settleTimeout) - now.UnixNano())
	time.AfterFunc(max(tail, time.Millisecond), func() {
		member.tailWaiting.Store(false)
		// Whichever condemnation it is down for now: one that came after
		// this was set found it set and waits on it.
		if s.closed.Load() || member.healthy.Load() || s.paused() {
			return
		}
		if member.tailing(time.Now()) {
			// Uploading again since: that tail is waited for in turn.
			s.afterTail(member, err)
			return
		}
		s.confirmDown(member)
	})
}

// gone reports whether a probe's failure leaves nothing to show that a
// member which is down still carries anything: nothing is moving through
// it, the probe was not waiting behind an upload that has just ended (see
// smartMember.tailing), and its proxy did not answer it. See settleCarried.
func gone(member *smartMember, err error) bool {
	now := time.Now()
	return !member.moving(now) && !member.tailing(now) && !errors.Is(err, naive.ErrProxyAnswered)
}

// outlast settles what a probe's silence could not, for a member condemned
// while a connection through it still had data waiting to be read: whether
// it is dead, or behind a queue longer than the probe's budget.
//
// What tells the two apart is data arriving, and a read tells that only when
// the reader has caught up with the tunnel (see replayConn.behind). A client
// slower than the leg never does. Its download leaves megabytes waiting on
// this side, and while it reads them out the member may have gone dark, or
// may be filling the same queue as fast as before with new streams waiting
// seconds behind it; nothing on this side of the transport shows which. Read
// as delivering, which is how it was, the first held a dead member in service
// for as long as the backlog lasted: 20.7 s and 39.4 s on a loopback chain,
// and not condemned within 50 s in a third run (test/e2e_chain_test.go, S12).
// Read as dead, the second would reset every connection that had paused on a
// member that works.
//
// So neither. The member is out of service at once, since no new connection
// belongs on it in either case, and it is asked again with what a connection
// waits for its CONNECT, settleTimeout, which is longer than any queue
// measured. An answer lets it back in, with nothing it carried touched. No
// answer, or the backlog gone with an ordinary probe still unanswered, is a
// member that is dead, and what it still carries in silence is ended then.
// A refusal is neither: its proxy is there, and keeps what it carries.
func (s *Smart) outlast(member *smartMember) {
	if member.outbound == nil || !member.outlasting.CompareAndSwap(false, true) {
		return
	}
	downAt := member.downAt.Load()
	go func() {
		defer member.outlasting.Store(false)
		err := s.verdictWhile(member, func(time.Time) bool { return member.draining() })
		if s.closed.Load() || member.healthy.Load() || member.downAt.Load() != downAt || calledOff(err) {
			return
		}
		if err == nil {
			s.markUp(member)
			return
		}
		if gone(member, err) {
			s.endCarried(member)
		}
	}()
}

// verdictWhile is the long probe of a member whose silence may be a queue:
// both real addresses, given settleTimeout, for as long as busy holds.
//
// The patience is for data that keeps moving, and it ends when that does: a
// member that was congested and has since gone dark was given the whole
// thirty seconds per address all the same. Once busy has not held for a tick
// the long probe is called off and the member is asked again on a probe's
// ordinary budget, which is what it would have been judged on had it been
// quiet from the start.
func (s *Smart) verdictWhile(member *smartMember, busy func(time.Time) bool) error {
	ctx, cancel := context.WithCancelCause(s.ctx)
	defer cancel(nil)
	go func() {
		ticker := time.NewTicker(congestionGrace / 4)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-ticker.C:
				if !busy(now) {
					cancel(errWentQuiet)
					return
				}
			}
		}
	}()
	err := s.probeVerdict(ctx, member, reachabilityDestinations[0], settleTimeout)
	if err != nil && context.Cause(ctx) == errWentQuiet {
		err = s.probeVerdict(s.ctx, member, reachabilityDestinations[0], 0)
		if err != nil && !calledOff(err) && busy(time.Now()) {
			// Moving again: a queue after all, outwaited as before.
			err = s.probeVerdict(s.ctx, member, reachabilityDestinations[0], settleTimeout)
		}
	}
	return err
}

// endCarried ends the connections a condemned member is still carrying that
// went quiet with it, once another member is shown working.
//
// A condemnation moved new connections elsewhere and ended the UDP flows and
// the waits for a CONNECT, and left every connection past its proxy's answer
// where it was. A leg gone dark fails nothing, so each of those stayed open
// with its client sending into it and waiting: for the twenty seconds the
// transport takes to give a session up when the client is still writing, and
// for as long as the client cared to wait when it was only reading (measured
// on a loopback chain, test/e2e_chain_test.go S12: an idle connection and one
// exchanging lines were still open when their clients gave up at 30 s, and a
// download was told after 21.6 s). Ended here, the client is told at once and
// opens its next connection on a member that works.
//
// What is ended is narrow; settleCarried decides whether anything is. Only
// after a probe went unanswered, never on a member condemned on sight and not
// yet confirmed, nor on one whose silence may yet be a queue (see outlast).
// Only a connection whose read has been waiting on the tunnel for
// congestionGrace, so one still handing its client data it holds is left to
// finish, and found again by the rechecks, which come here too. And only once
// another member has been heard from after the condemnation, by traffic or by
// being asked now: when nothing answers anywhere it is this end's own network
// that is gone, the connections will come back with it, and there is nowhere
// better to send their clients meanwhile.
func (s *Smart) endCarried(member *smartMember) {
	if s.closed.Load() || member.healthy.Load() {
		return
	}
	conns := member.carried()
	if len(conns) == 0 {
		return
	}
	proven, witness := s.workingBeside(member)
	if proven {
		s.endQuiet(member, conns)
		return
	}
	// Not of a device going to sleep, which tears its network down: the
	// witness would fail for that and be condemned with it. See paused.
	if witness == nil || s.paused() || !member.ending.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer member.ending.Store(false)
		// The address its last proxy answers itself: whether this end's
		// network is there is all that is asked, and nothing leaves the
		// chain for it.
		if err := s.probeVerdict(s.ctx, witness, legProbe(witness), 0); err != nil {
			s.markDown(witness, err)
			return
		}
		if !s.closed.Load() && !member.healthy.Load() {
			s.endQuiet(member, member.carried())
		}
	}()
}

func (s *Smart) endQuiet(member *smartMember, conns []*replayConn) {
	now := time.Now().UnixNano()
	ended := 0
	for _, conn := range conns {
		if conn.endQuiet(now) {
			ended++
		}
	}
	if ended > 0 {
		s.logger.Info("member ", member.tag, " is unreachable: ended ", ended, " of the ", len(conns), " connections it was carrying")
	}
}

// workingBeside reports whether a member other than this one has been heard
// from since this one was condemned, and otherwise names one in service that
// could be asked.
func (s *Smart) workingBeside(member *smartMember) (proven bool, witness *smartMember) {
	since := member.downAt.Load()
	for _, group := range s.groups {
		for _, other := range group.members {
			if other == member || other.outbound == nil || !other.healthy.Load() {
				continue
			}
			if other.deliveredAt.Load() > since || other.tookAt.Load() > since || other.lastUsed.Load() > since || other.egressProvenAt.Load() > since {
				return true, nil
			}
			if witness == nil {
				witness = other
			}
		}
	}
	return false, witness
}

// calledOff reports a probe failure that is no reading of the member.
//
// Nobody was waiting for the answer, by the two routes that produce that: the
// probe was called off, or its tunnel was closed from this side. markDown is
// the second of the two doors a condemnation comes through — reportFailure is
// the other, and it has to draw the same line or the one that does not becomes
// the way a healthy node still gets taken out of service.
//
// Nor is a stream the proxy refused unprocessed: its session was closing for
// idleness as the probe arrived, which an idle member's heartbeat lands on now
// and then. The next round measures it again.
func calledOff(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, naive.ErrClosedLocally) || errors.Is(err, naive.ErrStreamRefused)
}

// congested reports — and says, once per episode — that a probe went
// unanswered on a member that is still moving data, which is a member too
// busy to answer in time rather than a dead one.
//
// Seen in production: one large download saturated the path through a
// group's only member, new streams on it waited thirty seconds for an answer,
// and the confirming probe ran out of its two-second budget. The member was
// condemned, the download moved to the next group and saturated that one, and
// then the next — three countries taken out one after another by a node that
// had been delivering the whole time. Moving the load cures nothing there: the
// queue is on whatever path carries it.
//
// Only silence is excused: the probe's own budget running out, or the bound on
// establishing the leg. A proxy that answered — refused, 502, 503 — or a leg
// that broke said something about the member, and is judged as before. And
// only for congestionGrace after the last payload arrived, or was taken from
// a write the leg had made wait (see smartMember.moving; an upload that fills
// its uplink holds a probe up exactly as the download did, and was condemned
// for it on the next probe every time: test/e2e_chain_test.go, S13up): a
// member that has really died stops both, and the first probe after that
// condemns it. One exception, since an upload's queue outlasts its writes:
// see smartMember.queueing. Nor for ever while it keeps delivering: each episode starts one probe
// that is given as long as a connection would wait, see outwait.
func (s *Smart) congested(member *smartMember, err error) bool {
	if !member.healthy.Load() || !unanswered(err) {
		return false
	}
	now := time.Now()
	upload := member.taking(now) || member.queueing(now)
	if !upload && !member.delivering(now) {
		return false
	}
	if upload {
		// An excuse earned by a download says nothing of a queue on the
		// way up; see smartMember.queueing.
		member.excusedAt.Store(now.UnixNano())
	}
	if member.congested.CompareAndSwap(false, true) {
		s.logger.Info("member ", member.tag, " is congested, not condemning: ", err)
		s.auditHealth(member, "congested", err)
	}
	// Every excuse, not only an episode's first: a long probe that was called
	// off ended without a verdict and left the episode open, and nothing else
	// would start another. outwaiting keeps it to one in flight.
	s.outwait(member)
	return true
}

// outwait bounds the congestion excuse: one probe per episode, given
// settleTimeout — what a connection waits for its CONNECT to be answered —
// for as long as the member keeps moving data or may have an upload's queue
// ahead of the probe (see verdictWhile), and condemning the member if it
// still hears nothing.
//
// The excuse alone had no end. A member whose old streams keep delivering
// while its new ones are never answered — an exit whose connection table is
// full, a provider dropping new SYNs — was excused on every probe for as long
// as one download lasted, and every new connection on it waited out the whole
// settle. Real bottleneck queues measured one to fifteen seconds; a member
// that answers nothing in thirty has already failed every connection placed
// on it in that time.
//
// Its failures go straight to condemn rather than through markDown, whose
// excuse is for a probe that ran out of a budget shorter than the queue. This
// one has outwaited any queue, so silence now is not congestion; and it went
// through probeVerdict, so the second address was asked with the same time to
// answer, and an exit that drops one of them is not condemned for it. A late
// answer ends the episode without being banked; see probeOnce. Nothing is done
// when the member has been condemned since it began, or condemned and let back
// in: what it heard is older than that verdict.
//
// recordProbe and a late answer both end an episode, so a download that keeps
// the path full starts one of these each time a probe is excused again.
func (s *Smart) outwait(member *smartMember) {
	if member.outbound == nil || !member.outwaiting.CompareAndSwap(false, true) {
		return
	}
	downAt := member.downAt.Load()
	go func() {
		defer member.outwaiting.Store(false)
		// An upload's queue outlasts its writes, so the long probe is not
		// called off when those stop; see smartMember.queueing.
		err := s.verdictWhile(member, func(now time.Time) bool { return member.moving(now) || member.queueing(now) })
		// An answer heard meanwhile ended the episode; what this probe heard is
		// older than it.
		if s.closed.Load() || !member.healthy.Load() || member.downAt.Load() != downAt || !member.congested.Load() {
			return
		}
		if err == nil {
			member.congested.Store(false)
			return
		}
		if !calledOff(err) {
			s.condemn(member, err)
			// It went quiet under the long probe, and an ordinary one has
			// gone unanswered since. Decided as for any probe of a member
			// that is down: one that outwaited thirty seconds of data still
			// arriving, or was refused, carries on with what it has, and one
			// whose connections still hold data their clients have not taken
			// is outlasted first. Ended here directly, those were reset on a
			// member that may only have been congested.
			s.settleCarried(member, err)
		}
	}()
}

// errWentQuiet ends a long probe whose member has stopped delivering, or
// being read from. See verdictWhile.
var errWentQuiet = errors.New("nothing is arriving any more")

// unanswered reports a failure that is silence: a deadline ran out with no
// status from the proxy. Both shapes it arrives in wrap context.DeadlineExceeded
// — a probe's budget expiring inside Measure, and errLegTimedOut — and neither
// carries ErrProxyAnswered, which every status does.
func unanswered(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, naive.ErrProxyAnswered)
}

// elsewhere reports whether a group other than the member's own has a member
// in service, which is where a connection ended on this one could go.
func (s *Smart) elsewhere(member *smartMember) bool {
	for _, group := range s.groups {
		if slices.Contains(group.members, member) {
			continue
		}
		if !group.down() {
			return true
		}
	}
	return false
}

// condemn takes a member out of service. markDown and reportFailure both come
// here, so a condemnation is recorded the same way whichever door it came
// through — including for the flap hold, which needs every one of them.
func (s *Smart) condemn(member *smartMember, err error) {
	if !member.healthy.CompareAndSwap(true, false) {
		return
	}
	member.previousDownAt.Store(member.downAt.Load())
	downAt := time.Now().UnixNano()
	member.downAt.Store(downAt)
	member.congested.Store(false)
	if s.ctx.Err() == nil && !s.closed.Load() {
		s.scheduleRechecks(member)
	}
	if member.heldDown(time.Unix(0, downAt), s.flapHold()) {
		// The rechecks inside the hold are skipped by it; this is the one at
		// its end.
		time.AfterFunc(s.flapHold(), func() {
			if !s.closed.Load() && !member.healthy.Load() && member.downAt.Load() == downAt {
				s.confirmDown(member)
			}
		})
	}
	member.udp.Interrupt(true)
	if s.elsewhere(member) {
		// With nowhere else to go the wait is left alone, as it always was:
		// ending it would trade a connection that may yet be answered for a
		// retry onto the same member.
		member.endWaits()
	}
	s.logger.Warn("member ", member.tag, " is unreachable: ", err)
	s.auditHealth(member, "down", err)
}
