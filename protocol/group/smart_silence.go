package group

import (
	"cmp"
	"errors"
	"io"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing-box/protocol/naive"
	M "github.com/sagernet/sing/common/metadata"
)

// Silence after the CONNECT: a tunnel the proxy answered, a TLS ClientHello
// sent down it, and nothing ever coming back — or the tunnel ended on it
// instead, which is the same finding reached sooner; see silenceWatch.cut.
//
// Everything else this outbound measures stops at the CONNECT. A race carries
// the ClientHello on every probe but decides on CONNECT timing, a refresh
// measures CONNECT alone, and a refusal is the proxy saying it could not dial.
// An exit that dials the destination perfectly well and is then ignored by it —
// a site that drops a datacenter range at the TLS layer, a filter between the
// exit and the destination that lets the SYN through — wins its races, is
// refreshed as healthy, and holds the destination for the whole snapshot
// lifetime while every connection to it hangs. Nothing could unselect it.
//
// The signal is borrowed from Surge's Smart Group, which counts a connection
// whose client sent payload and got nothing back within three seconds as a
// failure of that policy for the site. It is narrowed here in four ways, each
// because the unnarrowed form would move destinations on evidence this package
// does not accept elsewhere:
//
//   - Only an opening that is exactly one ClientHello arms the watch. A server
//     always answers one; plain HTTP uploads and client-speaks-first protocols
//     can be legitimately silent for as long as they like.
//   - A silence counts only when the member is shown to be working after the
//     connection was armed: another connection through it delivered payload or
//     had its CONNECT answered, or else a confirming probe of a real address
//     answered. Otherwise this end's own leg dropping would be blamed on the
//     destination.
//   - It takes silenceStreak silences in a row through one group, with no
//     answered handshake between them, to set the group aside — the same
//     standard as a confirmed latency anomaly.
//   - Setting aside is soft and retractable. The group stays selected and keeps
//     its legs; it is only passed over while another group can carry the port.
//     And when a second group goes silent for the same destination, the
//     destination is taken to be silent for everyone — Surge's "slow through X
//     as well" — both are lifted, and silence is ignored for it for a while. A
//     false positive costs at most one move there and one move back.
//
// All of it is memory-only, like the refusal cooldowns: a restart is a fresh
// chance.
const (
	// silenceStreak is how many handshakes in a row have to go unanswered
	// through one group before it is set aside for the destination.
	silenceStreak = anomalyStreak

	// silenceImmunity is how long a destination found silent through two
	// groups ignores silence, doubling on each further finding up to
	// silenceImmunityCap. It is a statement about the destination, so it has
	// to outlast the set-asides it lifted.
	silenceImmunity    = time.Hour
	silenceImmunityCap = 8 * time.Hour

	// silenceWaitCap bounds the wait for an answer; see armSilence.
	silenceWaitCap = 5 * time.Second
)

// silenceRun is one group's silence on one port of a destination: how many
// handshakes in a row went unanswered, and how many times in a row that set
// the group aside, which is what the next set-aside's length doubles from.
//
// last is when the latest strike was counted, in Unix nanoseconds. A silence on
// a connection opened before then belongs to the episode that strike already
// stands for: a page load opens half a dozen connections to a host at once,
// and one moment of an exit's path to it dropping packets would otherwise be
// a whole streak by itself. So a streak is silenceStreak separate attempts,
// each opened after the one before it had been found unanswered.
type silenceRun struct {
	strikes int
	blocks  int
	last    int64
}

type silenceOutcome int

const (
	silenceIgnored silenceOutcome = iota
	silenceCounted
	silenceSetAside
	silenceLifted
)

// silenceWatch waits for the first byte of a connection that sent a lone
// ClientHello down a tunnel the proxy had answered.
type silenceWatch struct {
	smart       *Smart
	key         string
	destination M.Socksaddr
	group       *smartGroup
	member      *smartMember
	// conn is the connection being watched and hello the ClientHello it
	// sent, for the rescue; see smart_rescue.go.
	conn  *replayConn
	hello []byte
	// armedAt is when the CONNECT had been answered and the watch began, in
	// Unix nanoseconds. Anything heard from the member after it is evidence
	// that the member was working while this connection was not answered.
	armedAt int64
	// path is Smart.pathEpoch when armed. A change of network underneath
	// tears the tunnels down, and a silence across one is about the old path.
	path  int64
	wait  time.Duration
	heard atomic.Bool
	// ended is the tunnel failing under the connection, before anything
	// arrived, in a way that says nothing about the destination: the session
	// to the proxy going, or any failure once the wait had already run out and
	// the silence was being judged as one.
	ended atomic.Bool
	// cutAt is when the far side ended the tunnel before anything arrived and
	// before the wait ran out, in Unix nanoseconds, and cause is the read
	// error that reported it; see cut. Zero for a silence. Both are written
	// before the goroutine that judges the cut starts.
	cutAt int64
	cause error
	timer *time.Timer
}

// armSilence starts watching a connection that has just settled on the tunnel
// it was dialed on, when what it sent before the answer was one ClientHello and
// nothing else. A hello split across writes counts once both halves arrived
// before the answer; one completed after it, or followed by anything, does not
// arm — both are rare, and missing a strike is the safe side.
func (c *replayConn) armSilence(measurement naive.ConnMeasurement) {
	c.access.Lock()
	hello := !c.overflowed && !c.closed && len(c.replay) > 0
	if hello {
		n, verdict := classifyHello(c.replay)
		hello = verdict == helloCarriable && n == len(c.replay)
	}
	// Capped, so that a write joining the buffer before it is dropped cannot
	// reach what the watch keeps.
	sent := c.replay[:len(c.replay):len(c.replay)]
	c.access.Unlock()
	if !hello || c.smart.closed.Load() {
		return
	}
	s := c.smart
	// What a server owes a hello is one round trip across the whole path, which
	// the CONNECT just measured. The floor is the settle suspicion's, so a near
	// destination is not judged on a scheduler hiccup, and twice the round trip
	// on top leaves room for a lost packet on a far one. It stops at
	// silenceWaitCap: past five seconds clients give up on a handshake and
	// close, which is no evidence, so a longer wait would only never strike.
	floor := cmp.Or(s.silenceAfter, settleSuspicion)
	wait := max(min(floor+2*measurement.RoundTrip, silenceWaitCap), floor)
	watch := &silenceWatch{
		smart:       s,
		key:         c.key,
		destination: c.destination,
		group:       c.group,
		member:      c.member,
		conn:        c,
		hello:       sent,
		armedAt:     time.Now().UnixNano(),
		path:        s.pathEpoch.Load(),
		wait:        wait,
	}
	watch.timer = time.AfterFunc(wait, watch.expired)
	// Stored under access, where Close sets closed: a Close landing after
	// the check above would otherwise find nothing to swap out, and the watch
	// would go on to judge a connection the caller had already dropped.
	c.access.Lock()
	if c.closed {
		c.access.Unlock()
		watch.timer.Stop()
		return
	}
	c.silence.Store(watch)
	c.access.Unlock()
}

// answered is the first byte arriving: the handshake was answered, and any run
// of silences through this group on this port is over.
func (w *silenceWatch) answered() {
	w.heard.Store(true)
	w.timer.Stop()
	w.smart.silenceAnswered(w.key, w.group.tag, w.destination.Port, w.armedAt)
}

// cut is the tunnel's read failing before anything arrived.
//
// A destination that ends the connection on a ClientHello — a firewall that
// rejects a datacenter range rather than dropping it, a filter on the exit's
// path that resets on the server name — is the destination this file exists
// for, telling us at once what a silent one leaves us to wait for. Nothing
// else notices it either: the CONNECT was answered, so it is no refusal, the
// race is won and every refresh passes. So a tunnel the far side ended is
// judged as a wait that ran out early, under every condition a silence is
// held to, and with two of its own:
//
//   - Only the stream ending counts. See endedByFarSide, and what it cannot
//     tell apart.
//   - The member has to be shown working after the cut, not near it: on a
//     connection cut within a moment of opening, "near" reaches back past the
//     CONNECT this connection's own answer arrived on.
//
// A tunnel failing once the wait has run out is the old rule's: the silence
// was judged, or is being, and the failure voids a strike still being
// confirmed and is no second one.
func (w *silenceWatch) cut(err error) {
	if !w.timer.Stop() || !endedByFarSide(err) {
		w.ended.Store(true)
		return
	}
	w.cutAt, w.cause = time.Now().UnixNano(), err
	// Confirming it may wait on a probe, and this is the caller's Read.
	go w.due()
}

// endedByFarSide reports whether a read error on an answered tunnel is the
// stream being ended from beyond this end's leg to the proxy: end of stream,
// and nothing else. Measured on real cronet through this package's naive
// inbound, over HTTP/2 and QUIC alike, a destination closing the connection
// and a destination resetting it both arrive as io.EOF, directly and through
// a relay (TestNaiveCut* in test/). Every other error — a session closed, reset or aborted, a protocol
// error, this end's engine closing, a network change — is about the session,
// which takes each stream on it along whatever it was connected to.
//
// Other naive servers were not measured; one that passes a reset on as a
// stream error is simply not covered.
//
// What it cannot tell apart is a proxy shutting down in order: over HTTP/2
// that ends its streams with the same io.EOF. A relay that loses its next hop
// reads the same from here, over HTTP/2 and QUIC alike
// (TestNaiveCutRelayLosesNextHop). A proxy still down when the
// confirming probe asks is condemned instead, and no strike is filed; one
// back up by then costs a strike on each destination it caught between the
// CONNECT and the first byte, which the next answered handshake clears. It is
// the streak, and the spacing between its attempts, that keeps a restart from
// moving anything — the same thing that keeps one moment of loss from it.
func endedByFarSide(err error) bool {
	return errors.Is(err, io.EOF)
}

// judgedAt is when the handshake was found unanswered: the cut, or the wait
// running out.
func (w *silenceWatch) judgedAt() int64 {
	if w.cutAt != 0 {
		return w.cutAt
	}
	return w.dueAt()
}

// dueAt is when the wait runs out, or would have.
func (w *silenceWatch) dueAt() int64 {
	return w.armedAt + int64(w.wait)
}

// abandon is the caller closing the connection. Before the watch fell due it
// is no evidence of anything — a browser dropping a speculative connection
// looks exactly like this. After, the silence was already observed and is
// judged as it stands.
func (w *silenceWatch) abandon() {
	w.timer.Stop()
}

// expired is the wait running out with nothing heard. Whether that is a strike
// against the group is due's to judge, on everything it asks for; the
// connection itself is still waiting either way, and is offered a way out
// beside the judging. See rescue.
func (w *silenceWatch) expired() {
	go w.rescue()
	w.due()
}

// due runs when the wait is over with nothing heard, or the tunnel was cut
// before it was.
func (w *silenceWatch) due() {
	s, member := w.smart, w.member
	if !w.unheard() || !member.healthy.Load() || member.congested.Load() || member.downAt.Load() > w.armedAt {
		// Down, congested, or condemned at some point during the wait and
		// let back in since: the member explains the silence by itself.
		return
	}
	entry := s.cache.load(w.key)
	if entry == nil || !entry.silenceMatters(w.group.tag, w.destination.Port, member, w.armedAt, time.Now()) {
		// Nothing to file it against, the destination is immune, the group
		// is already set aside here and was only used for want of another,
		// or a strike already stands for the episode this belongs to.
		return
	}
	// A silence asks for the member working up to the end of the wait; see
	// workingSince. A cut asks for it after the cut itself: see cut.
	since := w.dueAt() - int64(congestionGrace)
	if w.cutAt != 0 {
		since = w.cutAt
	}
	if !s.workingSince(member, since) || !w.unheard() {
		return
	}
	s.strikeSilence(w)
}

func (w *silenceWatch) unheard() bool {
	s := w.smart
	return !s.closed.Load() && !w.heard.Load() && !w.ended.Load() && s.pathEpoch.Load() == w.path
}

// workingSince reports whether the member is shown to have been working after
// at: traffic through it delivered payload or had a CONNECT answered, or else a
// confirming probe of a real address answered. The caller passes the end of
// the wait less congestionGrace, not its start: on a busy member something is
// delivered within moments of any connection opening, which says nothing about
// this end's leg dropping two seconds later. The probe is the one
// confirmDown runs, against 1.1.1.1 and cross-checked against 9.9.9.9, so it
// proves this end's leg, any chain, and the exit's egress — everything except
// the exit's leg to this one destination, which is what the silence is filed
// against anyway.
//
// The probe is a single flight per member that every silence waiting on it
// shares, and it takes a probe slot without waiting for one: with none free the
// silence is dropped rather than queued, since a strike missed costs nothing.
// Its failure is judged as any confirming probe's is, which can condemn the
// member; a probe excused as congestion proves nothing either way.
func (s *Smart) workingSince(member *smartMember, at int64) bool {
	if member.deliveredAt.Load() > at || member.lastUsed.Load() > at || member.egressProvenAt.Load() > at {
		return true
	}
	if member.outbound == nil {
		return false
	}
	member.egressAccess.Lock()
	check := member.egressCheck
	if check == nil {
		select {
		case s.slots() <- struct{}{}:
		default:
			member.egressAccess.Unlock()
			return false
		}
		check = &egressCheck{done: make(chan struct{})}
		member.egressCheck = check
		go s.checkEgress(member, check)
	}
	member.egressAccess.Unlock()
	select {
	case <-check.done:
		return check.ok
	case <-s.ctx.Done():
		return false
	}
}

// egressCheck is one confirming probe that silences are waiting on.
type egressCheck struct {
	done chan struct{}
	ok   bool
}

func (s *Smart) checkEgress(member *smartMember, check *egressCheck) {
	defer func() { <-s.slots() }()
	downAt := member.downAt.Load()
	err := s.probeVerdict(s.ctx, member, reachabilityDestinations[0], 0)
	if err != nil {
		s.markDown(member, err)
	}
	ok := err == nil && member.healthy.Load() && member.downAt.Load() == downAt && !member.congested.Load()
	if ok {
		member.egressProvenAt.Store(time.Now().UnixNano())
	}
	member.egressAccess.Lock()
	check.ok = ok
	member.egressCheck = nil
	member.egressAccess.Unlock()
	close(check.done)
}

// strikeSilence counts one confirmed silence against the group.
func (s *Smart) strikeSilence(w *silenceWatch) {
	now := time.Now()
	port := w.destination.Port
	var (
		outcome silenceOutcome
		strikes int
		other   string
	)
	s.cache.update(w.key, func(entry *destinationEntry) *destinationEntry {
		// Read again at the last moment: the tunnel failing or the network
		// changing while the silence was confirmed voids it. An answer
		// meanwhile is handled on the entry; see silenceAnswered.
		if entry != nil && w.unheard() {
			strikes, outcome, other = entry.strikeSilence(w.group.tag, port, w.member, w.armedAt, w.judgedAt(), w.dueAt(), now)
		}
		return entry
	})
	destination := w.destination.String()
	// What the last of them was: a wait that ran out, or a tunnel ended
	// that long after the CONNECT.
	elapsed, last, failed := w.wait, "", ""
	if w.cutAt != 0 {
		elapsed, failed = time.Duration(w.cutAt-w.armedAt), w.cause.Error()
		last = ", the last ended after " + short(elapsed) + ": " + failed
	}
	switch outcome {
	case silenceCounted:
		if w.cutAt != 0 {
			s.logger.Debug("handshake with ", destination, " through ", w.group.tag, "/", w.member.tag,
				" ended unanswered after ", short(elapsed), ": ", w.cause, " (", strikes, " in a row)")
		} else {
			s.logger.Debug("no answer to a handshake with ", destination, " through ", w.group.tag, "/", w.member.tag,
				" in ", short(w.wait), " (", strikes, " in a row)")
		}
	case silenceSetAside:
		s.logger.Info("set aside ", w.group.tag, " for ", destination, ": ", strikes,
			" handshakes in a row through ", w.member.tag, " went unanswered", last, "; new connections use another group")
		s.auditSilence(w.key, destination, "", w.group.tag, w.member.tag, "silent", elapsed, failed)
	case silenceLifted:
		s.logger.Info(destination, " is silent through ", other, " as well, so it is taken to be the destination: ",
			"lifting the set-aside on both, ignoring silence for it for a while")
		s.auditSilence(w.key, destination, other, w.group.tag, w.member.tag, "lifted", elapsed, failed)
	}
}

// silenceAnswered clears a run of silences once a handshake through the group
// was answered, and takes back a lift the answered connection's own strike
// made. The entry is looked at before the cache is locked: nearly every
// answered handshake has nothing to clear.
//
// The answer is noted on the entry first, which is what orders it against a
// strike still being confirmed: one whose wait ran out before the answer is
// dropped when it lands (see destinationEntry.answered), and one that landed first
// is visible to the check here and cleared. That holds for an answer on this
// connection and on any other through the group alike.
func (s *Smart) silenceAnswered(key string, tag string, port uint16, armedAt int64) {
	entry := s.cache.load(key)
	if entry == nil {
		return
	}
	now := time.Now().UnixNano()
	pending := entry.noteAnswer(tag, port, armedAt, now)
	if current := s.cache.load(key); current != nil && current != entry {
		// Replaced since the load, possibly after carryCooldowns copied
		// what the note went into.
		pending = current.noteAnswer(tag, port, armedAt, now) || pending
	}
	if !pending {
		return
	}
	s.cache.update(key, func(entry *destinationEntry) *destinationEntry {
		if entry != nil {
			entry.clearSilence(tag, port, armedAt)
		}
		return entry
	})
}

// silenceMatters reports whether a silence through this group on this port,
// on a connection armed at armedAt, is still worth confirming: the destination
// is not immune, the group is not already set aside for it, and no strike
// already stands for the episode the connection was opened in. The last is
// what strikeSilence would find anyway; finding it here is what keeps a client
// retrying against a destination that ends every connection from spending a
// confirming probe on each retry, when a silence could only ever ask for one
// per wait.
func (e *destinationEntry) silenceMatters(tag string, port uint16, member *smartMember, armedAt int64, now time.Time) bool {
	e.access.Lock()
	defer e.access.Unlock()
	if now.Before(e.silentImmuneUntil) {
		return false
	}
	key := cooldownKey{tag, port}
	if c, found := e.silent[key]; found && c.applies(member, now) {
		return false
	}
	run, held := e.silences[key]
	return !held || armedAt > run.last
}

// strikeSilence records one confirmed silence and reports what it led to.
//
// judgedAt is when the handshake was found unanswered and dueAt when its wait
// ran out. They differ for a cut, which is found in one round trip: an answer
// is ordered against the first, and the next attempt has to be opened after
// the second. A destination that ends connections answers a retry as fast as
// the client makes it, so on the cut's own time a burst of retries inside a
// two-second fault — a deploy, a balancer with nothing behind it — would be a
// whole streak. Held to the cadence of a silence, a streak takes what it
// always took: three attempts, each opened a full wait after the last.
func (e *destinationEntry) strikeSilence(tag string, port uint16, member *smartMember, armedAt int64, judgedAt int64, dueAt int64, now time.Time) (int, silenceOutcome, string) {
	e.access.Lock()
	defer e.access.Unlock()
	if now.Before(e.silentImmuneUntil) {
		return 0, silenceIgnored, ""
	}
	key := cooldownKey{tag, port}
	if c, found := e.silent[key]; found {
		if c.applies(member, now) {
			return 0, silenceIgnored, ""
		}
		if now.Before(c.until) {
			// Voided by a change of member or a condemnation since: the
			// strikes behind it are now put down to the member, so the next
			// set-aside has to be earned from nothing.
			delete(e.silent, key)
			delete(e.silences, key)
		}
	}
	if e.silences == nil {
		e.silences = make(map[cooldownKey]silenceRun)
	}
	if answered, found := e.answered[key]; found && answered >= judgedAt {
		// A handshake through the group was answered after this one was
		// found unanswered, so it is not part of a run; see silenceAnswered.
		return 0, silenceIgnored, ""
	}
	run, held := e.silences[key]
	if held && armedAt <= run.last {
		return run.strikes, silenceIgnored, ""
	}
	if !held && len(e.silences) >= cooldownKeysCap {
		// The same bound as the refusals, and the same ponytail: runs with no
		// set-aside in force go first; with none, this silence is not
		// remembered.
		for stale := range e.silences {
			if c, blocked := e.silent[stale]; !blocked || !now.Before(c.until) {
				delete(e.silences, stale)
				delete(e.silent, stale)
			}
		}
		if len(e.silences) >= cooldownKeysCap {
			return 0, silenceIgnored, ""
		}
	}
	run.strikes++
	run.last = dueAt
	if run.strikes < silenceStreak {
		e.silences[key] = run
		return run.strikes, silenceCounted, ""
	}
	for otherKey, c := range e.silent {
		if otherKey.port != port || otherKey.tag == tag || !now.Before(c.until) ||
			c.by != nil && c.by.downAt.Load() > c.filed {
			// A set-aside its member's condemnation already voided says
			// nothing about the destination.
			continue
		}
		// Silent through a second group: the destination is what is not
		// answering, and moving it again would only tour the exits. What the
		// lift undoes is kept, for the striking connection's own answer to put
		// back should it turn up late after all.
		e.lift = &silenceLift{
			key: key, armedAt: armedAt,
			other: otherKey, otherBlock: c, otherRun: e.silences[otherKey],
			immuneUntil: e.silentImmuneUntil, immuneFor: e.silentImmuneFor,
		}
		delete(e.silent, otherKey)
		delete(e.silences, otherKey)
		delete(e.silences, key)
		e.silentImmuneFor = min(max(2*e.silentImmuneFor, silenceImmunity), silenceImmunityCap)
		e.silentImmuneUntil = now.Add(e.silentImmuneFor)
		return run.strikes, silenceLifted, otherKey.tag
	}
	run.blocks++
	// One short of the streak, so that once the set-aside is over a single
	// further silence sets it aside again and a single answer clears it.
	run.strikes = silenceStreak - 1
	e.silences[key] = run
	if e.silent == nil {
		e.silent = make(map[cooldownKey]cooldown)
	}
	e.silent[key] = cooldown{until: now.Add(cooldownAfter(run.blocks)), by: member, filed: now.UnixNano()}
	return silenceStreak, silenceSetAside, ""
}

// silenceLift is what a lift removed, kept so that a late answer on the
// connection whose strike made it can put it back: a late answer takes back a
// strike, and the lift was that strike's doing.
type silenceLift struct {
	key         cooldownKey
	armedAt     int64
	other       cooldownKey
	otherBlock  cooldown
	otherRun    silenceRun
	immuneUntil time.Time
	immuneFor   time.Duration
}

// noteAnswer records a handshake through the group answered at now, and
// reports whether there is anything for the answer to clear: a run, or a lift
// made by the strike of the connection armed at armedAt.
func (e *destinationEntry) noteAnswer(tag string, port uint16, armedAt int64, now int64) bool {
	e.access.Lock()
	defer e.access.Unlock()
	key := cooldownKey{tag, port}
	if _, held := e.answered[key]; !held && len(e.answered) >= cooldownKeysCap {
		// Only an answer later than a strike's wait matters to it, and no
		// strike is confirmed for anywhere near a minute.
		for stale, at := range e.answered {
			if now-at > int64(time.Minute) {
				delete(e.answered, stale)
			}
		}
	}
	if _, held := e.answered[key]; held || len(e.answered) < cooldownKeysCap {
		if e.answered == nil {
			e.answered = make(map[cooldownKey]int64, 1)
		}
		e.answered[key] = now
	}
	_, running := e.silences[key]
	return running || e.lift != nil && e.lift.key == key && e.lift.armedAt == armedAt
}

// clearSilence ends a group's run on a port, and its set-aside with it: a
// handshake through it, on the connection armed at armedAt, has just been
// answered. When that connection's own strike lifted another group's
// set-aside, the lift is undone.
func (e *destinationEntry) clearSilence(tag string, port uint16, armedAt int64) {
	e.access.Lock()
	defer e.access.Unlock()
	key := cooldownKey{tag, port}
	delete(e.silences, key)
	delete(e.silent, key)
	lift := e.lift
	if lift == nil || lift.key != key || lift.armedAt != armedAt {
		return
	}
	e.lift = nil
	e.silentImmuneUntil, e.silentImmuneFor = lift.immuneUntil, lift.immuneFor
	if !time.Now().Before(lift.otherBlock.until) {
		return
	}
	if _, refiled := e.silent[lift.other]; refiled {
		return
	}
	if e.silent == nil {
		e.silent = make(map[cooldownKey]cooldown, 1)
	}
	if e.silences == nil {
		e.silences = make(map[cooldownKey]silenceRun, 1)
	}
	e.silent[lift.other] = lift.otherBlock
	e.silences[lift.other] = lift.otherRun
}

// silenced reports whether a group is set aside on this port, judged for the
// member the group would use, as a refusal is.
func (e *destinationEntry) silenced(tag string, port uint16, member *smartMember, now time.Time) bool {
	e.access.Lock()
	defer e.access.Unlock()
	c, found := e.silent[cooldownKey{tag, port}]
	return found && c.applies(member, now)
}

// silencedOnAnyPort is silenced for the state dump, which is per host.
func (e *destinationEntry) silencedOnAnyPort(tag string, member *smartMember, now time.Time) bool {
	e.access.Lock()
	defer e.access.Unlock()
	for key, c := range e.silent {
		if key.tag == tag && c.applies(member, now) {
			return true
		}
	}
	return false
}

// holdSilenced keeps the legs of every group set aside on previous in the
// snapshot replacing it.
//
// A set-aside group is not raced while another group can carry the port, so a
// refresh leaves it out, and carryOver keeps a group that sat out for one round
// only. On a busy destination two refreshes fit well inside one set-aside, and
// the group would come back from it with no leg — unscorable, the selection
// moved for good, on what was meant to be a pause. Held here instead, for as
// long as the set-aside lasts, it comes back exactly as it left.
//
// Runs inside the cache update that publishes the snapshot, against the live
// entry, so it sees set-asides filed while the round ran.
func (e *destinationEntry) holdSilenced(previous *destinationEntry, now time.Time) {
	if previous == nil {
		return
	}
	previous.access.Lock()
	defer previous.access.Unlock()
	for key, c := range previous.silent {
		if !now.Before(c.until) {
			continue
		}
		tag := key.tag
		if _, measured := e.Remote[tag]; measured {
			continue
		}
		remote, hasRemote := previous.Remote[tag]
		local, hasLocal := previous.Path[tag]
		if !hasRemote || len(remote) == 0 || !hasLocal {
			continue
		}
		if e.Remote == nil {
			e.Remote = make(map[string]remoteWindow, 1)
		}
		if e.Path == nil {
			e.Path = make(map[string]time.Duration, 1)
		}
		if e.Carried == nil {
			e.Carried = make(map[string]bool, 1)
		}
		e.Remote[tag], e.Path[tag], e.Carried[tag] = remote, local, true
		if raced, known := previous.Members[tag]; known {
			if e.Members == nil {
				e.Members = make(map[string]string, 1)
			}
			e.Members[tag] = raced
		}
	}
}

// auditSilence records a group set aside for a destination ("silent") or the
// set-aside lifted because the destination was silent through another group as
// well ("lifted", with that group as from). failed is what ended the tunnel
// when the handshake that decided it was cut rather than left to its wait.
func (s *Smart) auditSilence(key string, destination string, from string, tag string, member string, to string, wait time.Duration, failed string) {
	if s.audit == nil {
		return
	}
	s.audit.note(key, destination)
	s.audit.write(auditRecord{
		Time:        time.Now(),
		Type:        auditTypeSilence,
		Destination: destination,
		Key:         key,
		From:        from,
		To:          to,
		Elapsed:     short(wait),
		Groups:      []auditLeg{{Tag: tag, Member: member, Failed: failed}},
	})
}
