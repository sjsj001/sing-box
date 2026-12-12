package group

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"io"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/protocol/naive"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/stretchr/testify/require"
)

// silentTunnel is a tunnel the proxy answered, whose destination answers a
// handshake only when the test says so.
type silentTunnel struct {
	net.Conn
	answer    chan []byte
	broken    chan error
	closeOnce sync.Once
	closed    chan struct{}
}

func newSilentTunnel() *silentTunnel {
	return &silentTunnel{answer: make(chan []byte, 1), broken: make(chan error, 1), closed: make(chan struct{})}
}

func (c *silentTunnel) Read(p []byte) (int, error) {
	select {
	case b := <-c.answer:
		return copy(p, b), nil
	case err := <-c.broken:
		return 0, err
	case <-c.closed:
		return 0, net.ErrClosed
	}
}

func (c *silentTunnel) Write(p []byte) (int, error)      { return len(p), nil }
func (c *silentTunnel) Close() error                     { c.closeOnce.Do(func() { close(c.closed) }); return nil }
func (c *silentTunnel) WaitReady(context.Context) error  { return nil }
func (c *silentTunnel) SetDeadline(time.Time) error      { return nil }
func (c *silentTunnel) SetReadDeadline(time.Time) error  { return nil }
func (c *silentTunnel) SetWriteDeadline(time.Time) error { return nil }

func (c *silentTunnel) Measure(context.Context) (naive.ConnMeasurement, error) {
	return naive.ConnMeasurement{RoundTrip: ms(50)}, nil
}

// probedOutbound answers every probe at once.
type probedOutbound struct {
	adapter.Outbound
	count int
	mu    sync.Mutex
}

func (o *probedOutbound) Network() []string { return []string{N.NetworkTCP} }

func (o *probedOutbound) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	o.mu.Lock()
	o.count++
	o.mu.Unlock()
	return &answeredProbe{}, nil
}

type answeredProbe struct{ silentTunnel }

func (c *answeredProbe) Close() error { return nil }
func (c *answeredProbe) Measure(context.Context) (naive.ConnMeasurement, error) {
	return naive.ConnMeasurement{RoundTrip: ms(20), HasSpan: true}, nil
}

type silenceFixture struct {
	smart  *Smart
	groups map[string]*smartGroup
	hello  []byte
}

const silenceKey = "silent.example"

var silenceDestination = M.ParseSocksaddr("silent.example:443")

// newSilenceFixture is two groups, a selected and b behind it, with a
// snapshot for the destination that scores both.
func newSilenceFixture(t *testing.T, hello []byte) *silenceFixture {
	t.Helper()
	a := &smartGroup{tag: "a", members: []*smartMember{newMember("a-1", ms(30))}}
	b := &smartGroup{tag: "b", members: []*smartMember{newMember("b-1", ms(40))}}
	smart := &Smart{
		ctx:    context.Background(),
		logger: logger.NOP(),
		alpha:  testAlpha,
		cache:  newSmartCache(context.Background(), "smart"),
		groups: []*smartGroup{a, b},
		// These are about how a silence is judged; smart_rescue_test.go
		// turns the rescue back on.
		rescueOff: true,
	}
	smart.cache.update(silenceKey, func(*destinationEntry) *destinationEntry {
		return &destinationEntry{
			Remote:   map[string]remoteWindow{"a": {ms(10)}, "b": {ms(30)}},
			Path:     map[string]time.Duration{"a": ms(30), "b": ms(40)},
			Selected: "a",
			RacedAt:  time.Now(),
		}
	})
	return &silenceFixture{smart: smart, groups: map[string]*smartGroup{"a": a, "b": b}, hello: hello}
}

// open writes opening onto a fresh tunnel through group and reads until the
// tunnel has settled, which is when the watch is armed.
func (f *silenceFixture) open(t *testing.T, group string, opening []byte) (*replayConn, *silentTunnel) {
	t.Helper()
	tunnel := newSilentTunnel()
	g := f.groups[group]
	conn := &replayConn{
		Conn:        tunnel,
		smart:       f.smart,
		destination: silenceDestination,
		key:         silenceKey,
		group:       g,
		member:      g.members[0],
	}
	_, err := conn.Write(opening)
	require.NoError(t, err)
	go conn.Read(make([]byte, 64))
	synctest.Wait()
	return conn, tunnel
}

// silenceWait is the wait for a 50ms CONNECT: the floor, and twice that.
const silenceWait = settleSuspicion + 100*time.Millisecond

// silence runs one connection through group into its wait and past it, with
// another connection through the member delivering near its end.
func (f *silenceFixture) silence(t *testing.T, group string) {
	t.Helper()
	conn, _ := f.open(t, group, f.hello)
	require.NotNil(t, conn.silence.Load(), "a lone hello arms the watch")
	f.deliverBeforeDue(group)
	time.Sleep(time.Minute)
	synctest.Wait()
	conn.Close()
}

// deliverBeforeDue has the group's member deliver on another connection half
// a second before a connection opened now falls due.
func (f *silenceFixture) deliverBeforeDue(group string) {
	time.Sleep(silenceWait - 500*time.Millisecond)
	f.groups[group].members[0].noteDelivered()
}

func (e *destinationEntry) hasSilence(tag string, port uint16) bool {
	e.access.Lock()
	defer e.access.Unlock()
	_, found := e.silences[cooldownKey{tag, port}]
	return found
}

func (f *silenceFixture) entry() *destinationEntry { return f.smart.cache.load(silenceKey) }

func (f *silenceFixture) offered(t *testing.T) []string {
	t.Helper()
	var tags []string
	for _, c := range f.smart.candidates(f.entry(), 443, time.Now()) {
		tags = append(tags, c.tag)
	}
	return tags
}

func (f *silenceFixture) strikes(group string) int {
	entry := f.entry()
	entry.access.Lock()
	defer entry.access.Unlock()
	return entry.silences[cooldownKey{group, 443}].strikes
}

func TestUnansweredHandshakesSetTheGroupAside(t *testing.T) {
	hello := goClientHello(t)
	synctest.Test(t, func(t *testing.T) {
		f := newSilenceFixture(t, hello)
		f.silence(t, "a")
		f.silence(t, "a")
		require.Equal(t, []string{"a", "b"}, f.offered(t), "two silences are not a streak")
		f.silence(t, "a")
		require.Equal(t, []string{"b"}, f.offered(t))
		require.Equal(t, "a", f.entry().selected(),
			"setting aside is not a switch: the destination comes back when it ends")

		// The set-aside runs out on the refusal schedule, and one further
		// silence is enough to set it aside again.
		time.Sleep(destinationFailureCooldown)
		require.Equal(t, []string{"a", "b"}, f.offered(t))
		f.silence(t, "a")
		require.Equal(t, []string{"b"}, f.offered(t))
	})
}

func TestSilencesOpenedTogetherAreOneEpisode(t *testing.T) {
	hello := goClientHello(t)
	synctest.Test(t, func(t *testing.T) {
		// A page load opens several connections at once; one moment of an
		// exit's path dropping packets is one strike, not a streak.
		f := newSilenceFixture(t, hello)
		var conns []*replayConn
		for range silenceStreak {
			conn, _ := f.open(t, "a", f.hello)
			conns = append(conns, conn)
		}
		f.deliverBeforeDue("a")
		time.Sleep(time.Minute)
		synctest.Wait()
		require.Equal(t, 1, f.strikes("a"))
		require.Equal(t, []string{"a", "b"}, f.offered(t))
		for _, conn := range conns {
			conn.Close()
		}
	})
}

func TestAnAnsweredHandshakeEndsTheRun(t *testing.T) {
	hello := goClientHello(t)
	synctest.Test(t, func(t *testing.T) {
		f := newSilenceFixture(t, hello)
		f.silence(t, "a")
		f.silence(t, "a")
		conn, tunnel := f.open(t, "a", f.hello)
		tunnel.answer <- []byte{0x16, 0x03, 0x03}
		synctest.Wait()
		require.Nil(t, conn.silence.Load())
		require.False(t, f.entry().hasSilence("a", 443), "an answer clears the run")
		time.Sleep(time.Minute)
		synctest.Wait()
		conn.Close()
		f.silence(t, "a")
		f.silence(t, "a")
		require.Equal(t, []string{"a", "b"}, f.offered(t))
	})
}

func TestOnlyALoneHelloIsWatched(t *testing.T) {
	hello := goClientHello(t)
	synctest.Test(t, func(t *testing.T) {
		f := newSilenceFixture(t, hello)
		for _, opening := range [][]byte{
			[]byte("GET / HTTP/1.1\r\nHost: silent.example\r\n\r\n"),
			append(append([]byte(nil), hello...), 0x17, 0x03, 0x03, 0, 1, 0),
			hello[:len(hello)/2],
		} {
			conn, _ := f.open(t, "a", opening)
			require.Nil(t, conn.silence.Load())
			conn.Close()
		}
		// A hello split across two writes before the answer is still one.
		tunnel := newSilentTunnel()
		group := f.groups["a"]
		conn := &replayConn{Conn: tunnel, smart: f.smart, destination: silenceDestination, key: silenceKey,
			group: group, member: group.members[0]}
		_, _ = conn.Write(hello[:10])
		_, _ = conn.Write(hello[10:])
		go conn.Read(make([]byte, 64))
		synctest.Wait()
		require.NotNil(t, conn.silence.Load())
		conn.Close()
	})
}

func TestAConnectionClosedBeforeItsWaitIsNoEvidence(t *testing.T) {
	hello := goClientHello(t)
	synctest.Test(t, func(t *testing.T) {
		// A browser dropping a speculative connection.
		f := newSilenceFixture(t, hello)
		for range silenceStreak + 1 {
			conn, _ := f.open(t, "a", f.hello)
			// Evidence that would count, so that only the close stands
			// between this and a strike.
			f.deliverBeforeDue("a")
			conn.Close()
			time.Sleep(time.Minute)
			synctest.Wait()
		}
		require.False(t, f.entry().hasSilence("a", 443))
	})
}

func TestSilenceWithNothingShowingTheMemberWorksIsNotCounted(t *testing.T) {
	hello := goClientHello(t)
	synctest.Test(t, func(t *testing.T) {
		// The members have no outbound to probe and nothing else delivers:
		// this end's own leg could be what went quiet.
		f := newSilenceFixture(t, hello)
		for range silenceStreak {
			conn, _ := f.open(t, "a", f.hello)
			time.Sleep(time.Minute)
			synctest.Wait()
			conn.Close()
		}
		require.False(t, f.entry().hasSilence("a", 443))
	})
}

func TestAProbeThatAnswersConfirmsTheSilence(t *testing.T) {
	hello := goClientHello(t)
	synctest.Test(t, func(t *testing.T) {
		f := newSilenceFixture(t, hello)
		outbound := &probedOutbound{}
		f.groups["a"].members[0].outbound = outbound
		for range silenceStreak {
			conn, _ := f.open(t, "a", f.hello)
			time.Sleep(time.Minute)
			synctest.Wait()
			conn.Close()
		}
		require.Equal(t, []string{"b"}, f.offered(t))
		require.Equal(t, silenceStreak, outbound.count, "one confirming probe per silence")
	})
}

func TestSilenceAcrossANetworkChangeIsNotCounted(t *testing.T) {
	hello := goClientHello(t)
	synctest.Test(t, func(t *testing.T) {
		f := newSilenceFixture(t, hello)
		conn, _ := f.open(t, "a", f.hello)
		f.deliverBeforeDue("a")
		f.smart.pathEpoch.Add(1)
		time.Sleep(time.Minute)
		synctest.Wait()
		conn.Close()
		require.False(t, f.entry().hasSilence("a", 443))
	})
}

func TestSilentThroughASecondGroupLiftsBoth(t *testing.T) {
	hello := goClientHello(t)
	synctest.Test(t, func(t *testing.T) {
		f := newSilenceFixture(t, hello)
		for range silenceStreak {
			f.silence(t, "a")
		}
		require.Equal(t, []string{"b"}, f.offered(t))
		for range silenceStreak {
			f.silence(t, "b")
		}
		// The destination is what is silent. Nothing is set aside, the
		// selection never moved, and further silences are ignored rather
		// than touring the exits.
		require.Equal(t, []string{"a", "b"}, f.offered(t))
		require.Equal(t, "a", f.entry().selected())
		for range silenceStreak {
			f.silence(t, "a")
		}
		require.Equal(t, []string{"a", "b"}, f.offered(t))
		require.False(t, f.entry().hasSilence("a", 443))

		time.Sleep(silenceImmunity)
		for range silenceStreak {
			f.silence(t, "a")
		}
		require.Equal(t, []string{"b"}, f.offered(t), "immunity ends")
	})
}

func TestASetAsideGroupIsOfferedWhenNothingElseIs(t *testing.T) {
	hello := goClientHello(t)
	synctest.Test(t, func(t *testing.T) {
		f := newSilenceFixture(t, hello)
		for range silenceStreak {
			f.silence(t, "a")
		}
		f.groups["b"].members[0].healthy.Store(false)
		require.Equal(t, []string{"a"}, f.offered(t), "softer than a refusal")

		// Used for want of another and answered: the set-aside is over.
		f.groups["b"].members[0].healthy.Store(true)
		conn, tunnel := f.open(t, "a", f.hello)
		tunnel.answer <- []byte{0x16}
		synctest.Wait()
		conn.Close()
		require.Equal(t, []string{"a", "b"}, f.offered(t))
	})
}

func TestCondemningTheMemberVoidsTheSetAside(t *testing.T) {
	hello := goClientHello(t)
	synctest.Test(t, func(t *testing.T) {
		f := newSilenceFixture(t, hello)
		for range silenceStreak {
			f.silence(t, "a")
		}
		member := f.groups["a"].members[0]
		time.Sleep(time.Second)
		member.downAt.Store(time.Now().UnixNano())
		require.Equal(t, []string{"a", "b"}, f.offered(t))
	})
}

func TestASetAsideOutlivesSnapshotRefreshes(t *testing.T) {
	hello := goClientHello(t)
	synctest.Test(t, func(t *testing.T) {
		f := newSilenceFixture(t, hello)
		for range silenceStreak {
			f.silence(t, "a")
		}
		// Two refreshes that only b answered: a carried group would be
		// retired by the second.
		for range 2 {
			previous := f.entry()
			report := raceReport{
				winner:     "b",
				remote:     map[string]time.Duration{"b": ms(30)},
				candidates: []candidate{{tag: "b", member: "b-1"}},
			}
			f.smart.storeSnapshot(silenceKey, silenceDestination, previous, report,
				map[string]time.Duration{"b": ms(40)}, "a")
		}
		entry := f.entry()
		_, held := entry.remoteFor("a")
		require.True(t, held, "the set-aside group keeps its leg")
		require.Equal(t, "a", entry.selected())
		require.Equal(t, []string{"b"}, f.offered(t), "and stays set aside")

		time.Sleep(destinationFailureCooldown)
		require.Equal(t, []string{"a", "b"}, f.offered(t))
		selected, _ := f.smart.chooseGroup(f.smart.candidates(f.entry(), 443, time.Now()), "a")
		require.Equal(t, "a", selected, "it comes back as it left")
	})
}

func TestDeliveryEarlyInTheWaitShowsNothing(t *testing.T) {
	hello := goClientHello(t)
	synctest.Test(t, func(t *testing.T) {
		// On a busy member something is delivered moments after any
		// connection opens; it says nothing about the leg dropping later.
		f := newSilenceFixture(t, hello)
		conn, _ := f.open(t, "a", f.hello)
		time.Sleep(10 * time.Millisecond)
		f.groups["a"].members[0].noteDelivered()
		time.Sleep(time.Minute)
		synctest.Wait()
		conn.Close()
		require.False(t, f.entry().hasSilence("a", 443))
	})
}

func TestAnAnswerAfterTheStrikeTakesItBack(t *testing.T) {
	hello := goClientHello(t)
	synctest.Test(t, func(t *testing.T) {
		f := newSilenceFixture(t, hello)
		conn, tunnel := f.open(t, "a", f.hello)
		f.deliverBeforeDue("a")
		time.Sleep(time.Minute)
		synctest.Wait()
		require.Equal(t, 1, f.strikes("a"))
		tunnel.answer <- []byte{0x16}
		synctest.Wait()
		require.False(t, f.entry().hasSilence("a", 443))
		conn.Close()
	})
}

func TestAMemberCondemnedDuringTheWaitExplainsTheSilence(t *testing.T) {
	hello := goClientHello(t)
	synctest.Test(t, func(t *testing.T) {
		f := newSilenceFixture(t, hello)
		conn, _ := f.open(t, "a", f.hello)
		time.Sleep(time.Second)
		// Condemned and let back in before the wait is over.
		f.groups["a"].members[0].downAt.Store(time.Now().UnixNano())
		time.Sleep(silenceWait - 500*time.Millisecond - time.Second)
		f.groups["a"].members[0].noteDelivered()
		time.Sleep(time.Minute)
		synctest.Wait()
		conn.Close()
		require.False(t, f.entry().hasSilence("a", 443))
	})
}

// probed gives the group's member an outbound whose probes answer at once,
// which is what shows it working after a cut.
func (f *silenceFixture) probed(group string) *probedOutbound {
	outbound := &probedOutbound{}
	f.groups[group].members[0].outbound = outbound
	return outbound
}

// cut runs one connection through group, has its tunnel end with err that
// long after the CONNECT, and then lets the wait it would have had run out,
// so that the next connection is a separate attempt.
func (f *silenceFixture) cut(t *testing.T, group string, after time.Duration, err error) {
	t.Helper()
	conn, tunnel := f.open(t, group, f.hello)
	require.NotNil(t, conn.silence.Load(), "a lone hello arms the watch")
	time.Sleep(after)
	tunnel.broken <- err
	synctest.Wait()
	require.Nil(t, conn.silence.Load())
	conn.Close()
	time.Sleep(time.Minute)
	synctest.Wait()
}

func TestHandshakesTheFarSideEndsSetTheGroupAside(t *testing.T) {
	hello := goClientHello(t)
	synctest.Test(t, func(t *testing.T) {
		// An exit that reaches the destination and has every handshake closed
		// on it: the CONNECT is answered each time, so nothing else sees it.
		f := newSilenceFixture(t, hello)
		outbound := f.probed("a")
		f.cut(t, "a", time.Second, io.EOF)
		f.cut(t, "a", 50*time.Millisecond, io.EOF)
		require.Equal(t, []string{"a", "b"}, f.offered(t), "two are not a streak")
		f.cut(t, "a", time.Second, io.EOF)
		require.Equal(t, []string{"b"}, f.offered(t))
		require.Equal(t, "a", f.entry().selected())
		require.Equal(t, silenceStreak, outbound.count, "each cut is confirmed by a probe after it")
	})
}

func TestCutsAndSilencesMakeOneRun(t *testing.T) {
	hello := goClientHello(t)
	synctest.Test(t, func(t *testing.T) {
		f := newSilenceFixture(t, hello)
		f.probed("a")
		f.cut(t, "a", time.Second, io.EOF)
		f.silence(t, "a")
		require.Equal(t, []string{"a", "b"}, f.offered(t))
		f.cut(t, "a", time.Second, io.EOF)
		require.Equal(t, []string{"b"}, f.offered(t))
	})
}

func TestRetriesCutInOneBurstAreOneEpisode(t *testing.T) {
	hello := goClientHello(t)
	synctest.Test(t, func(t *testing.T) {
		// A destination that closes connections answers a retry as fast as
		// the client makes it. Each of these is opened after the one before
		// was cut, and all of them inside the wait the first would have had:
		// two seconds of a fault, not a streak.
		f := newSilenceFixture(t, hello)
		outbound := f.probed("a")
		for range silenceStreak + 1 {
			conn, tunnel := f.open(t, "a", f.hello)
			time.Sleep(100 * time.Millisecond)
			tunnel.broken <- io.EOF
			synctest.Wait()
			conn.Close()
		}
		require.Equal(t, 1, f.strikes("a"))
		require.Equal(t, []string{"a", "b"}, f.offered(t))
		require.Equal(t, 1, outbound.count, "and one probe, not one for each retry")
	})
}

func TestAnAnswerBetweenCutsEndsTheRun(t *testing.T) {
	hello := goClientHello(t)
	synctest.Test(t, func(t *testing.T) {
		f := newSilenceFixture(t, hello)
		f.probed("a")
		f.cut(t, "a", time.Second, io.EOF)
		f.cut(t, "a", time.Second, io.EOF)
		conn, tunnel := f.open(t, "a", f.hello)
		tunnel.answer <- []byte{0x16, 0x03, 0x03}
		synctest.Wait()
		require.False(t, f.entry().hasSilence("a", 443), "an answer clears the run")
		conn.Close()
		time.Sleep(time.Minute)
		synctest.Wait()
		f.cut(t, "a", time.Second, io.EOF)
		f.cut(t, "a", time.Second, io.EOF)
		require.Equal(t, []string{"a", "b"}, f.offered(t))
	})
}

func TestOnlyTheStreamEndingIsACut(t *testing.T) {
	hello := goClientHello(t)
	// A destination's close and its reset both arrive as end of stream.
	// Anything else is the session to the proxy, which takes every stream on
	// it along, whatever each was connected to.
	for _, failure := range []error{
		resetByNetwork{},
		errors.New("net::ERR_QUIC_PROTOCOL_ERROR"),
		io.ErrUnexpectedEOF,
		context.Canceled,
	} {
		synctest.Test(t, func(t *testing.T) {
			f := newSilenceFixture(t, hello)
			outbound := f.probed("a")
			for range silenceStreak + 1 {
				f.cut(t, "a", time.Second, failure)
			}
			require.False(t, f.entry().hasSilence("a", 443), failure)
			require.Zero(t, outbound.count, "nothing to confirm")
		})
	}
}

func TestAnAnswerWhileACutIsConfirmedBreaksTheRun(t *testing.T) {
	hello := goClientHello(t)
	synctest.Test(t, func(t *testing.T) {
		// The cut waits on a probe, and a handshake through the group is
		// answered meanwhile: after the cut, so the cut is no part of a run.
		f := newSilenceFixture(t, hello)
		probe := newGatedProbe()
		f.groups["a"].members[0].outbound = probe
		first, firstTunnel := f.open(t, "a", f.hello)
		time.Sleep(time.Second)
		firstTunnel.broken <- io.EOF
		synctest.Wait()
		require.Len(t, probe.dialed, 1, "the cut is being confirmed")
		time.Sleep(10 * time.Millisecond)
		second, secondTunnel := f.open(t, "a", f.hello)
		secondTunnel.answer <- []byte{0x16}
		synctest.Wait()
		close(probe.release)
		time.Sleep(time.Minute)
		synctest.Wait()
		require.False(t, f.entry().hasSilence("a", 443))
		first.Close()
		second.Close()
	})
}

func TestACutIsNotConfirmedByWhatCameBeforeIt(t *testing.T) {
	hello := goClientHello(t)
	// Nothing to probe, and the only signs of the member working are this
	// connection's own CONNECT and a delivery shortly before the cut. Early in
	// the wait, a second before the cut reaches back past both; late in it, the
	// delivery falls inside the last second of the wait, where it would
	// confirm a silence.
	for _, delivered := range []time.Duration{50 * time.Millisecond, silenceWait - 500*time.Millisecond} {
		synctest.Test(t, func(t *testing.T) {
			f := newSilenceFixture(t, hello)
			for range silenceStreak + 1 {
				conn, tunnel := f.open(t, "a", f.hello)
				time.Sleep(delivered)
				f.groups["a"].members[0].noteDelivered()
				time.Sleep(50 * time.Millisecond)
				tunnel.broken <- io.EOF
				synctest.Wait()
				conn.Close()
				time.Sleep(time.Minute)
				synctest.Wait()
			}
			require.False(t, f.entry().hasSilence("a", 443), delivered)
		})
	}
}

func TestATunnelFailingAfterTheWaitIsNoSecondStrike(t *testing.T) {
	hello := goClientHello(t)
	synctest.Test(t, func(t *testing.T) {
		f := newSilenceFixture(t, hello)
		f.probed("a")
		conn, tunnel := f.open(t, "a", f.hello)
		time.Sleep(silenceWait + time.Second)
		synctest.Wait()
		require.Equal(t, 1, f.strikes("a"), "the silence, once its wait ran out")
		tunnel.broken <- io.EOF
		synctest.Wait()
		time.Sleep(time.Minute)
		synctest.Wait()
		require.Equal(t, 1, f.strikes("a"))
		conn.Close()
	})
}

func TestAConnectionTheClientStoppedSendingOnIsNoEvidence(t *testing.T) {
	hello := goClientHello(t)
	synctest.Test(t, func(t *testing.T) {
		// A client that half-closes has given the connection up; the
		// destination closing in turn is the reply to that.
		f := newSilenceFixture(t, hello)
		outbound := f.probed("a")
		for range silenceStreak + 1 {
			conn, tunnel := f.open(t, "a", f.hello)
			require.ErrorIs(t, conn.CloseWrite(), errors.ErrUnsupported,
				"the tunnel here cannot pass it on, which changes nothing")
			require.Nil(t, conn.silence.Load())
			time.Sleep(time.Second)
			tunnel.broken <- io.EOF
			synctest.Wait()
			conn.Close()
			time.Sleep(time.Minute)
			synctest.Wait()
		}
		require.False(t, f.entry().hasSilence("a", 443))
		require.Zero(t, outbound.count)
	})
}

func TestASetAsideVoidedByCondemnationStartsOver(t *testing.T) {
	hello := goClientHello(t)
	synctest.Test(t, func(t *testing.T) {
		f := newSilenceFixture(t, hello)
		for range silenceStreak {
			f.silence(t, "a")
		}
		time.Sleep(time.Second)
		f.groups["a"].members[0].downAt.Store(time.Now().UnixNano())
		time.Sleep(time.Second)
		f.silence(t, "a")
		require.Equal(t, 1, f.strikes("a"), "the strikes behind a voided set-aside are the member's")
		require.Equal(t, []string{"a", "b"}, f.offered(t))
	})
}

// dualOutbound carries both networks; nothing is dialed through it.
type dualOutbound struct{ adapter.Outbound }

func (dualOutbound) Network() []string { return []string{N.NetworkTCP, N.NetworkUDP} }

func TestUDPFollowsTheSetAside(t *testing.T) {
	hello := goClientHello(t)
	synctest.Test(t, func(t *testing.T) {
		f := newSilenceFixture(t, hello)
		for _, group := range f.groups {
			group.members[0].outbound = dualOutbound{}
		}
		for range silenceStreak {
			f.silence(t, "a")
		}
		usable := f.smart.usableCandidates(f.entry(), 443, time.Now(), N.NetworkUDP)
		require.Len(t, usable, 1)
		require.Equal(t, "b", usable[0].tag)
	})
}

// gatedOutbound answers probes once released, so a test can act while a
// silence is being confirmed.
type gatedProbe struct {
	adapter.Outbound
	release chan struct{}
	dialed  chan struct{}
}

func newGatedProbe() *gatedProbe {
	return &gatedProbe{release: make(chan struct{}), dialed: make(chan struct{}, 8)}
}

func (o *gatedProbe) Network() []string { return []string{N.NetworkTCP} }

func (o *gatedProbe) DialContext(ctx context.Context, _ string, _ M.Socksaddr) (net.Conn, error) {
	o.dialed <- struct{}{}
	select {
	case <-o.release:
		return &answeredProbe{}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestAnAnswerWhileASilenceIsConfirmedBreaksTheRun(t *testing.T) {
	hello := goClientHello(t)
	for _, sibling := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			// The first connection falls due with nothing else showing the
			// member working, so its silence waits on a probe. A handshake
			// answered meanwhile — on another connection or on this one —
			// came after the silence, so the silence is no part of a run.
			f := newSilenceFixture(t, hello)
			probe := newGatedProbe()
			f.groups["a"].members[0].outbound = probe
			first, firstTunnel := f.open(t, "a", f.hello)
			time.Sleep(time.Second)
			second, secondTunnel := f.open(t, "a", f.hello)
			time.Sleep(silenceWait - time.Second + 10*time.Millisecond)
			synctest.Wait()
			require.Len(t, probe.dialed, 1, "the first silence is being confirmed")
			if sibling {
				secondTunnel.answer <- []byte{0x16}
			} else {
				firstTunnel.answer <- []byte{0x16}
				// Its own silence would be a fresh one, after the answer.
				second.Close()
			}
			synctest.Wait()
			close(probe.release)
			time.Sleep(time.Minute)
			synctest.Wait()
			require.False(t, f.entry().hasSilence("a", 443))
			first.Close()
			second.Close()
		})
	}
}

func TestALateAnswerTakesBackALift(t *testing.T) {
	hello := goClientHello(t)
	synctest.Test(t, func(t *testing.T) {
		f := newSilenceFixture(t, hello)
		for range silenceStreak {
			f.silence(t, "a")
		}
		for range silenceStreak - 1 {
			f.silence(t, "b")
		}
		conn, tunnel := f.open(t, "b", f.hello)
		f.deliverBeforeDue("b")
		time.Sleep(time.Minute)
		synctest.Wait()
		require.Equal(t, []string{"a", "b"}, f.offered(t), "lifted")

		// The handshake that lifted it was answered after all: b is not
		// silent, so the destination is not silent everywhere, and a goes
		// back to being set aside.
		tunnel.answer <- []byte{0x16}
		synctest.Wait()
		require.Equal(t, []string{"b"}, f.offered(t))
		require.True(t, f.entry().silenceMatters("b", 443, f.groups["b"].members[0], time.Now().UnixNano(), time.Now()),
			"and the destination is no longer immune")
		conn.Close()
	})
}

func TestFailoverFallsBackToASetAsideGroup(t *testing.T) {
	hello := goClientHello(t)
	synctest.Test(t, func(t *testing.T) {
		// b is set aside and a fails without being refused or condemned: b
		// is all that is left, and set aside is softer than failed.
		f := newSilenceFixture(t, hello)
		f.groups["b"].members[0].outbound = &probedOutbound{}
		for range silenceStreak {
			f.silence(t, "b")
		}
		require.Equal(t, []string{"a"}, f.offered(t))
		conn, err := f.smart.replayOnAnotherGroup(context.Background(), silenceDestination, silenceKey, "a",
			errors.New("a failed"), "a")
		require.NoError(t, err)
		require.NotNil(t, conn)
		conn.Close()
	})
}
