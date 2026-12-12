package group

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/protocol/naive"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service/pause"
	"github.com/stretchr/testify/require"
)

// darkConn is a tunnel whose proxy says nothing until the probe's own
// deadline runs out, as a leg gone dark does. Unlike blackholingConn it takes
// the whole budget, which is what a test of how long a verdict takes needs.
type darkConn struct{ answeringConn }

func (c *darkConn) Measure(ctx context.Context) (naive.ConnMeasurement, error) {
	<-ctx.Done()
	return naive.ConnMeasurement{}, fmt.Errorf("%w: %w", naive.ErrNextHopUnreachable, ctx.Err())
}

// probeDial is one dial a scriptedOutbound was asked for.
type probeDial struct {
	destination M.Socksaddr
	budget      time.Duration
	at          time.Time
}

func (d probeDial) long() bool { return d.budget > probeTimeoutCold }

// scriptedOutbound answers each dial with what answer returns for it, and
// with a darkConn when that is nil; gate, when set, holds every dial until it
// is closed. Every dial is recorded.
type scriptedOutbound struct {
	adapter.Outbound
	answer func(probeDial) net.Conn
	gate   chan struct{}
	access sync.Mutex
	dials  []probeDial
}

func (o *scriptedOutbound) Network() []string { return []string{N.NetworkTCP} }

func (o *scriptedOutbound) DialContext(ctx context.Context, _ string, destination M.Socksaddr) (net.Conn, error) {
	deadline, _ := ctx.Deadline()
	dial := probeDial{destination: destination, budget: time.Until(deadline), at: time.Now()}
	o.access.Lock()
	o.dials = append(o.dials, dial)
	gate, answer := o.gate, o.answer
	o.access.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if answer != nil {
		if conn := answer(dial); conn != nil {
			return conn, nil
		}
	}
	return &darkConn{}, nil
}

func (o *scriptedOutbound) dialed() []probeDial {
	o.access.Lock()
	defer o.access.Unlock()
	return append([]probeDial(nil), o.dials...)
}

func answerAll(probeDial) net.Conn {
	return &answeringConn{measurement: answering(ms(30), ms(1))}
}

// answerAddress answers destination, and leaves everything else dark.
func answerAddress(destination M.Socksaddr) func(probeDial) net.Conn {
	return func(d probeDial) net.Conn {
		if d.destination.String() == destination.String() {
			return answerAll(d)
		}
		return nil
	}
}

// answerLong answers only a probe given longer than a heartbeat's budget: a
// member behind a queue the long probe outwaits.
func answerLong(d probeDial) net.Conn {
	if d.long() {
		return answerAll(d)
	}
	return nil
}

func answerWith(err error) func(probeDial) net.Conn {
	return func(probeDial) net.Conn { return &verdictConn{err: err} }
}

func isReachability(destination M.Socksaddr) bool {
	for _, real := range reachabilityDestinations {
		if destination.String() == real.String() {
			return true
		}
	}
	return false
}

// legRefused is a failure the proxy did not stay silent about, so it is never
// excused as congestion.
var legRefused = E.Cause(naive.ErrNextHopUnreachable, "connection refused")

// carriedFixture is two groups, a-1 in a and b-1 in b, both measured with no
// interior, so that the heartbeat address is what probeTarget picks for them.
type carriedFixture struct {
	smart      *Smart
	a, b       *smartMember
	outA, outB *scriptedOutbound
}

func newCarriedFixture(answerA, answerB func(probeDial) net.Conn) *carriedFixture {
	f := &carriedFixture{outA: &scriptedOutbound{answer: answerA}, outB: &scriptedOutbound{answer: answerB}}
	f.a = noInterior(newMember("a-1", ms(30)))
	f.a.outbound = f.outA
	f.b = noInterior(newMember("b-1", ms(40)))
	f.b.outbound = f.outB
	f.smart = &Smart{
		ctx: context.Background(), logger: logger.NOP(), alpha: testAlpha,
		cache: newSmartCache(context.Background(), "smart"),
		groups: []*smartGroup{
			{tag: "a", members: []*smartMember{f.a}},
			{tag: "b", members: []*smartMember{f.b}},
		},
		rescueOff:  true,
		hedgeAfter: -1,
		// Out of the way: a recheck would come back to endCarried.
		recheckAfter: time.Hour,
	}
	return f
}

// open is a connection through a-1 whose proxy has answered, written opening
// first when it is set.
func (f *carriedFixture) open(t *testing.T, tunnel net.Conn, opening []byte) *replayConn {
	t.Helper()
	conn := &replayConn{
		Conn: tunnel, smart: f.smart, destination: silenceDestination, key: silenceKey,
		group: f.smart.groups[0], member: f.a,
	}
	if opening != nil {
		_, err := conn.Write(opening)
		require.NoError(t, err)
	}
	require.NoError(t, conn.settle())
	return conn
}

// drain closes everything and lets what is still out run down before the
// bubble ends.
func (f *carriedFixture) drain(conns ...*replayConn) {
	f.smart.closed.Store(true)
	for _, conn := range conns {
		conn.Close()
	}
	time.Sleep(2 * time.Minute)
	synctest.Wait()
}

// readOut puts a caller's read out on conn, and waits until it is blocked.
func readOut(conn *replayConn) <-chan error {
	done := make(chan error, 1)
	go func() {
		_, err := conn.Read(make([]byte, 64))
		done <- err
	}()
	synctest.Wait()
	return done
}

func requireStillReading(t *testing.T, done <-chan error, msg string) {
	t.Helper()
	select {
	case err := <-done:
		t.Fatal(msg, ": ", err)
	default:
	}
}

func requireEndedByCondemnation(t *testing.T, done <-chan error) {
	t.Helper()
	synctest.Wait()
	select {
	case err := <-done:
		require.ErrorIs(t, err, naive.ErrNextHopUnreachable)
		require.ErrorIs(t, err, errMemberGone)
		require.False(t, errors.Is(err, net.ErrClosed), "the member's condemnation, not this end giving up")
	default:
		t.Fatal("the read waiting on the quiet tunnel was not ended")
	}
}

// backlogTunnel is a tunnel the proxy answered with more waiting on this side
// than a read takes: every read fills its buffer, until short is set and each
// read takes the one byte that arrived since the last.
type backlogTunnel struct {
	answeringConn
	short atomic.Bool
}

func newBacklogTunnel(short bool) *backlogTunnel {
	tunnel := &backlogTunnel{answeringConn: answeringConn{measurement: answering(ms(30), ms(1))}}
	tunnel.short.Store(short)
	return tunnel
}

func (c *backlogTunnel) Read(p []byte) (int, error) {
	if c.short.Load() && len(p) > 1 {
		return copy(p, "x"), nil
	}
	for i := range p {
		p[i] = 'x'
	}
	return len(p), nil
}

// keepReading reads conn every interval, as a client's copy loop does, until
// stop is called.
func keepReading(conn *replayConn, every time.Duration) (stop func()) {
	quit, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		buffer := make([]byte, 64)
		for {
			if _, err := conn.Read(buffer); err != nil {
				return
			}
			select {
			case <-quit:
				return
			case <-time.After(every):
			}
		}
	}()
	return sync.OnceFunc(func() { close(quit); <-done })
}

// A client slower than the leg leaves a backlog on this side, and reading it
// out after the leg had gone dark stamped the member as delivering for as long
// as it lasted. Of reads that come back at once, only the first after the
// answer and one after a read that came back short take what arrived since;
// a full one leaves the member draining.
func TestADeliveryIsWhatArrivedNotWhatWasRead(t *testing.T) {
	t.Parallel()
	member := newMember("a-1", ms(30))
	tunnel := newBacklogTunnel(false)
	s := &Smart{ctx: context.Background(), logger: logger.NOP(), alpha: testAlpha, cache: newSmartCache(context.Background(), "smart")}
	conn := &replayConn{
		Conn: tunnel, smart: s, destination: silenceDestination, key: silenceKey,
		group: &smartGroup{tag: "a", members: []*smartMember{member}}, member: member,
	}
	read := func(short bool) bool {
		t.Helper()
		tunnel.short.Store(short)
		member.deliveredAt.Store(0)
		n, err := conn.Read(make([]byte, 64))
		require.NoError(t, err)
		require.Equal(t, short, n < 64)
		require.Equal(t, !short, member.draining(), "more is waiting after a full read, and nothing after a short one")
		return member.deliveredAt.Load() != 0
	}
	require.True(t, read(false), "the first read after the answer is what arrived")
	require.False(t, read(false), "a full read may be backlog")
	require.False(t, read(false))
	require.False(t, read(true), "a short read only emptied the backlog")
	require.True(t, read(false), "the read after a short one is what arrived since")
	require.False(t, read(true))
	require.True(t, read(true), "a path read as fast as it arrives comes back short, and each read is a delivery")
}

// A caller slow to come back (its client is the slow one) finds data that
// arrived seconds ago waiting, and its read returns at once: that is no
// evidence the member is delivering now. A read that waited and was then fed
// is.
func TestAReadThatFindsDataWaitingIsStampedWithWhenItCouldHaveArrived(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(nil, nil)
		late := f.open(t, newBacklogTunnel(true), nil)
		buffer := make([]byte, 64)
		_, err := late.Read(buffer)
		require.NoError(t, err)
		time.Sleep(3 * time.Second)
		_, err = late.Read(buffer)
		require.NoError(t, err)
		require.False(t, f.a.delivering(time.Now()), "found waiting after three seconds: it arrived at some point since the last read")
		require.False(t, f.a.draining(), "a short read leaves nothing waiting")

		tunnel := newSilentTunnel()
		fed := f.open(t, tunnel, nil)
		done := readOut(fed)
		time.Sleep(3 * time.Second)
		require.False(t, f.a.delivering(time.Now()))
		tunnel.answer <- []byte("x")
		require.NoError(t, <-done)
		require.True(t, f.a.delivering(time.Now()), "a read that waited has it as it arrives")
		f.drain(late, fed)
	})
}

// A member that is down but still has data arriving on what it carried (an
// exit whose connection table is full) answers nothing new, and what it
// carries is none the worse for that: a failed probe ends none of it, even
// one that would otherwise end it at once.
func TestADownMemberStillDeliveringKeepsWhatItCarries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(nil, answerAll)
		quietTunnel := newSilentTunnel()
		quiet := f.open(t, quietTunnel, nil)
		quietRead := readOut(quiet)
		arrivingTunnel := newSilentTunnel()
		arriving := f.open(t, arrivingTunnel, nil)
		arrivingRead := readOut(arriving)
		time.Sleep(time.Second)
		f.smart.condemn(f.a, legRefused)
		time.Sleep(time.Second)
		f.b.noteDelivered()
		arrivingTunnel.answer <- []byte("x")
		require.NoError(t, <-arrivingRead)
		require.True(t, f.a.delivering(time.Now()))
		time.Sleep(100 * time.Millisecond)
		f.smart.markDown(f.a, legRefused)
		synctest.Wait()
		require.False(t, f.a.healthy.Load())
		require.False(t, closedTunnel(quietTunnel), "a member still delivering keeps every connection it carries")
		requireStillReading(t, quietRead, "ended on a member still delivering")
		require.Empty(t, f.outB.dialed())
		f.drain(quiet, arriving)
	})
}

// A full buffer alone is not a backlog. The transport holds a read that is
// out until the buffer is full, so on a busy path a reader that keeps up is
// handed full buffers all the time, each one after waiting for it; read as
// backlog, the download that saturates a member, which is what the congestion
// excuse exists for, would never have counted as a delivery. And a caller
// waiting on the tunnel has caught up with it, whatever its last read was.
func TestAFullReadThatWaitedForItsDataIsADelivery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(nil, answerAll)
		tunnel := newSilentTunnel()
		conn := f.open(t, tunnel, nil)
		buffer := make([]byte, 64)
		full := make([]byte, len(buffer))
		// Found waiting, twice: the second proves nothing about the member.
		for range 2 {
			tunnel.answer <- full
			n, err := conn.Read(buffer)
			require.NoError(t, err)
			require.Equal(t, len(buffer), n)
		}
		require.True(t, f.a.draining(), "full buffers handed over at once are a backlog")
		time.Sleep(3 * time.Second)
		require.False(t, f.a.delivering(time.Now()))

		done := make(chan int, 1)
		go func() {
			n, _ := conn.Read(buffer)
			done <- n
		}()
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		require.False(t, f.a.draining(), "a caller waiting on the tunnel has taken all there was")
		tunnel.answer <- full
		require.Equal(t, len(buffer), <-done)
		require.True(t, f.a.delivering(time.Now()), "what a read waited for arrived just now, however much of it there is")
		require.False(t, f.a.draining())
		f.drain(conn)
	})
}

// A proxy that answers its probe with a refusal is there, and the leg to it
// works: an exit that can reach neither real address, a relay whose next hop
// is gone. What it can no longer carry it ends itself, and ending the rest
// here would reset every paused connection of an exit that had only lost
// its way to the two probe addresses. The same member gone silent is ended.
func TestAProxyThatAnsweredItsProbeKeepsWhatItCarries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(nil, answerAll)
		quietTunnel := newSilentTunnel()
		quiet := f.open(t, quietTunnel, nil)
		quietRead := readOut(quiet)
		time.Sleep(2 * time.Second)
		f.smart.markDown(f.a, fmt.Errorf("%w: %w", naive.ErrNextHopUnreachable, naive.ErrProxyAnswered))
		time.Sleep(5 * time.Second)
		synctest.Wait()
		require.False(t, f.a.healthy.Load(), "a refusal condemns as it always did")
		require.False(t, closedTunnel(quietTunnel), "a member whose proxy answered keeps what it carries")
		requireStillReading(t, quietRead, "ended on a member whose proxy answered")
		require.Empty(t, f.outB.dialed(), "nobody is asked when nothing is to be ended")

		f.smart.markDown(f.a, legRefused)
		time.Sleep(time.Second)
		requireEndedByCondemnation(t, quietRead)
		f.drain(quiet)
	})
}

// Reading out a backlog bought the congestion excuse, and a member gone dark
// stayed in service for as long as the backlog lasted. It must still be
// condemned, without cutting what it carries on that probe's word alone; a
// member whose reads come back short (arriving) is still excused.
func TestABacklogBeingReadOutBuysNoCongestionExcuse(t *testing.T) {
	for name, arriving := range map[string]bool{"reading a backlog": false, "reading what arrives": true} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newCarriedFixture(nil, answerAll)
				busy := f.open(t, newBacklogTunnel(arriving), nil)
				stop := keepReading(busy, 100*time.Millisecond)
				quietTunnel := newSilentTunnel()
				quiet := f.open(t, quietTunnel, nil)
				quietRead := readOut(quiet)
				time.Sleep(2 * time.Second)
				verdict := f.smart.probeStagger(f.a) + f.smart.probeTimeout(f.a, reachabilityDestinations[0])
				f.smart.confirmDown(f.a)
				time.Sleep(verdict + 100*time.Millisecond)
				synctest.Wait()
				if arriving {
					require.True(t, f.a.healthy.Load(), "data arriving excuses silence")
					require.True(t, f.a.congested.Load())
				} else {
					require.False(t, f.a.healthy.Load(), "a backlog read out is no excuse")
					require.False(t, f.a.congested.Load())
				}
				requireStillReading(t, quietRead, "a quiet connection was ended on a silence the reads could not explain")
				require.False(t, closedTunnel(quietTunnel))
				stop()
				f.drain(busy, quiet)
			})
		})
	}
}

// A condemnation left every connection past its proxy's answer where it was,
// and a read waiting on a leg gone dark waited for as long as its client did.
// Only a read waiting longer than congestionGrace, with no handshake watch, is
// ended; and only after another member, asked at the heartbeat address, answered.
func TestACondemnedMemberEndsOnlyTheConnectionsThatWentQuietWithIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(nil, answerAll)
		gate := make(chan struct{})
		f.outB.gate = gate
		hello := goClientHello(t)

		quietTunnel := newSilentTunnel()
		quiet := f.open(t, quietTunnel, nil)
		quietRead := readOut(quiet)
		idleTunnel := newSilentTunnel()
		idle := f.open(t, idleTunnel, nil)
		watchedTunnel := newSilentTunnel()
		watched := f.open(t, watchedTunnel, hello)
		require.NotNil(t, watched.silence.Load(), "a lone hello arms the watch")
		watchedRead := readOut(watched)
		recentTunnel := newSilentTunnel()
		recent := f.open(t, recentTunnel, nil)
		require.ElementsMatch(t, []*replayConn{quiet, idle, watched, recent}, f.a.carried())

		time.Sleep(congestionGrace + 700*time.Millisecond)
		recentRead := readOut(recent)
		time.Sleep(300 * time.Millisecond)
		require.NotNil(t, watched.silence.Load(), "still before the watch is due")
		f.smart.markDown(f.a, legRefused)
		synctest.Wait()
		require.False(t, f.a.healthy.Load())
		dials := f.outB.dialed()
		require.Len(t, dials, 1, "the witness is asked once")
		require.True(t, naive.IsProbe(dials[0].destination), "at the heartbeat address, which emits nothing past its proxy")
		require.False(t, isReachability(dials[0].destination))
		require.Empty(t, f.outA.dialed())
		require.False(t, closedTunnel(quietTunnel), "not before the witness answered")
		requireStillReading(t, quietRead, "ended before the witness answered")

		close(gate)
		requireEndedByCondemnation(t, quietRead)
		require.True(t, closedTunnel(quietTunnel))
		require.False(t, closedTunnel(idleTunnel), "no read out: its caller is busy with what it has")
		require.False(t, closedTunnel(recentTunnel), "a read out for less than congestionGrace")
		require.False(t, closedTunnel(watchedTunnel), "a watched handshake is the watch's")
		requireStillReading(t, recentRead, "a recent read was ended")
		requireStillReading(t, watchedRead, "a watched read was ended")
		require.True(t, f.b.healthy.Load())
		f.drain(quiet, idle, watched, recent)
	})
}

// A witness heard from since the condemnation, by traffic either way, needs
// no asking: what went quiet is ended at once and nothing is dialed.
func TestAWitnessAlreadyHeardFromEndsTheQuietConnectionsAtOnce(t *testing.T) {
	for name, heard := range map[string]func(*smartMember){
		"delivered": func(m *smartMember) { m.noteDelivered() },
		"used":      func(m *smartMember) { m.lastUsed.Store(time.Now().UnixNano()) },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newCarriedFixture(nil, answerAll)
				tunnel := newSilentTunnel()
				quiet := f.open(t, tunnel, nil)
				done := readOut(quiet)
				time.Sleep(2 * time.Second)
				// Condemned on sight first, so the stamp can come after it.
				f.smart.condemn(f.a, legRefused)
				time.Sleep(100 * time.Millisecond)
				heard(f.b)
				time.Sleep(100 * time.Millisecond)
				f.smart.markDown(f.a, legRefused)
				requireEndedByCondemnation(t, done)
				require.Empty(t, f.outB.dialed())
				f.drain(quiet)
			})
		})
	}
}

// When nothing else answers it is this end's network that is gone, and the
// connections come back with it: nothing is ended when the witness's probe
// fails, or when there is no other member in service to ask.
func TestNothingIsEndedWithoutAnotherMemberShownWorking(t *testing.T) {
	for name, arrange := range map[string]func(*carriedFixture){
		"the witness fails": func(f *carriedFixture) { f.outB.answer = answerWith(legRefused) },
		"nobody else":       func(f *carriedFixture) { f.b.healthy.Store(false) },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newCarriedFixture(nil, answerAll)
				arrange(f)
				tunnel := newSilentTunnel()
				quiet := f.open(t, tunnel, nil)
				done := readOut(quiet)
				time.Sleep(2 * time.Second)
				f.smart.markDown(f.a, legRefused)
				synctest.Wait()
				require.False(t, f.a.healthy.Load())
				require.False(t, closedTunnel(tunnel))
				requireStillReading(t, done, "ended with nothing shown working")
				if f.b.healthy.Load() || len(f.outB.dialed()) > 0 {
					require.Len(t, f.outB.dialed(), 1)
					require.False(t, f.b.healthy.Load(), "the witness that failed is condemned in turn")
				}
				f.drain(quiet)
			})
		})
	}
}

// A blackhole condemns on sight, and a member condemned on sight is not yet
// confirmed: its connections are ended only when the confirming probe fails,
// and not at all when it is answered.
func TestACondemnationOnSightEndsNothingUntilItsProbeFails(t *testing.T) {
	for name, answered := range map[string]bool{"probe fails": false, "probe answered": true} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var answerA func(probeDial) net.Conn
				if answered {
					answerA = answerAll
				}
				f := newCarriedFixture(answerA, answerAll)
				tunnel := newSilentTunnel()
				quiet := f.open(t, tunnel, nil)
				done := readOut(quiet)
				time.Sleep(1500 * time.Millisecond)
				verdict := f.smart.probeStagger(f.a) + f.smart.probeTimeout(f.a, reachabilityDestinations[0])
				blackholed := fmt.Errorf("%w: %w", naive.ErrNextHopUnreachable, errLegTimedOut)
				f.smart.reportFailure(silenceKey, silenceDestination, f.smart.groups[0], f.a, blackholed)
				require.False(t, f.a.healthy.Load() && !answered, "condemned on sight")
				time.Sleep(100 * time.Millisecond)
				f.b.noteDelivered()
				if answered {
					time.Sleep(10 * time.Second)
					synctest.Wait()
					require.True(t, f.a.healthy.Load(), "the probe's answer let it back in")
					require.False(t, closedTunnel(tunnel))
					requireStillReading(t, done, "ended on a member whose probe answered")
					f.drain(quiet)
					return
				}
				time.Sleep(verdict - 300*time.Millisecond)
				synctest.Wait()
				require.False(t, f.a.healthy.Load())
				require.False(t, closedTunnel(tunnel), "condemned on sight is not confirmed")
				requireStillReading(t, done, "ended before the probe failed")
				time.Sleep(300 * time.Millisecond)
				requireEndedByCondemnation(t, done)
				f.drain(quiet)
			})
		})
	}
}

// The registry of what a member carries is what a condemnation ends: a
// connection is in it from its proxy's answer until it is closed, and one
// closed while the answer was awaited never enters it.
func TestAConnectionIsCarriedFromItsAnswerUntilItIsClosed(t *testing.T) {
	t.Parallel()
	f := newCarriedFixture(nil, nil)
	conn := &replayConn{
		Conn: newSilentTunnel(), smart: f.smart, destination: silenceDestination, key: silenceKey,
		group: f.smart.groups[0], member: f.a,
	}
	require.Empty(t, f.a.carried(), "not before its proxy answered")
	require.NoError(t, conn.settle())
	require.Equal(t, []*replayConn{conn}, f.a.carried())
	require.NoError(t, conn.Close())
	require.Empty(t, f.a.carried())
}

func TestAConnectionClosedWhileItsAnswerIsAwaitedIsNeverCarried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(nil, nil)
		gate := make(chan struct{})
		conn := &replayConn{
			Conn:  &gatedAnsweringConn{answeringConn: answeringConn{measurement: answering(ms(30), ms(1))}, gate: gate, deaf: true},
			smart: f.smart, destination: silenceDestination, key: silenceKey,
			group: f.smart.groups[0], member: f.a,
		}
		done := readOut(conn)
		require.NoError(t, conn.Close())
		close(gate)
		<-done
		require.NotZero(t, f.a.lastUsed.Load(), "the answer was taken after the close")
		require.Empty(t, f.a.carried())
		f.drain()
	})
}

// A rescue moves the connection onto another group's tunnel; left registered
// under the member it left, that member's condemnation would end a connection
// it no longer carries.
func TestARescuedConnectionIsCarriedByTheMemberItMovedTo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		backup := newSilentTunnel()
		f := newRescueFixture(t, backup)
		defer f.drain()
		a, b := f.groups["a"].members[0], f.groups["b"].members[0]
		require.Equal(t, []*replayConn{f.conn}, a.carried())
		f.deliverBeforeDue("a")
		time.Sleep(600 * time.Millisecond)
		synctest.Wait()
		require.Equal(t, 1, f.spare.dialed())
		backup.answer <- []byte("server hello")
		require.NoError(t, (<-f.read).err)
		moved, rescued := f.conn.current().(*rescuedConn)
		require.True(t, rescued)
		require.Empty(t, a.carried())
		require.Equal(t, []*replayConn{moved.replayConn}, b.carried())
	})
}

// failedOver is a connection through a-1 that failed over to b-1 on its first
// read, as in TestAReadIsCreditedToTheMemberThatCarriedIt.
func failedOver(t *testing.T) (conn *replayConn, left, carrier *smartMember) {
	t.Helper()
	left = newMember("a-1", ms(30))
	left.outbound = &gatedOutbound{}
	carrier = newMember("b-1", ms(40))
	carrier.outbound = &gatedOutbound{conn: &deliveringConn{answeringConn{measurement: answering(ms(40), ms(1))}}}
	smart := &Smart{
		ctx: context.Background(), logger: logger.NOP(), alpha: testAlpha,
		cache: newSmartCache(context.Background(), "smart"),
		groups: []*smartGroup{
			{tag: "a", members: []*smartMember{left}},
			{tag: "b", members: []*smartMember{carrier}},
		},
	}
	t.Cleanup(func() { smart.closed.Store(true) })
	conn = &replayConn{
		Conn: &refusingConn{}, smart: smart, destination: M.ParseSocksaddr("example.com:443"),
		key: "example.com", group: smart.groups[0], member: left, exclude: map[string]bool{"a": true},
	}
	_, err := conn.Read(make([]byte, 1))
	require.NoError(t, err)
	return conn, left, carrier
}

// The outer connection of a failover rides on the replacement, which its own
// member carries; registered under the member it left, a condemnation there
// would end a connection that is working elsewhere.
func TestAFailoverIsCarriedOnlyByTheMemberItMovedTo(t *testing.T) {
	t.Parallel()
	conn, left, carrier := failedOver(t)
	replacement, moved := conn.current().(*replayConn)
	require.True(t, moved)
	require.Empty(t, left.carried())
	require.Equal(t, []*replayConn{replacement}, carrier.carried())
	require.NoError(t, conn.Close())
	require.Empty(t, carrier.carried())
}

// A member carrying only what was already open failed nothing new when its
// leg went dark, and its clients wrote into the dark until the heartbeat came
// round. One write arms one watch; with nothing arriving and nothing used
// since, the member is asked the heartbeat's question, once.
func TestAWriteIntoACarriedConnectionHasItsMemberAnswerForIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(answerAll, answerAll)
		conn := f.open(t, newSilentTunnel(), nil)
		// Past the lastUsed the answer stamped.
		time.Sleep(time.Second)
		for i := range 3 {
			if i > 0 {
				time.Sleep(time.Second)
			}
			_, err := conn.Write([]byte("ping"))
			require.NoError(t, err)
			require.True(t, f.a.expecting.Load())
		}
		time.Sleep(settleSuspicion - 2*time.Second - time.Millisecond)
		synctest.Wait()
		require.Empty(t, f.outA.dialed(), "not before settleSuspicion")
		time.Sleep(time.Millisecond)
		synctest.Wait()
		dials := f.outA.dialed()
		require.Len(t, dials, 1)
		require.True(t, naive.IsProbe(dials[0].destination), "the heartbeat's address, for a measured member with no interior")
		require.False(t, isReachability(dials[0].destination))
		time.Sleep(1500 * time.Millisecond)
		synctest.Wait()
		require.Len(t, f.outA.dialed(), 1)
		require.False(t, f.a.suspicionQueued.Load(), "the writes after the first armed no watch of their own")
		require.False(t, f.a.expecting.Load())
		require.True(t, f.a.healthy.Load())
		f.drain(conn)
	})
}

// Something arriving after the write answers it, and the leg is not asked.
func TestADeliveryAfterAWriteAnswersIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(answerAll, answerAll)
		conn := f.open(t, newSilentTunnel(), nil)
		time.Sleep(time.Second)
		_, err := conn.Write([]byte("ping"))
		require.NoError(t, err)
		time.Sleep(time.Second)
		f.a.noteDelivered()
		time.Sleep(10 * time.Second)
		synctest.Wait()
		require.Empty(t, f.outA.dialed())
		require.False(t, f.a.expecting.Load())
		f.drain(conn)
	})
}

// After a failover a write goes into the replacement, whose member answers for
// it; arming a watch for the member the connection left would ask a member
// about traffic it never saw.
func TestAWriteOnAMovedConnectionArmsNothingForTheMemberItLeft(t *testing.T) {
	t.Parallel()
	conn, left, carrier := failedOver(t)
	_, err := conn.Write([]byte("ping"))
	require.NoError(t, err)
	require.False(t, left.expecting.Load())
	require.True(t, carrier.expecting.Load())
	conn.Close()
}

// discardPacketConn takes every datagram and answers none.
type discardPacketConn struct{ net.PacketConn }

func (discardPacketConn) WriteTo(p []byte, _ net.Addr) (int, error) { return len(p), nil }

// A UDP flow sending into a member gone dark is the same case as a stream
// writing into one, and is watched the same way.
func TestADatagramSentHasItsMemberAnswerForIt(t *testing.T) {
	for name, send := range map[string]func(f *carriedFixture) error{
		"connected": func(f *carriedFixture) error {
			_, err := (&datagramConn{Conn: &answeringConn{}, member: f.a, smart: f.smart}).Write([]byte("quic"))
			return err
		},
		"packet": func(f *carriedFixture) error {
			flow := &datagramPacketConn{NetPacketConn: bufio.NewPacketConn(discardPacketConn{}), member: f.a, smart: f.smart}
			return flow.WritePacket(buf.As([]byte("quic")), M.ParseSocksaddr("203.0.113.9:443"))
		},
		"unconnected": func(f *carriedFixture) error {
			flow := &datagramPacketConn{NetPacketConn: bufio.NewPacketConn(discardPacketConn{}), member: f.a, smart: f.smart}
			_, err := flow.WriteTo([]byte("quic"), M.ParseSocksaddr("203.0.113.9:443").UDPAddr())
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newCarriedFixture(answerAll, answerAll)
				// Past the lastUsed newMember's measurement stamped.
				time.Sleep(time.Second)
				require.False(t, f.a.expecting.Load())
				require.NoError(t, send(f))
				require.True(t, f.a.expecting.Load())
				time.Sleep(settleSuspicion + time.Millisecond)
				synctest.Wait()
				dials := f.outA.dialed()
				require.Len(t, dials, 1)
				require.True(t, naive.IsProbe(dials[0].destination))
				f.drain()
			})
		})
	}
}

// The leg check is a heartbeat: a member failing it is condemned, and what it
// carries in silence is ended once another member answers.
func TestALegThatFailsItsCheckEndsTheConnectionsThatWentQuietWithIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(nil, answerAll)
		tunnel := newSilentTunnel()
		conn := f.open(t, tunnel, nil)
		done := readOut(conn)
		time.Sleep(time.Second)
		budget := f.smart.probeTimeout(f.a, naive.ProbeDestination())
		_, err := conn.Write([]byte("ping"))
		require.NoError(t, err)
		time.Sleep(settleSuspicion + budget - 10*time.Millisecond)
		synctest.Wait()
		require.True(t, f.a.healthy.Load(), "the check is still out")
		requireStillReading(t, done, "ended before the check failed")
		time.Sleep(20 * time.Millisecond)
		synctest.Wait()
		require.False(t, f.a.healthy.Load())
		dials := f.outA.dialed()
		require.Len(t, dials, 1)
		require.True(t, naive.IsProbe(dials[0].destination))
		require.Len(t, f.outB.dialed(), 1, "the witness was asked")
		requireEndedByCondemnation(t, done)
		f.drain(conn)
	})
}

// verdictFixture is one measured member whose probes out answers.
func verdictFixture(answer func(probeDial) net.Conn) (*Smart, *smartMember, *scriptedOutbound) {
	out := &scriptedOutbound{answer: answer}
	member := newMember("a-1", ms(30))
	member.outbound = out
	s := &Smart{
		ctx: context.Background(), logger: logger.NOP(),
		cache:        newSmartCache(context.Background(), "smart"),
		groups:       []*smartGroup{{tag: "a", members: []*smartMember{member}}},
		recheckAfter: time.Hour,
	}
	return s, member, out
}

// Asked only after the first address had run out its whole budget, a member
// gone dark took two budgets to condemn. The second is asked beside the first
// once it is overdue by the stagger.
func TestTwoSilentAddressesCostOneBudgetAndTheStagger(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, member, out := verdictFixture(nil)
		stagger, budget := s.probeStagger(member), s.probeTimeout(member, reachabilityDestinations[0])
		start := time.Now()
		err := s.probeVerdict(context.Background(), member, reachabilityDestinations[0], 0)
		elapsed := time.Since(start)
		require.True(t, unanswered(err), "%v", err)
		require.GreaterOrEqual(t, elapsed, budget)
		require.LessOrEqual(t, elapsed, budget+stagger+10*time.Millisecond)
		require.Less(t, elapsed, 2*budget)
		dials := out.dialed()
		require.Len(t, dials, 2)
		require.Equal(t, reachabilityDestinations[1].String(), dials[1].destination.String())
		require.Equal(t, stagger, dials[1].at.Sub(start))
	})
}

// The second address answering beside a silent first is a working member, and
// is known as soon as it answers.
func TestASecondAddressAnsweringBesideASilentFirstClearsTheMember(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, member, out := verdictFixture(answerAddress(reachabilityDestinations[1]))
		stagger := s.probeStagger(member)
		start := time.Now()
		require.NoError(t, s.probeVerdict(context.Background(), member, reachabilityDestinations[0], 0))
		require.Equal(t, stagger, time.Since(start))
		require.Len(t, out.dialed(), 2)
		time.Sleep(time.Minute)
		synctest.Wait()
	})
}

// A member that works costs one dial: the second address is not asked.
func TestAFirstAddressAnsweringPromptlyCostsOneDial(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, member, out := verdictFixture(answerAll)
		require.NoError(t, s.probeVerdict(context.Background(), member, reachabilityDestinations[0], 0))
		time.Sleep(time.Minute)
		synctest.Wait()
		require.Len(t, out.dialed(), 1)
	})
}

// A refusal of the first address is a failure already, and the second is
// asked without waiting out the stagger.
func TestARefusedFirstAddressHasTheSecondAskedAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, member, out := verdictFixture(func(d probeDial) net.Conn {
			if d.destination.String() == reachabilityDestinations[0].String() {
				return &verdictConn{err: refused502}
			}
			return answerAll(d)
		})
		start := time.Now()
		require.NoError(t, s.probeVerdict(context.Background(), member, reachabilityDestinations[0], 0))
		require.Zero(t, time.Since(start))
		dials := out.dialed()
		require.Len(t, dials, 2)
		require.Zero(t, dials[1].at.Sub(start))
	})
}

// A proxy that answered that its own next hop is gone said something about
// the member, which no second address can route around.
func TestAProxySayingItsNextHopIsGoneIsNotAskedTheSecondAddress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gone := fmt.Errorf("%w: %w: unexpected response status: 503", naive.ErrNextHopUnreachable, naive.ErrProxyAnswered)
		s, member, out := verdictFixture(answerWith(gone))
		err := s.probeVerdict(context.Background(), member, reachabilityDestinations[0], 0)
		require.ErrorIs(t, err, naive.ErrNextHopUnreachable)
		require.ErrorIs(t, err, naive.ErrProxyAnswered)
		time.Sleep(time.Minute)
		synctest.Wait()
		require.Len(t, out.dialed(), 1)
	})
}

// A probe called off is no reading, and the evidence that sent it to a real
// address (member.refused, which probeTarget consumed) has to be put back,
// whichever of the two dials was out when it was called off.
func TestAProbeCalledOffGivesBackTheRefusal(t *testing.T) {
	for name, after := range map[string]time.Duration{"first out": 100 * time.Millisecond, "both out": time.Second} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, member, _ := verdictFixture(nil)
				ctx, cancel := context.WithCancel(context.Background())
				time.AfterFunc(after, cancel)
				err := s.probeVerdict(ctx, member, reachabilityDestinations[0], 0)
				require.ErrorIs(t, err, context.Canceled)
				require.True(t, member.refused.Load())
				time.Sleep(time.Minute)
				synctest.Wait()
			})
		})
	}
}

// A member excused as congested and then gone dark was given thirty seconds
// per address all the same. Once nothing has arrived for congestionGrace it is
// judged on an ordinary verdict.
func TestTheCongestionExcuseEndsWhenTheDataStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, member, out := verdictFixture(nil)
		stagger, budget := s.probeStagger(member), s.probeTimeout(member, reachabilityDestinations[0])
		member.noteDelivered()
		start := time.Now()
		s.markDown(member, probeSilence)
		require.True(t, member.congested.Load())
		time.Sleep(500 * time.Millisecond)
		synctest.Wait()
		require.True(t, member.healthy.Load(), "excused while the data is fresh")
		time.Sleep(10 * time.Second)
		synctest.Wait()
		require.False(t, member.healthy.Load())
		took := time.Duration(member.downAt.Load() - start.UnixNano())
		require.GreaterOrEqual(t, took, congestionGrace)
		require.LessOrEqual(t, took, congestionGrace+congestionGrace/4+stagger+budget)
		var short int
		for _, dial := range out.dialed() {
			if !dial.long() {
				short++
			}
		}
		require.Equal(t, 2, short, "one ordinary verdict, both addresses")
		require.False(t, member.refused.Load(), "a long probe called off for quiet consumed no refusal, and puts none back")
		s.closed.Store(true)
		time.Sleep(2 * time.Minute)
		synctest.Wait()
	})
}

// The other side: a member that keeps delivering is still outwaited for the
// whole settleTimeout, and condemned by the long probe alone.
func TestAMemberThatKeepsDeliveringIsGivenTheLongProbe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, member, out := verdictFixture(nil)
		stagger := s.probeStagger(member)
		quit := make(chan struct{})
		member.noteDelivered()
		go func() {
			for {
				select {
				case <-quit:
					return
				case <-time.After(200 * time.Millisecond):
					member.noteDelivered()
				}
			}
		}()
		start := time.Now()
		s.markDown(member, probeSilence)
		time.Sleep(settleTimeout - time.Second)
		synctest.Wait()
		require.True(t, member.healthy.Load())
		require.True(t, member.congested.Load())
		time.Sleep(time.Second + stagger + 10*time.Millisecond)
		synctest.Wait()
		require.False(t, member.healthy.Load(), "thirty seconds per address with no answer")
		require.GreaterOrEqual(t, time.Duration(member.downAt.Load()-start.UnixNano()), settleTimeout)
		for _, dial := range out.dialed() {
			require.True(t, dial.long(), "no ordinary verdict while the data kept arriving")
		}
		require.Len(t, out.dialed(), 2)
		close(quit)
		s.closed.Store(true)
		time.Sleep(2 * time.Minute)
		synctest.Wait()
	})
}

// A member condemned while a connection it carries has data waiting (its last
// read filled the buffer: a backlog, which says nothing either way) must not
// have what it carries cut on the short probe's word: the long probe decides,
// for as long as that connection stays behind, however long its client takes
// between bursts. Answered, the member is back with nothing cut; silent for
// settleTimeout, or silent on an ordinary probe once the backlog is read out
// or its connection closed, what went quiet is ended.
func TestAMemberCondemnedWhileDrainingIsOutlasted(t *testing.T) {
	for _, tc := range []struct {
		name string
		// held answers the long probe once released; every other probe of a-1
		// goes unanswered.
		held bool
		// every is how often the client takes more from the backlog; zero
		// is the one read that filled the buffer and no more.
		every time.Duration
		// ended is what stops the draining after the condemnation.
		ended func(busy *replayConn, backlog *backlogTunnel)
	}{
		{name: "long probe answered", held: true},
		{name: "long probe silent", every: 100 * time.Millisecond},
		{name: "client reads in bursts", every: 10 * time.Second},
		{name: "client never comes back"},
		{name: "backlog read out", ended: func(busy *replayConn, backlog *backlogTunnel) {
			backlog.short.Store(true)
			_, _ = busy.Read(make([]byte, 64))
		}},
		{name: "connection closed", ended: func(busy *replayConn, _ *backlogTunnel) { busy.Close() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newCarriedFixture(nil, answerAll)
				release := make(chan struct{})
				if tc.held {
					// The long probe's answer is held, so the condemnation it
					// lifts can be seen first.
					f.outA.answer = func(d probeDial) net.Conn {
						if d.long() {
							<-release
						}
						return answerLong(d)
					}
				}
				backlog := newBacklogTunnel(false)
				busy := f.open(t, backlog, nil)
				_, err := busy.Read(make([]byte, 64))
				require.NoError(t, err)
				require.True(t, f.a.draining(), "the read filled its buffer: more is waiting")
				stop := func() {}
				if tc.every > 0 {
					stop = keepReading(busy, tc.every)
				}
				defer stop()
				tunnel := newSilentTunnel()
				quiet := f.open(t, tunnel, nil)
				done := readOut(quiet)
				time.Sleep(2 * time.Second)
				stagger, budget := f.smart.probeStagger(f.a), f.smart.probeTimeout(f.a, reachabilityDestinations[0])
				f.smart.confirmDown(f.a)
				time.Sleep(stagger + budget)
				synctest.Wait()
				condemnedAt := time.Now()
				require.False(t, f.a.healthy.Load(), "condemned: no new connection belongs on it")
				require.False(t, f.a.delivering(condemnedAt))
				require.True(t, f.a.outlasting.Load(), "the long probe is out")
				require.False(t, closedTunnel(tunnel), "but nothing cut on a short probe's silence")
				requireStillReading(t, done, "ended while draining")
				switch {
				case tc.held:
					close(release)
					synctest.Wait()
					require.True(t, f.a.healthy.Load(), "the long probe's answer lets it back in")
					time.Sleep(time.Minute)
					synctest.Wait()
					require.False(t, closedTunnel(tunnel))
					requireStillReading(t, done, "ended on a member that answered")
				case tc.ended != nil:
					time.Sleep(3 * time.Second)
					synctest.Wait()
					require.False(t, closedTunnel(tunnel))
					tc.ended(busy, backlog)
					require.False(t, f.a.draining())
					time.Sleep(congestionGrace/4 + stagger + budget + 10*time.Millisecond)
					requireEndedByCondemnation(t, done)
					require.Less(t, time.Since(condemnedAt), settleTimeout/2)
					var short int
					for _, dial := range f.outA.dialed() {
						if !dial.long() {
							short++
						}
					}
					require.Equal(t, 4, short, "the confirming probe and one ordinary verdict once nothing was waiting")
				default:
					time.Sleep(settleTimeout - time.Second)
					synctest.Wait()
					require.True(t, f.a.draining())
					require.False(t, closedTunnel(tunnel), "not before settleTimeout")
					requireStillReading(t, done, "ended before settleTimeout")
					time.Sleep(time.Second + stagger + 10*time.Millisecond)
					requireEndedByCondemnation(t, done)
					require.False(t, f.a.healthy.Load())
				}
				stop()
				f.drain(busy, quiet)
			})
		})
	}
}

// A race's winner was handed over unregistered, so a condemnation of its
// member left a raced download open on a leg gone dark.
func TestARacesWinnerIsCarriedByItsMember(t *testing.T) {
	t.Parallel()
	f := newCarryFixture(t, false)
	conn, _ := f.dialRace(t, "carried.example")
	close(f.answer)
	waitWinner(t, conn)
	raced, isRace := conn.(*raceConn)
	require.True(t, isRace)
	winner, isReplay := raced.current().(*replayConn)
	require.True(t, isReplay)
	for _, group := range f.smart.groups {
		member := group.members[0]
		if member == winner.member {
			require.Equal(t, []*replayConn{winner}, member.carried())
		} else {
			require.Empty(t, member.carried(), "a loser carries nothing")
		}
	}
	require.NoError(t, conn.Close())
	require.Empty(t, winner.member.carried())
}

// outwait's verdict, like markDown's, ends what went quiet with the member
// once the data has stopped; a member condemned after the whole settleTimeout
// with data still arriving keeps what it carries.
func TestTheLongProbesVerdictEndsTheQuietConnectionsOnlyOnceTheDataStopped(t *testing.T) {
	for name, keepsDelivering := range map[string]bool{"data stopped": false, "still delivering": true} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newCarriedFixture(nil, answerAll)
				tunnel := newSilentTunnel()
				quiet := f.open(t, tunnel, nil)
				done := readOut(quiet)
				quit := make(chan struct{})
				f.a.noteDelivered()
				if keepsDelivering {
					go func() {
						for {
							select {
							case <-quit:
								return
							case <-time.After(200 * time.Millisecond):
								f.a.noteDelivered()
							}
						}
					}()
				}
				f.smart.markDown(f.a, probeSilence)
				require.True(t, f.a.congested.Load())
				if !keepsDelivering {
					time.Sleep(5 * time.Second)
					synctest.Wait()
					require.False(t, f.a.healthy.Load())
					requireEndedByCondemnation(t, done)
				} else {
					time.Sleep(settleTimeout + 2*time.Second)
					synctest.Wait()
					require.False(t, f.a.healthy.Load(), "condemned by the long probe")
					require.True(t, f.a.delivering(time.Now()))
					require.False(t, closedTunnel(tunnel))
					requireStillReading(t, done, "ended on a member still delivering")
					require.Empty(t, f.outB.dialed(), "nothing to ask a witness about")
				}
				close(quit)
				f.drain(quiet)
			})
		})
	}
}

// relayedUnmeasured is a member probeTarget would send to a real address on
// every count: a relay, with its interior unmeasured, that refused traffic.
func relayedUnmeasured(member *smartMember) *smartMember {
	member.chained.Store(true)
	member.refused.Store(true)
	return member
}

// The leg check asks the heartbeat's address whatever the member is, so it
// emits nothing past the chain and consumes no refusal that a confirming
// probe still needs; and it has a flight and a window of its own, so it never
// holds a confirming probe off.
func TestALegCheckAsksOnlyTheLegAndKeepsToItself(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		out := &scriptedOutbound{answer: answerAll}
		member := relayedUnmeasured(newMember("a-1", ms(30)))
		member.outbound = out
		s := &Smart{
			ctx: context.Background(), logger: logger.NOP(),
			cache:        newSmartCache(context.Background(), "smart"),
			groups:       []*smartGroup{{tag: "a", members: []*smartMember{member}}},
			recheckAfter: time.Hour,
		}
		require.True(t, isReachability(probeTarget(member)), "the fixture is one probeTarget sends to a real address")
		relayedUnmeasured(member) // probeTarget consumed the refusal
		s.checkLeg(member, time.Second)
		synctest.Wait()
		dials := out.dialed()
		require.Len(t, dials, 1)
		require.True(t, naive.IsProbe(dials[0].destination))
		require.True(t, member.refused.Load(), "the refusal is left for the confirming probe")
		require.Zero(t, member.suspectedAt.Load())
		require.False(t, member.suspicionQueued.Load())

		time.Sleep(time.Second)
		s.checkLeg(member, time.Second)
		synctest.Wait()
		require.Len(t, out.dialed(), 1, "one per suspicionInterval")
		time.Sleep(suspicionInterval)
		s.checkLeg(member, time.Second)
		synctest.Wait()
		require.Len(t, out.dialed(), 2)

		time.Sleep(suspicionInterval)
		member.probing.Store(true)
		s.checkLeg(member, time.Second)
		synctest.Wait()
		require.Len(t, out.dialed(), 2, "a confirming probe out asks more than this would")
		member.probing.Store(false)
		s.closed.Store(true)
	})
}

func TestAConfirmingProbeIsNotHeldOffByALegCheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		out := &scriptedOutbound{answer: answerAll, gate: gate}
		member := newMember("a-1", ms(30))
		member.outbound = out
		s := &Smart{
			ctx: context.Background(), logger: logger.NOP(),
			cache:        newSmartCache(context.Background(), "smart"),
			groups:       []*smartGroup{{tag: "a", members: []*smartMember{member}}},
			recheckAfter: time.Hour,
		}
		s.checkLeg(member, time.Second)
		synctest.Wait()
		require.Len(t, out.dialed(), 1, "the check is out")
		s.confirmDown(member)
		synctest.Wait()
		dials := out.dialed()
		require.Len(t, dials, 2)
		require.True(t, isReachability(dials[1].destination), "the confirming probe went out beside it")
		close(gate)
		time.Sleep(time.Minute)
		synctest.Wait()
		s.closed.Store(true)
	})
}

// The witness is asked whether this end's network is there, at the address
// its last proxy answers itself, even when it is a relay that probeTarget
// would send to a real one.
func TestTheWitnessIsAskedOnlyItsLeg(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(nil, answerAll)
		f.b.chainWindow = rollingCost{}
		relayedUnmeasured(f.b)
		tunnel := newSilentTunnel()
		quiet := f.open(t, tunnel, nil)
		done := readOut(quiet)
		time.Sleep(2 * time.Second)
		f.smart.markDown(f.a, legRefused)
		requireEndedByCondemnation(t, done)
		dials := f.outB.dialed()
		require.Len(t, dials, 1)
		require.True(t, naive.IsProbe(dials[0].destination))
		require.True(t, f.b.refused.Load())
		f.drain(quiet)
	})
}

// sessionGoneConn is a probe whose session went away under it.
type sessionGoneConn struct{ answeringConn }

func (c *sessionGoneConn) Measure(context.Context) (naive.ConnMeasurement, error) {
	return naive.ConnMeasurement{}, fmt.Errorf("%w: %w", naive.ErrNextHopUnreachable, net.ErrClosed)
}

// Beside a dark first address, a session that goes away takes the second
// with it; asked once, a member that works was condemned on it.
func TestTheSecondAddressIsRetriedOnASessionThatWentAway(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var second atomic.Int32
		s, member, out := verdictFixture(func(d probeDial) net.Conn {
			if d.destination.String() != reachabilityDestinations[1].String() {
				return nil
			}
			if second.Add(1) == 1 {
				return &sessionGoneConn{}
			}
			return answerAll(d)
		})
		require.NoError(t, s.probeVerdict(context.Background(), member, reachabilityDestinations[0], 0))
		require.EqualValues(t, 2, second.Load(), "retried once, and judged by the retry")
		require.Len(t, out.dialed(), 3)
		time.Sleep(time.Minute)
		synctest.Wait()
	})
}

// refuseWhen has the proxy refuse both real addresses on the probes long
// picks out (502: an exit that reaches neither), and leaves the others dark.
func refuseWhen(long bool) func(probeDial) net.Conn {
	return func(d probeDial) net.Conn {
		if d.long() == long {
			return &verdictConn{err: refused502}
		}
		return nil
	}
}

// A proxy that answered said its exit reaches nothing; its leg, and what the
// member carries on it, are working. Read as gone, the long probe's refusal
// ended the quiet connections of a member condemned while draining.
func TestALongProbeTheProxyRefusedEndsNothingItCarries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(refuseWhen(true), answerAll)
		busy := f.open(t, newBacklogTunnel(false), nil)
		_, err := busy.Read(make([]byte, 64))
		require.NoError(t, err)
		require.True(t, f.a.draining())
		tunnel := newSilentTunnel()
		quiet := f.open(t, tunnel, nil)
		done := readOut(quiet)
		time.Sleep(2 * time.Second)
		f.smart.confirmDown(f.a)
		time.Sleep(time.Minute)
		synctest.Wait()
		require.False(t, f.a.healthy.Load(), "out of service")
		long := 0
		for _, dial := range f.outA.dialed() {
			if dial.long() {
				long++
			}
		}
		require.Equal(t, 2, long, "the long probe was asked, and refused on both addresses")
		require.False(t, closedTunnel(tunnel))
		requireStillReading(t, done, "ended on a refusal the proxy answered")
		require.Empty(t, f.outB.dialed(), "no witness asked")
		f.drain(busy, quiet)
	})
}

// The same for outwait: a congested member whose data stopped and whose
// ordinary probe the proxy then refused is condemned, and keeps what it
// carries.
func TestAnOrdinaryProbeTheProxyRefusedAfterTheDataStoppedEndsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(refuseWhen(false), answerAll)
		tunnel := newSilentTunnel()
		quiet := f.open(t, tunnel, nil)
		done := readOut(quiet)
		f.a.noteDelivered()
		f.smart.markDown(f.a, probeSilence)
		require.True(t, f.a.congested.Load())
		time.Sleep(5 * time.Second)
		synctest.Wait()
		require.False(t, f.a.healthy.Load(), "condemned on the refusal")
		require.NotEmpty(t, f.outA.dialed())
		require.False(t, f.outA.dialed()[len(f.outA.dialed())-1].long(), "by the ordinary probe after the data stopped")
		require.False(t, closedTunnel(tunnel))
		requireStillReading(t, done, "ended on a refusal the proxy answered")
		require.Empty(t, f.outB.dialed())
		f.drain(quiet)
	})
}

// pushTunnel is a silentTunnel whose writes the leg makes wait: each takes
// wait, and none returns while gate (when set) is shut.
type pushTunnel struct {
	*silentTunnel
	wait atomic.Int64
	gate chan struct{}
}

func newPushTunnel(wait time.Duration) *pushTunnel {
	tunnel := &pushTunnel{silentTunnel: newSilentTunnel()}
	tunnel.wait.Store(int64(wait))
	return tunnel
}

func (c *pushTunnel) Write(p []byte) (int, error) {
	if c.gate != nil {
		select {
		case <-c.gate:
		case <-c.closed:
			return 0, net.ErrClosed
		}
	}
	time.Sleep(time.Duration(c.wait.Load()))
	return len(p), nil
}

// pushing writes into conn every 200ms until stop is called.
func pushing(conn *replayConn) (stop func()) {
	quit, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			if _, err := conn.Write([]byte("upload")); err != nil {
				return
			}
			select {
			case <-quit:
				return
			case <-time.After(200 * time.Millisecond):
			}
		}
	}()
	return sync.OnceFunc(func() { close(quit); <-done })
}

// condemnWithWitness condemns a-1 on sight, has b-1 heard from after it, and
// then fails a probe of a-1: whatever endQuiet ends is ended at once.
func (f *carriedFixture) condemnWithWitness() {
	f.smart.condemn(f.a, legRefused)
	time.Sleep(100 * time.Millisecond)
	f.b.noteDelivered()
	time.Sleep(100 * time.Millisecond)
	f.smart.markDown(f.a, legRefused)
	synctest.Wait()
}

// A write the leg took at once says nothing: a leg gone dark has room until
// its buffers fill. One it made wait and then took is the leg at work.
func TestAWriteTheLegMadeWaitIsTheLegAtWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(nil, nil)
		tunnel := newPushTunnel(0)
		conn := f.open(t, tunnel, nil)
		time.Sleep(time.Second)
		_, err := conn.Write([]byte("small"))
		require.NoError(t, err)
		require.Zero(t, f.a.tookAt.Load(), "taken at once")
		require.Zero(t, conn.pushedAt.Load())
		tunnel.wait.Store(int64(writeWaited))
		_, err = conn.Write([]byte("upload"))
		require.NoError(t, err)
		require.Equal(t, time.Now().UnixNano(), f.a.tookAt.Load())
		require.Equal(t, time.Now().UnixNano(), conn.pushedAt.Load())
		require.True(t, f.a.moving(time.Now()))
		f.drain(conn)
	})
}

// A member taking an upload has nothing arriving, and a probe waiting behind
// the upload's queue goes unanswered; condemning it moved the upload to the
// next group to saturate that one.
func TestAProbeLeftUnansweredBehindAnUploadIsExcused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(nil, answerAll)
		conn := f.open(t, newPushTunnel(50*time.Millisecond), nil)
		stop := pushing(conn)
		time.Sleep(2 * time.Second)
		verdict := f.smart.probeStagger(f.a) + f.smart.probeTimeout(f.a, reachabilityDestinations[0])
		f.smart.confirmDown(f.a)
		time.Sleep(verdict + 100*time.Millisecond)
		synctest.Wait()
		require.False(t, f.a.delivering(time.Now()), "nothing is arriving")
		require.True(t, f.a.healthy.Load(), "excused: the leg is taking the upload")
		require.True(t, f.a.congested.Load())
		stop()
		f.drain(conn)
	})
}

// An upload's queue outlasts its writes: a probe asked after they stopped is
// still behind what they left, when a probe was already excused during the
// upload, and the long probe out for that excuse is not called off.
func TestAnUploadsTailIsStillExcused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(nil, answerAll)
		conn := f.open(t, newPushTunnel(50*time.Millisecond), nil)
		stop := pushing(conn)
		time.Sleep(2 * time.Second)
		verdict := f.smart.probeStagger(f.a) + f.smart.probeTimeout(f.a, reachabilityDestinations[0])
		f.smart.confirmDown(f.a)
		time.Sleep(verdict + 100*time.Millisecond)
		synctest.Wait()
		require.True(t, f.a.congested.Load(), "excused during the upload")
		stop()
		time.Sleep(3 * time.Second)
		require.False(t, f.a.moving(time.Now()), "the writes stopped")
		f.smart.confirmDown(f.a)
		time.Sleep(verdict + 100*time.Millisecond)
		synctest.Wait()
		require.True(t, f.a.healthy.Load(), "the tail of the upload's queue is excused too")
		var short, long int
		for _, dial := range f.outA.dialed() {
			if dial.long() {
				long++
			} else {
				short++
			}
		}
		require.Equal(t, 4, short, "two confirming probes, and no ordinary verdict calling the long probe off")
		require.Equal(t, 2, long)
		f.drain(conn)
	})
}

// With no excuse during the upload, a probe after its writes stopped is the
// first word on the member and condemns it. That used to end what had gone
// quiet beside the upload at once; but the upload's queue is still ahead of
// the probe in its tail, so the member may be live, and cutting its
// connections then cut a working exit's (second review). Condemned in the
// tail, it is out of service and keeps everything it carries; the next
// verdict once settleTimeout has passed since the leg last took anything (a
// recheck, which comes through markDown) ends what is still quiet, the
// upload too, being no longer owed its answer.
func TestACondemnationInAnUploadsTailEndsNothingUntilTheTailIsOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(nil, answerAll)
		uploadTunnel := newPushTunnel(50 * time.Millisecond)
		upload := f.open(t, uploadTunnel, nil)
		uploadRead := readOut(upload)
		quietTunnel := newSilentTunnel()
		quiet := f.open(t, quietTunnel, nil)
		quietRead := readOut(quiet)
		stop := pushing(upload)
		time.Sleep(3 * time.Second)
		stop()
		lastTake := f.a.tookAt.Load()
		time.Sleep(2 * time.Second)
		verdict := f.smart.probeStagger(f.a) + f.smart.probeTimeout(f.a, reachabilityDestinations[0])
		f.smart.confirmDown(f.a)
		time.Sleep(verdict + 100*time.Millisecond)
		synctest.Wait()
		require.False(t, f.a.healthy.Load(), "no excuse was ever given, so nothing is queueing: out of service")
		require.True(t, f.a.tailing(time.Now()))
		require.False(t, closedTunnel(quietTunnel), "nothing is ended in the tail")
		requireStillReading(t, quietRead, "the quiet connection was ended in the tail")
		require.False(t, closedTunnel(uploadTunnel.silentTunnel))
		requireStillReading(t, uploadRead, "the upload was ended in the tail")
		require.Empty(t, f.outB.dialed(), "no witness asked")

		time.Sleep(time.Until(time.Unix(0, lastTake).Add(settleTimeout + time.Second)))
		require.False(t, f.a.tailing(time.Now()))
		f.smart.markDown(f.a, probeSilence)
		requireEndedByCondemnation(t, quietRead)
		requireEndedByCondemnation(t, uploadRead)
		f.drain(upload, quiet)
	})
}

// The pushed clause of endQuiet: outside a tail, which a stalled leg is, an
// upload pushed since anything came back on it is still owed its answer.
// Here one connection's upload was taken and ended; another's write is then
// held by the leg until the member is stalled, and its condemnation ends
// the quiet connection but neither the upload nor the write out.
func TestAnUploadOwedItsAnswerIsKeptBesideALegThatStopped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(nil, answerAll)
		uploadTunnel := newPushTunnel(50 * time.Millisecond)
		upload := f.open(t, uploadTunnel, nil)
		uploadRead := readOut(upload)
		quietTunnel := newSilentTunnel()
		quiet := f.open(t, quietTunnel, nil)
		quietRead := readOut(quiet)
		heldTunnel := newPushTunnel(0)
		heldTunnel.gate = make(chan struct{})
		held := f.open(t, heldTunnel, nil)
		heldRead := readOut(held)
		stop := pushing(upload)
		time.Sleep(2 * time.Second)
		stop()
		go func() { _, _ = held.Write([]byte("request")) }()
		time.Sleep(settleSuspicion + time.Second)
		require.True(t, f.a.stalled(time.Now()))
		require.False(t, f.a.tailing(time.Now()), "a stalled leg has no tail")
		f.condemnWithWitness()
		requireEndedByCondemnation(t, quietRead)
		require.False(t, closedTunnel(uploadTunnel.silentTunnel), "the upload is owed its answer")
		requireStillReading(t, uploadRead, "the upload was ended")
		requireStillReading(t, heldRead, "the write out was ended")
		f.drain(upload, quiet, held)
	})
}

// A write still out on the tunnel is the client waiting on the leg, not a
// connection gone quiet; but not for longer than a CONNECT is waited for.
func TestAConnectionWithAWriteOutIsNotEnded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(nil, answerAll)
		tunnel := newPushTunnel(0)
		tunnel.gate = make(chan struct{})
		conn := f.open(t, tunnel, nil)
		done := readOut(conn)
		written := make(chan error, 1)
		go func() {
			_, err := conn.Write([]byte("upload"))
			written <- err
		}()
		time.Sleep(2 * time.Second)
		f.condemnWithWitness()
		require.False(t, closedTunnel(tunnel.silentTunnel))
		requireStillReading(t, done, "ended with a write out")

		// A write out for settleTimeout is a leg that took nothing in all
		// that time: the next sweep ends it.
		time.Sleep(settleTimeout)
		f.smart.markDown(f.a, legRefused)
		requireEndedByCondemnation(t, done)
		require.ErrorIs(t, <-written, net.ErrClosed, "the write out is released with it")
		f.drain(conn)
	})
}

// Sparing every connection that writes would spare them all: a client
// sending small things the tunnel takes at once into a dark leg is ended.
func TestAConnectionThatOnlyWroteWhatTheTunnelTookAtOnceIsEnded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(nil, answerAll)
		conn := f.open(t, newPushTunnel(0), nil)
		done := readOut(conn)
		stop := pushing(conn)
		time.Sleep(2 * time.Second)
		f.condemnWithWitness()
		requireEndedByCondemnation(t, done)
		stop()
		f.drain(conn)
	})
}

// An upload is owed an answer only until one comes, or for as long as a
// connection waits for its CONNECT; after that it is quiet like any other.
// Answered within the upload's tail, nothing is ended at all (see
// TestACondemnationInAnUploadsTailEndsNothingUntilTheTailIsOver), so that
// case is judged on a leg that has since stalled under another write.
func TestAnUploadAnsweredOrLongAgoIsEndedLikeAnyOther(t *testing.T) {
	for name, answered := range map[string]bool{"answered since": true, "pushed long ago": false} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newCarriedFixture(nil, answerAll)
				tunnel := newPushTunnel(50 * time.Millisecond)
				conn := f.open(t, tunnel, nil)
				done := readOut(conn)
				time.Sleep(500 * time.Millisecond)
				_, err := conn.Write([]byte("upload"))
				require.NoError(t, err)
				require.NotZero(t, conn.pushedAt.Load())
				if answered {
					time.Sleep(500 * time.Millisecond)
					tunnel.answer <- []byte("ok")
					require.NoError(t, <-done)
					done = readOut(conn)
					heldTunnel := newPushTunnel(0)
					heldTunnel.gate = make(chan struct{})
					held := f.open(t, heldTunnel, nil)
					defer held.Close()
					go func() { _, _ = held.Write([]byte("request")) }()
					time.Sleep(settleSuspicion + time.Second)
					require.False(t, f.a.tailing(time.Now()))
				} else {
					time.Sleep(settleTimeout + time.Second)
				}
				f.condemnWithWitness()
				requireEndedByCondemnation(t, done)
				f.drain(conn)
			})
		})
	}
}

// A client whose writes the leg keeps taking under backpressure has been
// answered by the leg; checking it costs a probe every window of an upload.
func TestWritesTakenUnderBackpressureRaiseNoLegCheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(answerAll, answerAll)
		conn := f.open(t, newPushTunnel(50*time.Millisecond), nil)
		time.Sleep(time.Second)
		stop := pushing(conn)
		time.Sleep(10 * time.Second)
		synctest.Wait()
		require.Empty(t, f.outA.dialed())
		stop()
		f.drain(conn)
	})
}

// Another member's leg taking an upload after the condemnation shows this
// end's network is there, as well as anything arriving would.
func TestAnotherMemberTakingAnUploadIsWitnessEnough(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(nil, answerAll)
		conn := f.open(t, newSilentTunnel(), nil)
		done := readOut(conn)
		time.Sleep(2 * time.Second)
		f.smart.condemn(f.a, legRefused)
		time.Sleep(100 * time.Millisecond)
		f.b.noteTaken(time.Now().UnixNano())
		time.Sleep(100 * time.Millisecond)
		f.smart.markDown(f.a, legRefused)
		requireEndedByCondemnation(t, done)
		require.Empty(t, f.outB.dialed())
		f.drain(conn)
	})
}

// stallTunnel is a pushTunnel whose leg stops taking anything once stall is
// set: a write then stays out until the tunnel is closed.
type stallTunnel struct {
	*pushTunnel
	stall atomic.Bool
}

func newStallTunnel() *stallTunnel {
	return &stallTunnel{pushTunnel: newPushTunnel(50 * time.Millisecond)}
}

func (c *stallTunnel) Write(p []byte) (int, error) {
	if c.stall.Load() {
		<-c.closed
		return 0, net.ErrClosed
	}
	return c.pushTunnel.Write(p)
}

// reachabilityDials counts the ordinary-budget probes of a real address.
func reachabilityDials(out *scriptedOutbound) (short, long int) {
	for _, dial := range out.dialed() {
		switch {
		case !isReachability(dial.destination):
		case dial.long():
			long++
		default:
			short++
		}
	}
	return
}

// A leg that stops under an upload leaves a write out on it. The tail an
// upload buys is for a queue still being emptied, not for a leg that has
// held one write for settleSuspicion: then a probe's silence condemns, and
// the long probe out for the upload's excuse gives way to an ordinary one.
func TestALegThatStopsUnderAnUploadIsNoLongerQueueing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(nil, answerAll)
		tunnel := newStallTunnel()
		conn := f.open(t, tunnel, nil)
		stop := pushing(conn)
		time.Sleep(2 * time.Second)
		verdict := f.smart.probeStagger(f.a) + f.smart.probeTimeout(f.a, reachabilityDestinations[0])
		f.smart.confirmDown(f.a)
		time.Sleep(verdict + 100*time.Millisecond)
		synctest.Wait()
		require.True(t, f.a.healthy.Load(), "excused while the leg was taking")
		require.True(t, f.a.queueing(time.Now()), "and the tail is armed")
		require.True(t, f.a.outwaiting.Load(), "the long probe is out")
		_, long := reachabilityDials(f.outA)
		require.Positive(t, long)

		tunnel.stall.Store(true)
		time.Sleep(settleSuspicion + 400*time.Millisecond)
		synctest.Wait()
		require.True(t, f.a.stalled(time.Now()))
		require.False(t, f.a.queueing(time.Now()), "a write held that long is a leg that stopped")
		short, _ := reachabilityDials(f.outA)
		require.Greater(t, short, 2, "the long probe was called off and an ordinary one asked")
		f.smart.markDown(f.a, probeSilence)
		require.False(t, f.a.healthy.Load(), "silence now condemns")
		f.drain(conn)
		stop()
	})
}

// The same death with nothing else asked of the member: the watch the
// upload's own write armed keeps watching while that write is out, and asks
// the leg once nothing more has gone through.
func TestTheWatchOfAnUploadOutlastsAWriteTheLegHolds(t *testing.T) {
	for name, stalls := range map[string]bool{"leg stops": true, "upload ends": false} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newCarriedFixture(answerAll, answerAll)
				tunnel := newStallTunnel()
				conn := f.open(t, tunnel, nil)
				time.Sleep(time.Second)
				stop := pushing(conn)
				time.Sleep(time.Second)
				if stalls {
					tunnel.stall.Store(true)
				} else {
					stop()
				}
				stoppedAt := time.Now()
				time.Sleep(2*settleSuspicion + time.Second)
				synctest.Wait()
				dials := f.outA.dialed()
				if stalls {
					require.Len(t, dials, 1, "the leg was asked")
					require.True(t, naive.IsProbe(dials[0].destination))
					require.LessOrEqual(t, dials[0].at.Sub(stoppedAt), 2*settleSuspicion)
				} else {
					require.Empty(t, dials, "an upload that ended raises nothing")
					require.False(t, f.a.expecting.Load(), "and its watch stopped")
					time.Sleep(time.Minute)
					synctest.Wait()
					require.Empty(t, f.outA.dialed())
				}
				f.drain(conn)
				stop()
			})
		})
	}
}

// An excuse earned by a download says nothing of a queue on the way up.
// Arming the upload's tail on it kept a member whose download had stopped
// for the whole settleTimeout, because its leg had taken a write a few
// seconds before.
func TestADownloadsExcuseArmsNoUploadTail(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(nil, answerAll)
		conn := f.open(t, newPushTunnel(50*time.Millisecond), nil)
		_, err := conn.Write([]byte("request"))
		require.NoError(t, err)
		require.NotZero(t, f.a.tookAt.Load(), "the leg took a write under backpressure")
		time.Sleep(5 * time.Second)
		f.a.noteDelivered()
		f.smart.markDown(f.a, probeSilence)
		require.True(t, f.a.congested.Load(), "excused for the download")
		require.Zero(t, f.a.excusedAt.Load(), "on delivery alone: no tail armed")
		time.Sleep(10 * time.Second)
		synctest.Wait()
		require.False(t, f.a.healthy.Load(), "condemned on the ordinary probe once the data stopped, not kept for settleTimeout")
		f.drain(conn)
	})
}

// An excuse earned while the leg is taking an upload arms its tail.
func TestAnUploadsExcuseArmsItsTail(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(nil, answerAll)
		conn := f.open(t, newPushTunnel(50*time.Millisecond), nil)
		stop := pushing(conn)
		time.Sleep(2 * time.Second)
		f.smart.markDown(f.a, probeSilence)
		require.True(t, f.a.healthy.Load())
		require.Equal(t, time.Now().UnixNano(), f.a.excusedAt.Load())
		stop()
		f.drain(conn)
	})
}

// The reviewer's sequence: an upload ends normally, and a small request on
// another connection goes unanswered while its queue is still ahead of
// everything. That is the tail, not yet a leg gone dark: nothing is checked
// or ended while it lasts. But the check is put off, not dropped: a member
// that died in the tail was left to its heartbeat (55 s on the chain). With
// no further write, the leg is asked when the tail ends, unless something
// came through the member meanwhile.
func TestAnUnansweredWriteInAnUploadsTailIsCheckedWhenTheTailEnds(t *testing.T) {
	for name, delivered := range map[string]bool{"nothing more heard": false, "answered in the tail": true} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newCarriedFixture(answerAll, answerAll)
				upload := f.open(t, newPushTunnel(50*time.Millisecond), nil)
				requestTunnel := newSilentTunnel()
				request := f.open(t, requestTunnel, nil)
				requestRead := readOut(request)
				stop := pushing(upload)
				time.Sleep(5 * time.Second)
				stop()
				tailEnds := time.Unix(0, f.a.tookAt.Load()).Add(settleTimeout)
				time.Sleep(4 * time.Second)
				_, err := request.Write([]byte("GET / HTTP/1.1\r\n\r\n"))
				require.NoError(t, err)
				time.Sleep(settleSuspicion + time.Second)
				synctest.Wait()
				require.Empty(t, f.outA.dialed(), "no leg check in the tail")
				require.True(t, f.a.healthy.Load())
				requireStillReading(t, requestRead, "ended in the tail")
				if delivered {
					requestTunnel.answer <- []byte("HTTP/1.1 200 OK\r\n\r\n")
					require.NoError(t, <-requestRead)
					require.True(t, f.a.delivering(time.Now()))
				}

				time.Sleep(time.Until(tailEnds) - 10*time.Millisecond)
				synctest.Wait()
				require.Empty(t, f.outA.dialed(), "not before the tail ends")
				time.Sleep(20 * time.Millisecond)
				synctest.Wait()
				if delivered {
					time.Sleep(time.Minute)
					synctest.Wait()
					require.Empty(t, f.outA.dialed(), "answered: nothing to check")
				} else {
					dials := f.outA.dialed()
					require.Len(t, dials, 1, "the tail is over and nothing came back: the leg is asked")
					require.True(t, naive.IsProbe(dials[0].destination))
					require.False(t, dials[0].at.Before(tailEnds))
				}
				require.True(t, f.a.healthy.Load())
				f.drain(upload, request)
			})
		})
	}
}

// A write the leg has held for the whole wait is the leg stopped, whatever
// else the member was heard doing meanwhile.
func TestAWriteHeldForTheWholeWaitRaisesTheCheckEvenWhenHeard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(answerAll, answerAll)
		heldTunnel := newPushTunnel(0)
		heldTunnel.gate = make(chan struct{})
		held := f.open(t, heldTunnel, nil)
		feedTunnel := newSilentTunnel()
		feed := f.open(t, feedTunnel, nil)
		quit, fed := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(fed)
			for {
				// Not readOut: synctest.Wait is the test goroutine's alone.
				done := make(chan error, 1)
				go func() {
					_, err := feed.Read(make([]byte, 64))
					done <- err
				}()
				select {
				case <-quit:
					return
				case <-time.After(500 * time.Millisecond):
				}
				feedTunnel.answer <- []byte("x")
				if <-done != nil {
					return
				}
			}
		}()
		time.Sleep(time.Second)
		go func() { _, _ = held.Write([]byte("request")) }()
		time.Sleep(settleSuspicion + time.Millisecond)
		synctest.Wait()
		require.True(t, f.a.delivering(time.Now()), "heard from all along")
		dials := f.outA.dialed()
		require.Len(t, dials, 1)
		require.True(t, naive.IsProbe(dials[0].destination))
		close(quit)
		f.drain(held, feed)
		<-fed
	})
}

// pausedDevice is a device asleep when paused is set.
type pausedDevice struct {
	pause.Manager
	paused atomic.Bool
}

func (d *pausedDevice) IsDevicePaused() bool  { return d.paused.Load() }
func (d *pausedDevice) IsNetworkPaused() bool { return false }

// A device going to sleep tears its network down, and a leg check then reads
// that as the member gone.
func TestALegCheckWaitsForTheDeviceToWake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(answerAll, answerAll)
		device := &pausedDevice{}
		device.paused.Store(true)
		f.smart.pause = device
		f.smart.checkLeg(f.a, settleSuspicion)
		synctest.Wait()
		require.Empty(t, f.outA.dialed())
		device.paused.Store(false)
		f.smart.checkLeg(f.a, settleSuspicion)
		synctest.Wait()
		require.Len(t, f.outA.dialed(), 1)
		f.drain()
	})
}

// A client writing again while a watch is out, after the write that armed it
// was answered: the later write is watched too. Without it, a client whose
// last request went into a leg just gone dark, and who then only waited for
// the answer, was left to the heartbeat (S12after, three runs of five).
func TestAWriteMadeWhileAWatchIsOutIsWatched(t *testing.T) {
	for name, gap := range map[string]time.Duration{"a second later": time.Second, "as the answer comes in": 20 * time.Millisecond} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newCarriedFixture(answerAll, answerAll)
				f.smart.expect(f.a)
				time.Sleep(100 * time.Millisecond)
				f.a.noteDelivered()
				time.Sleep(gap)
				f.smart.expect(f.a)
				time.Sleep(time.Second)
				synctest.Wait()
				require.Empty(t, f.outA.dialed(), "the first watch is not done yet")
				time.Sleep(2*settleSuspicion + time.Second)
				synctest.Wait()
				dials := f.outA.dialed()
				require.Len(t, dials, 1, "the later write went unanswered: the leg is asked")
				require.True(t, naive.IsProbe(dials[0].destination))
				require.False(t, f.a.expecting.Load())
				f.drain()
			})
		})
	}
}

// And a later write that is answered ends the watch with nothing asked.
func TestAWatchEndsWithTheWritesItWasGoingOnFor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(answerAll, answerAll)
		for range 10 {
			f.smart.expect(f.a)
			time.Sleep(100 * time.Millisecond)
			f.a.noteDelivered()
			time.Sleep(time.Second)
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		require.Empty(t, f.outA.dialed(), "everything written was answered")
		require.False(t, f.a.expecting.Load(), "and the watch is over")
		f.drain()
	})
}

// Both real addresses fail, one refused and one silent: the proxy answered,
// whichever came first, and what the member carries is kept.
func TestARefusalBesideSilenceIsReadAsTheProxyAnswering(t *testing.T) {
	for name, refusedFirst := range map[string]bool{"refused first": true, "silent first": false} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				refused := reachabilityDestinations[1]
				if refusedFirst {
					refused = reachabilityDestinations[0]
				}
				s, member, _ := verdictFixture(func(d probeDial) net.Conn {
					if d.destination.String() == refused.String() {
						return &verdictConn{err: refused502}
					}
					return nil
				})
				err := s.probeVerdict(context.Background(), member, reachabilityDestinations[0], 0)
				require.ErrorIs(t, err, naive.ErrProxyAnswered)
				require.False(t, gone(member, err))
			})
		})
	}
}

// A congested member whose long probe ends in silence while a connection it
// carries still holds data its client has not taken is outlasted, as one
// condemned by any other probe is: the connections beside it are not ended
// on the ordinary probe that follows the long one.
func TestAnOutwaitThatCondemnsLeavesADrainingMemberToOutlast(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(nil, answerAll)
		tunnel := newSilentTunnel()
		quiet := f.open(t, tunnel, nil)
		backlogged := f.open(t, newSilentTunnel(), nil)
		done := readOut(quiet)
		backlogged.behind.Store(true)
		require.True(t, f.a.draining())
		f.a.noteDelivered()
		time.Sleep(2 * time.Second)
		f.a.noteDelivered()
		f.smart.markDown(f.a, probeSilence)
		require.True(t, f.a.congested.Load(), "excused: it was delivering")
		time.Sleep(6 * time.Second)
		synctest.Wait()
		require.False(t, f.a.healthy.Load(), "condemned once the long probe was called off and an ordinary one went unanswered")
		require.True(t, f.a.outlasting.Load(), "and outlasted")
		require.False(t, closedTunnel(tunnel), "nothing ended while a client is behind")
		requireStillReading(t, done, "ended while draining")
		f.drain(quiet, backlogged)
	})
}

// An upload a deep queue takes at once is never made to wait, so nothing
// shows the leg taking it; but a probe may be waiting behind it all the same,
// and what the member carries is not ended for that probe's silence. A client
// saying a little now and then is not an upload.
func TestABulkWriteNothingAnswersIsAnUploadsTail(t *testing.T) {
	for name, bulk := range map[string]bool{"bulk": true, "a little": false} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newCarriedFixture(nil, answerAll)
				conn := f.open(t, newSilentTunnel(), nil)
				chunk := make([]byte, 16<<10)
				if !bulk {
					chunk = chunk[:64]
				}
				for range 8 {
					_, err := conn.Write(chunk)
					require.NoError(t, err)
				}
				now := time.Now()
				require.False(t, f.a.taking(now), "nothing was made to wait")
				require.Equal(t, bulk, f.a.tailing(now))
				require.Equal(t, !bulk, gone(f.a, probeSilence))
				f.drain(conn)
			})
		})
	}
}

// What the tunnel answers starts the count again.
func TestAnAnswerEndsTheBulkCount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(nil, answerAll)
		tunnel := newSilentTunnel()
		conn := f.open(t, tunnel, nil)
		done := make(chan error, 1)
		for range 3 {
			_, err := conn.Write(make([]byte, 16<<10))
			require.NoError(t, err)
			go func() { _, err := conn.Read(make([]byte, 64)); done <- err }()
			tunnel.answer <- []byte("ok")
			require.NoError(t, <-done)
		}
		require.Zero(t, f.a.queuedAt.Load(), "48 KiB in three answered requests is no upload")
		f.drain(conn)
	})
}

// A member condemned in an upload's tail keeps what it carries while the tail
// lasts, and is asked again when it ends: one still silent then has what it
// carried in silence ended, without waiting for a recheck to come round.
func TestAMemberCondemnedInAnUploadsTailIsAskedWhenItEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(nil, answerAll)
		tunnel := newSilentTunnel()
		quiet := f.open(t, tunnel, nil)
		done := readOut(quiet)
		upload := f.open(t, newSilentTunnel(), nil)
		for range 8 {
			_, err := upload.Write(make([]byte, 16<<10))
			require.NoError(t, err)
		}
		tailEnds := time.Unix(0, f.a.uploadedAt()).Add(settleTimeout)
		time.Sleep(2 * time.Second)
		f.smart.markDown(f.a, probeSilence)
		require.False(t, f.a.healthy.Load(), "nothing excuses it: the leg was never seen taking")
		f.b.noteDelivered()
		time.Sleep(time.Until(tailEnds) - time.Second)
		synctest.Wait()
		require.False(t, closedTunnel(tunnel), "kept while the tail lasts")
		requireStillReading(t, done, "ended in the tail")
		time.Sleep(time.Second + f.smart.probeStagger(f.a) + f.smart.probeTimeout(f.a, reachabilityDestinations[0]) + time.Second)
		synctest.Wait()
		require.True(t, closedTunnel(tunnel), "asked again when the tail ended, and silent still")
		require.ErrorIs(t, <-done, errMemberGone)
		f.drain(quiet, upload)
	})
}

// Condemned in an upload's tail, back in, and condemned again before that
// tail is over: the wait set by the first is the one the second relies on.
func TestASecondCondemnationInTheTailIsAskedWhenItEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCarriedFixture(nil, answerAll)
		tunnel := newSilentTunnel()
		quiet := f.open(t, tunnel, nil)
		done := readOut(quiet)
		upload := f.open(t, newSilentTunnel(), nil)
		for range 8 {
			_, err := upload.Write(make([]byte, 16<<10))
			require.NoError(t, err)
		}
		tailEnds := time.Unix(0, f.a.uploadedAt()).Add(settleTimeout)
		time.Sleep(2 * time.Second)
		f.smart.markDown(f.a, probeSilence)
		require.True(t, f.a.tailWaiting.Load())
		time.Sleep(3 * time.Second)
		f.smart.markUp(f.a)
		time.Sleep(3 * time.Second)
		f.smart.markDown(f.a, probeSilence)
		require.False(t, f.a.healthy.Load())
		f.b.noteDelivered()
		time.Sleep(time.Until(tailEnds) + f.smart.probeStagger(f.a) + f.smart.probeTimeout(f.a, reachabilityDestinations[0]) + time.Second)
		synctest.Wait()
		require.True(t, closedTunnel(tunnel), "asked again when the tail ended")
		require.ErrorIs(t, <-done, errMemberGone)
		f.drain(quiet, upload)
	})
}
