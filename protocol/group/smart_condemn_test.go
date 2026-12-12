package group

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sagernet/sing-box/protocol/naive"

	"github.com/stretchr/testify/require"
)

var probeAnsweredNothing = fmt.Errorf("%w: %w", naive.ErrNextHopUnreachable, context.DeadlineExceeded)

// A connection whose CONNECT a member has left unanswered used to wait out the
// whole settle bound on it after the member had been condemned.
func TestACondemnationEndsTheWaitsOnItsMember(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// An opening that cannot be sent twice, on a tunnel that cannot say
		// whether it carried it: the connection fails, at once.
		conn, replacement := failoverFixture(t, nil, nil)
		defer conn.Close()
		conn.Conn = &pendingAckConn{ack: make(chan struct{})}
		conn.member.probing.Store(true)
		_, err := conn.Write([]byte("GET / HTTP/1.1\r\nHost: example.com\r\n\r\n"))
		require.NoError(t, err)
		done := make(chan error, 1)
		go func() {
			_, err := conn.Read(make([]byte, 1))
			done <- err
		}()
		time.Sleep(4 * time.Second)
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatal("ended before any verdict on the member: ", err)
		default:
		}
		started := time.Now()
		conn.smart.condemn(conn.member, probeAnsweredNothing)
		err = <-done
		require.ErrorIs(t, err, naive.ErrNextHopUnreachable)
		require.ErrorIs(t, err, errMemberCondemned)
		require.False(t, errors.Is(err, context.DeadlineExceeded), "a verdict, not a wait that ran out")
		require.Zero(t, time.Since(started))
		require.Empty(t, replacement.text(), "what may have been delivered is not sent again")
	})
}

// A lone ClientHello may arrive twice, so its connection moves instead.
func TestACondemnationMovesAConnectionThatCanBeReplayed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		replacement := newSilentTunnel()
		f := newHedgeFixture(t, replacement)
		defer f.drain()
		f.smart.hedgeAfter = time.Minute
		_, err := f.conn.Write(f.hello)
		require.NoError(t, err)
		done := f.read()
		time.Sleep(time.Second)
		f.smart.condemn(f.groups["a"].members[0], probeAnsweredNothing)
		synctest.Wait()
		moved, isReplay := f.conn.current().(*replayConn)
		require.True(t, isReplay)
		require.Equal(t, "b", moved.group.tag)
		require.EqualValues(t, 1, f.groups["b"].reasons[usageFailover].total.Load())
		replacement.answer <- []byte("server hello")
		require.NoError(t, <-done)
	})
}

// With no other group in service a retry would land on the same member, and
// the wait is left alone, as it was: the answer may still come.
func TestACondemnationWithNowhereElseToGoLeavesTheWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn, _ := failoverFixture(t, nil, nil)
		defer conn.Close()
		underlying := &pendingAckConn{ack: make(chan struct{})}
		conn.Conn = underlying
		conn.member.probing.Store(true)
		conn.smart.groups[1].members[0].healthy.Store(false)
		done := make(chan error, 1)
		go func() {
			_, err := conn.Read(make([]byte, 1))
			done <- err
		}()
		time.Sleep(time.Second)
		conn.smart.condemn(conn.member, probeAnsweredNothing)
		time.Sleep(time.Second)
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatal("the wait was cut short with nowhere to go: ", err)
		default:
		}
		close(underlying.ack)
		<-done
	})
}

// A suspicion inside the window of the last probe used to be dropped. A link
// that came back for that probe and went again left every suspicion of the
// second outage inside the window, and the member uncondemned for as long as
// it lasted.
func TestASuspicionInsideTheWindowIsKeptForItsEnd(t *testing.T) {
	for name, delivered := range map[string]bool{"still quiet": false, "delivering again": true} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				conn, _ := failoverFixture(t, nil, nil)
				s, member := conn.smart, conn.member
				member.probing.Store(true)
				first := time.Now()
				s.suspect(member)
				require.Equal(t, first.UnixNano(), member.suspectedAt.Load())

				time.Sleep(5 * time.Second)
				s.suspect(member)
				s.suspect(member)
				require.Equal(t, first.UnixNano(), member.suspectedAt.Load(), "one probe per window")
				if delivered {
					time.Sleep(time.Second)
					member.noteDelivered()
				}
				time.Sleep(suspicionInterval)
				synctest.Wait()
				if delivered {
					require.Equal(t, first.UnixNano(), member.suspectedAt.Load())
				} else {
					require.Equal(t, first.Add(suspicionInterval).UnixNano(), member.suspectedAt.Load())
				}
			})
		})
	}
}

// timedOutLeg is a tunnel whose leg to the proxy never came up. Its settle
// fails on the establishment bound, the one failure that condemns on sight.
type timedOutLeg struct{ *heldTunnel }

func (c *timedOutLeg) Measure(context.Context) (naive.ConnMeasurement, error) {
	return naive.ConnMeasurement{}, fmt.Errorf("%w: %w", naive.ErrNextHopUnreachable, errLegTimedOut)
}

// Reporting a tunnel's failure can condemn its member, and a condemnation
// ends the waits on the member. The connection reporting it is past its wait:
// its failover must not be dialed on a context the report just ended.
func TestAFailureThatCondemnsItsMemberStillFailsOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		replacement := newSilentTunnel()
		f := newHedgeFixture(t, replacement)
		defer f.drain()
		f.smart.hedgeAfter = time.Minute
		f.conn.Conn = &timedOutLeg{f.primary}
		_, err := f.conn.Write(f.hello)
		require.NoError(t, err)
		done := f.read()
		require.False(t, f.groups["a"].members[0].healthy.Load(), "the leg's failure condemned the member")
		moved, isReplay := f.conn.current().(*replayConn)
		require.True(t, isReplay, "and the connection moved all the same")
		require.Equal(t, "b", moved.group.tag)
		replacement.answer <- []byte("server hello")
		require.NoError(t, <-done)
	})
}

// A caller polling with short read deadlines has no wait out between two
// attempts. A condemnation landing there is found by the next one.
func TestACondemnationBetweenTwoAttemptsEndsTheNext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newHedgeFixture(t)
		defer f.drain()
		f.smart.hedgeAfter = time.Minute
		_, err := f.conn.Write([]byte("GET / HTTP/1.1\r\nHost: example.com\r\n\r\n"))
		require.NoError(t, err)
		require.NoError(t, f.conn.SetReadDeadline(time.Now().Add(time.Second)))
		_, err = f.conn.Read(make([]byte, 1))
		require.ErrorIs(t, err, os.ErrDeadlineExceeded)

		time.Sleep(time.Second)
		f.smart.condemn(f.groups["a"].members[0], probeAnsweredNothing)
		require.NoError(t, f.conn.SetReadDeadline(time.Time{}))
		started := time.Now()
		_, err = f.conn.Read(make([]byte, 1))
		require.ErrorIs(t, err, errMemberCondemned)
		require.Zero(t, time.Since(started))
	})
}

// answeredAtTheVerdict is a tunnel whose proxy answered at the moment its
// member was condemned, and whose wait reported the cancellation.
type answeredAtTheVerdict struct {
	*silentTunnel
	asked atomic.Bool
}

func (c *answeredAtTheVerdict) ConnectAnswered() bool { return true }

func (c *answeredAtTheVerdict) Measure(ctx context.Context) (naive.ConnMeasurement, error) {
	if c.asked.CompareAndSwap(false, true) {
		<-ctx.Done()
		return naive.ConnMeasurement{}, ctx.Err()
	}
	return naive.ConnMeasurement{RoundTrip: ms(50)}, ctx.Err()
}

// The answer and the verdict arriving together leave it to chance which the
// wait reports. A proxy that has answered is read for what it said.
func TestAnAnswerArrivingWithTheVerdictIsRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newHedgeFixture(t)
		defer f.drain()
		f.smart.hedgeAfter = time.Minute
		tunnel := &answeredAtTheVerdict{silentTunnel: newSilentTunnel()}
		f.conn.Conn = tunnel
		_, err := f.conn.Write([]byte("GET / HTTP/1.1\r\nHost: example.com\r\n\r\n"))
		require.NoError(t, err)
		done := f.read()
		time.Sleep(time.Second)
		f.smart.condemn(f.groups["a"].members[0], probeAnsweredNothing)
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatal("ended on a tunnel whose proxy had answered: ", err)
		default:
		}
		tunnel.answer <- []byte("HTTP/1.1 200 OK")
		require.NoError(t, <-done)
		require.Same(t, net.Conn(tunnel), f.conn.current())
	})
}
