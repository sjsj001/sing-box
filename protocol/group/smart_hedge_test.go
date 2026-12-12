package group

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/protocol/naive"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

// heldTunnel is a tunnel whose proxy answers the CONNECT when the test says
// so, and with what.
type heldTunnel struct {
	silentTunnel
	connect  chan error
	answered chan struct{}
	access   sync.Mutex
	received []byte
}

func newHeldTunnel() *heldTunnel {
	return &heldTunnel{silentTunnel: *newSilentTunnel(), connect: make(chan error, 1), answered: make(chan struct{})}
}

func (c *heldTunnel) Write(p []byte) (int, error) {
	c.access.Lock()
	defer c.access.Unlock()
	c.received = append(c.received, p...)
	return len(p), nil
}

func (c *heldTunnel) text() []byte {
	c.access.Lock()
	defer c.access.Unlock()
	return append([]byte(nil), c.received...)
}

func (c *heldTunnel) isClosed() bool {
	select {
	case <-c.closed:
		return true
	default:
		return false
	}
}

func (c *heldTunnel) ConnectAnswered() bool {
	select {
	case <-c.answered:
		return true
	default:
		return false
	}
}

func (c *heldTunnel) Measure(ctx context.Context) (naive.ConnMeasurement, error) {
	select {
	case <-c.answered:
		return naive.ConnMeasurement{RoundTrip: ms(50)}, nil
	case err := <-c.connect:
		if err != nil {
			return naive.ConnMeasurement{}, err
		}
		close(c.answered)
		return naive.ConnMeasurement{RoundTrip: ms(50)}, nil
	case <-c.closed:
		return naive.ConnMeasurement{}, fmt.Errorf("%w: %w", naive.ErrClosedLocally, net.ErrClosed)
	case <-ctx.Done():
		return naive.ConnMeasurement{}, ctx.Err()
	}
}

// tunnelOutbound hands out the tunnels it was given, in order.
type tunnelOutbound struct {
	adapter.Outbound
	access  sync.Mutex
	tunnels []net.Conn
	dials   int
}

func (o *tunnelOutbound) Network() []string { return []string{N.NetworkTCP} }

func (o *tunnelOutbound) DialContext(ctx context.Context, _ string, destination M.Socksaddr) (net.Conn, error) {
	if ctx.Err() != nil {
		// As a client that is still starting does, and any other outbound.
		return nil, context.Cause(ctx)
	}
	if destination != silenceDestination {
		// A confirming probe of a real address, answered at once.
		return &answeredProbe{}, nil
	}
	o.access.Lock()
	defer o.access.Unlock()
	if o.dials >= len(o.tunnels) {
		o.dials++
		return nil, errors.New("no tunnel left")
	}
	o.dials++
	return o.tunnels[o.dials-1], nil
}

func (o *tunnelOutbound) dialed() int {
	o.access.Lock()
	defer o.access.Unlock()
	return o.dials
}

type hedgeFixture struct {
	*silenceFixture
	conn    *replayConn
	primary *heldTunnel
	spare   *tunnelOutbound
	delay   time.Duration
}

// newHedgeFixture is a connection through group a whose proxy has not
// answered, with group b able to hand out backups.
func newHedgeFixture(t *testing.T, backups ...net.Conn) *hedgeFixture {
	t.Helper()
	f := &hedgeFixture{silenceFixture: newSilenceFixture(t, goClientHello(t)), primary: newHeldTunnel()}
	f.spare = &tunnelOutbound{tunnels: backups}
	f.groups["b"].members[0].outbound = f.spare
	// A probe already in flight keeps a suspicion from dialing the fixture's
	// outbounds; suspectedAt still records it.
	f.groups["a"].members[0].probing.Store(true)
	f.groups["b"].members[0].probing.Store(true)
	g := f.groups["a"]
	f.conn = &replayConn{
		Conn:        f.primary,
		smart:       f.smart,
		destination: silenceDestination,
		key:         silenceKey,
		group:       g,
		member:      g.members[0],
	}
	var hedges bool
	f.delay, hedges = f.conn.hedgeDelay()
	require.True(t, hedges)
	return f
}

// read starts the caller's first read, which is what waits for the proxy.
func (f *hedgeFixture) read() <-chan error {
	done := make(chan error, 1)
	go func() {
		_, err := f.conn.Read(make([]byte, 64))
		done <- err
	}()
	synctest.Wait()
	return done
}

// drain lets everything a hedge left behind run out before the bubble ends.
func (f *hedgeFixture) drain() {
	f.conn.Close()
	time.Sleep(time.Minute)
	synctest.Wait()
}

func TestAnUnansweredConnectIsHedgedOnTheNextGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		backup := newSilentTunnel()
		recorded := &recordingTunnel{silentTunnel: backup}
		f := newHedgeFixture(t, recorded)
		defer f.drain()
		_, err := f.conn.Write(f.hello)
		require.NoError(t, err)
		done := f.read()

		time.Sleep(f.delay - time.Millisecond)
		synctest.Wait()
		require.Zero(t, f.spare.dialed(), "not before the answer is overdue")

		time.Sleep(time.Millisecond)
		synctest.Wait()
		require.Equal(t, 1, f.spare.dialed())
		require.Equal(t, f.hello, recorded.text(), "the backup is given the same opening")
		moved, isReplay := f.conn.current().(*replayConn)
		require.True(t, isReplay, "the backup answered first and carries the connection")
		require.Equal(t, "b", moved.group.tag)
		require.EqualValues(t, 1, f.groups["b"].reasons[usageHedge].total.Load())
		require.Zero(t, f.groups["b"].reasons[usageFailover].total.Load())
		require.NotZero(t, f.groups["a"].members[0].suspectedAt.Load(), "the member that went quiet is checked")
		require.Equal(t, "a", f.entry().Selected, "one hedge does not move the destination")
		require.Equal(t, []string{"b"}, f.dialable(), "but the next connection does not wait behind the same tunnel")
		require.Equal(t, []string{"a", "b"}, f.offered(t), "while a race still asks both")

		backup.answer <- []byte("server hello")
		require.NoError(t, <-done)

		// The tunnel left behind is listened to for a while, then closed, and
		// the group is offered again.
		require.False(t, f.primary.isClosed())
		time.Sleep(raceDialTimeout)
		synctest.Wait()
		require.True(t, f.primary.isClosed())
		require.Equal(t, []string{"a", "b"}, f.dialable())
	})
}

// recordingTunnel is a silentTunnel that keeps what it was sent.
type recordingTunnel struct {
	*silentTunnel
	access   sync.Mutex
	received []byte
}

func (c *recordingTunnel) Write(p []byte) (int, error) {
	c.access.Lock()
	defer c.access.Unlock()
	c.received = append(c.received, p...)
	return len(p), nil
}

func (c *recordingTunnel) text() []byte {
	c.access.Lock()
	defer c.access.Unlock()
	return append([]byte(nil), c.received...)
}

func TestTheFirstTunnelKeepsTheConnectionWhenItAnswersFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		backup := newHeldTunnel()
		f := newHedgeFixture(t, backup)
		defer f.drain()
		_, err := f.conn.Write(f.hello)
		require.NoError(t, err)
		done := f.read()
		time.Sleep(f.delay + 50*time.Millisecond)
		synctest.Wait()
		require.Equal(t, 1, f.spare.dialed())
		require.False(t, backup.isClosed())

		f.primary.connect <- nil
		synctest.Wait()
		require.Same(t, net.Conn(f.primary), f.conn.current())
		require.True(t, backup.isClosed(), "the backup nobody needs is closed")
		require.Zero(t, f.groups["b"].reasons[usageHedge].total.Load())
		f.primary.answer <- []byte("server hello")
		require.NoError(t, <-done)
	})
}

func TestOnlyALoneClientHelloIsHedged(t *testing.T) {
	for name, opening := range map[string]func(hello []byte) [][]byte{
		"a request":                 func([]byte) [][]byte { return [][]byte{[]byte("GET / HTTP/1.1\r\nHost: silent.example\r\n\r\n")} },
		"a hello and more":          func(hello []byte) [][]byte { return [][]byte{hello, []byte("more")} },
		"half a hello":              func(hello []byte) [][]byte { return [][]byte{hello[:len(hello)/2]} },
		"nothing, the server first": func([]byte) [][]byte { return nil },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newHedgeFixture(t, newSilentTunnel())
				defer f.drain()
				for _, part := range opening(f.hello) {
					_, err := f.conn.Write(part)
					require.NoError(t, err)
				}
				f.read()
				time.Sleep(hedgeCeiling + time.Second)
				synctest.Wait()
				require.Zero(t, f.spare.dialed())
				require.Same(t, net.Conn(f.primary), f.conn.current())
			})
		})
	}
}

// A hello split across writes is one hello once both halves are in.
func TestASplitClientHelloIsHedged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newHedgeFixture(t, newSilentTunnel())
		defer f.drain()
		_, err := f.conn.Write(f.hello[:40])
		require.NoError(t, err)
		f.read()
		time.Sleep(f.delay / 2)
		_, err = f.conn.Write(f.hello[40:])
		require.NoError(t, err)
		time.Sleep(f.delay)
		synctest.Wait()
		require.Equal(t, 1, f.spare.dialed())
		_, isReplay := f.conn.current().(*replayConn)
		require.True(t, isReplay)
	})
}

func TestAWriteAfterTheHedgeCallsItOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		backup := newHeldTunnel()
		f := newHedgeFixture(t, backup)
		defer f.drain()
		_, err := f.conn.Write(f.hello)
		require.NoError(t, err)
		done := f.read()
		time.Sleep(f.delay + 50*time.Millisecond)
		synctest.Wait()
		require.Equal(t, 1, f.spare.dialed())

		_, err = f.conn.Write([]byte("more"))
		require.NoError(t, err)
		synctest.Wait()
		require.True(t, backup.isClosed(), "the backup was not sent this, so it cannot carry the connection")
		require.Equal(t, append(append([]byte(nil), f.hello...), "more"...), f.primary.text())

		f.primary.connect <- nil
		f.primary.answer <- []byte("server hello")
		require.NoError(t, <-done)
		require.Same(t, net.Conn(f.primary), f.conn.current())
	})
}

func TestClosingDuringAHedgeClosesTheBackup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		backup := newHeldTunnel()
		f := newHedgeFixture(t, backup)
		defer f.drain()
		_, err := f.conn.Write(f.hello)
		require.NoError(t, err)
		done := f.read()
		time.Sleep(f.delay + 50*time.Millisecond)
		synctest.Wait()
		require.Equal(t, 1, f.spare.dialed())
		require.NoError(t, f.conn.Close())
		synctest.Wait()
		require.Error(t, <-done)
		require.True(t, backup.isClosed())
		require.True(t, f.primary.isClosed())
	})
}

// The first tunnel refusing while the backup is still waiting is an ordinary
// failover, and the backup is not left open beside it.
func TestARefusalDuringAHedgeFailsOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		backup := newHeldTunnel()
		replacement := newSilentTunnel()
		f := newHedgeFixture(t, backup, replacement)
		defer f.drain()
		_, err := f.conn.Write(f.hello)
		require.NoError(t, err)
		done := f.read()
		time.Sleep(f.delay + 50*time.Millisecond)
		synctest.Wait()
		f.primary.connect <- fmt.Errorf("%w: refused", naive.ErrDestinationUnreachable)
		synctest.Wait()
		require.True(t, backup.isClosed())
		require.Equal(t, 2, f.spare.dialed())
		moved, isReplay := f.conn.current().(*replayConn)
		require.True(t, isReplay)
		require.Same(t, net.Conn(replacement), moved.Conn)
		require.EqualValues(t, 1, f.groups["b"].reasons[usageFailover].total.Load())
		require.Zero(t, f.groups["b"].reasons[usageHedge].total.Load())
		replacement.answer <- []byte("server hello")
		require.NoError(t, <-done)
	})
}

// What the tunnel left behind goes on to say is filed as its own connection's
// settle would have filed it: without that a hedge hides the refusals that
// move a destination off a group, and every later connection waits again.
func TestTheTunnelLeftBehindIsStillHeard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newHedgeFixture(t, newSilentTunnel())
		defer f.drain()
		_, err := f.conn.Write(f.hello)
		require.NoError(t, err)
		f.read()
		time.Sleep(f.delay + 50*time.Millisecond)
		synctest.Wait()
		member := f.groups["a"].members[0]
		require.False(t, f.entry().blocked("a", 443, member, time.Now()))

		time.Sleep(time.Second)
		f.primary.connect <- fmt.Errorf("%w: connect timed out", naive.ErrDestinationUnreachable)
		synctest.Wait()
		require.True(t, f.entry().blocked("a", 443, member, time.Now()), "the refusal cools the group down for the port")
		require.False(t, f.entry().heldAfterHedge("a", 443, member, time.Now()), "and the hold is over, the refusal standing in its place")
		require.True(t, f.primary.isClosed())
	})
}

// A caller polling with short read deadlines neither restarts the wait nor
// dials a backup per attempt, and finds the backup on its next attempt.
func TestPollingReadsHedgeOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		backup := newSilentTunnel()
		f := newHedgeFixture(t, backup, newSilentTunnel())
		defer f.drain()
		_, err := f.conn.Write(f.hello)
		require.NoError(t, err)
		// The fake keeps no deadlines, so its answer is waiting for the read
		// that reaches it.
		backup.answer <- []byte("server hello")
		start := time.Now()
		const poll = 70 * time.Millisecond
		for {
			require.NoError(t, f.conn.SetReadDeadline(time.Now().Add(poll)))
			_, err = f.conn.Read(make([]byte, 64))
			if err == nil {
				break
			}
			require.ErrorIs(t, err, os.ErrDeadlineExceeded)
			require.Less(t, time.Since(start), f.delay+2*poll, "the wait was restarted")
		}
		require.GreaterOrEqual(t, time.Since(start), f.delay)
		_, moved := f.conn.current().(*replayConn)
		require.True(t, moved)
		require.Equal(t, 1, f.spare.dialed())
	})
}

// A tunnel that answers late after all ends the hold: its answer is a reading
// like any other, and what the readings add up to decides from there.
func TestALateAnswerEndsTheHold(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newHedgeFixture(t, newSilentTunnel())
		defer f.drain()
		_, err := f.conn.Write(f.hello)
		require.NoError(t, err)
		f.read()
		time.Sleep(f.delay + 50*time.Millisecond)
		synctest.Wait()
		require.Equal(t, []string{"b"}, f.dialable())

		time.Sleep(time.Second)
		f.primary.connect <- nil
		synctest.Wait()
		require.Equal(t, []string{"a", "b"}, f.dialable())
		require.True(t, f.primary.isClosed())
	})
}

// dialable is what a decided destination's next dial chooses from.
func (f *silenceFixture) dialable() []string {
	now := time.Now()
	var tags []string
	for _, c := range f.entry().withoutHeld(f.smart.candidates(f.entry(), 443, now), 443, now) {
		tags = append(tags, c.tag)
	}
	return tags
}

// With nothing else to offer, a held group is offered: the hold is soft. And
// it is for one port, and for the member that earned it.
func TestAHeldGroupIsOfferedWhenNothingElseIs(t *testing.T) {
	t.Parallel()
	f := newSilenceFixture(t, nil)
	a, b := f.groups["a"].members[0], f.groups["b"].members[0]
	now := time.Now()
	f.entry().holdAfterHedge("a", 443, a, now.Add(time.Minute))
	require.Equal(t, []string{"b"}, f.dialable())
	require.Len(t, f.entry().withoutHeld(f.smart.candidates(f.entry(), 80, now), 80, now), 2, "another port is not held")
	require.Len(t, f.entry().withoutHeld(f.smart.candidates(f.entry(), 443, now), 443, now.Add(2*time.Minute)), 2, "nor is it held for ever")
	b.healthy.Store(false)
	require.Equal(t, []string{"a"}, f.dialable())
	b.healthy.Store(true)
	f.groups["a"].members[0] = newMember("a-2", ms(30))
	require.Equal(t, []string{"a", "b"}, f.dialable(), "another member of the group has not been found wanting")
}

// The next connection to a destination whose group is held goes to the next
// group at once, and the destination stays where it was.
func TestADialDuringAHoldGoesElsewhereWithoutMovingTheDestination(t *testing.T) {
	t.Parallel()
	f := newSilenceFixture(t, nil)
	first, second := &tunnelOutbound{tunnels: []net.Conn{newSilentTunnel()}}, &tunnelOutbound{tunnels: []net.Conn{newSilentTunnel()}}
	f.groups["a"].members[0].outbound, f.groups["b"].members[0].outbound = first, second
	// Under the key a dial files the destination by, which is a digest.
	entry := f.entry()
	f.smart.cache.update(destinationKey(silenceDestination), func(*destinationEntry) *destinationEntry { return entry })
	entry.holdAfterHedge("a", 443, f.groups["a"].members[0], time.Now().Add(time.Minute))
	conn, err := f.smart.DialContext(context.Background(), N.NetworkTCP, silenceDestination)
	require.NoError(t, err)
	defer conn.Close()
	require.Equal(t, "b", conn.(*replayConn).group.tag)
	require.Zero(t, first.dialed())
	require.Equal(t, "a", entry.selected())
	require.EqualValues(t, 1, f.groups["b"].reasons[usageHedge].total.Load())
}

// A hedge is won by the first CONNECT answer, and a group set aside for
// silence answers its CONNECTs and nothing after them: it is no backup.
func TestAHedgeDoesNotLandOnAGroupSetAside(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newHedgeFixture(t, newSilentTunnel())
		defer f.drain()
		entry, b := f.entry(), f.groups["b"].members[0]
		entry.access.Lock()
		entry.silent = map[cooldownKey]cooldown{{"b", 443}: {until: time.Now().Add(time.Hour), by: b, filed: time.Now().UnixNano()}}
		entry.access.Unlock()
		_, err := f.conn.Write(f.hello)
		require.NoError(t, err)
		done := f.read()
		time.Sleep(f.delay + 100*time.Millisecond)
		synctest.Wait()
		require.Zero(t, f.spare.dialed())
		f.primary.connect <- nil
		f.primary.answer <- []byte("server hello")
		require.NoError(t, <-done)
		require.Same(t, net.Conn(f.primary), f.conn.current())
	})
}

func TestHedgeDelayFollowsWhatTheGroupHasBeenCosting(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		local, remote time.Duration
		want          time.Duration
	}{
		{ms(5), ms(5), hedgeFloor},
		{ms(30), ms(10), hedgeFloor},
		{ms(80), ms(40), 3*ms(120) + hedgeSlack},
		{ms(150), ms(150), 3*ms(300) + hedgeSlack},
		{ms(400), ms(400), hedgeCeiling},
	} {
		f := newSilenceFixture(t, nil)
		a := f.groups["a"]
		a.members[0] = newMember("a-1", test.local)
		f.smart.cache.update(silenceKey, func(entry *destinationEntry) *destinationEntry {
			entry.Remote["a"] = remoteWindow{test.remote}
			return entry
		})
		conn := &replayConn{smart: f.smart, key: silenceKey, group: a, member: a.members[0]}
		delay, hedges := conn.hedgeDelay()
		require.True(t, hedges)
		require.Equal(t, test.want, delay, "local %v remote %v", test.local, test.remote)
	}
	// With nowhere else to go there is nothing to hedge onto.
	f := newSilenceFixture(t, nil)
	f.smart.groups = f.smart.groups[:1]
	conn := &replayConn{smart: f.smart, key: silenceKey, group: f.groups["a"], member: f.groups["a"].members[0]}
	_, hedges := conn.hedgeDelay()
	require.False(t, hedges)
}

// parkedTunnel is a tunnel whose stream never came up: a write waits inside
// it until it is closed, as one on a session that is not open does.
type parkedTunnel struct{ *heldTunnel }

func (c *parkedTunnel) Write([]byte) (int, error) {
	<-c.closed
	return 0, net.ErrClosed
}

// The caller's write of the opening can still be inside the first tunnel when
// a backup is adopted. Left there while that tunnel was listened to, it held
// everything the client sent next for up to ten seconds, on a connection whose
// server had already answered.
func TestAWriteParkedOnTheFirstTunnelReturnsWhenABackupIsAdopted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		backup := newSilentTunnel()
		recorded := &recordingTunnel{silentTunnel: backup}
		f := newHedgeFixture(t, recorded)
		defer f.drain()
		f.conn.Conn = &parkedTunnel{f.primary}
		type written struct {
			n   int
			err error
		}
		wrote := make(chan written, 1)
		go func() {
			n, err := f.conn.Write(f.hello)
			wrote <- written{n, err}
		}()
		done := f.read()
		time.Sleep(f.delay)
		synctest.Wait()

		moved, isReplay := f.conn.current().(*replayConn)
		require.True(t, isReplay)
		require.Equal(t, "b", moved.group.tag)
		select {
		case result := <-wrote:
			require.Equal(t, written{n: len(f.hello)}, result, "the opening went out, on the backup")
		default:
			t.Fatal("the write is still inside the tunnel left behind")
		}
		require.True(t, f.primary.isClosed())
		require.Equal(t, []string{"b"}, f.dialable(), "the group is still passed over, to the end of the hold")

		// And the connection carries on, in order, on the backup.
		_, err := f.conn.Write([]byte("finished"))
		require.NoError(t, err)
		require.Equal(t, append(append([]byte(nil), f.hello...), "finished"...), recorded.text())
		backup.answer <- []byte("server hello")
		require.NoError(t, <-done)
	})
}
