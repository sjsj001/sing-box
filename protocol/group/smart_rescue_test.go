package group

import (
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

type rescueFixture struct {
	*silenceFixture
	conn    *replayConn
	quiet   *silentTunnel
	spare   *tunnelOutbound
	read    chan readResult
	strikes func() int
}

type readResult struct {
	data string
	err  error
}

// newRescueFixture is a connection through group a whose proxy answered the
// CONNECT and whose destination has said nothing, with group b able to hand
// out backups. The caller's read is out.
func newRescueFixture(t *testing.T, backups ...net.Conn) *rescueFixture {
	t.Helper()
	return newRescueFixtureWith(t, nil, backups...)
}

// newRescueFixtureWith lets the test arrange the groups before the connection
// exists.
func newRescueFixtureWith(t *testing.T, arrange func(*rescueFixture), backups ...net.Conn) *rescueFixture {
	t.Helper()
	f := &rescueFixture{silenceFixture: newSilenceFixture(t, goClientHello(t)), read: make(chan readResult, 1)}
	f.smart.rescueOff = false
	f.spare = &tunnelOutbound{tunnels: backups}
	f.groups["b"].members[0].outbound = f.spare
	if arrange != nil {
		arrange(f)
	}
	f.quiet = newSilentTunnel()
	g := f.groups["a"]
	f.conn = &replayConn{
		Conn:        f.quiet,
		smart:       f.smart,
		destination: silenceDestination,
		key:         silenceKey,
		group:       g,
		member:      g.members[0],
	}
	_, err := f.conn.Write(f.hello)
	require.NoError(t, err)
	f.readOn()
	synctest.Wait()
	require.NotNil(t, f.conn.silence.Load(), "a lone hello arms the watch")
	return f
}

func (f *rescueFixture) readOn() {
	go func() {
		buffer := make([]byte, 64)
		n, err := f.conn.Read(buffer)
		f.read <- readResult{string(buffer[:n]), err}
	}()
}

func (f *rescueFixture) drain() {
	f.conn.Close()
	time.Sleep(time.Minute)
	synctest.Wait()
}

func closedTunnel(tunnel *silentTunnel) bool {
	select {
	case <-tunnel.closed:
		return true
	default:
		return false
	}
}

func TestAHandshakeLeftUnansweredIsOfferedToTheNextGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		backup := newSilentTunnel()
		recorded := &recordingTunnel{silentTunnel: backup}
		f := newRescueFixture(t, recorded)
		defer f.drain()
		// The member is carrying other traffic, so the silence is the
		// destination's and counts as it always did.
		f.deliverBeforeDue("a")
		time.Sleep(400 * time.Millisecond)
		synctest.Wait()
		require.Zero(t, f.spare.dialed(), "not before the wait is over")

		time.Sleep(200 * time.Millisecond)
		synctest.Wait()
		require.Equal(t, 1, f.spare.dialed())
		require.Equal(t, f.hello, recorded.text(), "the backup is sent the same ClientHello")
		require.Same(t, net.Conn(f.quiet), f.conn.current(), "and carries nothing until it has delivered")

		backup.answer <- []byte("server hello")
		result := <-f.read
		require.NoError(t, result.err)
		require.Equal(t, "server hello", result.data, "what the backup delivered reaches the read that was waiting")
		moved, rescued := f.conn.current().(*rescuedConn)
		require.True(t, rescued)
		require.Equal(t, "b", moved.group.tag)
		require.True(t, closedTunnel(f.quiet), "the quiet tunnel is closed")
		require.EqualValues(t, 1, f.groups["b"].reasons[usageRescue].total.Load())
		require.Nil(t, f.conn.silence.Load(), "the mark is gone once a read has seen it")

		// The judging is untouched: the strike stands against a, and b's
		// answer is b's.
		require.True(t, f.entry().hasSilence("a", 443))
		require.False(t, f.entry().hasSilence("b", 443))
		require.Equal(t, "a", f.entry().Selected)

		// And the connection goes on, on the backup.
		backup.answer <- []byte("more")
		f.readOn()
		require.Equal(t, readResult{data: "more"}, <-f.read)
		_, err := f.conn.Write([]byte("finished"))
		require.NoError(t, err)
		require.Equal(t, append(append([]byte(nil), f.hello...), "finished"...), recorded.text())
	})
}

func TestTheFirstTunnelAnsweringEndsTheRescue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		backup := newSilentTunnel()
		f := newRescueFixture(t, backup)
		defer f.drain()
		time.Sleep(silenceWait + 100*time.Millisecond)
		synctest.Wait()
		require.Equal(t, 1, f.spare.dialed())

		f.quiet.answer <- []byte("late hello")
		result := <-f.read
		require.NoError(t, result.err)
		require.Equal(t, "late hello", result.data)
		require.Same(t, net.Conn(f.quiet), f.conn.current())

		// The backup answering now is too late to carry anything.
		backup.answer <- []byte("server hello")
		synctest.Wait()
		require.Same(t, net.Conn(f.quiet), f.conn.current())
		require.True(t, closedTunnel(backup))
		require.Zero(t, f.groups["b"].reasons[usageRescue].total.Load())
	})
}

// A destination that answers nobody leaves the backup as quiet as the first
// tunnel, and the rescue gives up on it.
func TestARescueNobodyAnswersIsGivenUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		backup := newSilentTunnel()
		f := newRescueFixture(t, backup)
		defer f.drain()
		time.Sleep(silenceWait + rescueTimeout - time.Second)
		synctest.Wait()
		require.False(t, closedTunnel(backup))
		time.Sleep(2 * time.Second)
		synctest.Wait()
		require.True(t, closedTunnel(backup))
		require.Same(t, net.Conn(f.quiet), f.conn.current())
		require.False(t, closedTunnel(f.quiet), "the connection is left as it was")
		f.conn.access.Lock()
		require.Nil(t, f.conn.rescue)
		f.conn.access.Unlock()
		require.Equal(t, 1, f.spare.dialed(), "one rescue per connection")
		// The backup was a handshake through b that went unanswered, and is
		// judged as any connection through b is.
		require.True(t, f.entry().hasSilence("b", 443))
	})
}

func TestClosingDuringARescueClosesTheBackup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		backup := newSilentTunnel()
		f := newRescueFixture(t, backup)
		defer f.drain()
		time.Sleep(silenceWait + 100*time.Millisecond)
		synctest.Wait()
		require.Equal(t, 1, f.spare.dialed())
		require.NoError(t, f.conn.Close())
		synctest.Wait()
		require.Error(t, (<-f.read).err)
		require.True(t, closedTunnel(backup))
		// An answer after that moves nothing.
		backup.answer <- []byte("server hello")
		synctest.Wait()
		require.Same(t, net.Conn(f.quiet), f.conn.current())
	})
}

// A client that has given the connection up is not rescued: it half-closed,
// or closed, before the wait was over.
func TestAConnectionGivenUpIsNotRescued(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newRescueFixture(t, newSilentTunnel())
		defer f.drain()
		time.Sleep(time.Second)
		_ = f.conn.CloseWrite()
		time.Sleep(silenceWait)
		synctest.Wait()
		require.Zero(t, f.spare.dialed())
	})
}

// Not onto a group that is itself set aside for the destination, and not when
// there is no other group.
func TestARescueNeedsSomewhereToGo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newRescueFixture(t, newSilentTunnel())
		defer f.drain()
		entry, b := f.entry(), f.groups["b"].members[0]
		entry.access.Lock()
		entry.silent = map[cooldownKey]cooldown{{"b", 443}: {until: time.Now().Add(time.Hour), by: b, filed: time.Now().UnixNano()}}
		entry.access.Unlock()
		time.Sleep(silenceWait + time.Second)
		synctest.Wait()
		require.Zero(t, f.spare.dialed())
	})
	synctest.Test(t, func(t *testing.T) {
		f := newRescueFixture(t, newSilentTunnel())
		defer f.drain()
		f.groups["b"].members[0].healthy.Store(false)
		time.Sleep(silenceWait + time.Second)
		synctest.Wait()
		require.Zero(t, f.spare.dialed())
	})
}

// staleTunnel is a quiet tunnel that hands its reader bytes at the moment it
// is closed: an answer arriving just as a rescue lands.
type staleTunnel struct{ *silentTunnel }

func (c *staleTunnel) Read(p []byte) (int, error) {
	<-c.closed
	return copy(p, "stale"), nil
}

// Whatever a read of the tunnel left behind returns once the connection has
// moved is not part of the stream the caller is on: handed over, it would
// put one server's bytes in front of another's.
func TestBytesFromTheTunnelLeftBehindAreDropped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		backup := newSilentTunnel()
		f := &rescueFixture{silenceFixture: newSilenceFixture(t, goClientHello(t)), read: make(chan readResult, 1)}
		f.smart.rescueOff = false
		f.spare = &tunnelOutbound{tunnels: []net.Conn{backup}}
		f.groups["b"].members[0].outbound = f.spare
		f.quiet = newSilentTunnel()
		g := f.groups["a"]
		f.conn = &replayConn{
			Conn: &staleTunnel{f.quiet}, smart: f.smart, destination: silenceDestination, key: silenceKey,
			group: g, member: g.members[0],
		}
		defer f.drain()
		_, err := f.conn.Write(f.hello)
		require.NoError(t, err)
		f.readOn()
		time.Sleep(silenceWait + 100*time.Millisecond)
		synctest.Wait()
		backup.answer <- []byte("server hello")
		result := <-f.read
		require.NoError(t, result.err)
		require.Equal(t, "server hello", result.data)
	})
}

// The backup is sent the ClientHello and nothing else. A client that has said
// more since the proxy answered (early data landing just after it, say) has
// said it to the first tunnel only, and moving it would lose that.
func TestAConnectionThatSaidMoreIsNotMoved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Before the wait is over: no backup is dialed at all.
		f := newRescueFixture(t, newSilentTunnel())
		defer f.drain()
		_, err := f.conn.Write([]byte("early data"))
		require.NoError(t, err)
		time.Sleep(silenceWait + time.Second)
		synctest.Wait()
		require.Zero(t, f.spare.dialed())
	})
	synctest.Test(t, func(t *testing.T) {
		// With the backup out: it is not adopted when it delivers.
		backup := newSilentTunnel()
		f := newRescueFixture(t, backup)
		defer f.drain()
		time.Sleep(silenceWait + 100*time.Millisecond)
		synctest.Wait()
		require.Equal(t, 1, f.spare.dialed())
		_, err := f.conn.Write([]byte("early data"))
		require.NoError(t, err)
		backup.answer <- []byte("server hello")
		synctest.Wait()
		require.Same(t, net.Conn(f.quiet), f.conn.current())
		require.True(t, closedTunnel(backup))
		require.False(t, closedTunnel(f.quiet))
		f.quiet.answer <- []byte("its own answer")
		require.Equal(t, readResult{data: "its own answer"}, <-f.read)
	})
}

// One backup for a connection. A backup that hears nothing either is not
// offered on to a third group: a destination that answers nobody would have
// every connection to it open a tunnel through every group.
func TestABackupIsNotRescuedInTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		backup := newSilentTunnel()
		third := &tunnelOutbound{tunnels: []net.Conn{newSilentTunnel()}}
		f := newRescueFixtureWith(t, func(f *rescueFixture) {
			member := newMember("c-1", ms(50))
			member.outbound = third
			f.smart.groups = append(f.smart.groups, &smartGroup{tag: "c", members: []*smartMember{member}})
			f.smart.cache.update(silenceKey, func(entry *destinationEntry) *destinationEntry {
				entry.access.Lock()
				defer entry.access.Unlock()
				entry.Remote["c"], entry.Path["c"] = remoteWindow{ms(40)}, ms(50)
				return entry
			})
		}, backup)
		defer f.drain()

		time.Sleep(silenceWait + 100*time.Millisecond)
		synctest.Wait()
		require.Equal(t, 1, f.spare.dialed())
		// The backup's own wait runs out, with the first rescue still out.
		time.Sleep(silenceWaitCap + time.Second)
		synctest.Wait()
		require.False(t, closedTunnel(backup))
		require.Zero(t, third.dialed(), "the backup is not offered on")

		// It can still carry the connection if it answers in time.
		backup.answer <- []byte("server hello")
		require.Equal(t, readResult{data: "server hello"}, <-f.read)
		require.Zero(t, third.dialed())
	})
}
