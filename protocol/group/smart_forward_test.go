package group

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/protocol/naive"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

// forwardingRelay is a relay that forwards the heartbeat address to the end of
// its chain, as relays do for clients at smart version 2: the answer takes the
// whole chain, and a broken next hop comes back as the relay's 503.
type forwardingRelay struct {
	adapter.Outbound
	chain    time.Duration
	nextDown bool
	dialed   chan M.Socksaddr
}

func (o *forwardingRelay) Network() []string { return []string{N.NetworkTCP} }

func (o *forwardingRelay) DialContext(ctx context.Context, _ string, destination M.Socksaddr) (net.Conn, error) {
	select {
	case o.dialed <- destination:
	default:
	}
	if o.nextDown {
		return nil, fmt.Errorf("%w: %w: unexpected response status: 503",
			naive.ErrNextHopUnreachable, naive.ErrProxyAnswered)
	}
	select {
	case <-time.After(o.chain):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	// Answered at the end of the chain: the first relay's span is all of it,
	// and nothing was dialed there.
	return &answeringConn{measurement: naive.ConnMeasurement{
		RoundTrip: ms(20) + o.chain, ServerSpan: o.chain, RemoteDial: 0,
		HasSpan: true, HasRemote: true,
	}}, nil
}

// nearRelay is a member whose interior was measured and found under the
// floor at which smart heartbeats a relay on a real address: the member that
// keeps the heartbeat address, and the one forwarding exists for.
func nearRelay(out adapter.Outbound) (*Smart, *smartMember) {
	member := &smartMember{tag: "near-relay", outbound: out}
	member.healthy.Store(true)
	for range localWindow {
		member.record(naive.ConnMeasurement{
			RoundTrip: ms(40), ServerSpan: ms(20), RemoteDial: ms(5),
			HasSpan: true, HasRemote: true,
		})
	}
	smart := &Smart{
		ctx:    context.Background(),
		logger: logger.NOP(),
		cache:  newSmartCache(context.Background(), "smart"),
		groups: []*smartGroup{{tag: "g", members: []*smartMember{member}}},
	}
	return smart, member
}

func TestAForwardedHeartbeatCondemnsANearRelayWhoseNextHopIsGone(t *testing.T) {
	t.Parallel()
	// Before forwarding, this relay answered the heartbeat itself and stayed
	// healthy through any failure behind it (TestAProxyThatCanReachNothingIsCondemned
	// needs a confirming probe to catch it). Forwarded, the heartbeat itself
	// carries the verdict.
	out := &forwardingRelay{nextDown: true, dialed: make(chan M.Socksaddr, 8)}
	smart, member := nearRelay(out)
	require.False(t, member.relayed(), "an interior of 15ms keeps the heartbeat address")
	require.True(t, naive.IsProbe(probeTarget(member)))

	smart.probeMembers(context.Background(), []*smartMember{member})
	require.True(t, naive.IsProbe(<-out.dialed))
	require.False(t, member.healthy.Load(), "a heartbeat the relay could not carry to the end is a member that cannot carry traffic")
}

func TestAForwardedHeartbeatIsGivenTheTimeTheChainTakes(t *testing.T) {
	t.Parallel()
	// The budget for the heartbeat address is the whole chain's, because the
	// whole chain answers it. Taking longer than the near hop's budget but
	// within the chain's is a slow member, which the ranking handles; it is
	// not a dead one.
	near := ms(20)
	nearBudget := near*probeTimeoutFactor + probeTimeoutFloor
	out := &forwardingRelay{chain: nearBudget + ms(60), dialed: make(chan M.Socksaddr, 8)}
	smart, member := nearRelay(out)
	budget := smart.probeTimeout(member, naive.ProbeDestination())
	local, _ := member.local()
	require.Equal(t, local*probeTimeoutFactor+probeTimeoutFloor, budget)
	require.Greater(t, budget, out.chain, "the fixture has to be inside the new budget")

	smart.probeMembers(context.Background(), []*smartMember{member})
	require.True(t, naive.IsProbe(<-out.dialed))
	require.True(t, member.healthy.Load())
	chain, _ := member.chain()
	require.Equal(t, ms(15), chain, "a heartbeat never feeds the chain window")
	nearHop, _ := member.near()
	require.Equal(t, ms(20), nearHop, "and what it does record is still the leg to the first relay")
}

// What a heartbeat teaches the member's windows, answered by the first proxy
// versus forwarded to the end of a 10ms chain behind it. Without a contended
// handshake the two are the same member. With one — every cold setup in the
// window slow enough that a fifth of it exceeds the near hop — the
// handshake-based floor is capped by the smallest round trip seen, and a
// forwarded heartbeat's round trip includes the chain: the cap is looser by at
// most the chain's cost, and never below the true near hop.
func TestAForwardedHeartbeatTeachesTheSameMemberUpToItsChain(t *testing.T) {
	t.Parallel()
	const near, chain = 30 * time.Millisecond, 10 * time.Millisecond
	heartbeat := func(forwarded bool, setup time.Duration) naive.ConnMeasurement {
		m := naive.ConnMeasurement{RoundTrip: near, HasSpan: true, HasRemote: true, Setup: setup}
		if forwarded {
			m.RoundTrip += chain
			m.ServerSpan = chain
		}
		return m
	}
	member := func(forwarded bool, setup time.Duration) *smartMember {
		m := &smartMember{tag: fmt.Sprint("forwarded=", forwarded)}
		m.healthy.Store(true)
		// The interior, as traffic measured it.
		for range localWindow {
			m.record(naive.ConnMeasurement{
				RoundTrip: near + chain + ms(5), ServerSpan: chain + ms(5), RemoteDial: ms(5),
				HasSpan: true, HasRemote: true,
			})
		}
		for range localWindow {
			m.recordProbe(heartbeat(forwarded, setup), false)
		}
		return m
	}
	for _, test := range []struct {
		name  string
		setup time.Duration
	}{
		{name: "warm pool", setup: 0},
		{name: "honest handshake", setup: 3 * near},
	} {
		self, forwarded := member(false, test.setup), member(true, test.setup)
		for _, read := range []func(*smartMember) (time.Duration, bool){(*smartMember).near, (*smartMember).local, (*smartMember).chain} {
			a, _ := read(self)
			b, _ := read(forwarded)
			require.Equal(t, a, b, test.name)
		}
		require.Equal(t, self.relayed(), forwarded.relayed(), test.name)
	}

	// Contended: a fifth of the handshake is 60ms, twice the near hop. Traffic
	// samples are left out here so the floor is all there is to read.
	contended := func(forwarded bool) *smartMember {
		m := &smartMember{tag: "contended"}
		m.healthy.Store(true)
		for range localWindow {
			m.recordProbe(heartbeat(forwarded, 300*time.Millisecond), false)
		}
		return m
	}
	selfNear, _ := contended(false).near()
	forwardedNear, _ := contended(true).near()
	require.Equal(t, near, selfNear, "answered by the first proxy, the cap is the near hop itself")
	require.GreaterOrEqual(t, forwardedNear, near)
	require.LessOrEqual(t, forwardedNear-near, chain, "forwarded, it is looser by at most the chain")
}
