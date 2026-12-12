package naive

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	M "github.com/sagernet/sing/common/metadata"

	"github.com/stretchr/testify/require"
)

func TestAHopURLRoundTripsWhateverItsCredentialsHold(t *testing.T) {
	for _, password := range []string{"plain", "a,b", "p@ss:word", "100%", "a+b c", "/?#[]", "ünï", ""} {
		hop := ChainHop{QUIC: true, Host: "relay.example.com", Port: 8443, Username: "u,1", Password: password}
		encoded := hop.String()
		require.NotContains(t, encoded, ",", "a raw comma would split the chain header")
		parsed, err := ParseChainHop(encoded)
		require.NoError(t, err)
		require.Equal(t, hop, parsed)
	}
}

func TestAChainHeaderRoundTrips(t *testing.T) {
	hops := []ChainHop{
		{Host: "b.example.com", Port: 443, Username: "user", Password: "p,w"},
		{QUIC: true, Host: "::1", Port: 9443},
		{Host: "10.0.0.3", Port: 443, Username: "x", Password: ""},
	}
	header := FormatChain(hops)
	require.Len(t, strings.Split(header, ","), 3)
	parsed, err := ParseChain(header)
	require.NoError(t, err)
	require.Equal(t, hops, parsed)
	require.Equal(t, "", FormatChain(nil))
}

func TestAHopURLSaysOnlyWhatAHopIs(t *testing.T) {
	hop, err := ParseChainHop(" https://relay.example.com ")
	require.NoError(t, err)
	require.Equal(t, ChainHop{Host: "relay.example.com", Port: 443}, hop, "443 unless said otherwise, HTTP/2 for https")
	hop, err = ParseChainHop("quic://u:p@[2001:db8::1]:8443/")
	require.NoError(t, err)
	require.Equal(t, ChainHop{QUIC: true, Host: "2001:db8::1", Port: 8443, Username: "u", Password: "p"}, hop)
	require.Equal(t, "quic://u:p@[2001:db8::1]:8443", hop.String())

	for _, value := range []string{
		"http://relay.example.com", "socks5://relay.example.com", "relay.example.com:443",
		"https://", "https://relay.example.com/path", "https://relay.example.com?pin=x",
		"https://relay.example.com#x", "https://relay.example.com:0", "https://relay.example.com:70000",
		"https://relay.example.com:port",
	} {
		_, err := ParseChainHop(value)
		require.Error(t, err, value)
	}
	_, err = ParseChain("")
	require.Error(t, err)
	_, err = ParseChain("https://a.example.com,,https://b.example.com")
	require.Error(t, err, "an empty hop is a malformed header, not a hop to skip")
}

func TestTheAllowlistMatchesHostsAndSuffixes(t *testing.T) {
	allowed := []string{"b.example.com", ".relay.example.org", "10.0.0.3", "::1"}
	for host, want := range map[string]bool{
		"b.example.com":         true,
		"B.Example.Com.":        true,
		"x.b.example.com":       false,
		"c.relay.example.org":   true,
		"a.c.relay.example.org": true,
		"relay.example.org":     false,
		"evilrelay.example.org": false,
		"10.0.0.3":              true,
		"10.0.0.4":              false,
		"::1":                   true,
		"":                      false,
	} {
		require.Equal(t, want, chainHostAllowed(allowed, host), host)
	}
	require.True(t, chainHostAllowed(nil, "anything.example.net"), "no list is the default, and allows every host")
}

func TestARefusedHopDoesNotLeakItsCredentials(t *testing.T) {
	for _, value := range []string{"https://user:s3cret@[::1", "https://user:s3cret@host:99999", "ftp://user:s3cret@host", "https://user:s3cret@host/p"} {
		_, err := ParseChainHop(value)
		require.Error(t, err)
		require.NotContains(t, err.Error(), "s3cret", "a relay logs why it refused a chain")
	}
}

func TestTheIdleSweepStartsWithTheFirstChain(t *testing.T) {
	factory := &fakeChainFactory{}
	pool := newTestChainPool(t, ChainPoolOptions{IdleTimeout: 20 * time.Millisecond}, factory)
	time.Sleep(60 * time.Millisecond)
	select {
	case <-pool.stop:
		t.Fatal("closed")
	default:
	}
	lease, err := pool.lease("https://b.example.com", nil)
	require.NoError(t, err)
	lease.Release()
	require.Eventually(t, func() bool { return pool.len() == 0 }, 2*time.Second, 10*time.Millisecond,
		"an inbound that never carried a chain runs no sweep; one that has, does")
}

type fakeChainOutbound struct {
	adapter.Outbound
	tag string
}

func (o *fakeChainOutbound) Type() string { return C.TypeNaive }
func (o *fakeChainOutbound) Tag() string  { return o.tag }

type fakeChainFactory struct {
	builds    atomic.Int32
	closes    atomic.Int32
	gate      chan struct{}
	fail      error
	access    sync.Mutex
	built     []*fakeChainOutbound
	detours   []string
	addresses []M.Socksaddr
}

func (f *fakeChainFactory) build(_ context.Context, _ log.ContextLogger, hop ChainHop, rest string, route chainRoute, _ string) (chainClient, error) {
	f.builds.Add(1)
	f.access.Lock()
	f.addresses = append(f.addresses, route.address)
	f.detours = append(f.detours, route.detour)
	f.access.Unlock()
	if f.gate != nil {
		<-f.gate
	}
	if f.fail != nil {
		return chainClient{}, f.fail
	}
	outbound := &fakeChainOutbound{tag: hop.String() + "|" + rest}
	f.access.Lock()
	f.built = append(f.built, outbound)
	f.access.Unlock()
	return chainClient{outbound: outbound, close: func() error {
		f.closes.Add(1)
		return nil
	}}, nil
}

func newTestChainPool(t *testing.T, options ChainPoolOptions, factory *fakeChainFactory) *chainPool {
	t.Helper()
	if options.AllowedHosts == nil {
		options.AllowedHosts = []string{"b.example.com", "c.example.com", "d.example.com"}
	}
	pool := newChainPool(context.Background(), log.NewNOPFactory().Logger(), options, factory.build)
	t.Cleanup(func() { pool.Close() })
	return pool
}

func TestAPooledClientIsKeptPerNextHopAndRestOfTheChain(t *testing.T) {
	factory := &fakeChainFactory{}
	pool := newTestChainPool(t, ChainPoolOptions{}, factory)
	first, err := pool.lease("https://u:p@b.example.com,https://c.example.com", nil)
	require.NoError(t, err)
	second, err := pool.lease("https://u:p@b.example.com:443, https://c.example.com:443", nil)
	require.NoError(t, err)
	require.Same(t, first.Outbound(), second.Outbound(), "the same hop and rest share one client")
	other, err := pool.lease("https://u:p@b.example.com,https://d.example.com", nil)
	require.NoError(t, err)
	require.NotSame(t, first.Outbound(), other.Outbound(), "a client sends one fixed chain header")
	require.Equal(t, "https://u:p@b.example.com:443|https://d.example.com:443", other.Outbound().Tag(),
		"the client to b is told the rest of the chain, and only the rest")
	require.Equal(t, int32(2), factory.builds.Load())
	require.Equal(t, 2, pool.len())
	first.Release()
	first.Release()
	second.Release()
	other.Release()
}

func TestConcurrentFirstUseBuildsOneClient(t *testing.T) {
	factory := &fakeChainFactory{gate: make(chan struct{})}
	pool := newTestChainPool(t, ChainPoolOptions{}, factory)
	var wait sync.WaitGroup
	leases := make([]*chainLease, 8)
	for i := range leases {
		wait.Add(1)
		go func() {
			defer wait.Done()
			lease, err := pool.lease("https://b.example.com", nil)
			require.NoError(t, err)
			leases[i] = lease
		}()
	}
	time.Sleep(50 * time.Millisecond)
	close(factory.gate)
	wait.Wait()
	require.Equal(t, int32(1), factory.builds.Load())
	for _, lease := range leases {
		require.Same(t, leases[0].Outbound(), lease.Outbound())
		lease.Release()
	}
}

func TestAnIdleClientIsClosedAndABusyOneIsNot(t *testing.T) {
	factory := &fakeChainFactory{}
	pool := newTestChainPool(t, ChainPoolOptions{IdleTimeout: 50 * time.Millisecond}, factory)
	busy, err := pool.lease("https://b.example.com", nil)
	require.NoError(t, err)
	idle, err := pool.lease("https://c.example.com", nil)
	require.NoError(t, err)
	idle.Release()
	// The sweep takes an entry out under the lock and closes it after, so the
	// two are only ever seen together eventually.
	require.Eventually(t, func() bool { return pool.len() == 1 && factory.closes.Load() == 1 }, 2*time.Second, 10*time.Millisecond)
	time.Sleep(150 * time.Millisecond)
	require.Equal(t, 1, pool.len(), "a client with a connection on it is never idle")
	busy.Release()
	require.Eventually(t, func() bool { return pool.len() == 0 && factory.closes.Load() == 2 }, 2*time.Second, 10*time.Millisecond)
}

func TestAFullPoolEvictsTheOldestIdleClientOrRefuses(t *testing.T) {
	factory := &fakeChainFactory{}
	pool := newTestChainPool(t, ChainPoolOptions{MaxClients: 2}, factory)
	b, err := pool.lease("https://b.example.com", nil)
	require.NoError(t, err)
	c, err := pool.lease("https://c.example.com", nil)
	require.NoError(t, err)
	_, err = pool.lease("https://d.example.com", nil)
	require.ErrorContains(t, err, "pool full", "both clients are carrying connections")
	b.Release()
	d, err := pool.lease("https://d.example.com", nil)
	require.NoError(t, err)
	require.Equal(t, int32(1), factory.closes.Load(), "the idle client to b made room")
	require.Equal(t, 2, pool.len())
	c.Release()
	d.Release()
}

func TestAChainBeyondTheLimitsIsRefused(t *testing.T) {
	factory := &fakeChainFactory{}
	pool := newTestChainPool(t, ChainPoolOptions{MaxHops: 2}, factory)
	_, err := pool.lease("https://b.example.com,https://c.example.com,https://d.example.com", nil)
	require.ErrorContains(t, err, "max_hops")
	_, err = pool.lease("https://evil.example.net,https://c.example.com", nil)
	require.ErrorContains(t, err, "allowed_hosts")
	_, err = pool.lease("https://b.example.com,http://c.example.com", nil)
	require.Error(t, err, "the whole header is checked, not only the hop this node dials")
	_, err = pool.lease("https://c.example.com,https://evil.example.net", nil)
	require.NoError(t, err, "a later hop is the next node's to allow")
	require.Equal(t, int32(1), factory.builds.Load())
}

func TestAClientThatCannotBeBuiltIsNotPooled(t *testing.T) {
	factory := &fakeChainFactory{fail: errors.New("no engine")}
	pool := newTestChainPool(t, ChainPoolOptions{}, factory)
	_, err := pool.lease("https://b.example.com", nil)
	require.ErrorContains(t, err, "no engine")
	require.Zero(t, pool.len())
	factory.fail = nil
	lease, err := pool.lease("https://b.example.com", nil)
	require.NoError(t, err, "the next connection tries again")
	lease.Release()
}

func TestClosingThePoolClosesEveryClient(t *testing.T) {
	factory := &fakeChainFactory{}
	pool := newTestChainPool(t, ChainPoolOptions{}, factory)
	b, err := pool.lease("https://b.example.com", nil)
	require.NoError(t, err)
	_, err = pool.lease("https://c.example.com", nil)
	require.NoError(t, err)
	b.Release()
	require.NoError(t, pool.Close())
	require.Equal(t, int32(2), factory.closes.Load(), "busy or not: the inbound is going away")
	_, err = pool.lease("https://b.example.com", nil)
	require.Error(t, err)
	require.NoError(t, pool.Close())
	b.Release()
}

func TestAHopIsRoutedBeforeItIsDialed(t *testing.T) {
	factory := &fakeChainFactory{}
	pool := newTestChainPool(t, ChainPoolOptions{}, factory)
	_, err := pool.lease("https://b.example.com", func(ChainHop) (chainRoute, error) {
		return chainRoute{}, errors.New("rejected by rule")
	})
	require.ErrorContains(t, err, "rejected by rule")
	require.Zero(t, factory.builds.Load(), "a hop the rules refuse is never dialed")

	var routed []ChainHop
	route := func(detour string) chainHopRoute {
		return func(hop ChainHop) (chainRoute, error) {
			routed = append(routed, hop)
			return chainRoute{address: hop.Address(), detour: detour}, nil
		}
	}
	direct, err := pool.lease("https://b.example.com,https://c.example.com", route(""))
	require.NoError(t, err)
	viaWarp, err := pool.lease("https://b.example.com,https://c.example.com", route("warp"))
	require.NoError(t, err)
	require.NotSame(t, direct.Outbound(), viaWarp.Outbound(), "a client dials one way; another route is another client")
	require.Equal(t, []string{"", "warp"}, factory.detours)
	require.Equal(t, "b.example.com", routed[0].Host, "only the hop this node dials is routed here")
	direct.Release()
	viaWarp.Release()
}

func TestABuildFinishingDuringCloseIsNotLeaked(t *testing.T) {
	for range 50 {
		factory := &fakeChainFactory{gate: make(chan struct{})}
		pool := newChainPool(context.Background(), log.NewNOPFactory().Logger(), ChainPoolOptions{}, factory.build)
		done := make(chan struct{})
		go func() {
			defer close(done)
			lease, err := pool.lease("https://b.example.com", nil)
			if err == nil {
				lease.Release()
			}
		}()
		require.Eventually(t, func() bool { return factory.builds.Load() == 1 }, time.Second, time.Millisecond)
		go close(factory.gate)
		require.NoError(t, pool.Close())
		<-done
		factory.access.Lock()
		built := len(factory.built)
		factory.access.Unlock()
		require.Equal(t, int32(built), factory.closes.Load(), "every client a build started is closed by Close or by the build")
	}
}

func TestClosingPoolDuringBuildRefusesLease(t *testing.T) {
	factory := &fakeChainFactory{gate: make(chan struct{})}
	pool := newTestChainPool(t, ChainPoolOptions{}, factory)
	done := make(chan error, 1)
	go func() {
		lease, err := pool.lease("https://b.example.com", nil)
		lease.Release()
		done <- err
	}()
	require.Eventually(t, func() bool { return factory.builds.Load() == 1 }, time.Second, time.Millisecond)
	require.NoError(t, pool.Close())
	close(factory.gate)
	require.ErrorIs(t, <-done, net.ErrClosed)
	require.EqualValues(t, 1, factory.closes.Load())
}

func TestChainPoolKeysIncludeRewrittenEndpoint(t *testing.T) {
	factory := &fakeChainFactory{}
	pool := newTestChainPool(t, ChainPoolOptions{}, factory)
	router := &fakeChainRouter{}
	inbound := &Inbound{chain: pool, chainRouter: router}
	lease := func(address string) *chainLease {
		router.override = M.ParseSocksaddr(address)
		client, err := inbound.leaseChain(t.Context(), "https://b.example.com", "user", M.Socksaddr{})
		require.NoError(t, err)
		t.Cleanup(client.Release)
		return client
	}
	first := lease("192.0.2.1:8443")
	second := lease("192.0.2.2:8443")
	third := lease("192.0.2.2:9443")
	require.NotSame(t, first.Outbound(), second.Outbound())
	require.NotSame(t, second.Outbound(), third.Outbound())
	require.Same(t, second.Outbound(), lease("192.0.2.2:8443").Outbound())
	require.Equal(t, "b.example.com", second.hop.Host)
	require.Equal(t, []M.Socksaddr{M.ParseSocksaddr("192.0.2.1:8443"), M.ParseSocksaddr("192.0.2.2:8443"), M.ParseSocksaddr("192.0.2.2:9443")}, factory.addresses)
}
