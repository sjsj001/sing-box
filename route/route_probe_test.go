package route

import (
	"context"
	"net"
	"testing"

	"github.com/sagernet/sing-box/adapter"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	R "github.com/sagernet/sing-box/route/rule"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

type probeConnectionManager struct {
	adapter.ConnectionManager
	dialed []N.Dialer
}

func (m *probeConnectionManager) NewConnection(_ context.Context, this N.Dialer, conn net.Conn, _ adapter.InboundContext, onClose N.CloseHandlerFunc) {
	m.dialed = append(m.dialed, this)
	conn.Close()
	if onClose != nil {
		onClose(nil)
	}
}

type probeOutcome struct {
	answered int
	closed   int
	lookups  int
	dialed   []N.Dialer
}

func routeHeartbeat(t *testing.T, defaultOutbound adapter.Outbound, outbounds map[string]adapter.Outbound, rules []adapter.Rule, metadata adapter.InboundContext) probeOutcome {
	t.Helper()
	manager := &probeConnectionManager{}
	dns := &testL3DNSRouter{}
	router := &Router{
		dns:        dns,
		logger:     log.NewNOPFactory().NewLogger("test"),
		outbound:   &testL3OutboundManager{defaultOutbound: defaultOutbound, outbounds: outbounds},
		connection: manager,
		rules:      rules,
	}
	var outcome probeOutcome
	ctx := adapter.WithProbeAnswer(context.Background(), func(conn net.Conn, onClose N.CloseHandlerFunc) {
		outcome.answered++
		conn.Close()
		if onClose != nil {
			onClose(nil)
		}
	})
	if metadata.Destination.Fqdn == "" {
		metadata.Destination = M.Socksaddr{Fqdn: "0123456789abcdef.probe.arpa", Port: 443}
	}
	local, remote := net.Pipe()
	defer remote.Close()
	router.RouteConnectionEx(ctx, local, metadata, func(error) { outcome.closed++ })
	outcome.dialed = manager.dialed
	outcome.lookups = dns.lookupCount
	require.Equal(t, 1, outcome.closed, "the connection is finished exactly once whichever way it goes")
	return outcome
}

func TestAHeartbeatGoesOnOnlyToANaiveHop(t *testing.T) {
	naive := &testFlowOutbound{tag: "next", outboundType: C.TypeNaive}
	direct := &testFlowOutbound{tag: "direct", outboundType: C.TypeDirect}
	smart := &testFlowOutbound{tag: "smart", outboundType: C.TypeSmart}
	selector := &testOutboundGroup{Outbound: &testFlowOutbound{tag: "select", outboundType: C.TypeSelector}, selected: naive}
	emptySelector := &testOutboundGroup{Outbound: &testFlowOutbound{tag: "empty", outboundType: C.TypeSelector}}
	balancer := &pickingGroup{Outbound: &testFlowOutbound{tag: "lb", outboundType: C.TypeLoadBalance}, pick: naive}
	outbounds := map[string]adapter.Outbound{"next": naive, "direct": direct, "smart": smart, "select": selector, "empty": emptySelector, "lb": balancer}
	route := func(tag string) adapter.Rule {
		return &testL3Rule{action: &R.RuleActionRoute{Outbound: tag}}
	}

	for _, test := range []struct {
		name     string
		fallback adapter.Outbound
		rules    []adapter.Rule
		detour   string
		forward  adapter.Outbound
	}{
		{name: "final naive", fallback: naive, forward: naive},
		{name: "rule to naive", fallback: direct, rules: []adapter.Rule{route("next")}, forward: naive},
		{name: "selector to naive", fallback: selector, forward: naive},
		{name: "bypass to naive", fallback: direct, rules: []adapter.Rule{&testL3Rule{action: &R.RuleActionBypass{Outbound: "next"}}}, forward: naive},
		// The heartbeat address never resolves: were resolve run, it would put a
		// DNS query for it on the wire.
		{name: "resolve then naive", fallback: direct, rules: []adapter.Rule{&testL3Rule{action: &R.RuleActionResolve{}}, route("next")}, forward: naive},
		{name: "final direct", fallback: direct},
		{name: "rule to direct", fallback: naive, rules: []adapter.Rule{route("direct")}},
		{name: "smart", fallback: smart},
		{name: "no final", fallback: nil},
		{name: "missing outbound", fallback: naive, rules: []adapter.Rule{route("gone")}},
		{name: "selector with nothing", fallback: emptySelector},
		{name: "reject", fallback: naive, rules: []adapter.Rule{&testL3Rule{action: &R.RuleActionReject{}}}},
		{name: "hijack dns", fallback: naive, rules: []adapter.Rule{&testL3Rule{action: &R.RuleActionHijackDNS{}}}},
		// A bypass without an outbound goes on matching, so traffic would reach
		// the final naive outbound, and so does the heartbeat.
		{name: "bypass without outbound", fallback: naive, rules: []adapter.Rule{&testL3Rule{action: &R.RuleActionBypass{}}}, forward: naive},
		{name: "inbound detour", fallback: naive, detour: "elsewhere"},
		// A group that only knows its member once it picks one for a
		// connection is not asked to pick for a heartbeat.
		{name: "load balance", fallback: balancer},
	} {
		t.Run(test.name, func(t *testing.T) {
			var metadata adapter.InboundContext
			//nolint:staticcheck
			metadata.InboundDetour = test.detour
			outcome := routeHeartbeat(t, test.fallback, outbounds, test.rules, metadata)
			require.Zero(t, outcome.lookups, "a heartbeat is never looked up")
			if test.forward != nil {
				require.Zero(t, outcome.answered)
				require.Len(t, outcome.dialed, 1)
				require.Same(t, test.forward, outcome.dialed[0])
				return
			}
			require.Equal(t, 1, outcome.answered, "anything but a naive hop answers as an exit always has")
			require.Empty(t, outcome.dialed)
		})
	}
	require.Zero(t, balancer.picks, "a heartbeat is not traffic: it must not move a group's selection")
}

// pickingGroup is a group like load balance: no standing selection, a member
// chosen per connection, and choosing is state.
type pickingGroup struct {
	adapter.Outbound
	pick  adapter.Outbound
	picks int
}

func (g *pickingGroup) Now() string                      { return "" }
func (g *pickingGroup) All() []string                    { return []string{g.pick.Tag()} }
func (g *pickingGroup) Selected(string) adapter.Outbound { return nil }
func (g *pickingGroup) SelectConnection(*adapter.InboundContext) adapter.Outbound {
	g.picks++
	return g.pick
}

func TestANextHopIsHeldToTheRulesOfAPlainConnect(t *testing.T) {
	naive := &testFlowOutbound{tag: "next", outboundType: C.TypeNaive}
	direct := &testFlowOutbound{tag: "direct", outboundType: C.TypeDirect}
	tcpOnly := &tcpOutbound{testFlowOutbound{tag: "tcp-only", outboundType: C.TypeHTTP}}
	outbounds := map[string]adapter.Outbound{"next": naive, "direct": direct, "tcp-only": tcpOnly}
	match := func(fallback adapter.Outbound, rules []adapter.Rule, network string) (adapter.Outbound, error) {
		router := &Router{
			dns:          &testL3DNSRouter{},
			dnsTransport: &testL3DNSTransportManager{},
			logger:       log.NewNOPFactory().NewLogger("test"),
			outbound:     &testL3OutboundManager{defaultOutbound: fallback, outbounds: outbounds},
			rules:        rules,
		}
		return router.MatchChainHop(context.Background(), &adapter.InboundContext{
			Network: network, User: "user", Destination: M.ParseSocksaddrHostPort("10.0.0.2", 443),
		})
	}
	route := func(tag string) adapter.Rule { return &testL3Rule{action: &R.RuleActionRoute{Outbound: tag}} }

	outbound, err := match(direct, nil, N.NetworkTCP)
	require.NoError(t, err)
	require.Same(t, direct, outbound)
	outbound, err = match(direct, []adapter.Rule{route("next")}, N.NetworkTCP)
	require.NoError(t, err)
	require.Same(t, naive, outbound, "a user routed through another proxy has their chain go through it too")

	for name, test := range map[string]struct {
		fallback adapter.Outbound
		rules    []adapter.Rule
		network  string
	}{
		"reject":            {direct, []adapter.Rule{&testL3Rule{action: &R.RuleActionReject{}}}, N.NetworkTCP},
		"reject with reply": {direct, []adapter.Rule{&testL3Rule{action: &R.RuleActionReject{Method: C.RuleActionRejectMethodReply}}}, N.NetworkTCP},
		"hijack dns":        {direct, []adapter.Rule{&testL3Rule{action: &R.RuleActionHijackDNS{}}}, N.NetworkTCP},
		"missing outbound":  {direct, []adapter.Rule{route("gone")}, N.NetworkTCP},
		"no final":          {nil, nil, N.NetworkTCP},
		"quic hop over tcp": {tcpOnly, nil, N.NetworkUDP},
	} {
		_, err := match(test.fallback, test.rules, test.network)
		require.Error(t, err, name)
	}
}

type tcpOutbound struct{ testFlowOutbound }

func (o *tcpOutbound) Network() []string { return []string{N.NetworkTCP} }

func TestChainHopRuleRewritesDialEndpoint(t *testing.T) {
	direct := &testFlowOutbound{tag: "direct", outboundType: C.TypeDirect}
	router := &Router{
		dns:          &testL3DNSRouter{},
		dnsTransport: &testL3DNSTransportManager{},
		logger:       log.NewNOPFactory().NewLogger("test"),
		outbound:     &testL3OutboundManager{outbounds: map[string]adapter.Outbound{"direct": direct}},
		rules: []adapter.Rule{&testL3Rule{action: &R.RuleActionRoute{
			Outbound: "direct", RuleActionRouteOptions: R.RuleActionRouteOptions{
				OverrideAddress: M.ParseSocksaddr("192.0.2.25"), OverridePort: 8443,
			},
		}}},
	}
	original := M.ParseSocksaddr("relay.example:443")
	metadata := &adapter.InboundContext{Destination: original, Network: N.NetworkTCP}
	selected, err := router.MatchChainHop(t.Context(), metadata)
	require.NoError(t, err)
	require.Same(t, direct, selected)
	require.Equal(t, original, metadata.RouteOriginalDestination)
	require.Equal(t, M.ParseSocksaddr("192.0.2.25:8443"), metadata.Destination)
}
