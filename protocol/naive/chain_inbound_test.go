package naive

import (
	"bufio"
	"context"
	stdtls "crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/listener"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

// probeRouter records what the inbound handed the router and, for a heartbeat,
// answers it the way the router does when no naive hop follows.
type probeRouter struct {
	adapter.ConnectionRouterEx
	access    sync.Mutex
	calls     int
	withProbe int
}

func (r *probeRouter) RouteConnectionEx(ctx context.Context, conn net.Conn, _ adapter.InboundContext, onClose N.CloseHandlerFunc) {
	r.access.Lock()
	r.calls++
	answer := adapter.ProbeAnswerFromContext(ctx)
	if answer != nil {
		r.withProbe++
	}
	r.access.Unlock()
	if answer != nil {
		answer(conn, onClose)
		return
	}
	// What the router does with a dial that fails: report it, so the client
	// gets a status rather than a dropped stream.
	N.CloseOnHandshakeFailure(conn, onClose, ErrDestinationUnreachable)
}

func (r *probeRouter) counts() (int, int) {
	r.access.Lock()
	defer r.access.Unlock()
	return r.calls, r.withProbe
}

// chainManager stands in for the connection manager a chained connection is
// handed to, recording the dialer it was given.
type chainManager struct {
	adapter.ConnectionManager
	access sync.Mutex
	dialed []N.Dialer
}

func (m *chainManager) NewConnection(_ context.Context, this N.Dialer, conn net.Conn, _ adapter.InboundContext, onClose N.CloseHandlerFunc) {
	m.access.Lock()
	m.dialed = append(m.dialed, this)
	m.access.Unlock()
	N.CloseOnHandshakeFailure(conn, onClose, ErrNextHopUnreachable)
}

func (m *chainManager) dialers() []N.Dialer {
	m.access.Lock()
	defer m.access.Unlock()
	return append([]N.Dialer(nil), m.dialed...)
}

// fakeChainRouter stands in for the route rules a next hop is held to.
type fakeChainRouter struct {
	access   sync.Mutex
	reject   bool
	via      adapter.Outbound
	matched  []adapter.InboundContext
	override M.Socksaddr
}

func (r *fakeChainRouter) MatchChainHop(_ context.Context, metadata *adapter.InboundContext) (adapter.Outbound, error) {
	r.access.Lock()
	defer r.access.Unlock()
	r.matched = append(r.matched, *metadata)
	if r.reject {
		return nil, errors.New("rejected by rule")
	}
	if r.override.IsValid() {
		metadata.Destination = r.override
	}
	if r.via != nil {
		return r.via, nil
	}
	return &fakeDirect{}, nil
}

type fakeDirect struct{ adapter.Outbound }

func (*fakeDirect) Type() string { return C.TypeDirect }
func (*fakeDirect) Tag() string  { return "direct" }

func chainInbound(t *testing.T, factory *fakeChainFactory, options ChainPoolOptions) (*Inbound, *probeRouter, *chainManager) {
	t.Helper()
	inbound, _ := fallbackInbound(t)
	router := &probeRouter{}
	manager := &chainManager{}
	inbound.router = router
	inbound.listener = listener.New(listener.Options{})
	if factory != nil {
		if options.AllowedHosts == nil {
			options.AllowedHosts = []string{"b.example.com", "c.example.com"}
		}
		inbound.chain = newChainPool(context.Background(), log.NewNOPFactory().Logger(), options, factory.build)
		inbound.connections = manager
		inbound.chainRouter = &fakeChainRouter{}
		t.Cleanup(func() { inbound.chain.Close() })
	}
	return inbound, router, manager
}

type connectPath int

const (
	h2PlainConnect connectPath = iota
	h2TLSConnect
	h2LazyConnect
	h1Connect
)

func everyConnectPath(t *testing.T, f func(t *testing.T, path connectPath)) {
	t.Run("h2-plain", func(t *testing.T) { f(t, h2PlainConnect) })
	t.Run("h2-tls", func(t *testing.T) { f(t, h2TLSConnect) })
	t.Run("h2-lazy", func(t *testing.T) { f(t, h2LazyConnect) })
	t.Run("h1-hijack", func(t *testing.T) { f(t, h1Connect) })
}

// connectOnce sends one authenticated CONNECT and returns the status and the
// connect ack of the answer.
func connectOnce(t *testing.T, inbound *Inbound, path connectPath, destination string, header http.Header) (int, string) {
	t.Helper()
	if path == h1Connect {
		conn, err := net.Dial("tcp", serveOn(t, inbound, plainPath))
		require.NoError(t, err)
		defer conn.Close()
		request := "CONNECT " + destination + " HTTP/1.1\r\nHost: " + destination +
			"\r\nPadding: x\r\nProxy-Authorization: Basic dXNlcjpzZWNyZXQ=\r\n"
		for key, values := range header {
			request += key + ": " + values[0] + "\r\n"
		}
		_, err = conn.Write([]byte(request + "\r\n"))
		require.NoError(t, err)
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
		response, err := http.ReadResponse(bufio.NewReader(conn), nil)
		require.NoError(t, err)
		return response.StatusCode, response.Header.Get(ConnectAckHeader)
	}
	var protocols http.Protocols
	transport := &http.Transport{Protocols: &protocols}
	url := "http://"
	var h2 h2Path
	switch path {
	case h2PlainConnect:
		h2 = plainPath
		protocols.SetUnencryptedHTTP2(true)
	case h2TLSConnect:
		h2 = tlsPath
	case h2LazyConnect:
		h2 = lazyPath
	}
	if h2 != plainPath {
		protocols.SetHTTP2(true)
		transport.TLSClientConfig = &stdtls.Config{InsecureSkipVerify: true}
		url = "https://"
	}
	url += serveOn(t, inbound, h2)
	defer transport.CloseIdleConnections()
	body, bodyWriter := io.Pipe()
	defer bodyWriter.Close()
	request, err := http.NewRequest(http.MethodConnect, url, body)
	require.NoError(t, err)
	request.Host = destination
	request.Header.Set("Padding", "x")
	request.Header.Set("Proxy-Authorization", "Basic dXNlcjpzZWNyZXQ=")
	for key, values := range header {
		request.Header.Set(key, values[0])
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	response, err := transport.RoundTrip(request.WithContext(ctx))
	require.NoError(t, err)
	defer response.Body.Close()
	return response.StatusCode, response.Header.Get(ConnectAckHeader)
}

func probeHost() string {
	return ProbeDestination().String()
}

func TestAHeartbeatFromAnOlderClientIsAnsweredByTheFirstProxy(t *testing.T) {
	everyConnectPath(t, func(t *testing.T, path connectPath) {
		for _, smart := range []string{"", "1", "yes"} {
			inbound, router, _ := chainInbound(t, nil, ChainPoolOptions{})
			header := http.Header{}
			if smart != "" {
				header.Set(headerSmart, smart)
			}
			status, ack := connectOnce(t, inbound, path, probeHost(), header)
			require.Equal(t, http.StatusOK, status)
			require.Equal(t, "0;d=0", ack)
			calls, _ := router.counts()
			require.Zero(t, calls, "a client that budgets only the first leg must not have its heartbeat carried on (smart=%q)", smart)
		}
	})
}

func TestAHeartbeatFromAVersion2ClientIsLeftToTheRouter(t *testing.T) {
	everyConnectPath(t, func(t *testing.T, path connectPath) {
		inbound, router, _ := chainInbound(t, nil, ChainPoolOptions{})
		status, ack := connectOnce(t, inbound, path, probeHost(), http.Header{headerSmart: {smartVersion}})
		require.Equal(t, http.StatusOK, status)
		require.Equal(t, "0;d=0", ack, "answered by the router's fallback exactly as the inbound would have")
		calls, withProbe := router.counts()
		require.Equal(t, 1, calls)
		require.Equal(t, 1, withProbe, "the router has to be able to answer it")

		status, _ = connectOnce(t, inbound, path, "example.com:443", http.Header{headerSmart: {smartVersion}})
		require.NotEqual(t, http.StatusOK, status)
		calls, withProbe = router.counts()
		require.Equal(t, 2, calls)
		require.Equal(t, 1, withProbe, "only a heartbeat carries an answer")
	})
}

func TestAChainThisInboundWillNotCarryIsRefusedNotIgnored(t *testing.T) {
	everyConnectPath(t, func(t *testing.T, path connectPath) {
		disabled, router, _ := chainInbound(t, nil, ChainPoolOptions{})
		status, _ := connectOnce(t, disabled, path, "example.com:443", http.Header{headerChain: {"https://b.example.com"}})
		require.Equal(t, http.StatusServiceUnavailable, status, "served here, this proxy would be the exit")
		calls, _ := router.counts()
		require.Zero(t, calls)

		factory := &fakeChainFactory{}
		inbound, router, manager := chainInbound(t, factory, ChainPoolOptions{MaxHops: 2})
		for _, chain := range []string{
			"https://evil.example.net",
			"https://b.example.com,https://c.example.com,https://b.example.com",
			"https://b.example.com/x",
			"ftp://b.example.com",
		} {
			for _, destination := range []string{"example.com:443", probeHost()} {
				status, _ := connectOnce(t, inbound, path, destination, http.Header{headerChain: {chain}, headerSmart: {smartVersion}})
				require.Equal(t, http.StatusServiceUnavailable, status, chain)
			}
		}
		calls, _ = router.counts()
		require.Zero(t, calls)
		require.Empty(t, manager.dialers())
		require.Zero(t, factory.builds.Load())
	})
}

func TestAChainIsCarriedByThePooledClientItself(t *testing.T) {
	everyConnectPath(t, func(t *testing.T, path connectPath) {
		factory := &fakeChainFactory{}
		inbound, router, manager := chainInbound(t, factory, ChainPoolOptions{})
		header := http.Header{headerChain: {"https://u:p@b.example.com,https://c.example.com"}, headerSmart: {smartVersion}}
		connectOnce(t, inbound, path, "example.com:443", header)
		status, ack := connectOnce(t, inbound, path, probeHost(), header)
		require.False(t, status == http.StatusOK && ack == "0;d=0", "a heartbeat with hops behind this one is never answered here")
		calls, _ := router.counts()
		require.Zero(t, calls, "the chain bypasses the router")
		dialed := manager.dialers()
		require.Len(t, dialed, 2)
		require.Equal(t, int32(1), factory.builds.Load(), "both connections went through one client")
		factory.access.Lock()
		built := factory.built[0]
		factory.access.Unlock()
		for _, dialer := range dialed {
			require.Same(t, built, dialer, "a wrapper would hide the relay from the connection manager")
		}
		require.Equal(t, "https://u:p@b.example.com:443|https://c.example.com:443", built.tag)
		require.Eventually(t, func() bool {
			inbound.chain.access.Lock()
			defer inbound.chain.access.Unlock()
			for _, entry := range inbound.chain.entries {
				if entry.refs != 0 {
					return false
				}
			}
			return true
		}, 2*time.Second, 10*time.Millisecond, "a finished connection gives its hold back")
		require.Equal(t, 1, inbound.ChainClients())
	})
}

func TestANextHopMeetsTheRulesAPlainConnectWould(t *testing.T) {
	everyConnectPath(t, func(t *testing.T, path connectPath) {
		factory := &fakeChainFactory{}
		inbound, _, manager := chainInbound(t, factory, ChainPoolOptions{})
		rules := inbound.chainRouter.(*fakeChainRouter)
		rules.reject = true
		status, _ := connectOnce(t, inbound, path, "example.com:443", http.Header{headerChain: {"https://b.example.com:8443,https://c.example.com"}})
		require.Equal(t, http.StatusServiceUnavailable, status)
		require.Zero(t, factory.builds.Load())
		require.Empty(t, manager.dialers())
		rules.access.Lock()
		matched := rules.matched[0]
		rules.access.Unlock()
		require.Equal(t, "user", matched.User, "rules keyed on the user apply")
		require.Equal(t, "b.example.com:8443", matched.Destination.String(), "to the hop this node dials, not the destination")
		require.Equal(t, N.NetworkTCP, matched.Network)

		rules.reject = false
		rules.via = &fakeChainOutbound{tag: "warp"}
		connectOnce(t, inbound, path, "example.com:443", http.Header{headerChain: {"quic://c.example.com"}})
		factory.access.Lock()
		detours := append([]string(nil), factory.detours...)
		factory.access.Unlock()
		require.Equal(t, []string{"warp"}, detours, "a hop routed through an outbound is dialed through it")
		rules.access.Lock()
		require.Equal(t, N.NetworkUDP, rules.matched[len(rules.matched)-1].Network, "an HTTP/3 hop is matched as UDP")
		rules.access.Unlock()
	})
}
