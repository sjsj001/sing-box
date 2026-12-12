//go:build with_naive_outbound

package naive

import (
	"context"
	"encoding/pem"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/netip"
	"os"
	"strings"
	"sync"

	"github.com/sagernet/cronet-go"
	_ "github.com/sagernet/cronet-go/all"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/common/dialer"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/dns"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/json/badoption"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/common/uot"
	"github.com/sagernet/sing/service"
	"github.com/sagernet/sing/service/filemanager"

	mDNS "github.com/miekg/dns"
)

func RegisterOutbound(registry *outbound.Registry) {
	outbound.Register[option.NaiveOutboundOptions](registry, C.TypeNaive, NewOutbound)
}

var (
	_ adapter.OutboundWithMultiplex = (*Outbound)(nil)
	_ adapter.IdleConnectionKeeper  = (*Outbound)(nil)
)

type Outbound struct {
	outbound.Adapter
	ctx          context.Context
	logger       logger.ContextLogger
	client       *cronet.NaiveClient
	uotClient    *uot.Client
	streamAccess sync.Mutex
	streams      int
	closeIdle    bool
}

// Pools reports how many isolated connection pools streams are spread over.
// With no explicit insecure_concurrency the pools are adaptive and this is a
// live count. Only tests read it, to see the pools grow and shrink.
func (h *Outbound) Pools() int {
	return h.client.Pools()
}

func NewOutbound(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.NaiveOutboundOptions) (adapter.Outbound, error) {
	return newOutbound(ctx, logger, tag, options, nil)
}

func newOutbound(ctx context.Context, logger log.ContextLogger, tag string, options option.NaiveOutboundOptions, resolved []netip.Addr) (adapter.Outbound, error) {
	// 16 is the adaptive pools' own cap (cronet-go pool.maxPoolCap). Below 0
	// meant one fixed connection; above, as many connections — or, with QUIC,
	// engines — as asked.
	if options.InsecureConcurrency < 0 || options.InsecureConcurrency > 16 {
		return nil, E.New("insecure_concurrency must be between 0 and 16")
	}
	// Chromium reads both as int32 and silently drops a larger value.
	if options.ReceiveWindow.Value() > math.MaxInt32 || options.QUICSessionReceiveWindow.Value() > math.MaxInt32 {
		return nil, E.New("stream_receive_window and quic_session_receive_window must be under 2GiB")
	}
	if options.TLS == nil || !options.TLS.Enabled {
		return nil, C.ErrTLSRequired
	}
	if options.TLS.DisableSNI {
		return nil, E.New("disable_sni is not supported on naive outbound")
	}
	if options.TLS.Insecure {
		return nil, E.New("insecure is not supported on naive outbound")
	}
	if options.TLS.CertificateServerName != "" {
		return nil, E.New("certificate_server_name is not supported on naive outbound")
	}
	if len(options.TLS.ALPN) > 0 {
		return nil, E.New("alpn is not supported on naive outbound")
	}
	if options.TLS.MinVersion != "" {
		return nil, E.New("min_version is not supported on naive outbound")
	}
	if options.TLS.MaxVersion != "" {
		return nil, E.New("max_version is not supported on naive outbound")
	}
	if len(options.TLS.CipherSuites) > 0 {
		return nil, E.New("cipher_suites is not supported on naive outbound")
	}
	if len(options.TLS.CurvePreferences) > 0 {
		return nil, E.New("curve_preferences is not supported on naive outbound")
	}
	if len(options.TLS.ClientCertificate) > 0 || options.TLS.ClientCertificatePath != "" {
		return nil, E.New("client_certificate is not supported on naive outbound")
	}
	if len(options.TLS.ClientKey) > 0 || options.TLS.ClientKeyPath != "" {
		return nil, E.New("client_key is not supported on naive outbound")
	}
	if options.TLS.CertificatePinSHA256 != "" {
		return nil, E.New("certificate_pin_sha256 is not supported on naive outbound")
	}
	if options.TLS.Fragment || options.TLS.RecordFragment {
		return nil, E.New("fragment is not supported on naive outbound")
	}
	if options.TLS.KernelTx || options.TLS.KernelRx {
		return nil, E.New("kernel TLS is not supported on naive outbound")
	}
	if options.TLS.UTLS != nil && options.TLS.UTLS.Enabled {
		return nil, E.New("uTLS is not supported on naive outbound")
	}
	if options.TLS.Reality != nil && options.TLS.Reality.Enabled {
		return nil, E.New("reality is not supported on naive outbound")
	}

	serverAddress := options.ServerOptions.Build()

	var serverName string
	if options.TLS.ServerName != "" {
		serverName = options.TLS.ServerName
	} else {
		serverName = serverAddress.AddrString()
	}

	outboundDialer, err := dialer.NewWithOptions(dialer.Options{
		Context:          ctx,
		Options:          options.DialerOptions,
		RemoteIsDomain:   true,
		ResolverOnDetour: true,
		NewDialer:        true,
	})
	if err != nil {
		return nil, err
	}

	var trustedRootCertificates string
	if len(options.TLS.Certificate) > 0 {
		trustedRootCertificates = strings.Join(options.TLS.Certificate, "\n")
	} else if options.TLS.CertificatePath != "" {
		content, err := filemanager.ReadFile(ctx, options.TLS.CertificatePath)
		if err != nil {
			return nil, E.Cause(err, "read certificate")
		}
		trustedRootCertificates = string(content)
	}

	extraHeaders := make(map[string]string)
	for key, values := range options.ExtraHeaders.Build() {
		if len(values) > 0 {
			extraHeaders[key] = values[0]
		}
	}
	// Announce that this client can handle a response held back until the
	// destination dial has settled. Servers that do not know the extension
	// ignore the header and answer immediately, as they always did. Version 2
	// adds that a heartbeat may be forwarded to the last hop of a chain; see
	// smartForwardsProbes.
	extraHeaders[headerSmart] = smartVersion
	if len(options.Chain) > 0 {
		hops := make([]ChainHop, 0, len(options.Chain))
		for _, value := range options.Chain {
			hop, err := ParseChainHop(value)
			if err != nil {
				return nil, err
			}
			hops = append(hops, hop)
		}
		extraHeaders[headerChain] = FormatChain(hops)
	}

	dnsRouter := service.FromContext[adapter.DNSRouter](ctx)
	var dnsResolver cronet.DNSResolverFunc
	if dnsRouter != nil {
		dnsResolver = func(dnsContext context.Context, request *mDNS.Msg) *mDNS.Msg {
			response, err := dnsRouter.Exchange(dnsContext, request, outboundDialer.(dialer.ResolveDialer).QueryOptions())
			if err != nil {
				logger.Error("DNS exchange failed: ", err)
				return dns.FixedResponseStatus(request, mDNS.RcodeServerFailure)
			}
			return response
		}
	}

	proxyDialer := outboundDialer
	if len(resolved) > 0 {
		// Chromium normally asks for the endpoint through our DNS callback.
		// With a literal TLS identity it skips DNS and opens the socket directly.
		if M.ParseSocksaddrHostPort(serverName, serverAddress.Port).IsIP() {
			proxyDialer = &resolvedHopDialer{Dialer: outboundDialer, endpoint: serverAddress, addresses: resolved}
		} else {
			dnsResolver = resolvedHopResolver(serverAddress.AddrString(), resolved, dnsResolver)
		}
	}
	var echEnabled bool
	var echConfigList []byte
	var echQueryServerName string
	if options.TLS.ECH != nil && options.TLS.ECH.Enabled {
		echEnabled = true
		echQueryServerName = options.TLS.ECH.QueryServerName
		var echConfig []byte
		if len(options.TLS.ECH.Config) > 0 {
			echConfig = []byte(strings.Join(options.TLS.ECH.Config, "\n"))
		} else if options.TLS.ECH.ConfigPath != "" {
			content, err := filemanager.ReadFile(ctx, options.TLS.ECH.ConfigPath)
			if err != nil {
				return nil, E.Cause(err, "read ECH config")
			}
			echConfig = content
		}
		if len(echConfig) > 0 {
			block, rest := pem.Decode(echConfig)
			if block == nil || block.Type != "ECH CONFIGS" || len(rest) > 0 {
				return nil, E.New("invalid ECH configs pem")
			}
			echConfigList = block.Bytes
		}
	}
	var quicCongestionControl cronet.QUICCongestionControl
	switch options.QUICCongestionControl {
	case "":
		quicCongestionControl = cronet.QUICCongestionControlDefault
	case "bbr":
		quicCongestionControl = cronet.QUICCongestionControlBBR
	case "bbr2":
		quicCongestionControl = cronet.QUICCongestionControlBBRv2
	case "cubic":
		quicCongestionControl = cronet.QUICCongestionControlCubic
	case "reno":
		quicCongestionControl = cronet.QUICCongestionControlReno
	default:
		return nil, E.New("unknown quic congestion control: ", options.QUICCongestionControl)
	}
	receiveWindow := options.ReceiveWindow.Value()
	if receiveWindow == 0 && options.Detour != "" && !options.QUIC {
		// Stream windows are auto-tuned on the RTT of the socket this dialer
		// hands cronet, which through a detour is only the hop to that
		// outbound; the default window, given explicitly, stays fixed.
		receiveWindow = cronet.DefaultH2ReceiveWindow()
	}
	client, err := cronet.NewNaiveClient(cronet.NaiveClientOptions{
		Context:             ctx,
		Logger:              logger,
		ServerAddress:       serverAddress,
		ServerName:          serverName,
		Username:            options.Username,
		Password:            options.Password,
		InsecureConcurrency: options.InsecureConcurrency,
		ExtraHeaders:        extraHeaders,
		// Session window; cronet advertises half of it per stream.
		ReceiveWindow:            receiveWindow,
		TrustedRootCertificates:  trustedRootCertificates,
		Dialer:                   proxyDialer,
		DNSResolver:              dnsResolver,
		ECHEnabled:               echEnabled,
		ECHConfigList:            echConfigList,
		ECHQueryServerName:       echQueryServerName,
		QUIC:                     options.QUIC,
		QUICCongestionControl:    quicCongestionControl,
		QUICSessionReceiveWindow: options.QUICSessionReceiveWindow.Value(),
	})
	if err != nil {
		return nil, err
	}
	uotOptions := common.PtrValueOrDefault(options.UDPOverTCP)
	var networks []string
	if uotOptions.Enabled {
		networks = []string{N.NetworkTCP, N.NetworkUDP}
	} else {
		networks = []string{N.NetworkTCP}
	}
	outbound := &Outbound{
		Adapter: outbound.NewAdapterWithDialerOptions(C.TypeNaive, tag, networks, options.DialerOptions),
		ctx:     ctx,
		logger:  logger,
		client:  client,
	}
	if uotOptions.Enabled {
		outbound.uotClient = &uot.Client{
			Dialer:  (*naiveDialer)(outbound),
			Version: uotOptions.Version,
		}
	}
	return outbound, nil
}

// Keep the rule's answers for the lifetime of this pooled client. A different
// answer list gets a separate client, including its Chromium DNS cache.
func resolvedHopResolver(host string, addresses []netip.Addr, fallback cronet.DNSResolverFunc) cronet.DNSResolverFunc {
	return func(ctx context.Context, request *mDNS.Msg) *mDNS.Msg {
		if len(request.Question) == 1 {
			q := request.Question[0]
			if strings.EqualFold(mDNS.Fqdn(host), q.Name) && (q.Qtype == mDNS.TypeA || q.Qtype == mDNS.TypeAAAA) {
				return dns.FixedResponse(request.Id, q, addresses, C.DefaultDNSTTL)
			}
		}
		if fallback == nil {
			return dns.FixedResponseStatus(request, mDNS.RcodeServerFailure)
		}
		return fallback(ctx, request)
	}
}

type resolvedHopDialer struct {
	N.Dialer
	endpoint  M.Socksaddr
	addresses []netip.Addr
}

func (d *resolvedHopDialer) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	if destination == d.endpoint {
		return N.DialSerial(ctx, d.Dialer, network, destination, d.addresses)
	}
	return d.Dialer.DialContext(ctx, network, destination)
}

func init() {
	newChainClient = newChainOutbound
}

// newChainOutbound builds the client a relay uses for a next hop a caller
// named: the same outbound a configured relay would use, given only what a hop
// URL can say, with the rest of the chain as its own chain header.
func newChainOutbound(ctx context.Context, logger log.ContextLogger, hop ChainHop, rest string, route chainRoute, rootCertificates string) (chainClient, error) {
	options := chainOutboundOptions(hop, rest, route, rootCertificates)
	created, err := newOutbound(ctx, logger, "chain:"+hop.Address().String(), options, route.resolved)
	if err != nil {
		return chainClient{}, err
	}
	naiveOutbound := created.(*Outbound)
	if err = naiveOutbound.client.Start(); err != nil {
		_ = naiveOutbound.client.Close()
		return chainClient{}, err
	}
	return chainClient{outbound: naiveOutbound, close: naiveOutbound.client.Close}, nil
}

// Route overrides change the socket endpoint. The certificate must still
// authenticate the hop named in the chain header.
func chainOutboundOptions(hop ChainHop, rest string, route chainRoute, rootCertificates string) option.NaiveOutboundOptions {
	options := option.NaiveOutboundOptions{
		DialerOptions: option.DialerOptions{Detour: route.detour},
		ServerOptions: option.ServerOptions{Server: route.address.AddrString(), ServerPort: route.address.Port},
		Username:      hop.Username,
		Password:      hop.Password,
		QUIC:          hop.QUIC,
		OutboundTLSOptionsContainer: option.OutboundTLSOptionsContainer{
			TLS: &option.OutboundTLSOptions{Enabled: true, ServerName: hop.Host},
		},
	}
	if rootCertificates != "" {
		options.TLS.Certificate = badoption.Listable[string]{rootCertificates}
	}
	if rest != "" {
		options.ExtraHeaders = badoption.HTTPHeader{headerChain: badoption.Listable[string]{rest}}
	}
	return options
}

func (h *Outbound) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	if stage != adapter.StartStateStart {
		return nil
	}
	err := h.client.Start()
	if err != nil {
		return err
	}
	scope.Add(h.client.Close)
	h.logger.Info("NaiveProxy started, version: ", h.client.Engine().Version())
	return nil
}

func (h *Outbound) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	switch N.NetworkName(network) {
	case N.NetworkTCP:
		if IsProbeContext(ctx) || IsProbe(destination) {
			h.logger.DebugContext(ctx, "outbound connection to ", destination)
		} else {
			h.logger.InfoContext(ctx, "outbound connection to ", destination)
		}
		conn, err := h.dialStream(ctx, destination)
		if err != nil {
			return nil, err
		}
		logMeasurement(h.ctx, h.logger, conn, destination)
		return conn, nil
	case N.NetworkUDP:
		if h.uotClient == nil {
			return nil, E.New("UDP is not supported unless UDP over TCP is enabled")
		}
		h.logger.InfoContext(ctx, "outbound UoT packet connection to ", destination)
		return h.uotClient.DialContext(ctx, network, destination)
	default:
		return nil, E.Extend(N.ErrUnknownNetwork, network)
	}
}

func (h *Outbound) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	if h.uotClient == nil {
		return nil, E.New("UDP is not supported unless UDP over TCP is enabled")
	}
	return h.uotClient.ListenPacket(ctx, destination)
}

func (h *Outbound) MultiplexEnabled() bool {
	return true
}

func (h *Outbound) InterfaceUpdated(ctx context.Context) {
	h.client.CloseAllConnections()
}

func (h *Outbound) SetKeepIdleConnections(keep bool) {
	h.streamAccess.Lock()
	h.closeIdle = !keep
	h.streamAccess.Unlock()
	if !keep {
		h.CloseIdleConnections()
	}
}

func (h *Outbound) CloseIdleConnections() {
	h.streamAccess.Lock()
	defer h.streamAccess.Unlock()
	if h.streams == 0 {
		h.client.CloseAllConnections()
	}
}

func (h *Outbound) dialStream(ctx context.Context, destination M.Socksaddr) (net.Conn, error) {
	h.streamAccess.Lock()
	h.streams++
	h.streamAccess.Unlock()
	keepSession := adapter.KeepSessionFromContext(ctx)
	conn, err := dialEarly(ctx, h.client, destination)
	if err != nil {
		h.releaseStream(keepSession)
		return nil, err
	}
	// The stream is released when the connection closes, so idle connections
	// are only closed once no stream of this outbound is left.
	conn.(*dialConn).onClose = func() { h.releaseStream(keepSession) }
	return conn, nil
}

func (h *Outbound) releaseStream(keepSession bool) {
	h.streamAccess.Lock()
	defer h.streamAccess.Unlock()
	h.streams--
	if h.closeIdle && !keepSession && h.streams == 0 {
		h.client.CloseAllConnections()
	}
}

func (h *Outbound) Client() *cronet.NaiveClient {
	return h.client
}

type naiveDialer Outbound

func (d *naiveDialer) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	return (*Outbound)(d).dialStream(ctx, destination)
}

func (d *naiveDialer) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	return nil, os.ErrInvalid
}

// dialEarly opens a tunnel and hands back a connection that can report the
// smart-extension measurements. A failure here means this client never got an
// answer out of the proxy at all, which is a problem with the hop rather than
// with the destination — the distinction decides whether a client drops one
// destination or the whole node.
func dialEarly(ctx context.Context, client *cronet.NaiveClient, destination M.Socksaddr) (net.Conn, error) {
	conn, err := client.DialEarly(ctx, destination)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrNextHopUnreachable, err)
	}
	return &dialConn{NaiveConn: conn}, nil
}

// logMeasurement reports the path split for one connection once the proxy has
// answered. It runs detached because the answer arrives after DialEarly returns
// — waiting for it inline would hold back the payload the caller is about to
// write.
func logMeasurement(ctx context.Context, logger logger.ContextLogger, conn net.Conn, destination M.Socksaddr) {
	measured, isMeasured := conn.(MeasuredConn)
	if !isMeasured {
		return
	}
	go func() {
		measurement, err := measured.Measure(ctx)
		if err != nil {
			if errors.Is(err, ErrClosedLocally) || errors.Is(err, context.Canceled) {
				// Nobody is waiting for this reading any more, by the two routes
				// that produce that: the tunnel was closed from this side, or
				// the caller stopped waiting. Neither says anything about the
				// path, and this line reaches an operator alongside real
				// failures — where it has already been read as one. A heartbeat
				// closing its own probe leaves this goroutine holding
				// ErrClosedLocally, so during an outage the trail filled with
				// "closed by this end" beside the verdict that was reached on a
				// deadline, and an audit concluded the verdict had been
				// swallowed. Same line the ranking draws: see
				// naive.ErrClosedLocally.
				return
			}
			logger.DebugContext(ctx, "measure connection to ", destination, ": ", err)
			return
		}
		// The three legs, not just the two that used to be here. Working out
		// where a relay's time went meant subtracting span and remote from the
		// round trip by hand, which is how an interior that had grown to three
		// seconds went unnoticed while the line said local=132ms.
		chain, hasChain := measurement.ChainSpan()
		logger.DebugContext(ctx, "measured ", destination,
			" setup_us=", measurement.Setup.Microseconds(),
			" rtt_us=", measurement.RoundTrip.Microseconds(),
			" span_us=", measurement.ServerSpan.Microseconds(),
			" remote_us=", measurement.RemoteDial.Microseconds(),
			" near_us=", measurement.NearHop().Microseconds(),
			" chain_us=", chain.Microseconds(),
			" has_chain=", hasChain,
			" has_remote=", measurement.HasRemote)
	}()
}

// dialConn exposes the smart-extension accessors on top of a naive connection:
// the innermost dial duration the proxy reported, and the locally measured
// setup/round-trip split. Together they let a caller separate the client-to-proxy
// leg from the proxy-to-destination leg, which is the whole point of the
// extension.
type dialConn struct {
	cronet.NaiveConn
	closeOnce sync.Once
	onClose   func()
}

func (c *dialConn) Close() error {
	err := c.NaiveConn.Close()
	if c.onClose != nil {
		c.closeOnce.Do(c.onClose)
	}
	return err
}

// The half-close comes from cronet-go, promoted through the embedded interface.
// A cronet-go without it still compiles and the copy loop quietly closes
// instead, so the build is made to fail here rather than ship that.
var _ N.WriteCloser = (*dialConn)(nil)

// localClose re-labels the transport's "this end closed it" as this package's,
// so that the code which has to recognise it can do so without importing the
// transport — which is behind a build tag that code is not. Everything else is
// passed through untouched, including the classification the callers below then
// put on it: a local close still has to reach a relay as a hop-level failure,
// because an error that arrives unclassified is answered with the status that
// downstream reads as a licence to replay the payload.
//
// A stream the proxy refused unprocessed is labelled here too, for the same
// reason and so that WaitReady carries it: the three methods share this, and
// only two of them classify.
//
// So are ERR_ABORTED and ERR_NETWORK_CHANGED, which only this end produces:
// the first is what CloseAllConnections fails every open stream with, the
// second what Chromium's own network monitor does on a switch. Both are a local
// close by another route, and on a network change they arrive together with
// the probes meant to measure it: ResetNetwork calls the outbounds in
// configuration order, so a smart group listed before its members has its
// probes in flight when each member drops its sessions, and a healthy member
// was condemned for a whole heartbeat on its own cleanup. cronet-go now
// matches both to net.ErrClosed, but that only quiets the copy loop: what smart
// checks is ErrClosedLocally, and it learns of these only from this label. Not
// to be confused with ERR_CONNECTION_ABORTED, which is the network's doing and
// stays a reading.
func localClose(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, cronet.ErrClosedLocally) {
		return ErrClosedLocally
	}
	if errors.Is(err, cronet.NetErrorAborted) || errors.Is(err, cronet.NetErrorNetworkChanged) {
		// Wrapped rather than replaced, so the trail still says which.
		return fmt.Errorf("%w: %w", ErrClosedLocally, err)
	}
	if errors.Is(err, cronet.NetErrorHTTP2ServerRefusedStream) {
		return fmt.Errorf("%w: %w", ErrStreamRefused, err)
	}
	return err
}

// ConnectAnswered checks for a published CONNECT response without waiting.
func (c *dialConn) ConnectAnswered() bool {
	_, ok := c.ResponseHeader(":status")
	return ok
}

func (c *dialConn) Measure(ctx context.Context) (ConnMeasurement, error) {
	err := localClose(c.HandshakeContext(ctx))
	if err != nil {
		return ConnMeasurement{}, classifyHandshakeError(err)
	}
	var measurement ConnMeasurement
	if timing, hasTiming := c.Timing(); hasTiming {
		measurement.Setup = timing.Setup
		measurement.RoundTrip = timing.RoundTrip
	}
	value, _ := c.ResponseHeader(ConnectAckHeader)
	ack, hasAck := ParseConnectAck(value)
	if !hasAck {
		// A plain naiveproxy server, or one built before the extension. It
		// tunnels fine, but nothing here can be split into legs, and the caller
		// must not read the absence as a measurement.
		return measurement, nil
	}
	measurement.ServerSpan = ack.Total
	measurement.HasSpan = true
	// What reaching the destination cost, the connect and the lookup together.
	// Why they are summed rather than one subtracted, and the one comparison
	// where overstating it still pays, are on ConnectAck.DestinationLeg.
	measurement.RemoteDial, measurement.HasRemote = ack.DestinationLeg()
	if measurement.HasRemote {
		measurement.Resolve, measurement.HasResolve = ack.Resolve, ack.HasResolve
	}
	return measurement.Validated(), nil
}

func (c *dialConn) RemoteAck(ctx context.Context) (ConnectAck, bool, error) {
	if err := localClose(c.HandshakeContext(ctx)); err != nil {
		return ConnectAck{}, false, classifyHandshakeError(err)
	}
	value, _ := c.ResponseHeader(ConnectAckHeader)
	ack, hasAck := ParseConnectAck(value)
	return ack, hasAck, nil
}

// classifyHandshakeError decides whom to blame for a refused CONNECT. Only a
// StatusBadGateway from the next hop means the destination itself was
// unreachable; anything else — including no answer at all — means the hop is
// the part that is broken.
func classifyHandshakeError(err error) error {
	if errors.Is(err, ErrStreamRefused) {
		return fmt.Errorf("%w: %w", ErrNextHopUnreachable, err)
	}
	var handshakeError *cronet.HandshakeError
	if !errors.As(err, &handshakeError) {
		// No status came back at all: a deadline, a dropped route, a session
		// that died. Carries no ErrProxyAnswered, which is what lets a probe
		// tell this from the proxy refusing something — see the sentinel.
		return fmt.Errorf("%w: %w", ErrNextHopUnreachable, err)
	}
	switch handshakeError.StatusCode {
	case http.StatusBadGateway:
		return fmt.Errorf("%w: %w: %w", ErrDestinationUnreachable, ErrProxyAnswered, err)
	case http.StatusMethodNotAllowed, http.StatusProxyAuthRequired:
		// What a server answers a CONNECT whose credentials it does not
		// accept: this one falls back to a web server's 405, others ask for
		// authentication. Without saying so, a mistyped password reads as the
		// proxy being unreachable.
		return fmt.Errorf("%w: %w: the proxy rejected the request: check username and password: %w", ErrNextHopUnreachable, ErrProxyAnswered, err)
	}
	return fmt.Errorf("%w: %w: %w", ErrNextHopUnreachable, ErrProxyAnswered, err)
}

func (c *dialConn) WaitReady(ctx context.Context) error {
	return localClose(c.NaiveConn.WaitReady(ctx))
}

// No read waiter: a download through this connection waits in Read on the
// copy's full buffer. Chromium holds a stream's data until the posted read is
// full or a millisecond passes with nothing more, so on a paced download a
// smaller buffer means more, smaller reads. Waiting on 16 KiB, a relay chain's
// middle hop spent 7% to 33% more CPU per GB at 20 to 200 Mbps (round 28).
func (c *dialConn) Upstream() any           { return c.NaiveConn }
func (c *dialConn) ReaderReplaceable() bool { return true }
func (c *dialConn) WriterReplaceable() bool { return true }
