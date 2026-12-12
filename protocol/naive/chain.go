package naive

import (
	"context"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/log"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
)

// headerChain names the hops behind the proxy a CONNECT is sent to, nearest
// first, as comma-separated hop URLs. The proxy dials the first one as a naive
// client and passes the rest on, so every link carries one TLS layer of its own
// and nothing is wrapped twice. The last proxy, which receives no header, dials
// the destination.
//
// The credentials of every later hop travel with the request: each proxy on
// the way reads them in the clear. That is the price of not nesting the
// encryption, and the reason a proxy only forwards to hosts its own
// configuration allows.
const headerChain = "-chain"

// ChainHop is one proxy of a chain: https:// for HTTP/2, quic:// for HTTP/3.
// Its certificate is checked against the system roots, or, when the proxy
// dialing it was configured with roots of its own, against those instead;
// there are no pins.
type ChainHop struct {
	QUIC     bool
	Host     string
	Port     uint16
	Username string
	Password string
}

// ParseChainHop reads one hop URL.
func ParseChainHop(value string) (ChainHop, error) {
	parsed, err := url.Parse(strings.TrimSpace(value))
	if err != nil {
		// Not wrapped: url.Parse quotes the whole value, credentials and all,
		// and a relay logs why it refused a chain.
		return ChainHop{}, E.New("chain hop: not a URL")
	}
	var hop ChainHop
	switch parsed.Scheme {
	case "https":
	case "quic":
		hop.QUIC = true
	default:
		return ChainHop{}, E.New("chain hop: unsupported scheme ", strconv.Quote(parsed.Scheme), ", use https:// or quic://")
	}
	if parsed.Opaque != "" || (parsed.Path != "" && parsed.Path != "/") || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" {
		return ChainHop{}, E.New("chain hop: only scheme, credentials, host and port are allowed")
	}
	hop.Host = parsed.Hostname()
	if hop.Host == "" {
		return ChainHop{}, E.New("chain hop: missing host")
	}
	hop.Port = 443
	if port := parsed.Port(); port != "" {
		number, err := strconv.ParseUint(port, 10, 16)
		if err != nil || number == 0 {
			return ChainHop{}, E.New("chain hop: invalid port ", strconv.Quote(port))
		}
		hop.Port = uint16(number)
	}
	if parsed.User != nil {
		hop.Username = parsed.User.Username()
		hop.Password, _ = parsed.User.Password()
	}
	return hop, nil
}

// String is the hop's canonical URL. The credentials are escaped byte by byte
// outside the unreserved set, so the result never holds a raw comma, and the
// list it is joined into splits unambiguously.
func (h ChainHop) String() string {
	var builder strings.Builder
	if h.QUIC {
		builder.WriteString("quic://")
	} else {
		builder.WriteString("https://")
	}
	if h.Username != "" || h.Password != "" {
		builder.WriteString(escapeCredential(h.Username))
		builder.WriteByte(':')
		builder.WriteString(escapeCredential(h.Password))
		builder.WriteByte('@')
	}
	builder.WriteString(net.JoinHostPort(h.Host, strconv.Itoa(int(h.Port))))
	return builder.String()
}

// Address is where the hop listens.
func (h ChainHop) Address() M.Socksaddr {
	return M.ParseSocksaddrHostPort(h.Host, h.Port)
}

func escapeCredential(value string) string {
	const hex = "0123456789ABCDEF"
	var builder strings.Builder
	for i := 0; i < len(value); i++ {
		c := value[i]
		if 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9' || c == '-' || c == '.' || c == '_' || c == '~' {
			builder.WriteByte(c)
			continue
		}
		builder.WriteByte('%')
		builder.WriteByte(hex[c>>4])
		builder.WriteByte(hex[c&15])
	}
	return builder.String()
}

// ParseChain reads a header value or a configured list joined by commas.
func ParseChain(value string) ([]ChainHop, error) {
	if strings.TrimSpace(value) == "" {
		return nil, E.New("empty chain")
	}
	fields := strings.Split(value, ",")
	hops := make([]ChainHop, 0, len(fields))
	for _, field := range fields {
		hop, err := ParseChainHop(field)
		if err != nil {
			return nil, err
		}
		hops = append(hops, hop)
	}
	return hops, nil
}

// FormatChain is the header value for hops, empty for none.
func FormatChain(hops []ChainHop) string {
	values := make([]string, len(hops))
	for i, hop := range hops {
		values[i] = hop.String()
	}
	return strings.Join(values, ",")
}

// chainHostAllowed matches a hop's host against a proxy's allowlist: an entry
// is a host, or a suffix with a leading dot, which matches any name under it
// but not the name itself. An empty list allows every host — the default, and
// no wider than what an authenticated user could already reach through a
// plain CONNECT.
func chainHostAllowed(allowed []string, host string) bool {
	if len(allowed) == 0 {
		return true
	}
	host = strings.ToLower(strings.TrimSuffix(host, "."))
	for _, entry := range allowed {
		entry = strings.ToLower(strings.TrimSuffix(entry, "."))
		if strings.HasPrefix(entry, ".") {
			if len(host) > len(entry) && strings.HasSuffix(host, entry) {
				return true
			}
			continue
		}
		if host == entry {
			return true
		}
	}
	return false
}

// chainClient is a naive client to one next hop, kept by a chainPool.
// outbound is handed to the connection manager as the dialer itself — not a
// wrapper — so the manager marks the dial as a relay and the connection it
// returns still reports the next hop's answer.
type chainClient struct {
	outbound adapter.Outbound
	close    func() error
}

// chainClientFactory builds a started client for hop that passes rest on as
// its own chain header, dialing through the outbound tagged detour when it is
// not empty. Set by the naive outbound, which is behind a build tag this file
// is not; without it a proxy cannot be configured to forward chains.
type chainClientFactory func(ctx context.Context, logger log.ContextLogger, hop ChainHop, rest string, route chainRoute, rootCertificates string) (chainClient, error)

// chainHopRoute returns the effective address and detour for a permitted hop.
type chainHopRoute func(hop ChainHop) (chainRoute, error)

type chainRoute struct {
	resolved []netip.Addr
	address  M.Socksaddr
	detour   string
}

var newChainClient chainClientFactory

// ChainPoolOptions configures the next-hop clients a naive inbound keeps.
type ChainPoolOptions struct {
	AllowedHosts     []string
	MaxHops          int
	MaxClients       int
	IdleTimeout      time.Duration
	RootCertificates string
}

const (
	defaultChainMaxHops     = 4
	defaultChainMaxClients  = 16
	defaultChainIdleTimeout = 5 * time.Minute
)

// chainPool keeps one client per hop, remaining chain, dial address and detour. Each client is
// a full naive outbound with its own adaptive connection pools, so the
// connections to a next hop are pooled and grown the same way a configured
// one's are. The rest of the chain is part of the key because a client sends
// one fixed header: two chains through the same next hop get two clients.
//
// Every client is an engine with threads of its own, which is why there is a
// cap, and why one idle for idleTimeout is closed.
type chainPool struct {
	ctx     context.Context
	logger  log.ContextLogger
	options ChainPoolOptions
	factory chainClientFactory

	access  sync.Mutex
	entries map[string]*chainEntry
	closed  bool
	stop    chan struct{}
	once    sync.Once
	// sweeping starts the idle sweep with the first lease, so an inbound that
	// never carries a chain — which, enabled by default, is most of them —
	// runs nothing for it.
	sweeping sync.Once
}

type chainEntry struct {
	ready    chan struct{}
	client   chainClient
	err      error
	refs     int
	lastUsed time.Time
}

// chainLease is one connection's hold on a pooled client.
type chainLease struct {
	pool    *chainPool
	key     string
	entry   *chainEntry
	hop     ChainHop
	release sync.Once
}

func newChainPool(ctx context.Context, logger log.ContextLogger, options ChainPoolOptions, factory chainClientFactory) *chainPool {
	if options.MaxHops <= 0 {
		options.MaxHops = defaultChainMaxHops
	}
	if options.MaxClients <= 0 {
		options.MaxClients = defaultChainMaxClients
	}
	if options.IdleTimeout <= 0 {
		options.IdleTimeout = defaultChainIdleTimeout
	}
	pool := &chainPool{
		ctx:     ctx,
		logger:  logger,
		options: options,
		factory: factory,
		entries: make(map[string]*chainEntry),
		stop:    make(chan struct{}),
	}
	return pool
}

func (p *chainPool) sweepLoop() {
	interval := p.options.IdleTimeout / 2
	if interval < 10*time.Millisecond {
		interval = 10 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			p.sweep(time.Now())
		case <-p.stop:
			return
		}
	}
}

// sweep closes the clients nobody has used for the idle timeout.
func (p *chainPool) sweep(now time.Time) {
	var expired []chainClient
	p.access.Lock()
	for key, entry := range p.entries {
		if entry.refs == 0 && entry.err == nil && isClosed(entry.ready) && now.Sub(entry.lastUsed) >= p.options.IdleTimeout {
			delete(p.entries, key)
			expired = append(expired, entry.client)
		}
	}
	p.access.Unlock()
	for _, client := range expired {
		_ = client.close()
	}
}

func isClosed(ch chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// lease parses a received chain header, checks it against this proxy's limits
// and its routing, and returns a hold on the client to its first hop.
func (p *chainPool) lease(header string, route chainHopRoute) (*chainLease, error) {
	hops, err := ParseChain(header)
	if err != nil {
		return nil, err
	}
	if len(hops) > p.options.MaxHops {
		return nil, E.New("chain of ", len(hops), " hops exceeds max_hops ", p.options.MaxHops)
	}
	hop := hops[0]
	if !chainHostAllowed(p.options.AllowedHosts, hop.Host) {
		return nil, E.New("chain hop ", hop.Host, " is not in allowed_hosts")
	}
	next := chainRoute{address: hop.Address()}
	if route != nil {
		next, err = route(hop)
		if err != nil {
			return nil, E.Cause(err, "route chain hop ", hop.Address())
		}
		if !next.address.IsValid() {
			next.address = hop.Address()
		}
	}
	rest := FormatChain(hops[1:])
	key := hop.String() + "\n" + rest + "\n" + next.address.String() + "\n" + next.detour
	for _, ip := range next.resolved {
		key += "\n" + ip.String()
	}

	p.access.Lock()
	if p.closed {
		p.access.Unlock()
		return nil, E.New("chain pool closed")
	}
	p.sweeping.Do(func() { go p.sweepLoop() })
	entry, loaded := p.entries[key]
	var evicted []chainClient
	if !loaded {
		if len(p.entries) >= p.options.MaxClients {
			evicted = p.evictOldestIdleLocked()
			if len(evicted) == 0 {
				p.access.Unlock()
				return nil, E.New("chain pool full: ", p.options.MaxClients, " next-hop clients in use")
			}
		}
		entry = &chainEntry{ready: make(chan struct{})}
		p.entries[key] = entry
	}
	entry.refs++
	p.access.Unlock()
	for _, client := range evicted {
		_ = client.close()
	}

	if !loaded {
		client, buildErr := p.factory(p.ctx, p.logger, hop, rest, next, p.options.RootCertificates)
		// Published under the lock, with the closed check beside it: a Close
		// in between would otherwise drop an entry that was not ready yet and
		// leave the client this build just started to nobody.
		p.access.Lock()
		entry.client, entry.err = client, buildErr
		if buildErr != nil && p.entries[key] == entry {
			delete(p.entries, key)
		}
		closedMeanwhile := p.closed && buildErr == nil
		if closedMeanwhile {
			entry.err = net.ErrClosed
		}
		close(entry.ready)
		p.access.Unlock()
		if closedMeanwhile {
			_ = client.close()
		}
	} else {
		<-entry.ready
	}
	if entry.err != nil {
		p.access.Lock()
		entry.refs--
		p.access.Unlock()
		return nil, E.Cause(entry.err, "create client to chain hop ", hop.Address())
	}
	return &chainLease{pool: p, key: key, entry: entry, hop: hop}, nil
}

func (p *chainPool) evictOldestIdleLocked() []chainClient {
	var (
		oldestKey   string
		oldestEntry *chainEntry
	)
	for key, entry := range p.entries {
		if entry.refs != 0 || !isClosed(entry.ready) || entry.err != nil {
			continue
		}
		if oldestEntry == nil || entry.lastUsed.Before(oldestEntry.lastUsed) {
			oldestKey, oldestEntry = key, entry
		}
	}
	if oldestEntry == nil {
		return nil
	}
	delete(p.entries, oldestKey)
	return []chainClient{oldestEntry.client}
}

// Release gives the hold back; the client stays pooled until it idles out.
func (l *chainLease) Release() {
	if l == nil {
		return
	}
	l.release.Do(func() {
		l.pool.access.Lock()
		l.entry.refs--
		l.entry.lastUsed = time.Now()
		l.pool.access.Unlock()
	})
}

// Outbound is the pooled client's outbound, to be used as the dialer as is.
func (l *chainLease) Outbound() adapter.Outbound {
	return l.entry.client.outbound
}

// connectionPools reports, for each pooled client that keeps adaptive
// connection pools, how many it has. Only tests read it.
func (p *chainPool) connectionPools() []int {
	p.access.Lock()
	defer p.access.Unlock()
	var pools []int
	for _, entry := range p.entries {
		if !isClosed(entry.ready) || entry.err != nil {
			continue
		}
		if counter, ok := entry.client.outbound.(interface{ Pools() int }); ok {
			pools = append(pools, counter.Pools())
		}
	}
	return pools
}

// len reports how many clients are pooled. Only tests read it.
func (p *chainPool) len() int {
	p.access.Lock()
	defer p.access.Unlock()
	return len(p.entries)
}

func (p *chainPool) Close() error {
	var clients []chainClient
	p.access.Lock()
	if !p.closed {
		p.closed = true
		for key, entry := range p.entries {
			if isClosed(entry.ready) && entry.err == nil {
				clients = append(clients, entry.client)
			}
			delete(p.entries, key)
		}
	}
	p.access.Unlock()
	p.once.Do(func() { close(p.stop) })
	for _, client := range clients {
		_ = client.close()
	}
	return nil
}
