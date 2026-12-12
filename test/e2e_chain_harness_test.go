//go:build with_naive_outbound

package main

import (
	"bufio"
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	box "github.com/sagernet/sing-box"
	snell "github.com/sagernet/sing-snell"
	"github.com/sagernet/sing-snell/snellv4"
	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

// The end-to-end measuring harness: snell client -> core (snell v5 inbound,
// smart over naive members) -> exits (naive inbound, direct) -> destination,
// with an impairment proxy (e2eLink) on every hop. The scenarios in
// e2e_chain_test.go are experiments: they print E2E-METRIC lines.

// ---------------------------------------------------------------- links

const (
	e2eUp   = 0 // client -> server
	e2eDown = 1 // server -> client
)

var e2eBoth = []int{e2eUp, e2eDown}

type e2eStallMode int

const (
	e2eStallOff      e2eStallMode = iota
	e2eStallAll                   // every connection, open now or opened later
	e2eStallNew                   // only connections accepted after the call
	e2eStallExisting              // only connections open at the call
)

// e2eLink is a TCP proxy with adjustable impairments per direction: one-way
// delay, a rate limit shared by all its connections, stalls that hold bytes
// (never drop them) with the connections kept open, refusal of new
// connections (ECONNREFUSED) or a blackhole for them (the dial hangs), and
// splitting of the first client writes of each connection.
type e2eLink struct {
	Name   string
	target string
	port   uint16

	mu       sync.Mutex
	cond     *sync.Cond
	listener net.Listener
	holder   int // fd keeping the port bound, not listening: SYNs dropped
	mode     e2eLinkMode
	closed   bool
	delay    [2]time.Duration
	rate     [2]int64
	queue    [2]int
	stall    [2]e2eStallMode
	stallAt  [2]uint64
	splitN   int
	splitK   int
	splitGap time.Duration
	seq      uint64
	conns    map[*e2eLinkConn]struct{}
	pacer    [2]time.Time

	Accepted atomic.Int64
	Bytes    [2]atomic.Int64
}

type e2eLinkConn struct {
	seq      uint64
	client   net.Conn
	server   net.Conn
	upWrites int
	done     atomic.Int32
	dead     atomic.Bool
}

func startE2ELink(t *testing.T, name, target string) *e2eLink {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	link := &e2eLink{
		Name:     name,
		target:   target,
		port:     uint16(listener.Addr().(*net.TCPAddr).Port),
		listener: listener,
		holder:   -1,
		conns:    map[*e2eLinkConn]struct{}{},
	}
	link.cond = sync.NewCond(&link.mu)
	go link.accept(listener)
	t.Cleanup(link.Close)
	return link
}

func (l *e2eLink) Port() uint16 { return l.port }
func (l *e2eLink) Addr() string { return fmt.Sprint("127.0.0.1:", l.port) }

func (l *e2eLink) accept(listener net.Listener) {
	for {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		l.Accepted.Add(1)
		go l.serve(conn)
	}
}

func (l *e2eLink) serve(client net.Conn) {
	server, err := net.DialTimeout("tcp", l.target, 5*time.Second)
	if err != nil {
		client.Close()
		return
	}
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		client.Close()
		server.Close()
		return
	}
	l.seq++
	conn := &e2eLinkConn{seq: l.seq, client: client, server: server}
	l.conns[conn] = struct{}{}
	l.mu.Unlock()
	go l.pipe(conn, e2eUp, client, server)
	go l.pipe(conn, e2eDown, server, client)
}

func (l *e2eLink) finish(conn *e2eLinkConn, failed bool) {
	if failed || conn.done.Add(1) == 2 {
		conn.dead.Store(true)
		conn.client.Close()
		conn.server.Close()
		l.mu.Lock()
		delete(l.conns, conn)
		l.cond.Broadcast()
		l.mu.Unlock()
	}
}

type e2eChunk struct {
	b   *[]byte
	n   int
	at  time.Time
	eof bool
}

type e2eQueue struct {
	mu     sync.Mutex
	cond   *sync.Cond
	chunks []e2eChunk
	bytes  int
	dead   bool
}

var e2eBuffers = sync.Pool{New: func() any { b := make([]byte, 64<<10); return &b }}

func (l *e2eLink) queueCap(dir int) (int, int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.queue[dir] > 0 {
		return l.queue[dir], 16 << 10
	}
	if l.rate[dir] > 0 {
		return 64 << 10, 8 << 10
	}
	return 4 << 20, 64 << 10
}

func (l *e2eLink) pipe(conn *e2eLinkConn, dir int, src, dst net.Conn) {
	q := &e2eQueue{}
	q.cond = sync.NewCond(&q.mu)
	// reader
	go func() {
		for {
			capacity, readSize := l.queueCap(dir)
			q.mu.Lock()
			for q.bytes >= capacity && !q.dead {
				q.cond.Wait()
			}
			dead := q.dead
			q.mu.Unlock()
			if dead {
				return
			}
			b := e2eBuffers.Get().(*[]byte)
			n, err := src.Read((*b)[:readSize])
			l.mu.Lock()
			at := time.Now().Add(l.delay[dir])
			l.mu.Unlock()
			q.mu.Lock()
			if n > 0 {
				q.chunks = append(q.chunks, e2eChunk{b: b, n: n, at: at})
				q.bytes += n
			} else {
				e2eBuffers.Put(b)
			}
			if err != nil {
				q.chunks = append(q.chunks, e2eChunk{eof: true, at: at})
			}
			q.cond.Broadcast()
			q.mu.Unlock()
			if err != nil {
				return
			}
		}
	}()
	// writer
	fail := func() {
		q.mu.Lock()
		q.dead = true
		q.cond.Broadcast()
		q.mu.Unlock()
		l.finish(conn, true)
	}
	for {
		q.mu.Lock()
		for len(q.chunks) == 0 && !q.dead {
			q.cond.Wait()
		}
		if q.dead {
			q.mu.Unlock()
			return
		}
		chunk := q.chunks[0]
		q.chunks = q.chunks[1:]
		q.mu.Unlock()
		if wait := time.Until(chunk.at); wait > 0 {
			time.Sleep(wait)
		}
		if !l.waitStall(conn, dir) {
			fail()
			return
		}
		if chunk.eof {
			if tcp, ok := dst.(*net.TCPConn); ok {
				_ = tcp.CloseWrite()
			}
			l.finish(conn, false)
			return
		}
		err := l.write(conn, dir, dst, (*chunk.b)[:chunk.n])
		e2eBuffers.Put(chunk.b)
		q.mu.Lock()
		q.bytes -= chunk.n
		q.cond.Broadcast()
		q.mu.Unlock()
		if err != nil {
			fail()
			return
		}
	}
}

func (l *e2eLink) write(conn *e2eLinkConn, dir int, dst net.Conn, p []byte) error {
	l.mu.Lock()
	split := dir == e2eUp && conn.upWrites < l.splitN && l.splitK > 0
	splitK, splitGap := l.splitK, l.splitGap
	if dir == e2eUp {
		conn.upWrites++
	}
	rated := l.rate[dir] > 0
	l.mu.Unlock()
	piece := len(p)
	switch {
	case split:
		piece = splitK
	case rated:
		piece = 8 << 10
	}
	for len(p) > 0 {
		n := min(piece, len(p))
		l.pace(dir, n)
		written, err := dst.Write(p[:n])
		l.Bytes[dir].Add(int64(written))
		if err != nil {
			return err
		}
		p = p[n:]
		if split && len(p) > 0 && splitGap > 0 {
			time.Sleep(splitGap)
		}
	}
	return nil
}

func (l *e2eLink) pace(dir int, n int) {
	l.mu.Lock()
	rate := l.rate[dir]
	if rate <= 0 {
		l.mu.Unlock()
		return
	}
	now := time.Now()
	if l.pacer[dir].Before(now) {
		l.pacer[dir] = now
	}
	wait := l.pacer[dir].Sub(now)
	l.pacer[dir] = l.pacer[dir].Add(time.Duration(int64(n) * int64(time.Second) / rate))
	l.mu.Unlock()
	if wait > 0 {
		time.Sleep(wait)
	}
}

func (l *e2eLink) stalledLocked(conn *e2eLinkConn, dir int) bool {
	switch l.stall[dir] {
	case e2eStallAll:
		return true
	case e2eStallNew:
		return conn.seq > l.stallAt[dir]
	case e2eStallExisting:
		return conn.seq <= l.stallAt[dir]
	}
	return false
}

// waitStall blocks while the direction is stalled for conn; false when the
// link or the connection was closed meanwhile.
func (l *e2eLink) waitStall(conn *e2eLinkConn, dir int) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for l.stalledLocked(conn, dir) && !l.closed && !conn.dead.Load() {
		l.cond.Wait()
	}
	return !l.closed && !conn.dead.Load()
}

func (l *e2eLink) SetDelay(dir int, d time.Duration) {
	l.mu.Lock()
	l.delay[dir] = d
	l.mu.Unlock()
}

// SetOneWay sets the same delay in both directions.
func (l *e2eLink) SetOneWay(d time.Duration) {
	l.SetDelay(e2eUp, d)
	l.SetDelay(e2eDown, d)
}

// SetRate limits a direction to bytesPerSecond across all connections; 0
// removes the limit.
func (l *e2eLink) SetRate(dir int, bytesPerSecond int64) {
	l.mu.Lock()
	l.rate[dir] = bytesPerSecond
	l.cond.Broadcast()
	l.mu.Unlock()
}

// SetQueue bounds the bytes held per connection and direction (0: default,
// 4MB, or 64KB when rate limited).
func (l *e2eLink) SetQueue(dir int, bytes int) {
	l.mu.Lock()
	l.queue[dir] = bytes
	l.mu.Unlock()
}

// Stall holds the given directions (both when none is named) for the
// connections mode selects; Unstall releases everything held.
func (l *e2eLink) Stall(mode e2eStallMode, dirs ...int) {
	if len(dirs) == 0 {
		dirs = e2eBoth
	}
	l.mu.Lock()
	for _, dir := range dirs {
		l.stall[dir] = mode
		l.stallAt[dir] = l.seq
	}
	l.cond.Broadcast()
	l.mu.Unlock()
}

func (l *e2eLink) Unstall() { l.Stall(e2eStallOff) }

// SetSplit splits the first n client->server chunks of every new connection
// into k-byte writes, gap apart. n = 0 turns it off.
func (l *e2eLink) SetSplit(n, k int, gap time.Duration) {
	l.mu.Lock()
	l.splitN, l.splitK, l.splitGap = n, k, gap
	l.mu.Unlock()
}

type e2eLinkMode int

const (
	e2eLinkOpen      e2eLinkMode = iota
	e2eLinkRefuse                // port closed: a new dial gets ECONNREFUSED at once
	e2eLinkBlackhole             // port bound but not listening: on macOS the SYN is dropped and the dial hangs
)

// SetMode changes how the link answers new connections; the connections it
// carries already are left alone.
func (l *e2eLink) SetMode(mode e2eLinkMode) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed || mode == l.mode {
		return nil
	}
	if l.listener != nil {
		l.listener.Close()
		l.listener = nil
	}
	if l.holder >= 0 {
		syscall.Close(l.holder)
		l.holder = -1
	}
	l.mode = mode
	switch mode {
	case e2eLinkRefuse:
		return nil
	case e2eLinkBlackhole:
		fd, err := e2eHoldPort(l.port)
		if err != nil {
			return err
		}
		l.holder = fd
		return nil
	}
	var err error
	for range 50 {
		var listener net.Listener
		listener, err = net.Listen("tcp", l.Addr())
		if err == nil {
			l.listener = listener
			go l.accept(listener)
			return nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	return err
}

// SetRefuse is SetMode(e2eLinkRefuse) or SetMode(e2eLinkOpen).
func (l *e2eLink) SetRefuse(refuse bool) error {
	if refuse {
		return l.SetMode(e2eLinkRefuse)
	}
	return l.SetMode(e2eLinkOpen)
}

// KillConnections closes every connection the link carries now.
func (l *e2eLink) KillConnections() {
	l.mu.Lock()
	conns := make([]*e2eLinkConn, 0, len(l.conns))
	for conn := range l.conns {
		conns = append(conns, conn)
	}
	l.mu.Unlock()
	for _, conn := range conns {
		l.finish(conn, true)
	}
}

// Open is how many connections the link carries now.
func (l *e2eLink) Open() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.conns)
}

func (l *e2eLink) Close() {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return
	}
	l.closed = true
	if l.listener != nil {
		l.listener.Close()
	}
	if l.holder >= 0 {
		syscall.Close(l.holder)
		l.holder = -1
	}
	l.cond.Broadcast()
	l.mu.Unlock()
	l.KillConnections()
}

// e2eHoldPort binds 127.0.0.1:port without listening. On macOS a connect to
// it is not refused: the SYN is dropped and the dial hangs until its timeout
// (verified: 3s DialTimeout ran out). Nothing else can take the port meanwhile.
func e2eHoldPort(port uint16) (int, error) {
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	if err != nil {
		return -1, err
	}
	_ = syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1)
	err = syscall.Bind(fd, &syscall.SockaddrInet4{Port: int(port), Addr: [4]byte{127, 0, 0, 1}})
	if err != nil {
		syscall.Close(fd)
		return -1, err
	}
	return fd, nil
}

// e2eClosedPort is a free loopback port nothing listens on: a connect to it
// is refused at once.
func e2eClosedPort(t *testing.T) uint16 {
	return c26Port(t)
}

// e2eBlackholePort is a loopback port where a connect hangs.
func e2eBlackholePort(t *testing.T) uint16 {
	fd, err := e2eHoldPort(0)
	require.NoError(t, err)
	t.Cleanup(func() { syscall.Close(fd) })
	address, err := syscall.Getsockname(fd)
	require.NoError(t, err)
	return uint16(address.(*syscall.SockaddrInet4).Port)
}

// ---------------------------------------------------------- destination

// e2eDest is the destination as every exit reaches it: one TLS listener per
// exit, so a connection's listener tells which exit (group) carried it.
// After the handshake the server writes one byte, '0'+exit index, then reads
// one command line: "GET n" (sends n bytes), "PUT n" (reads n bytes, answers
// "OK\n"), "ECHO" (echoes); anything else, or EOF, ends it. A ServerName
// ending in ".silent.test" gets its ClientHello read and nothing else, for
// SilentFor.
type e2eDest struct {
	cert      tls.Certificate
	Ports     []*e2eDestPort
	SilentFor time.Duration
	done      chan struct{}
}

type e2eDestPort struct {
	Index      int
	Port       uint16
	Accepts    atomic.Int64
	mu         sync.Mutex
	hellos     map[string]int
	handshakes map[string]int
	bare       int
}

func (p *e2eDestPort) Hellos(sni string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.hellos[sni]
}

func (p *e2eDestPort) Handshakes(sni string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.handshakes[sni]
}

func (p *e2eDestPort) Bare() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.bare
}

func startE2EDest(t *testing.T, certPem, keyPem string, exits int, silentFor time.Duration) *e2eDest {
	cert, err := tls.LoadX509KeyPair(certPem, keyPem)
	require.NoError(t, err)
	dest := &e2eDest{cert: cert, SilentFor: silentFor, done: make(chan struct{})}
	t.Cleanup(func() { close(dest.done) })
	for i := range exits {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { listener.Close() })
		port := &e2eDestPort{
			Index:      i,
			Port:       uint16(listener.Addr().(*net.TCPAddr).Port),
			hellos:     map[string]int{},
			handshakes: map[string]int{},
		}
		dest.Ports = append(dest.Ports, port)
		go func() {
			for {
				conn, err := listener.Accept()
				if err != nil {
					return
				}
				port.Accepts.Add(1)
				go dest.serve(port, conn)
			}
		}()
	}
	return dest
}

// Hellos returns how many ClientHellos for sni each exit's listener saw.
func (d *e2eDest) Hellos(sni string) []int {
	var counts []int
	for _, port := range d.Ports {
		counts = append(counts, port.Hellos(sni))
	}
	return counts
}

// Handshakes returns how many completed handshakes for sni each exit's
// listener saw.
func (d *e2eDest) Handshakes(sni string) []int {
	var counts []int
	for _, port := range d.Ports {
		counts = append(counts, port.Handshakes(sni))
	}
	return counts
}

// e2ePeekedConn replays what a bufio.Reader already took from the conn.
type e2ePeekedConn struct {
	net.Conn
	reader *bufio.Reader
}

func (c *e2ePeekedConn) Read(p []byte) (int, error) { return c.reader.Read(p) }

func (d *e2eDest) serve(port *e2eDestPort, conn net.Conn) {
	defer conn.Close()
	// A plain-HTTP opening ("GET ") is answered with a minimal response that
	// names the exit, then closed; everything else is TLS.
	peek := bufio.NewReader(conn)
	_ = conn.SetReadDeadline(time.Now().Add(20*time.Second + d.SilentFor))
	head, err := peek.Peek(4)
	if err != nil {
		// Closed before a full record header: counted as the TLS path
		// counts a handshake that failed before its SNI.
		port.mu.Lock()
		port.bare++
		port.mu.Unlock()
		return
	}
	if string(head) == "GET " {
		port.mu.Lock()
		port.handshakes["http"]++
		port.mu.Unlock()
		for {
			line, err := peek.ReadString('\n')
			if err != nil {
				return
			}
			if line == "\r\n" {
				break
			}
		}
		_, _ = fmt.Fprintf(conn, "HTTP/1.1 200 OK\r\nX-Exit: %d\r\nContent-Length: 0\r\nConnection: close\r\n\r\n", port.Index)
		return
	}
	conn = &e2ePeekedConn{Conn: conn, reader: peek}
	var sni string
	server := tls.Server(conn, &tls.Config{
		Certificates: []tls.Certificate{d.cert},
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			sni = hello.ServerName
			port.mu.Lock()
			port.hellos[sni]++
			port.mu.Unlock()
			if strings.HasSuffix(sni, ".silent.test") {
				select {
				case <-time.After(d.SilentFor):
				case <-d.done:
				}
				// close without an alert: silence, then a plain FIN
				conn.Close()
				return nil, errors.New("silent")
			}
			return nil, nil
		},
	})
	_ = conn.SetDeadline(time.Now().Add(20*time.Second + d.SilentFor))
	if err := server.Handshake(); err != nil {
		if sni == "" {
			port.mu.Lock()
			port.bare++
			port.mu.Unlock()
		}
		return
	}
	port.mu.Lock()
	port.handshakes[sni]++
	port.mu.Unlock()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Minute))
	if _, err := server.Write([]byte{byte('0' + port.Index)}); err != nil {
		return
	}
	reader := bufio.NewReader(server)
	line, err := reader.ReadString('\n')
	if err != nil {
		return
	}
	fields := strings.Fields(line)
	if len(fields) == 0 {
		return
	}
	var size int64
	if len(fields) > 1 {
		size, _ = strconv.ParseInt(fields[1], 10, 64)
	}
	switch fields[0] {
	case "GET":
		chunk := make([]byte, 64<<10)
		for size > 0 {
			n := min(int64(len(chunk)), size)
			if _, err := server.Write(chunk[:n]); err != nil {
				return
			}
			size -= n
		}
		_, _ = io.Copy(io.Discard, reader)
	case "PUT":
		if _, err := io.CopyN(io.Discard, reader, size); err != nil {
			return
		}
		_, _ = server.Write([]byte("OK\n"))
		_, _ = io.Copy(io.Discard, reader)
	case "ECHO":
		_, _ = io.Copy(server, reader)
	case "DRIP":
		// A source slower than any reader: nothing waits anywhere on the way.
		chunk := make([]byte, 4<<10)
		for {
			if _, err := server.Write(chunk); err != nil {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

// e2eUDPEcho answers every datagram with "e<index>|" and the payload.
type e2eUDPEcho struct {
	Index    int
	Port     uint16
	Received atomic.Int64
}

func startE2EUDPEcho(t *testing.T, index int) *e2eUDPEcho {
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	echo := &e2eUDPEcho{Index: index, Port: uint16(conn.LocalAddr().(*net.UDPAddr).Port)}
	go func() {
		b := make([]byte, 65536)
		for {
			n, addr, err := conn.ReadFrom(b)
			if err != nil {
				return
			}
			echo.Received.Add(1)
			reply := append([]byte(fmt.Sprintf("e%d|", index)), b[:n]...)
			_, _ = conn.WriteTo(reply, addr)
		}
	}()
	return echo
}

// e2eDNS is an exit's resolver. Names under .dyn.test resolve to the address
// SetDyn gives (127.0.0.1 by default; 127.0.0.2 is a blackhole on macOS
// loopback: a dial to it hangs), names under .nx.test and everything else are
// NXDOMAIN. TTL 0, and the exits run with the DNS cache off, so a change
// applies at once.
type e2eDNS struct {
	Port    uint16
	mu      sync.Mutex
	dynAddr [4]byte
	dynNX   bool
	delay   time.Duration
	slow    bool
	Queries atomic.Int64
}

// SetSlowConnect makes *.slow.test resolve to 127.0.0.2 first and 127.0.0.1
// second. 127.0.0.2 drops SYNs on macOS, so the exit's serial dial spends
// its whole connect_timeout (e2eChainConfig.SlowConnect) on the first
// address before connecting to the second: a real connect delay inside the
// exit's direct dial, which the exit measures and reports as its remote leg.
// Off, *.slow.test resolves to 127.0.0.1 alone.
func (s *e2eDNS) SetSlowConnect(slow bool) {
	s.mu.Lock()
	s.slow = slow
	s.mu.Unlock()
}

// SetDelay makes the resolver answer every query that much later.
func (s *e2eDNS) SetDelay(d time.Duration) {
	s.mu.Lock()
	s.delay = d
	s.mu.Unlock()
}

func startE2EDNS(t *testing.T) *e2eDNS {
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	server := &e2eDNS{Port: uint16(conn.LocalAddr().(*net.UDPAddr).Port), dynAddr: [4]byte{127, 0, 0, 1}}
	go func() {
		b := make([]byte, 1500)
		for {
			n, addr, err := conn.ReadFrom(b)
			if err != nil {
				return
			}
			server.Queries.Add(1)
			reply := server.answer(b[:n])
			if reply == nil {
				continue
			}
			server.mu.Lock()
			delay := server.delay
			server.mu.Unlock()
			if delay <= 0 {
				_, _ = conn.WriteTo(reply, addr)
				continue
			}
			go func() {
				time.Sleep(delay)
				_, _ = conn.WriteTo(reply, addr)
			}()
		}
	}()
	return server
}

func (s *e2eDNS) SetDyn(addr [4]byte, nx bool) {
	s.mu.Lock()
	s.dynAddr, s.dynNX = addr, nx
	s.mu.Unlock()
}

func (s *e2eDNS) answer(query []byte) []byte {
	if len(query) < 12 {
		return nil
	}
	offset := 12
	var labels []string
	for offset < len(query) {
		length := int(query[offset])
		offset++
		if length == 0 {
			break
		}
		if offset+length > len(query) {
			return nil
		}
		labels = append(labels, string(query[offset:offset+length]))
		offset += length
	}
	if offset+4 > len(query) {
		return nil
	}
	qtype := int(query[offset])<<8 | int(query[offset+1])
	questionEnd := offset + 4
	name := strings.ToLower(strings.Join(labels, "."))
	s.mu.Lock()
	addr, nx, slow := s.dynAddr, s.dynNX, s.slow
	s.mu.Unlock()
	rcode := byte(3)
	var answer []byte
	var count byte
	record := func(a [4]byte) {
		answer = append(answer, 0xc0, 0x0c, 0, 1, 0, 1, 0, 0, 0, 0, 0, 4, a[0], a[1], a[2], a[3])
		count++
	}
	switch {
	case strings.HasSuffix(name, ".dyn.test") && !nx:
		rcode = 0
		if qtype == 1 {
			record(addr)
		}
	case strings.HasSuffix(name, ".slow.test"):
		rcode = 0
		if qtype == 1 {
			if slow {
				record([4]byte{127, 0, 0, 2})
			}
			record([4]byte{127, 0, 0, 1})
		}
	}
	reply := make([]byte, 0, questionEnd+len(answer))
	reply = append(reply, query[0], query[1], 0x80|(query[2]&0x01), 0x80|rcode, 0, 1, 0, count, 0, 0, 0, 0)
	reply = append(reply, query[12:questionEnd]...)
	return append(reply, answer...)
}

// ------------------------------------------------------------------ logs

type e2eLogLine struct {
	At   time.Time
	Text string
}

// e2eLogTail follows a log file and stamps each line when it shows up.
type e2eLogTail struct {
	Path  string
	mu    sync.Mutex
	lines []e2eLogLine
}

func startE2ELogTail(t *testing.T, path string) *e2eLogTail {
	tail := &e2eLogTail{Path: path}
	done := make(chan struct{})
	finished := make(chan struct{})
	t.Cleanup(func() { close(done); <-finished })
	go func() {
		defer close(finished)
		var offset int64
		var rest []byte
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
			}
			file, err := os.Open(path)
			if err != nil {
				continue
			}
			_, _ = file.Seek(offset, io.SeekStart)
			data, _ := io.ReadAll(file)
			file.Close()
			if len(data) == 0 {
				continue
			}
			offset += int64(len(data))
			rest = append(rest, data...)
			now := time.Now()
			tail.mu.Lock()
			for {
				index := strings.IndexByte(string(rest), '\n')
				if index < 0 {
					break
				}
				tail.lines = append(tail.lines, e2eLogLine{At: now, Text: string(rest[:index])})
				rest = rest[index+1:]
			}
			tail.mu.Unlock()
		}
	}()
	return tail
}

// Grep returns the lines seen at or after since that contain any needle.
func (l *e2eLogTail) Grep(since time.Time, needles ...string) []e2eLogLine {
	l.mu.Lock()
	defer l.mu.Unlock()
	var found []e2eLogLine
	for _, line := range l.lines {
		if line.At.Before(since) {
			continue
		}
		for _, needle := range needles {
			if strings.Contains(line.Text, needle) {
				found = append(found, line)
				break
			}
		}
	}
	return found
}

// --------------------------------------------------------------- chain

type e2eChainConfig struct {
	Groups      int             // default 3
	LocalDelay  []time.Duration // one-way, core<->exit per group; default 5, 20, 45ms
	RemoteDelay []time.Duration // one-way, exit<->destination per group; default 3ms
	ClientDelay time.Duration   // one-way, client<->core
	NoLinks     bool            // no proxy on any hop (bulk measurements)
	LogLevel    string          // core log level; default debug
	MemberExtra string          // more fields for every naive member, each ending in a comma
	CacheFile   bool
	SilentFor   time.Duration // default 15s
	SmartExtra  string        // raw JSON fields appended to the smart outbound
	SlowConnect time.Duration // the exits' connect_timeout for *.slow.test; see e2eDNS.SetSlowConnect
}

type e2eChain struct {
	t   *testing.T
	Cfg e2eChainConfig

	Certs      smartCutCerts
	Dest       *e2eDest
	UDP        []*e2eUDPEcho
	DNS        []*e2eDNS
	Exits      []*box.Box
	CloseExit  []func()
	Core       *box.Box
	Local      []*e2eLink // core -> exit i
	Remote     []*e2eLink // exit i -> destination
	Probe      []*e2eLink // exit i -> where smart's probes of real addresses end
	Client     *e2eLink   // client -> core
	CorePort   uint16
	ExitPorts  []uint16
	ClosedPort uint16
	HangPort   uint16
	Log        *e2eLogTail
	Fresh      *snellv4.Client
	Reuse      *snellv4.Client
	GroupTags  []string
}

func startE2EChain(t *testing.T, cfg e2eChainConfig) *e2eChain {
	if cfg.Groups == 0 {
		cfg.Groups = 3
	}
	if cfg.LocalDelay == nil && !cfg.NoLinks {
		cfg.LocalDelay = []time.Duration{5 * time.Millisecond, 20 * time.Millisecond, 45 * time.Millisecond}
	}
	if cfg.RemoteDelay == nil && !cfg.NoLinks {
		for range cfg.Groups {
			cfg.RemoteDelay = append(cfg.RemoteDelay, 3*time.Millisecond)
		}
	}
	if cfg.LogLevel == "" {
		cfg.LogLevel = "debug"
	}
	if cfg.SilentFor == 0 {
		cfg.SilentFor = 15 * time.Second
	}
	c := &e2eChain{t: t, Cfg: cfg, Certs: newSmartCutCerts(t)}
	c.Dest = startE2EDest(t, c.Certs.cert, c.Certs.key, cfg.Groups, cfg.SilentFor)
	c.ClosedPort = e2eClosedPort(t)
	c.HangPort = e2eBlackholePort(t)
	var memberJSON, groupJSON []string
	for i := range cfg.Groups {
		tag := fmt.Sprint("g", i+1)
		c.GroupTags = append(c.GroupTags, tag)
		c.UDP = append(c.UDP, startE2EUDPEcho(t, i))
		c.DNS = append(c.DNS, startE2EDNS(t))
		remotePort := c.Dest.Ports[i].Port
		if !cfg.NoLinks {
			remote := startE2ELink(t, "remote-"+tag, fmt.Sprint("127.0.0.1:", remotePort))
			if i < len(cfg.RemoteDelay) {
				remote.SetOneWay(cfg.RemoteDelay[i])
			}
			c.Remote = append(c.Remote, remote)
			remotePort = remote.Port()
		}
		// Everything an exit is asked for outside .test (smart's confirming
		// probes of real addresses among it) ends at a local listener that
		// accepts and closes: nothing leaves the machine. It is behind a
		// link of its own, Probe, which only the scenarios about an exit
		// that answers nothing new impair.
		probes, _ := smartCutListener(t, func(conn net.Conn) { conn.Close() })
		if !cfg.NoLinks {
			probe := startE2ELink(t, "probe-"+tag, fmt.Sprint("127.0.0.1:", probes))
			c.Probe = append(c.Probe, probe)
			probes = probe.Port()
		}
		exitPort := c26Port(t)
		c.ExitPorts = append(c.ExitPorts, exitPort)
		instance, closeExit := smartCutBox(t, fmt.Sprintf(`{"log":{"level":"warn"},
			"dns":{"servers":[{"type":"udp","tag":"h","server":"127.0.0.1","server_port":%d}],"final":"h","strategy":"ipv4_only","disable_cache":true},
			"inbounds":[%s],
			"outbounds":[{"type":"direct","tag":"direct"},{"type":"direct","tag":"slowdial","connect_timeout":"%s"}],
			"route":{"default_domain_resolver":"h","rules":[
				{"domain_suffix":[".slow.test"],"network":["tcp"],"action":"route","override_port":%d,"outbound":"slowdial"},
				{"domain_suffix":[".refuse.test"],"action":"route","override_address":"127.0.0.1","override_port":%d,"outbound":"direct"},
				{"domain_suffix":[".hang.test"],"action":"route","override_address":"127.0.0.1","override_port":%d,"outbound":"direct"},
				{"domain_suffix":[".nx.test",".dyn.test"],"network":["tcp"],"action":"route","override_port":%d,"outbound":"direct"},
				{"domain_suffix":[".nx.test",".dyn.test"],"network":["udp"],"action":"route","override_port":%d,"outbound":"direct"},
				{"domain_suffix":[".test"],"network":["tcp"],"action":"route","override_address":"127.0.0.1","override_port":%d,"outbound":"direct"},
				{"domain_suffix":[".test"],"network":["udp"],"action":"route","override_address":"127.0.0.1","override_port":%d,"outbound":"direct"},
				{"ip_cidr":["127.0.0.1/32"],"action":"route","outbound":"direct"},
				{"action":"route","override_address":"127.0.0.1","override_port":%d,"outbound":"direct"}],
			"final":"direct"}}`,
			c.DNS[i].Port, c.Certs.inbound(exitPort, false), cmp.Or(cfg.SlowConnect, 5*time.Second), remotePort, c.ClosedPort, c.HangPort,
			remotePort, c.UDP[i].Port, remotePort, c.UDP[i].Port, probes))
		c.Exits = append(c.Exits, instance)
		c.CloseExit = append(c.CloseExit, closeExit)
		memberPort := exitPort
		if !cfg.NoLinks {
			local := startE2ELink(t, "local-"+tag, fmt.Sprint("127.0.0.1:", exitPort))
			if i < len(cfg.LocalDelay) {
				local.SetOneWay(cfg.LocalDelay[i])
			}
			c.Local = append(c.Local, local)
			memberPort = local.Port()
		}
		memberJSON = append(memberJSON, fmt.Sprintf(`{"type":"naive","tag":"n-%s","server":"127.0.0.1","server_port":%d,
			"username":"sekai","password":"password","udp_over_tcp":{"enabled":true},%s
			"tls":{"enabled":true,"server_name":"example.org","certificate":[%s]}}`, tag, memberPort, cfg.MemberExtra, c.Certs.caJSON))
		groupJSON = append(groupJSON, fmt.Sprintf(`{"tag":%q,"outbounds":["n-%s"]}`, tag, tag))
	}
	dir := t.TempDir()
	logPath := filepath.Join(dir, "core.log")
	experimental := ""
	if cfg.CacheFile {
		experimental = fmt.Sprintf(`,"experimental":{"cache_file":{"enabled":true,"path":%q}}`, filepath.Join(dir, "cache.db"))
	}
	c.CorePort = c26Port(t)
	c.Core, _ = smartCutBox(t, fmt.Sprintf(`{"log":{"level":%q,"output":%q,"timestamp":true},
		"inbounds":[{"type":"snell","tag":"snell-in","listen":"127.0.0.1","listen_port":%d,"version":5,"psk":%q}],
		"outbounds":[%s,{"type":"smart","tag":"smart","groups":[%s]%s}],
		"route":{"final":"smart"}%s}`,
		cfg.LogLevel, logPath, c.CorePort, snellSharedPSK, strings.Join(memberJSON, ","), strings.Join(groupJSON, ","), cfg.SmartExtra, experimental))
	c.Log = startE2ELogTail(t, logPath)
	entry := c.CorePort
	if !cfg.NoLinks {
		c.Client = startE2ELink(t, "client", fmt.Sprint("127.0.0.1:", c.CorePort))
		c.Client.SetOneWay(cfg.ClientDelay)
		entry = c.Client.Port()
	}
	server := M.ParseSocksaddrHostPort("127.0.0.1", entry)
	var err error
	c.Fresh, err = snellv4.NewClient(snellv4.ClientOptions{PSK: []byte(snellSharedPSK), Dialer: N.SystemDialer, Server: server})
	require.NoError(t, err)
	c.Reuse, err = snellv4.NewClient(snellv4.ClientOptions{PSK: []byte(snellSharedPSK), Dialer: N.SystemDialer, Server: server, Reuse: true})
	require.NoError(t, err)
	t.Cleanup(func() { c.Reuse.Close() })
	return c
}

// Group names the group whose exit index carried a connection.
func (c *e2eChain) Group(index int) string {
	if index < 0 || index >= len(c.GroupTags) {
		return "none"
	}
	return c.GroupTags[index]
}

// Warm lets smart's start-up probes run, then completes one throwaway
// handshake so every hop has a session up.
func (c *e2eChain) Warm() {
	time.Sleep(1500 * time.Millisecond)
	result := c.Handshake(e2eTLSOptions{Host: "warm.test", Cap: 15 * time.Second})
	require.NoError(c.t, result.Err, "harness: the warm-up handshake must complete")
	time.Sleep(300 * time.Millisecond)
}

// DialSnell opens one snell stream to host:port, on a fresh connection or on
// the reuse client's session.
func (c *e2eChain) DialSnell(ctx context.Context, reuse bool, host string, port uint16) (net.Conn, error) {
	client := c.Fresh
	if reuse {
		client = c.Reuse
	}
	return client.DialContext(ctx, M.ParseSocksaddrHostPort(host, port))
}

// e2eProbeConn sits between the snell stream and the TLS client: it can split
// the first write in two, and records what the first read returned and when.
type e2eProbeConn struct {
	net.Conn
	start        time.Time
	splitAt      int
	splitGap     time.Duration
	wrote        bool
	readOnce     sync.Once
	FirstReadErr error
	FirstReadAt  time.Duration
	FirstReadN   int
}

func (c *e2eProbeConn) Write(p []byte) (int, error) {
	if !c.wrote {
		c.wrote = true
		if c.splitAt > 0 && len(p) > c.splitAt {
			n, err := c.Conn.Write(p[:c.splitAt])
			if err != nil {
				return n, err
			}
			time.Sleep(c.splitGap)
			m, err := c.Conn.Write(p[c.splitAt:])
			return n + m, err
		}
	}
	return c.Conn.Write(p)
}

func (c *e2eProbeConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.readOnce.Do(func() {
		c.FirstReadAt, c.FirstReadErr, c.FirstReadN = time.Since(c.start), err, n
	})
	return n, err
}

type e2eTLSOptions struct {
	Host     string
	Port     uint16 // default 443
	Reuse    bool
	SplitAt  int           // split the ClientHello write at this byte
	SplitGap time.Duration // between the two halves
	Cap      time.Duration // client-side bound on the whole attempt; default 20s
	Command  string        // sent after the banner, e.g. "GET 1000"
	Keep     bool          // leave Conn open for the caller
}

type e2eTLSResult struct {
	Host         string
	Elapsed      time.Duration // to the end of the handshake, or to the failure
	Banner       time.Duration // to the destination's first byte after the handshake
	Group        int           // exit index that carried it, -1 when unknown
	Err          error
	Stage        string // dial, handshake, banner
	CapHit       bool
	FirstReadErr error
	FirstReadAt  time.Duration
	FirstReadN   int
	Conn         *tls.Conn
	Reader       *bufio.Reader
}

func (r e2eTLSResult) Outcome() string {
	if r.Err == nil {
		return "ok"
	}
	if r.CapHit {
		return "cap-hit"
	}
	return "error"
}

// Handshake runs one TLS handshake through the chain and reads the
// destination's banner, which names the exit that carried it.
func (c *e2eChain) Handshake(options e2eTLSOptions) e2eTLSResult {
	if options.Cap == 0 {
		options.Cap = 20 * time.Second
	}
	if options.Port == 0 {
		options.Port = 443
	}
	result := e2eTLSResult{Host: options.Host, Group: -1}
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), options.Cap)
	defer cancel()
	raw, err := c.DialSnell(ctx, options.Reuse, options.Host, options.Port)
	if err != nil {
		result.Elapsed, result.Err, result.Stage = time.Since(start), err, "dial"
		result.CapHit = errors.Is(err, context.DeadlineExceeded)
		return result
	}
	probe := &e2eProbeConn{Conn: raw, start: start, splitAt: options.SplitAt, splitGap: options.SplitGap}
	tlsConn := tls.Client(probe, &tls.Config{ServerName: options.Host, InsecureSkipVerify: true})
	_ = tlsConn.SetDeadline(start.Add(options.Cap))
	finish := func(stage string, err error) e2eTLSResult {
		result.Elapsed, result.Err, result.Stage = time.Since(start), err, stage
		result.CapHit = err != nil && errors.Is(err, os.ErrDeadlineExceeded)
		result.FirstReadErr, result.FirstReadAt, result.FirstReadN = probe.FirstReadErr, probe.FirstReadAt, probe.FirstReadN
		return result
	}
	if err = tlsConn.Handshake(); err != nil {
		tlsConn.Close()
		return finish("handshake", err)
	}
	elapsed := time.Since(start)
	reader := bufio.NewReader(tlsConn)
	banner, err := reader.ReadByte()
	if err != nil {
		tlsConn.Close()
		result = finish("banner", err)
		result.Elapsed = elapsed
		return result
	}
	result.Elapsed = elapsed
	result.Banner = time.Since(start)
	result.Group = int(banner - '0')
	result.FirstReadErr, result.FirstReadAt, result.FirstReadN = probe.FirstReadErr, probe.FirstReadAt, probe.FirstReadN
	if options.Command != "" {
		if _, err = tlsConn.Write([]byte(options.Command + "\n")); err != nil {
			tlsConn.Close()
			result.Err, result.Stage = err, "command"
			return result
		}
	}
	_ = tlsConn.SetDeadline(time.Time{})
	if options.Keep {
		result.Conn, result.Reader = tlsConn, reader
	} else {
		tlsConn.Close()
	}
	return result
}

// Raw writes opening (a plain-HTTP request, not a ClientHello) as the
// stream's first write and reads the destination's response to the end.
// The destination answers "GET " openings with an X-Exit header naming the
// exit. Banner is unused; Elapsed is to the end of the response or the
// failure.
func (c *e2eChain) Raw(host string, opening string, limit time.Duration) e2eTLSResult {
	result := e2eTLSResult{Host: host, Group: -1}
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	raw, err := c.DialSnell(ctx, false, host, 80)
	if err != nil {
		result.Elapsed, result.Err, result.Stage = time.Since(start), err, "dial"
		result.CapHit = errors.Is(err, context.DeadlineExceeded)
		return result
	}
	defer raw.Close()
	probe := &e2eProbeConn{Conn: raw, start: start}
	_ = probe.SetDeadline(start.Add(limit))
	if _, err = probe.Write([]byte(opening)); err != nil {
		result.Elapsed, result.Err, result.Stage = time.Since(start), err, "write"
		return result
	}
	response, err := io.ReadAll(probe)
	result.Elapsed, result.Stage = time.Since(start), "response"
	result.FirstReadErr, result.FirstReadAt, result.FirstReadN = probe.FirstReadErr, probe.FirstReadAt, probe.FirstReadN
	if err != nil {
		result.Err = err
		result.CapHit = errors.Is(err, os.ErrDeadlineExceeded)
	} else if len(response) == 0 {
		result.Err = io.EOF
	}
	if _, rest, found := strings.Cut(string(response), "X-Exit: "); found && len(rest) > 0 {
		result.Group = int(rest[0] - '0')
	}
	return result
}

// Decide makes connections to host until one completes and returns the
// exit index that carried it.
func (c *e2eChain) Decide(host string, attempts int) int {
	for range attempts {
		result := c.Handshake(e2eTLSOptions{Host: host, Cap: 15 * time.Second})
		if result.Err == nil {
			return result.Group
		}
		time.Sleep(200 * time.Millisecond)
	}
	return -1
}

// e2eUDPFlow is one snell UDP session (UoT through smart and naive).
type e2eUDPFlow struct {
	conn N.NetPacketConn
}

func (c *e2eChain) UDPFlow(ctx context.Context) (*e2eUDPFlow, error) {
	address := fmt.Sprint("127.0.0.1:", c.CorePort)
	if c.Client != nil {
		address = c.Client.Addr()
	}
	var dialer net.Dialer
	raw, err := dialer.DialContext(ctx, "tcp", address)
	if err != nil {
		return nil, err
	}
	conn, err := c.Fresh.DialPacketConn(raw)
	if err != nil {
		raw.Close()
		return nil, err
	}
	return &e2eUDPFlow{conn: conn}, nil
}

// Exchange sends payload to host and waits for the echo; it returns the
// round trip and the exit index that answered.
func (f *e2eUDPFlow) Exchange(host string, payload string, wait time.Duration) (time.Duration, int, error) {
	start := time.Now()
	buffer := buf.NewSize(1024 + len(payload))
	buffer.Resize(512, 0)
	_, _ = buffer.WriteString(payload)
	if err := f.conn.WritePacket(buffer, M.ParseSocksaddrHostPort(host, 9)); err != nil {
		return time.Since(start), -1, err
	}
	_ = f.conn.SetReadDeadline(start.Add(wait))
	for {
		reply := buf.NewSize(65535)
		_, err := f.conn.ReadPacket(reply)
		if err != nil {
			reply.Release()
			return time.Since(start), -1, err
		}
		text := string(reply.Bytes())
		reply.Release()
		head, body, found := strings.Cut(text, "|")
		if !found || body != payload || len(head) < 2 {
			continue
		}
		index, _ := strconv.Atoi(head[1:])
		return time.Since(start), index, nil
	}
}

func (f *e2eUDPFlow) Close() error { return f.conn.Close() }

// ---------------------------------------------------------------- output

func e2eMetric(t *testing.T, scenario, name string, value any, note string, args ...any) {
	t.Helper()
	if len(args) > 0 {
		note = fmt.Sprintf(note, args...)
	}
	t.Logf("E2E-METRIC scenario=%s name=%s value=%v note=%s", scenario, name, value, note)
}

// e2eDescribe spells an error out: its message, the type of each layer, and
// a snell server error's code and message when there is one.
func e2eDescribe(err error) string {
	if err == nil {
		return "nil"
	}
	var types []string
	for layer := err; layer != nil; layer = errors.Unwrap(layer) {
		types = append(types, fmt.Sprintf("%T", layer))
		if len(types) > 6 {
			break
		}
	}
	text := fmt.Sprintf("%q types=[%s]", err.Error(), strings.Join(types, ">"))
	var serverError *snell.ServerResponseError
	if errors.As(err, &serverError) {
		text += fmt.Sprintf(" snell_code=0x%02x snell_message=%q", serverError.Code, serverError.Message)
	}
	switch {
	case errors.Is(err, io.EOF):
		text += " is=EOF"
	case errors.Is(err, io.ErrUnexpectedEOF):
		text += " is=UnexpectedEOF"
	case errors.Is(err, syscall.ECONNRESET):
		text += " is=ECONNRESET"
	case errors.Is(err, os.ErrDeadlineExceeded):
		text += " is=deadline"
	}
	return text
}

func e2eMs(d time.Duration) string {
	return strconv.FormatFloat(float64(d)/float64(time.Millisecond), 'f', 1, 64) + "ms"
}
