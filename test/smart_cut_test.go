//go:build with_naive_outbound

package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	box "github.com/sagernet/sing-box"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/json"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/protocol/socks"

	"github.com/stretchr/testify/require"
)

// smartCutHost is the destination as smart sees it. Each exit sends it to a
// listener of its own, so that one destination can end connections through
// one exit and answer through the other although both exits are on loopback.
const smartCutHost = "cut.test"

// smartCutBox starts a box that the test can close early; closing twice is
// harmless.
func smartCutBox(t *testing.T, config string) (*box.Box, func()) {
	ctx, cancel := context.WithCancel(globalCtx)
	options, err := json.UnmarshalExtendedContext[option.Options](ctx, []byte(config))
	require.NoError(t, err)
	instance, err := box.New(box.Options{Context: ctx, Options: options})
	require.NoError(t, err)
	require.NoError(t, instance.Start())
	var once sync.Once
	closeBox := func() {
		once.Do(func() {
			instance.Close()
			cancel()
		})
	}
	t.Cleanup(closeBox)
	return instance, closeBox
}

// smartCutListener accepts on loopback and hands each connection to serve.
func smartCutListener(t *testing.T, serve func(net.Conn)) (uint16, *atomic.Int32) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { listener.Close() })
	var accepts atomic.Int32
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			accepts.Add(1)
			go serve(conn)
		}
	}()
	return uint16(listener.Addr().(*net.TCPAddr).Port), &accepts
}

// smartCutCerts is the TLS material every naive hop here shares.
type smartCutCerts struct {
	caJSON, cert, key string
}

func newSmartCutCerts(t *testing.T) smartCutCerts {
	caPem, certPem, keyPem := createSelfSignedCertificate(t, "example.org")
	content, err := os.ReadFile(caPem)
	require.NoError(t, err)
	caJSON, err := json.Marshal(string(content))
	require.NoError(t, err)
	return smartCutCerts{string(caJSON), certPem, keyPem}
}

func (c smartCutCerts) inbound(port uint16, quic bool) string {
	network := "tcp"
	if quic {
		network = "udp"
	}
	return fmt.Sprintf(`{"type":"naive","tag":"in","listen":"127.0.0.1","listen_port":%d,"network":%q,
		"users":[{"username":"sekai","password":"password"}],
		"tls":{"enabled":true,"server_name":"example.org","certificate_path":%q,"key_path":%q}}`, port, network, c.cert, c.key)
}

func (c smartCutCerts) outbound(tag string, port uint16, quic bool) string {
	return fmt.Sprintf(`{"type":"naive","tag":%q,"server":"127.0.0.1","server_port":%d,"quic":%v,
		"username":"sekai","password":"password","tls":{"enabled":true,"server_name":"example.org","certificate":[%s]}}`,
		tag, port, quic, c.caJSON)
}

// startSmartCutExit runs an exit: a naive inbound that sends smartCutHost to
// destination, any other loopback address where it asks, and everything else
// (the confirming probes of 1.1.1.1 and 9.9.9.9 among it) to probes, a local
// listener that accepts and closes.
func startSmartCutExit(t *testing.T, certs smartCutCerts, port uint16, quic bool, destination, probes uint16, logPath string) func() {
	_, closeBox := smartCutBox(t, fmt.Sprintf(`{"log":{"level":"debug","output":%q},"inbounds":[%s],
		"outbounds":[{"type":"direct","tag":"direct"}],
		"route":{"rules":[
			{"domain":[%q],"action":"route","override_address":"127.0.0.1","override_port":%d,"outbound":"direct"},
			{"ip_cidr":["127.0.0.1/32"],"action":"route","outbound":"direct"},
			{"action":"route","override_address":"127.0.0.1","override_port":%d,"outbound":"direct"}],
		"final":"direct"}}`, logPath, certs.inbound(port, quic), smartCutHost, destination, probes))
	return closeBox
}

// startSmartCutRelay runs a relay: a naive inbound whose every connection
// leaves through a naive outbound to next.
func startSmartCutRelay(t *testing.T, certs smartCutCerts, port uint16, quic bool, next uint16) func() {
	_, closeBox := smartCutBox(t, fmt.Sprintf(`{"log":{"level":"warn"},"inbounds":[%s],"outbounds":[%s],"route":{"final":"next"}}`,
		certs.inbound(port, quic), certs.outbound("next", next, quic)))
	return closeBox
}

func smartCutGrep(t *testing.T, path string, needles ...string) []string {
	content, err := os.ReadFile(path)
	require.NoError(t, err)
	var lines []string
	scanner := bufio.NewScanner(strings.NewReader(string(content)))
	scanner.Buffer(make([]byte, 1<<20), 1<<20)
	for scanner.Scan() {
		for _, needle := range needles {
			if strings.Contains(scanner.Text(), needle) {
				lines = append(lines, scanner.Text())
				break
			}
		}
	}
	return lines
}

// TestSmartCutSetsAside runs the cut rule end to end on real cronet: through
// group a's exit the destination closes every connection as soon as the
// ClientHello arrives, through group b's a TLS server answers, and group a is
// the one smart picks. Handshakes are made one at a time through smart's
// mixed inbound, each started after the previous one's silence wait would
// have run out. The first (raced, not watched) and the next three fail; the
// three watched ones are strikes, a is set aside, and a later handshake
// completes through b.
func TestSmartCutSetsAside(t *testing.T) {
	t.Run("h2", func(t *testing.T) { testSmartCut(t, true, false, false) })
	t.Run("h3", func(t *testing.T) { testSmartCut(t, true, false, true) })
	t.Run("h2/relay", func(t *testing.T) { testSmartCut(t, true, true, false) })
}

// TestSmartCutControl is the same sequence with exit A answering too: nothing
// is ever struck or set aside.
func TestSmartCutControl(t *testing.T) {
	testSmartCut(t, false, false, false)
}

func testSmartCut(t *testing.T, cutA bool, viaRelay bool, quic bool) {
	const (
		maxAttempts = 8
		spacing     = 5500 * time.Millisecond
	)
	certs := newSmartCutCerts(t)
	dir := t.TempDir()

	probesA, probeAcceptsA := smartCutListener(t, func(conn net.Conn) { conn.Close() })
	probesB, probeAcceptsB := smartCutListener(t, func(conn net.Conn) { conn.Close() })
	var cutReceived atomic.Int64
	destinationA, destinationAcceptsA := smartCutListener(t, func(conn net.Conn) {
		_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
		n, _ := conn.Read(make([]byte, 4096))
		cutReceived.Add(int64(n))
		conn.Close()
	})
	sinkB := startC26Sink(t, certs.cert, certs.key)
	var sinkA *c26Sink
	if !cutA {
		sinkA = startC26Sink(t, certs.cert, certs.key)
		destinationA = sinkA.port
	}

	exitA, exitB := c26Port(t), c26Port(t)
	startSmartCutExit(t, certs, exitA, quic, destinationA, probesA, filepath.Join(dir, "exit-a.log"))
	startSmartCutExit(t, certs, exitB, quic, sinkB.port, probesB, filepath.Join(dir, "exit-b.log"))
	portA, portB := exitA, exitB
	if viaRelay {
		portA = c26Port(t)
		startSmartCutRelay(t, certs, portA, quic, exitA)
	}
	if !quic {
		// Group b is also the slower one, on top of a's bonus.
		portB = c26DelayProxy(t, fmt.Sprint("127.0.0.1:", exitB), 20*time.Millisecond)
	}

	clientLog, auditLog := filepath.Join(dir, "client.log"), filepath.Join(dir, "audit.jsonl")
	mixed := c26Port(t)
	smartCutBox(t, fmt.Sprintf(`{"log":{"level":"debug","output":%q},
		"inbounds":[{"type":"mixed","listen":"127.0.0.1","listen_port":%d}],
		"outbounds":[%s,%s,{"type":"smart","tag":"smart","audit_path":%q,
			"groups":[{"tag":"a","outbounds":["n-a"],"bonus":"200ms"},{"tag":"b","outbounds":["n-b"]}]}],
		"route":{"final":"smart"}}`,
		clientLog, mixed, certs.outbound("n-a", portA, quic), certs.outbound("n-b", portB, quic), auditLog))
	client := socks.NewClient(N.SystemDialer, M.ParseSocksaddrHostPort("127.0.0.1", mixed), socks.Version5, "", "")

	handshake := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		conn, err := client.DialContext(ctx, N.NetworkTCP, M.ParseSocksaddrHostPort(smartCutHost, 443))
		if err != nil {
			return err
		}
		defer conn.Close()
		tlsConn := tls.Client(conn, &tls.Config{ServerName: smartCutHost, InsecureSkipVerify: true})
		_ = tlsConn.SetDeadline(time.Now().Add(10 * time.Second))
		if err = tlsConn.Handshake(); err != nil {
			return err
		}
		// The sink reads one byte before it closes.
		_, _ = tlsConn.Write([]byte{1})
		return nil
	}

	start := time.Now()
	var (
		failures  int
		succeeded bool
		attempts  int
	)
	for attempts = 1; attempts <= maxAttempts; attempts++ {
		attemptStart := time.Now()
		err := handshake()
		t.Logf("attempt %d at +%v: took %v, err=%v", attempts, attemptStart.Sub(start).Round(time.Millisecond),
			time.Since(attemptStart).Round(time.Millisecond), err)
		if err == nil {
			succeeded = true
			if cutA {
				break
			}
		} else {
			failures++
			if !cutA {
				t.Errorf("control: attempt %d failed: %v", attempts, err)
			}
		}
		if !cutA && attempts == 5 {
			break
		}
		time.Sleep(spacing)
	}
	elapsed := time.Since(start)
	// Let a strike still being confirmed land before the logs are read.
	time.Sleep(time.Second)

	strikes := smartCutGrep(t, clientLog, "ended unanswered", "no answer to a handshake", "set aside", "is silent through")
	for _, line := range strikes {
		t.Log("client: ", line)
	}
	for _, line := range smartCutGrep(t, clientLog, "condemn", "markDown", " is down", "let back in") {
		t.Log("client (health): ", line)
	}
	sinkB.access.Lock()
	bHellos, bHandshakes := sinkB.hellos[smartCutHost], sinkB.handshakes[smartCutHost]
	sinkB.access.Unlock()
	t.Logf("cutA=%v viaRelay=%v quic=%v: attempts=%d failures=%d succeeded=%v wall=%v; destination A accepts=%d (bytes %d), sink B hellos=%d handshakes=%d; probe listener accepts A=%d B=%d",
		cutA, viaRelay, quic, attempts, failures, succeeded, elapsed.Round(time.Millisecond),
		destinationAcceptsA.Load(), cutReceived.Load(), bHellos, bHandshakes, probeAcceptsA.Load(), probeAcceptsB.Load())

	if !cutA {
		sinkA.access.Lock()
		aHandshakes := sinkA.handshakes[smartCutHost]
		sinkA.access.Unlock()
		t.Logf("control: sink A handshakes=%d", aHandshakes)
		require.Equal(t, attempts, aHandshakes, "control: every attempt must have gone through a")
		require.True(t, succeeded)
		require.Zero(t, failures)
		require.Empty(t, strikes, "control: nothing may be struck or set aside")
		return
	}

	require.True(t, succeeded, "no handshake ever completed")
	require.GreaterOrEqual(t, failures, 4, "the raced first attempt and three watched ones should have failed through a")
	joined := strings.Join(strikes, "\n")
	for _, streak := range []string{"(1 in a row)", "(2 in a row)"} {
		found := false
		for _, line := range strikes {
			if strings.Contains(line, "handshake with "+smartCutHost+":443 through a/n-a ended unanswered after") && strings.Contains(line, streak) {
				found = true
			}
		}
		require.True(t, found, "no counted cut %s in:\n%s", streak, joined)
	}
	setAside := "set aside a for " + smartCutHost + ":443: 3 handshakes in a row through n-a went unanswered, the last ended after "
	require.Contains(t, joined, setAside)
	require.Equal(t, 1, bHandshakes, "exactly the last attempt completed, through b")

	var record string
	require.Eventually(t, func() bool {
		content, err := os.ReadFile(auditLog)
		if err != nil {
			return false
		}
		for _, line := range strings.Split(string(content), "\n") {
			if strings.Contains(line, `"type":"silence"`) {
				record = line
				return true
			}
		}
		return false
	}, 10*time.Second, 100*time.Millisecond, "no silence record in the audit trail")
	t.Log("audit: ", record)
	var parsed struct {
		Type, Destination, To, Elapsed string
		Groups                         []struct{ Tag, Member, Failed string }
	}
	require.NoError(t, json.Unmarshal([]byte(record), &parsed))
	require.Equal(t, "silent", parsed.To)
	require.Len(t, parsed.Groups, 1)
	require.Equal(t, "a", parsed.Groups[0].Tag)
	require.NotEmpty(t, parsed.Groups[0].Failed)
}
