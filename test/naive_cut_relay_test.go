//go:build with_naive_outbound

package main

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

// startNaiveCutChain runs client naive outbound -> relay (naive inbound,
// naive outbound) -> exit (naive inbound, direct), every hop over h2 or every
// hop over h3, and returns the client's outbound and a function that shuts the
// exit down.
func startNaiveCutChain(t *testing.T, quic bool) (N.Dialer, func()) {
	certs := newSmartCutCerts(t)
	exit, relay := c26Port(t), c26Port(t)
	// Neither override applies: the destinations here are loopback addresses.
	closeExit := startSmartCutExit(t, certs, exit, quic, 9, 9, filepath.Join(t.TempDir(), "exit.log"))
	startSmartCutRelay(t, certs, relay, quic, exit)
	client, _ := smartCutBox(t, fmt.Sprintf(`{"log":{"level":"error"},"outbounds":[%s],"route":{"final":"n"}}`,
		certs.outbound("n", relay, quic)))
	outbound, loaded := client.Outbound().Outbound("n")
	require.True(t, loaded)
	return outbound, closeExit
}

// TestNaiveCutThroughRelay is TestNaiveCutBeforeFirstByte two hops out: the
// destination ends the connection (FIN, or RST with SO_LINGER 0) after it
// received the client's first bytes and the CONNECT was answered, behind a
// relay. It asserts only that the client's Read fails with nothing read; what
// the Read returned, and how long after the close, is logged.
func TestNaiveCutThroughRelay(t *testing.T) {
	const repetitions = 3
	for _, quic := range []bool{false, true} {
		t.Run(fmt.Sprint("quic=", quic), func(t *testing.T) {
			outbound, _ := startNaiveCutChain(t, quic)
			for _, reset := range []bool{false, true} {
				for _, pending := range []bool{false, true} {
					name := "fin"
					if reset {
						name = "rst"
					}
					if pending {
						name += "/pending"
					} else {
						name += "/after"
					}
					t.Run(name, func(t *testing.T) {
						hold := time.Duration(0)
						if pending {
							hold = 300 * time.Millisecond
						}
						address, events := startNaiveCutDestination(t, reset, hold)
						for i := 0; i < repetitions; i++ {
							reading, delay := naiveCutObserve(t, outbound, address, events, pending)
							t.Logf("relay quic=%v %s #%d: %s (Read returned %v after the close)", quic, name, i, reading, delay)
						}
					})
				}
			}
		})
	}
}

// TestNaiveCutRelayLosesNextHop shuts the exit down behind a relay while the
// client is blocked in Read on a tunnel whose CONNECT was answered and whose
// destination received the client's bytes and stays silent. It asserts only
// that the Read fails with nothing read; what it returned, and how long after
// the exit was closed, is logged. A deadline here would mean the relay never
// passed the loss on.
func TestNaiveCutRelayLosesNextHop(t *testing.T) {
	const repetitions = 3
	for _, quic := range []bool{false, true} {
		t.Run(fmt.Sprint("quic=", quic), func(t *testing.T) {
			for i := 0; i < repetitions; i++ {
				outbound, closeExit := startNaiveCutChain(t, quic)
				received := make(chan int, 1)
				done := make(chan struct{})
				t.Cleanup(func() { close(done) })
				port, _ := smartCutListener(t, func(conn net.Conn) {
					defer conn.Close()
					n, _ := conn.Read(make([]byte, 1024))
					received <- n
					<-done
				})
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				conn, err := outbound.DialContext(ctx, N.NetworkTCP, M.ParseSocksaddrHostPort("127.0.0.1", port))
				require.NoError(t, err)
				waiter, isWaiter := conn.(interface{ WaitReady(context.Context) error })
				require.True(t, isWaiter, "%T has no WaitReady", conn)
				require.NoError(t, waiter.WaitReady(ctx))
				payload := []byte("naive-cut-probe")
				_, err = conn.Write(payload)
				require.NoError(t, err)
				handshaker, isHandshaker := conn.(interface{ HandshakeContext(context.Context) error })
				require.True(t, isHandshaker, "%T has no HandshakeContext", conn)
				require.NoError(t, handshaker.HandshakeContext(ctx), "the CONNECT must be answered 200 first")
				select {
				case n := <-received:
					require.Equal(t, len(payload), n)
				case <-ctx.Done():
					t.Fatal("the destination never received the payload")
				}
				type readResult struct {
					n   int
					err error
					at  time.Time
				}
				readDone := make(chan readResult, 1)
				go func() {
					_ = conn.SetReadDeadline(time.Now().Add(15 * time.Second))
					n, err := conn.Read(make([]byte, 1024))
					readDone <- readResult{n, err, time.Now()}
				}()
				time.Sleep(300 * time.Millisecond)
				closedAt := time.Now()
				closeExit()
				closeTook := time.Since(closedAt)
				result := <-readDone
				t.Logf("relay quic=%v exit closed #%d: n=%d %s (Read returned %v after the exit's Close began; Close took %v)",
					quic, i, result.n, describeNaiveCutError(result.err), result.at.Sub(closedAt).Round(time.Millisecond), closeTook.Round(time.Millisecond))
				conn.Close()
				cancel()
				require.Zero(t, result.n)
				require.Error(t, result.err)
			}
		})
	}
}
