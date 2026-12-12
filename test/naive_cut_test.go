//go:build with_naive_outbound

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/sagernet/sing-box/protocol/naive"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

// naiveCutEvent is what the destination saw of one connection.
type naiveCutEvent struct {
	received int
	closedAt time.Time
}

// startNaiveCutDestination accepts, reads the client's first bytes, holds the
// connection open for hold, then closes it without sending anything: a FIN,
// or with reset an RST (SO_LINGER 0).
func startNaiveCutDestination(t *testing.T, reset bool, hold time.Duration) (string, <-chan naiveCutEvent) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { listener.Close() })
	events := make(chan naiveCutEvent, 16)
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
				buffer := make([]byte, 1024)
				n, _ := conn.Read(buffer)
				time.Sleep(hold)
				if reset {
					_ = conn.(*net.TCPConn).SetLinger(0)
				}
				conn.Close()
				events <- naiveCutEvent{received: n, closedAt: time.Now()}
			}()
		}
	}()
	return listener.Addr().String(), events
}

// describeNaiveCutError renders every reading of err the callers care about.
func describeNaiveCutError(err error) string {
	description := fmt.Sprintf("%T %v | ==EOF=%v Is(EOF)=%v Is(net.ErrClosed)=%v Is(DeadlineExceeded)=%v Is(naive.ErrClosedLocally)=%v",
		err, err, err == io.EOF, errors.Is(err, io.EOF), errors.Is(err, net.ErrClosed),
		errors.Is(err, os.ErrDeadlineExceeded), errors.Is(err, naive.ErrClosedLocally))
	// cronet-go's NetError, matched by its methods so that this module does not
	// import cronet-go directly.
	var netError interface {
		error
		Name() string
		Code() int
	}
	if errors.As(err, &netError) {
		description += fmt.Sprintf(" NetError=%s(%d)", netError.Name(), netError.Code())
	} else {
		description += " NetError=none"
	}
	return description
}

// TestNaiveCutBeforeFirstByte records what Read on a client's naive tunnel
// returns when the destination ends the connection, after the CONNECT was
// answered and after it received the client's first bytes, without ever
// sending one: a clean close (FIN) and a reset (RST), over h2 and h3, with the
// Read issued after the close ("after") or already waiting when it happens
// ("pending"). It asserts only that the Read fails with nothing read; the
// readings are logged.
func TestNaiveCutBeforeFirstByte(t *testing.T) {
	const repetitions = 5
	for _, quic := range []bool{false, true} {
		t.Run(fmt.Sprint("quic=", quic), func(t *testing.T) {
			caPem, certPem, keyPem := createSelfSignedCertificate(t, "example.org")
			caPemContent, err := os.ReadFile(caPem)
			require.NoError(t, err)
			caJSON, err := json.Marshal(string(caPemContent))
			require.NoError(t, err)
			network := "tcp"
			if quic {
				network = "udp"
			}
			port := c26Port(t)
			startC26Box(t, fmt.Sprintf(`{"log":{"level":"error"},"inbounds":[{
				"type":"naive","tag":"in","listen":"127.0.0.1","listen_port":%d,"network":%q,
				"users":[{"username":"test","password":"test"}],
				"tls":{"enabled":true,"server_name":"example.org","certificate_path":%q,"key_path":%q}}],
				"outbounds":[{"type":"direct","tag":"direct"}],"route":{"final":"direct"}}`, port, network, certPem, keyPem))
			client := startC26Box(t, fmt.Sprintf(`{"log":{"level":"error"},"outbounds":[
				{"type":"naive","tag":"naive","server":"127.0.0.1","server_port":%d,"quic":%v,
				"username":"test","password":"test","tls":{"enabled":true,"server_name":"example.org","certificate":[%s]}}],
				"route":{"final":"naive"}}`, port, quic, caJSON))
			outbound, loaded := client.Outbound().Outbound("naive")
			require.True(t, loaded)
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
						readings := map[string]int{}
						for i := 0; i < repetitions; i++ {
							reading, delay := naiveCutObserve(t, outbound, address, events, pending)
							t.Logf("quic=%v %s #%d: %s (Read returned %v after the close)", quic, name, i, reading, delay)
							readings[reading]++
						}
						t.Logf("quic=%v %s: %d distinct reading(s) over %d runs", quic, name, len(readings), repetitions)
					})
				}
			}
		})
	}
}

func naiveCutObserve(t *testing.T, outbound N.Dialer, address string, events <-chan naiveCutEvent, pending bool) (string, time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := outbound.DialContext(ctx, N.NetworkTCP, M.ParseSocksaddr(address))
	require.NoError(t, err)
	defer conn.Close()
	waiter, isWaiter := conn.(interface{ WaitReady(context.Context) error })
	require.True(t, isWaiter, "%T has no WaitReady", conn)
	require.NoError(t, waiter.WaitReady(ctx))
	payload := []byte("naive-cut-probe")
	_, err = conn.Write(payload)
	require.NoError(t, err)
	handshaker, isHandshaker := conn.(interface{ HandshakeContext(context.Context) error })
	require.True(t, isHandshaker, "%T has no HandshakeContext", conn)
	require.NoError(t, handshaker.HandshakeContext(ctx), "the CONNECT must be answered 200 first")
	answered, isAnswered := conn.(interface{ ConnectAnswered() bool })
	require.True(t, isAnswered && answered.ConnectAnswered())
	type readResult struct {
		n   int
		err error
		at  time.Time
	}
	readDone := make(chan readResult, 1)
	read := func() {
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		buffer := make([]byte, 1024)
		n, err := conn.Read(buffer)
		readDone <- readResult{n, err, time.Now()}
	}
	if pending {
		// The destination holds the connection 300ms after receiving: the Read
		// is waiting before the close.
		go read()
	}
	var event naiveCutEvent
	select {
	case event = <-events:
	case <-ctx.Done():
		t.Fatal("the destination never closed")
	}
	require.Equal(t, len(payload), event.received, "the destination must have received the bytes before closing")
	if !pending {
		time.Sleep(300 * time.Millisecond)
		go read()
	}
	result := <-readDone
	require.Zero(t, result.n)
	require.Error(t, result.err)
	return fmt.Sprintf("n=%d %s", result.n, describeNaiveCutError(result.err)), result.at.Sub(event.closedAt).Round(time.Millisecond)
}

// TestNaiveCutControlDirect is the control for the destination: the same
// FIN and RST read straight off TCP, without the tunnel, so that the reset case
// above is known to put a reset on the wire.
func TestNaiveCutControlDirect(t *testing.T) {
	for _, reset := range []bool{false, true} {
		t.Run(fmt.Sprint("reset=", reset), func(t *testing.T) {
			address, events := startNaiveCutDestination(t, reset, 0)
			conn, err := net.Dial("tcp", address)
			require.NoError(t, err)
			defer conn.Close()
			_, err = conn.Write([]byte("naive-cut-probe"))
			require.NoError(t, err)
			<-events
			time.Sleep(100 * time.Millisecond)
			_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
			n, err := conn.Read(make([]byte, 1024))
			t.Logf("direct reset=%v: n=%d %s", reset, n, describeNaiveCutError(err))
			require.Zero(t, n)
			require.Error(t, err)
		})
	}
}
