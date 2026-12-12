package snell

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-box/protocol/naive"
	"github.com/sagernet/sing-box/route"
	snellprotocol "github.com/sagernet/sing-snell"
	"github.com/sagernet/sing-snell/snellv4"
	"github.com/sagernet/sing-snell/snellv6"
	"github.com/sagernet/sing/common/bufio"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

// lateFailure is an outbound connection handed over before it is known
// whether the destination can be reached, as smart hands over every one: the
// dial succeeds, and the first read carries the failure.
type lateFailure struct {
	net.Conn
	err       error
	closed    chan struct{}
	closeOnce sync.Once
}

func (c *lateFailure) Read([]byte) (int, error) {
	select {
	case <-time.After(20 * time.Millisecond):
		return 0, c.err
	case <-c.closed:
		return 0, net.ErrClosed
	}
}
func (c *lateFailure) Write(p []byte) (int, error) { return len(p), nil }
func (c *lateFailure) Close() error {
	// Both copy directions close it.
	c.closeOnce.Do(func() { close(c.closed) })
	return nil
}
func (c *lateFailure) SetDeadline(time.Time) error      { return nil }
func (c *lateFailure) SetReadDeadline(time.Time) error  { return nil }
func (c *lateFailure) SetWriteDeadline(time.Time) error { return nil }
func (c *lateFailure) LocalAddr() net.Addr              { return M.Socksaddr{} }
func (c *lateFailure) RemoteAddr() net.Addr             { return M.Socksaddr{} }

type lateFailureDialer struct {
	N.Dialer
	err error
}

func (d lateFailureDialer) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	return &lateFailure{err: d.err, closed: make(chan struct{})}, nil
}

// managerRouter routes every connection through route's connection manager to
// one dialer, which is what the router does once it has picked an outbound.
type managerRouter struct {
	adapter.ConnectionRouterEx
	manager *route.ConnectionManager
	dialer  N.Dialer
}

func (r managerRouter) RouteConnectionEx(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	r.manager.NewConnection(ctx, r.dialer, conn, metadata, onClose)
}

// failureClient dials through the snell version under test.
type failureClient interface {
	DialContext(ctx context.Context, destination M.Socksaddr) (net.Conn, error)
	Close() error
}

func newFailureInbound(t *testing.T, version int) *Inbound {
	t.Helper()
	created, err := NewInbound(context.Background(), nil, log.NewNOPFactory().NewLogger("snell"), "snell-in",
		option.SnellInboundOptions{
			Version:                     version,
			AbstractSnellInboundOptions: option.AbstractSnellInboundOptions{PSK: "test-password"},
		})
	require.NoError(t, err)
	return created.(*Inbound)
}

func newFailureClient(t *testing.T, version int, reuse bool, address string) failureClient {
	t.Helper()
	var (
		client failureClient
		err    error
	)
	if version == 6 {
		var mode snellv6.Mode
		mode, err = snellv6.ParseMode("")
		require.NoError(t, err)
		client, err = snellv6.NewClient(snellv6.ClientOptions{
			PSK: []byte("test-password"), Mode: mode, Reuse: reuse, Dialer: tcpDialer{address}, Server: M.ParseSocksaddr(address),
		})
	} else {
		client, err = snellv4.NewClient(snellv4.ClientOptions{
			PSK: []byte("test-password"), Reuse: reuse, Dialer: tcpDialer{address}, Server: M.ParseSocksaddr(address),
		})
	}
	require.NoError(t, err)
	return client
}

// A failure that arrives after the dial returned used to reach a reuse client
// as "Remote EOF" whatever it was, and a client that does not reuse as the
// connection closing, since nothing told the service why the stream was being
// closed.
func TestAFailureAfterTheDialReachesTheClientWithItsReason(t *testing.T) {
	t.Parallel()
	for _, version := range []int{5, 6} {
		for _, reuse := range []bool{true, false} {
			for _, test := range []struct {
				name    string
				err     error
				code    byte
				message string
			}{
				{"the exits cannot reach it", fmt.Errorf("every group refused: %w", naive.ErrDestinationUnreachable), 0x08, "host is unreachable"},
				{"no exit can be reached", fmt.Errorf("no usable group: %w", naive.ErrNextHopUnreachable), 0x03, "network is unreachable"},
				{"the wait ran out", fmt.Errorf("%w: %w", naive.ErrNextHopUnreachable, context.DeadlineExceeded), 0x05, "connection timed out"},
			} {
				t.Run(fmt.Sprint("v", version, " reuse=", reuse, " ", test.name), func(t *testing.T) {
					inbound := newFailureInbound(t, version)
					inbound.router = managerRouter{
						manager: route.NewConnectionManager(context.Background(), log.NewNOPFactory().Logger()),
						dialer:  lateFailureDialer{err: test.err},
					}
					address := serveSnell(t, inbound)
					client := newFailureClient(t, version, reuse, address)
					defer client.Close()
					conn, err := client.DialContext(context.Background(), M.ParseSocksaddr("example.com:443"))
					require.NoError(t, err)
					defer conn.Close()
					_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
					_, err = conn.Write([]byte("hello"))
					require.NoError(t, err)
					_, err = conn.Read(make([]byte, 1))
					var reply *snellprotocol.ServerResponseError
					require.True(t, errors.As(err, &reply), "a reply naming the failure, got %v", err)
					require.Equal(t, test.code, reply.Code)
					require.Equal(t, test.message, reply.Message)
				})
			}
		}
	}
}

// A dial that fails outright is reported the same way, which a client that
// does not reuse never heard either.
func TestAFailedDialReachesAClientThatDoesNotReuse(t *testing.T) {
	t.Parallel()
	for _, version := range []int{5, 6} {
		t.Run(fmt.Sprint("v", version), func(t *testing.T) {
			inbound := newFailureInbound(t, version)
			inbound.router = managerRouter{
				manager: route.NewConnectionManager(context.Background(), log.NewNOPFactory().Logger()),
				dialer:  refusingDialer{},
			}
			address := serveSnell(t, inbound)
			client := newFailureClient(t, version, false, address)
			defer client.Close()
			conn, err := client.DialContext(context.Background(), M.ParseSocksaddr("example.com:443"))
			require.NoError(t, err)
			defer conn.Close()
			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
			_, err = conn.Write([]byte("hello"))
			require.NoError(t, err)
			_, err = conn.Read(make([]byte, 1))
			var reply *snellprotocol.ServerResponseError
			require.True(t, errors.As(err, &reply), "a reply naming the failure, got %v", err)
			require.EqualValues(t, 0x06, reply.Code)
			require.Equal(t, "connection refused", reply.Message)
		})
	}
}

type refusingDialer struct{ N.Dialer }

func (refusingDialer) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	return nil, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
}

// The wrapper that words the failure must not cost the copy what it reaches
// through the connection: the service's read waiter, its vectorised writer
// and the headroom it asks for.
func TestWordingAFailureKeepsTheCopyPaths(t *testing.T) {
	t.Parallel()
	inbound := newV5InboundForHandshake(t)
	seen := make(chan net.Conn, 1)
	inbound.router = connRouter(func(conn net.Conn, onClose N.CloseHandlerFunc) {
		seen <- conn
	})
	address := serveSnell(t, inbound)
	client, err := snellv4.NewClient(snellv4.ClientOptions{
		PSK: []byte("test-password"), Reuse: true, Dialer: tcpDialer{address}, Server: M.ParseSocksaddr(address),
	})
	require.NoError(t, err)
	defer client.Close()
	conn, err := client.DialContext(context.Background(), M.ParseSocksaddr("example.com:443"))
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.Write([]byte("hello"))
	require.NoError(t, err)
	var served net.Conn
	select {
	case served = <-seen:
	case <-time.After(5 * time.Second):
		t.Fatal("no connection reached the router")
	}
	defer served.Close()
	wrapped, isWrapped := served.(*failureConn)
	require.True(t, isWrapped, "a reuse stream can be told why it failed")
	_, waits := bufio.CreateReadWaiter(served)
	require.True(t, waits)
	_, vectorised := bufio.CreateVectorisedWriter(served)
	require.True(t, vectorised)
	require.Equal(t, N.CalculateFrontHeadroom(wrapped.Conn), N.CalculateFrontHeadroom(served))
	require.Equal(t, N.CalculateRearHeadroom(wrapped.Conn), N.CalculateRearHeadroom(served))
	_, halfCloses := N.UnwrapWriter(served).(N.WriteCloser)
	require.True(t, halfCloses)
}

type connRouter func(conn net.Conn, onClose N.CloseHandlerFunc)

func (r connRouter) RouteConnection(context.Context, net.Conn, adapter.InboundContext) error {
	return nil
}

func (r connRouter) RoutePacketConnection(context.Context, N.PacketConn, adapter.InboundContext) error {
	return nil
}

func (r connRouter) RouteConnectionEx(_ context.Context, conn net.Conn, _ adapter.InboundContext, onClose N.CloseHandlerFunc) {
	r(conn, onClose)
}

func (r connRouter) RoutePacketConnectionEx(context.Context, N.PacketConn, adapter.InboundContext, N.CloseHandlerFunc) {
}
