package route

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/log"
	M "github.com/sagernet/sing/common/metadata"

	"github.com/stretchr/testify/require"
)

// failingRead is an outbound connection whose dial returned before the
// destination was known to be reachable: the failure comes from the first read.
type failingRead struct {
	net.Conn
	err error
}

func (c failingRead) Read([]byte) (int, error) { return 0, c.err }

// lazyReply is an inbound connection that has told its client nothing yet and
// can still be told why it never will.
type lazyReply struct {
	net.Conn
	access   sync.Mutex
	failures []error
}

func (c *lazyReply) HandshakeFailure(err error) error {
	c.access.Lock()
	defer c.access.Unlock()
	c.failures = append(c.failures, err)
	return nil
}

// answeredReply has already answered its client when the dial returned.
type answeredReply struct{ lazyReply }

func (c *answeredReply) HandshakeSuccess() error { return nil }

func runDeferred(t *testing.T, inbound net.Conn, remoteErr error) {
	t.Helper()
	manager := NewConnectionManager(context.Background(), log.NewNOPFactory().Logger())
	remote, far := net.Pipe()
	defer far.Close()
	closed := make(chan struct{})
	var metadata adapter.InboundContext
	metadata.Destination = M.ParseSocksaddrHostPort("127.0.0.1", 443)
	manager.NewConnection(context.Background(), &fixedDialer{conn: failingRead{Conn: remote, err: remoteErr}}, inbound, metadata, func(error) { close(closed) })
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("the connection was not closed")
	}
}

// resetInbound is a client that went away: its read fails at once.
type resetInbound struct{ lazyReply }

func (c *resetInbound) Read([]byte) (int, error) { return 0, syscall.ECONNRESET }

// The upload side ending the connection closes the remote before it marks the
// connection done, and the read that close wakes is no failure of the remote.
func TestARemoteThisEndClosedIsNotReportedAsAFailure(t *testing.T) {
	manager := NewConnectionManager(context.Background(), log.NewNOPFactory().Logger())
	client, server := net.Pipe()
	defer client.Close()
	remote, far := net.Pipe()
	defer far.Close()
	go io.Copy(io.Discard, far)
	inbound := &resetInbound{lazyReply{Conn: server}}
	closed := make(chan struct{})
	var metadata adapter.InboundContext
	metadata.Destination = M.ParseSocksaddrHostPort("127.0.0.1", 443)
	manager.NewConnection(context.Background(), &fixedDialer{conn: remote}, inbound, metadata, func(error) { close(closed) })
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("the connection was not closed")
	}
	// The download copy is the one that may report; give it its turn.
	require.Never(t, func() bool {
		inbound.access.Lock()
		defer inbound.access.Unlock()
		return len(inbound.failures) > 0
	}, 200*time.Millisecond, 10*time.Millisecond)
	_, err := remote.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.ErrClosedPipe)
}

func TestAFailureAfterTheDialIsReportedToAnInboundThatHasNotAnswered(t *testing.T) {
	refused := errors.New("every group refused")
	t.Run("reported", func(t *testing.T) {
		client, server := net.Pipe()
		defer client.Close()
		inbound := &lazyReply{Conn: server}
		runDeferred(t, inbound, refused)
		require.Equal(t, []error{refused}, inbound.failures)
	})
	t.Run("a wait that ran out is one", func(t *testing.T) {
		client, server := net.Pipe()
		defer client.Close()
		inbound := &lazyReply{Conn: server}
		runDeferred(t, inbound, context.DeadlineExceeded)
		require.Len(t, inbound.failures, 1)
	})
	t.Run("not once this end closed it", func(t *testing.T) {
		client, server := net.Pipe()
		defer client.Close()
		inbound := &lazyReply{Conn: server}
		runDeferred(t, inbound, net.ErrClosed)
		require.Empty(t, inbound.failures)
	})
	t.Run("not to an inbound that answered at the dial", func(t *testing.T) {
		client, server := net.Pipe()
		defer client.Close()
		inbound := &answeredReply{lazyReply{Conn: server}}
		runDeferred(t, inbound, refused)
		require.Empty(t, inbound.failures)
	})
}
