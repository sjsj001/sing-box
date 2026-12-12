package naive

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/listener"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/route"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
)

// closeSignalConn is route's end of a TCP connection to a destination, which
// says when it is closed. It keeps CloseWrite, so that route half-closes it
// when the client's upload ends instead of closing it.
type closeSignalConn struct {
	*net.TCPConn
	once   sync.Once
	closed chan struct{}
}

func (c *closeSignalConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return c.TCPConn.Close()
}

// tcpPair returns both ends of a loopback TCP connection: route's, which says
// when it is closed, and the destination's.
func tcpPair(t *testing.T) (*closeSignalConn, net.Conn) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	local, err := net.Dial("tcp", listener.Addr().String())
	require.NoError(t, err)
	far, err := listener.Accept()
	require.NoError(t, err)
	t.Cleanup(func() {
		local.Close()
		far.Close()
	})
	return &closeSignalConn{TCPConn: local.(*net.TCPConn), closed: make(chan struct{})}, far
}

// endedRouter is tunnelRouter, which routes through route.ConnectionManager,
// that also says when the router's onClose has run.
type endedRouter struct {
	tunnelRouter
	ended chan error
}

func (r endedRouter) RouteConnectionEx(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	r.tunnelRouter.RouteConnectionEx(ctx, conn, metadata, func(err error) {
		onClose(err)
		r.ended <- err
	})
}

// halfClosedTunnel is an authenticated h2 tunnel, stream 1, whose client has
// sent its upload and END_STREAM, and whose destination has read that upload
// to its end and says nothing.
type halfClosedTunnel struct {
	conn        net.Conn
	framer      *http2.Framer
	write       func(frame func() error)
	remote      *closeSignalConn
	destination net.Conn
	ended       chan error
	// download is what the server sends on stream 1, padding and all.
	download *io.PipeReader
}

func openHalfClosedTunnel(t *testing.T, path h2Path) *halfClosedTunnel {
	t.Helper()
	remote, destination := tcpPair(t)
	uploaded := make(chan []byte, 1)
	go func() {
		data, _ := io.ReadAll(destination)
		uploaded <- data
	}()
	ended := make(chan error, 1)
	inbound, _ := fallbackInbound(t)
	inbound.router = endedRouter{
		tunnelRouter: tunnelRouter{manager: route.NewConnectionManager(context.Background(), log.NewNOPFactory().Logger()), remote: remote},
		ended:        ended,
	}
	inbound.listener = listener.New(listener.Options{}) // only for its options; never started
	conn := dialH2(t, inbound, path)
	framer := h2Preface(t, conn)
	framer.ReadMetaHeaders = hpack.NewDecoder(4096, nil)

	var writing sync.Mutex
	write := func(frame func() error) {
		t.Helper()
		writing.Lock()
		defer writing.Unlock()
		require.NoError(t, frame())
	}
	statuses := make(chan string, 1)
	frames := make(chan []byte, 64)
	go func() {
		defer close(frames)
		for {
			frame, err := framer.ReadFrame()
			if err != nil {
				return
			}
			switch frame := frame.(type) {
			case *http2.SettingsFrame:
				if !frame.IsAck() {
					writing.Lock()
					_ = framer.WriteSettingsAck()
					writing.Unlock()
				}
			case *http2.MetaHeadersFrame:
				statuses <- frame.PseudoValue("status")
			case *http2.DataFrame:
				if frame.StreamID == 1 && len(frame.Data()) > 0 {
					frames <- bytes.Clone(frame.Data())
				}
			}
		}
	}()
	download, downloadWriter := io.Pipe()
	t.Cleanup(func() { download.Close() })
	go func() {
		for data := range frames {
			if _, err := downloadWriter.Write(data); err != nil {
				break
			}
		}
		downloadWriter.Close()
	}()

	var block bytes.Buffer
	encoder := hpack.NewEncoder(&block)
	for _, field := range []hpack.HeaderField{
		{Name: ":method", Value: http.MethodConnect},
		{Name: ":authority", Value: "example.com:443"},
		{Name: "padding", Value: "x"},
		{Name: "proxy-authorization", Value: "Basic dXNlcjpzZWNyZXQ="},
	} {
		require.NoError(t, encoder.WriteField(field))
	}
	write(func() error {
		return framer.WriteHeaders(http2.HeadersFrameParam{StreamID: 1, BlockFragment: block.Bytes(), EndHeaders: true})
	})
	select {
	case status := <-statuses:
		require.Equal(t, "200", status)
	case <-time.After(5 * time.Second):
		t.Fatal("the tunnel was never answered")
	}
	var padding paddingConn
	var upload bytes.Buffer
	_, err := padding.writeWithPadding(&upload, []byte("hello"))
	require.NoError(t, err)
	write(func() error { return framer.WriteData(1, false, upload.Bytes()) })
	write(func() error { return framer.WriteData(1, true, nil) })
	select {
	case data := <-uploaded:
		require.Equal(t, "hello", string(data))
	case <-time.After(5 * time.Second):
		t.Fatal("the client's half-close never reached the destination")
	}
	return &halfClosedTunnel{
		conn:        conn,
		framer:      framer,
		write:       write,
		remote:      remote,
		destination: destination,
		ended:       ended,
		download:    download,
	}
}

// requireEnded fails unless the tunnel lets go of its remote, and route's
// copies end, within two seconds.
func (tunnel *halfClosedTunnel) requireEnded(t *testing.T) {
	t.Helper()
	select {
	case <-tunnel.remote.closed:
	case <-time.After(2 * time.Second):
		t.Fatal("the remote outlived the tunnel's client")
	}
	select {
	case <-tunnel.ended:
	case <-time.After(2 * time.Second):
		t.Fatal("the remote was closed but route's copies never ended")
	}
}

// A client that half-closed its tunnel and then went away, by resetting the
// stream or dropping the connection, left route's download copy waiting on a
// silent destination: closing the request body ends only an upload still in
// progress. The tunnel held its remote, a chain lease and, on a relay, the
// next hop's stream for as long as the destination stayed silent.
func TestAHalfClosedTunnelEndsWithItsClient(t *testing.T) {
	everyPath(t, func(t *testing.T, path h2Path) {
		t.Run("stream reset", func(t *testing.T) {
			tunnel := openHalfClosedTunnel(t, path)
			tunnel.write(func() error { return tunnel.framer.WriteRSTStream(1, http2.ErrCodeCancel) })
			tunnel.requireEnded(t)
		})
		t.Run("connection dropped", func(t *testing.T) {
			tunnel := openHalfClosedTunnel(t, path)
			tunnel.conn.Close()
			tunnel.requireEnded(t)
		})
	})
}

// The client's half-close alone ends nothing: what the destination says after
// it still reaches the client.
func TestAHalfClosedTunnelWhoseClientStaysStillDelivers(t *testing.T) {
	everyPath(t, func(t *testing.T, path h2Path) {
		tunnel := openHalfClosedTunnel(t, path)
		select {
		case <-tunnel.remote.closed:
			t.Fatal("the remote was closed while the client was still there")
		case <-time.After(300 * time.Millisecond):
		}
		_, err := tunnel.destination.Write([]byte("answer"))
		require.NoError(t, err)
		received := make(chan []byte, 1)
		go func() {
			var padding paddingConn
			data := make([]byte, len("answer"))
			n, _ := io.ReadFull(readerFunc(func(p []byte) (int, error) {
				return padding.readWithPadding(tunnel.download, p)
			}), data)
			received <- data[:n]
		}()
		select {
		case data := <-received:
			require.Equal(t, "answer", string(data))
		case <-time.After(5 * time.Second):
			t.Fatal("the destination's answer never reached the client")
		}
		// The destination ending its side ends the tunnel as before.
		require.NoError(t, tunnel.destination.Close())
		select {
		case <-tunnel.ended:
		case <-time.After(5 * time.Second):
			t.Fatal("the tunnel outlived its destination")
		}
	})
}

// A request can end while route is still dialing: the remote that arrives
// after it is closed at once, and one already there is closed by the end.
func TestARequestThatEndsDuringTheDialClosesTheRemoteWhenItArrives(t *testing.T) {
	t.Run("request ends first", func(t *testing.T) {
		remote, _ := tcpPair(t)
		conn := &naiveH2Conn{}
		conn.abort()
		require.NoError(t, conn.ConnHandshakeSuccess(remote))
		select {
		case <-remote.closed:
		default:
			t.Fatal("a remote dialed for a request that had ended was kept")
		}
	})
	t.Run("remote arrives first", func(t *testing.T) {
		remote, _ := tcpPair(t)
		conn := &naiveH2Conn{}
		require.NoError(t, conn.ConnHandshakeSuccess(remote))
		select {
		case <-remote.closed:
			t.Fatal("the remote was closed while its request was still on")
		default:
		}
		conn.abort()
		select {
		case <-remote.closed:
		default:
			t.Fatal("the remote outlived its request")
		}
	})
}
