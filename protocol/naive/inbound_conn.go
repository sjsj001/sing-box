package naive

import (
	"encoding/binary"
	"io"
	"math/rand"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/baderror"
	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
)

const paddingCount = 8

func generatePaddingHeader() string {
	paddingLen := rand.Intn(32) + 30
	padding := make([]byte, paddingLen)
	bits := rand.Uint64()
	for i := range 16 {
		padding[i] = "!#$()+<>?@[]^`{}"[bits&15]
		bits >>= 4
	}
	for i := 16; i < paddingLen; i++ {
		padding[i] = '~'
	}
	return string(padding)
}

type paddingConn struct {
	header           [3]byte
	headerRead       int
	readPadding      int
	writePadding     int
	readRemaining    int
	paddingRemaining int
}

func (p *paddingConn) readWithPadding(reader io.Reader, buffer []byte) (n int, err error) {
	if len(buffer) == 0 {
		return 0, nil
	}
	for {
		if p.readRemaining > 0 {
			n, err = reader.Read(buffer[:min(len(buffer), p.readRemaining)])
			p.readRemaining -= n
			return n, err
		}
		if p.paddingRemaining > 0 {
			// Reuse the caller's buffer for discarded bytes. A timeout can
			// split the padding just as it can split a header or payload.
			n, err = io.ReadFull(reader, buffer[:min(len(buffer), p.paddingRemaining)])
			p.paddingRemaining -= n
			if err != nil {
				return 0, err
			}
			continue
		}
		if p.readPadding == paddingCount {
			return reader.Read(buffer)
		}
		n, err = io.ReadFull(reader, p.header[p.headerRead:])
		p.headerRead += n
		if err != nil {
			return 0, err
		}
		p.readRemaining = int(binary.BigEndian.Uint16(p.header[:2]))
		p.paddingRemaining = int(p.header[2])
		p.headerRead = 0
		p.readPadding++
	}
}

func (p *paddingConn) writeWithPadding(writer io.Writer, data []byte) (n int, err error) {
	if p.writePadding < paddingCount {
		paddingSize := rand.Intn(256)
		buffer := buf.NewSize(3 + len(data) + paddingSize)
		defer buffer.Release()
		header := buffer.Extend(3)
		binary.BigEndian.PutUint16(header, uint16(len(data)))
		header[2] = byte(paddingSize)
		common.Must1(buffer.Write(data))
		common.Must(buffer.WriteZeroN(paddingSize))
		_, err = writer.Write(buffer.Bytes())
		if err == nil {
			n = len(data)
		}
		p.writePadding++
		return
	}
	return writer.Write(data)
}

func (p *paddingConn) writeBufferWithPadding(writer io.Writer, buffer *buf.Buffer) error {
	if p.writePadding < paddingCount {
		bufferLen := buffer.Len()
		if bufferLen > 65535 {
			_, err := p.writeChunked(writer, buffer.Bytes())
			return err
		}
		paddingSize := rand.Intn(256)
		header := buffer.ExtendHeader(3)
		binary.BigEndian.PutUint16(header, uint16(bufferLen))
		header[2] = byte(paddingSize)
		common.Must(buffer.WriteZeroN(paddingSize))
		p.writePadding++
	}
	return common.Error(writer.Write(buffer.Bytes()))
}

func (p *paddingConn) writeChunked(writer io.Writer, data []byte) (n int, err error) {
	for len(data) > 0 {
		limit := len(data)
		if p.writePadding < paddingCount {
			limit = 65535
		}
		size := min(len(data), limit)
		written, writeErr := p.writeWithPadding(writer, data[:size])
		n += written
		if writeErr != nil {
			return n, writeErr
		}
		if written != size {
			return n, io.ErrShortWrite
		}
		data = data[size:]
	}
	return
}

func (p *paddingConn) frontHeadroom() int {
	if p.writePadding < paddingCount {
		return 3
	}
	return 0
}

func (p *paddingConn) rearHeadroom() int {
	if p.writePadding < paddingCount {
		return 255
	}
	return 0
}

func (p *paddingConn) writerMTU() int {
	if p.writePadding < paddingCount {
		return 65535
	}
	return 0
}

func (p *paddingConn) readerReplaceable() bool {
	return p.readPadding == paddingCount && p.readRemaining == 0 && p.paddingRemaining == 0
}

func (p *paddingConn) writerReplaceable() bool {
	return p.writePadding == paddingCount
}

type naiveConn struct {
	net.Conn
	paddingConn
	*responder
}

func (c *naiveConn) Read(p []byte) (n int, err error) {
	n, err = c.readWithPadding(c.Conn, p)
	return n, wrapError(err)
}

func (c *naiveConn) Write(p []byte) (n int, err error) {
	if err = c.awaitServed(); err != nil {
		return 0, err
	}
	n, err = c.writeChunked(c.Conn, p)
	return n, wrapError(err)
}

func (c *naiveConn) WriteBuffer(buffer *buf.Buffer) error {
	defer buffer.Release()
	if err := c.awaitServed(); err != nil {
		return err
	}
	err := c.writeBufferWithPadding(c.Conn, buffer)
	return wrapError(err)
}

func (c *naiveConn) ConnHandshakeSuccess(conn net.Conn) error {
	return c.success(conn)
}

func (c *naiveConn) HandshakeSuccess() error {
	return c.success(nil)
}

func (c *naiveConn) HandshakeFailure(err error) error {
	if c.responder == nil {
		// Without a deferred response the reply is long gone, so fall back to
		// what the generic path would have done with a plain connection.
		if tcpConn, isTCPConn := common.Cast[interface{ SetLinger(int) error }](c.Conn); isTCPConn {
			tcpConn.SetLinger(0)
		}
		return nil
	}
	return c.failure(err)
}

func (c *naiveConn) FrontHeadroom() int      { return c.frontHeadroom() }
func (c *naiveConn) RearHeadroom() int       { return c.rearHeadroom() }
func (c *naiveConn) WriterMTU() int          { return c.writerMTU() }
func (c *naiveConn) Upstream() any           { return c.Conn }
func (c *naiveConn) ReaderReplaceable() bool { return c.readerReplaceable() }
func (c *naiveConn) WriterReplaceable() bool { return c.writerReplaceable() }

type naiveH2Conn struct {
	reader        io.Reader
	writer        io.Writer
	flusher       http.Flusher
	remoteAddress net.Addr
	// emptyReadWaits: reader is the HTTP/2 server's request body; see
	// waitReadable.
	emptyReadWaits bool
	// remote is what route dialed for this tunnel, handed over at
	// ConnHandshakeSuccess, so that abort can end the tunnel once its request
	// is over; see serveHTTP.
	remoteAccess sync.Mutex
	remote       net.Conn
	aborted      bool
	paddingConn
	*responder
}

func (c *naiveH2Conn) Read(p []byte) (n int, err error) {
	n, err = c.readWithPadding(c.reader, p)
	return n, wrapError(err)
}

func (c *naiveH2Conn) Write(p []byte) (n int, err error) {
	if err = c.awaitServed(); err != nil {
		return 0, err
	}
	n, err = c.writeChunked(c.writer, p)
	if err == nil {
		c.flusher.Flush()
	}
	return n, wrapError(err)
}

func (c *naiveH2Conn) WriteBuffer(buffer *buf.Buffer) error {
	defer buffer.Release()
	if err := c.awaitServed(); err != nil {
		return err
	}
	err := c.writeBufferWithPadding(c.writer, buffer)
	if err == nil {
		c.flusher.Flush()
	}
	return wrapError(err)
}

func (c *naiveH2Conn) ConnHandshakeSuccess(conn net.Conn) error {
	c.remoteAccess.Lock()
	aborted := c.aborted
	if !aborted {
		c.remote = conn
	}
	c.remoteAccess.Unlock()
	if aborted {
		// The request ended while the dial was in flight: the copies route
		// is about to start fail at once on the closed remote, quietly,
		// instead of one of them waiting on it.
		_ = conn.Close()
	}
	return c.success(conn)
}

// abort ends the tunnel's remote side once the request is over: the client's
// stream was reset or its connection is gone, so nothing more can reach the
// client, and a copy still waiting on the remote would wait for as long as the
// remote stays silent.
func (c *naiveH2Conn) abort() {
	c.remoteAccess.Lock()
	c.aborted = true
	remote := c.remote
	c.remoteAccess.Unlock()
	if remote != nil {
		_ = remote.Close()
	}
}

func (c *naiveH2Conn) HandshakeSuccess() error {
	return c.success(nil)
}

func (c *naiveH2Conn) HandshakeFailure(err error) error {
	return c.failure(err)
}

func wrapError(err error) error {
	err = baderror.WrapH2(err)
	if WrapError != nil {
		err = WrapError(err)
	}
	return err
}

func (c *naiveH2Conn) Close() error {
	return common.Close(c.reader, c.writer)
}

func (c *naiveH2Conn) LocalAddr() net.Addr                { return M.Socksaddr{} }
func (c *naiveH2Conn) RemoteAddr() net.Addr               { return c.remoteAddress }
func (c *naiveH2Conn) SetDeadline(t time.Time) error      { return os.ErrInvalid }
func (c *naiveH2Conn) SetReadDeadline(t time.Time) error  { return os.ErrInvalid }
func (c *naiveH2Conn) SetWriteDeadline(t time.Time) error { return os.ErrInvalid }
func (c *naiveH2Conn) NeedAdditionalReadDeadline() bool   { return true }
func (c *naiveH2Conn) UpstreamReader() any                { return c.reader }
func (c *naiveH2Conn) UpstreamWriter() any                { return c.writer }
func (c *naiveH2Conn) FrontHeadroom() int                 { return c.frontHeadroom() }
func (c *naiveH2Conn) RearHeadroom() int                  { return c.rearHeadroom() }
func (c *naiveH2Conn) WriterMTU() int                     { return c.writerMTU() }
func (c *naiveH2Conn) ReaderReplaceable() bool            { return c.readerReplaceable() }
func (c *naiveH2Conn) WriterReplaceable() bool            { return c.writerReplaceable() }
