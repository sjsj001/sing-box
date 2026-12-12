package group

import (
	"context"
	"sync"
	"time"

	N "github.com/sagernet/sing/common/network"
)

// A way out for a connection whose handshake the destination has left
// unanswered.
//
// The silence watch judges a group: three handshakes in a row unanswered
// through it, and it is set aside for the destination. The connections that
// earn those strikes got nothing for it. Each stayed on the tunnel that had
// gone quiet until its client gave up, so a destination an exit could connect
// to and not talk to (a filter on the exit's path that lets the SYN through, a
// site dropping a datacenter range at the TLS layer) cost three attempts in
// full before anything changed, and measured on a loopback chain that was 27
// seconds of every connection failing.
//
// So when a watch's wait runs out, the same ClientHello goes to the next best
// group, and if that tunnel delivers anything before the first one does, the
// connection moves onto it: what it delivered is handed to the caller first,
// and the quiet tunnel is closed. The opening is by construction one
// ClientHello that may arrive twice (the watch arms on nothing else; see
// armSilence), which is what makes a second send safe.
//
// It changes nothing about the judging. The strike is counted or not on what
// due finds, exactly as before, and a rescue is neither evidence for it nor
// against it; the backup is a connection of its own, watched in turn, and its
// answer is filed under its own group. No hold follows either: a group has to
// be tried to be struck, and one passed over after every rescue would never be
// set aside.
//
// What it costs is one dial and one duplicate ClientHello per silent
// handshake, at most once per connection, and for a destination that answers
// nobody a second silent tunnel for rescueTimeout.

const (
	// rescueTimeout bounds a rescue from its dial to the backup's first byte.
	rescueTimeout = raceDialTimeout
	// rescueBuffer is the most a backup's first read hands over.
	rescueBuffer = 16 * 1024
)

// rescuedWatch stands in replayConn.silence for a connection a rescue has
// moved, until a read has seen it: the read that was out on the tunnel left
// behind must not hand its result to the caller. See replayConn.Read.
var rescuedWatch = new(silenceWatch)

// rescue is one backup while it is out.
type rescue struct {
	cancel context.CancelFunc
	access sync.Mutex
	over   bool
	backup *replayConn
}

// stop calls the rescue off: the connection was closed, or the wait for the
// backup ran out.
func (r *rescue) stop() {
	r.access.Lock()
	r.over = true
	backup := r.backup
	r.backup = nil
	r.access.Unlock()
	r.cancel()
	if backup != nil {
		backup.Close()
	}
}

// rescuedConn is the backup a connection was moved onto, with what it had
// already delivered when it was.
type rescuedConn struct {
	*replayConn
	first []byte
}

func (c *rescuedConn) Read(p []byte) (int, error) {
	if len(c.first) > 0 {
		n := copy(p, c.first)
		if c.first = c.first[n:]; len(c.first) == 0 {
			c.first = nil
		}
		return n, nil
	}
	return c.replayConn.Read(p)
}

// rescue dials the next best group with the watched connection's ClientHello
// and moves the connection there if it delivers first.
func (w *silenceWatch) rescue() {
	c, s := w.conn, w.smart
	if c == nil || c.backup || s.rescueOff || len(s.groups) < 2 || !w.unheard() || c.saidMore.Load() {
		// c.backup: one backup for a connection, and no more. A backup that
		// hears nothing either is watched and judged like any connection,
		// but offering it on in turn would open a tunnel through every
		// group for each connection to a destination that answers nobody.
		return
	}
	ctx, cancel := context.WithCancel(s.ctx)
	defer cancel()
	r := &rescue{cancel: cancel}
	c.access.Lock()
	if c.closed || c.rescue != nil || c.silence.Load() != w {
		c.access.Unlock()
		return
	}
	c.rescue = r
	exclude := []string{c.group.tag}
	for tag := range c.exclude {
		exclude = append(exclude, tag)
	}
	c.access.Unlock()
	defer func() {
		c.access.Lock()
		if c.rescue == r {
			c.rescue = nil
		}
		c.access.Unlock()
	}()
	timeout := time.AfterFunc(rescueTimeout, r.stop)
	defer timeout.Stop()

	// As a hedge's backup is dialed: not onto a group set aside, and counted
	// only if it comes to carry the connection.
	backup, err := s.dialAnotherGroup(ctx, w.destination, w.key, w.group.tag, nil, true, exclude...)
	if err != nil {
		return
	}
	// Before anything can arm a watch on it.
	backup.backup = true
	r.access.Lock()
	if r.over {
		r.access.Unlock()
		backup.Close()
		return
	}
	r.backup = backup
	r.access.Unlock()

	first := make([]byte, rescueBuffer)
	var n int
	if _, err = backup.Write(w.hello); err == nil {
		n, _ = backup.Read(first)
	}
	if n == 0 || !w.adopt(r, backup, first[:n]) {
		r.stop()
		backup.Close()
	}
}

// adopt moves the connection onto a backup that has delivered, unless the
// first tunnel delivered meanwhile or the caller is gone.
func (w *silenceWatch) adopt(r *rescue, backup *replayConn, first []byte) bool {
	c, s := w.conn, w.smart
	c.access.Lock()
	r.access.Lock()
	over := r.over
	r.backup = nil
	r.access.Unlock()
	// Taking the watch is what decides against an answer on the first tunnel
	// arriving at this moment: its read takes the watch the same way.
	// A write since the answer went to the first tunnel only; see saidMore.
	if over || c.closed || c.saidMore.Load() || !c.silence.CompareAndSwap(w, rescuedWatch) {
		c.access.Unlock()
		return false
	}
	quiet := c.Conn
	if !c.readBy.IsZero() {
		_ = backup.SetReadDeadline(c.readBy)
	}
	if !c.writeBy.IsZero() {
		_ = backup.SetWriteDeadline(c.writeBy)
	}
	c.Conn = &rescuedConn{replayConn: backup, first: first}
	c.rescue = nil
	// The tunnel it is on now is the backup's member's to answer for.
	c.drop()
	c.access.Unlock()
	// Wakes the read waiting on it, which finds the mark and reads on.
	quiet.Close()

	switch backup.current().(type) {
	case *replayConn, *rescuedConn:
		// Moved on in turn, and counted where it ended up.
	default:
		s.countRequest(w.key, backup.group, backup.member, reasonRescue, N.NetworkTCP)
	}
	s.logger.Info("rescued ", w.destination, " from ", w.group.tag, " to ", backup.group.tag,
		" by=", reasonRescue, ": ", w.group.tag, "/", w.member.tag, " answered the CONNECT and left the handshake unanswered for ",
		time.Duration(time.Now().UnixNano()-w.armedAt).Round(time.Millisecond))
	return true
}
