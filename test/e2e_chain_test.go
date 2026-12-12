//go:build with_naive_outbound

package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	snell "github.com/sagernet/sing-snell"

	"github.com/stretchr/testify/require"
)

// Scenario experiments over the e2e harness. They assert only that the
// harness works (the baseline connection completes); the behaviour under
// study is printed as E2E-METRIC lines.

// e2eHealthNeedles are the core log lines about member health and failover.
var e2eHealthNeedles = []string{"member ", "failed over", "set aside", "unanswered", "is silent", "re-racing", "group ", "lifting"}

// e2eLogSince prints the core's log lines since a moment that contain any
// needle, stamped with their offset from it.
func e2eLogSince(t *testing.T, c *e2eChain, scenario string, since time.Time, needles ...string) []e2eLogLine {
	t.Helper()
	lines := c.Log.Grep(since, needles...)
	for _, line := range lines {
		text := line.Text
		if index := strings.Index(text, "outbound/smart[smart]: "); index >= 0 {
			text = text[index+len("outbound/smart[smart]: "):]
		}
		t.Logf("E2E-LOG scenario=%s at=+%s %s", scenario, e2eMs(line.At.Sub(since)), text)
	}
	return lines
}

func e2eHost(prefix string) string {
	return fmt.Sprintf("%s-%d.test", prefix, time.Now().UnixNano()%1000000)
}

// ------------------------------------------------------------------ S1

func TestE2EChainS1TTFB(t *testing.T) {
	const s = "S1"
	c := startE2EChain(t, e2eChainConfig{})
	c.Warm()
	host := e2eHost("s1")
	since := time.Now()
	first := c.Handshake(e2eTLSOptions{Host: host})
	require.NoError(t, first.Err, "harness: the first handshake must complete")
	time.Sleep(500 * time.Millisecond)
	e2eMetric(t, s, "first_handshake_ms", e2eMs(first.Elapsed), "new host, raced, chain warm; carried by %s; banner at %s; floor g1 handshake = 1 RTT = 2*(5+3)ms = 16ms",
		c.Group(first.Group), e2eMs(first.Banner))
	hellos, handshakes := c.Dest.Hellos(host), c.Dest.Handshakes(host)
	for i := range c.GroupTags {
		e2eMetric(t, s, "race_hellos_"+c.GroupTags[i], hellos[i], "ClientHellos for the new host at the destination through this exit during the first connection (completed handshakes %d)", handshakes[i])
	}
	for i := 2; i <= 10; i++ {
		r := c.Handshake(e2eTLSOptions{Host: host})
		require.NoError(t, r.Err, "harness: a decided handshake must complete")
		e2eMetric(t, s, fmt.Sprintf("decided_handshake_%02d_ms", i), e2eMs(r.Elapsed), "fresh snell connection; carried by %s", c.Group(r.Group))
	}
	for i := 1; i <= 5; i++ {
		r := c.Handshake(e2eTLSOptions{Host: host, Reuse: true})
		require.NoError(t, r.Err)
		e2eMetric(t, s, fmt.Sprintf("decided_reuse_handshake_%02d_ms", i), e2eMs(r.Elapsed), "snell reuse session (first one opens it); carried by %s", c.Group(r.Group))
	}
	e2eLogSince(t, c, s, since, "race "+host)
}

// ------------------------------------------------------------------ S2

func TestE2EChainS2SplitHello(t *testing.T) {
	t.Run("a-two-snell-writes", func(t *testing.T) { e2eSplitHello(t, "S2a", 600, false) })
	t.Run("b-plus-tcp-segments", func(t *testing.T) { e2eSplitHello(t, "S2b", 600, true) })
	t.Run("control-unsplit", func(t *testing.T) { e2eSplitHello(t, "S2ctl", 0, false) })
}

func e2eSplitHello(t *testing.T, s string, splitAt int, segments bool) {
	c := startE2EChain(t, e2eChainConfig{})
	c.Warm()
	if segments {
		// the first four client->core chunks of every connection go out as
		// 200-byte segments 2ms apart
		c.Client.SetSplit(4, 200, 2*time.Millisecond)
	}
	options := func(host string) e2eTLSOptions {
		return e2eTLSOptions{Host: host, SplitAt: splitAt, SplitGap: 5 * time.Millisecond, Cap: 15 * time.Second}
	}
	host := e2eHost("s2")
	since := time.Now()
	first := c.Handshake(options(host))
	require.NoError(t, first.Err, "harness: the first (raced) handshake must complete")
	time.Sleep(500 * time.Millisecond)
	e2eMetric(t, s, "first_handshake_ms", e2eMs(first.Elapsed), "new host, hello split at %d (0 = unsplit), tcp segments=%v; carried by %s", splitAt, segments, c.Group(first.Group))
	hellos, handshakes := c.Dest.Hellos(host), c.Dest.Handshakes(host)
	for i := range c.GroupTags {
		e2eMetric(t, s, "race_hellos_"+c.GroupTags[i], hellos[i], "ClientHellos through this exit during the race (completed %d); 1 on every exit means each probe carried it", handshakes[i])
	}
	for i := 2; i <= 4; i++ {
		r := c.Handshake(options(host))
		e2eMetric(t, s, fmt.Sprintf("decided_handshake_%02d_ms", i), e2eMs(r.Elapsed), "carried by %s outcome=%s", c.Group(r.Group), r.Outcome())
	}
	e2eLogSince(t, c, s, since, "race "+host)
	// Failover of a decided destination: the carrying exit now refuses it.
	carrier := first.Group
	require.GreaterOrEqual(t, carrier, 0)
	require.NoError(t, c.Remote[carrier].SetRefuse(true))
	since = time.Now()
	for i := 1; i <= 3; i++ {
		r := c.Handshake(options(host))
		e2eMetric(t, s, fmt.Sprintf("failover_%d_ms", i), e2eMs(r.Elapsed), "%s refuses the destination (closed port at its exit); outcome=%s carried by %s err=%s",
			c.Group(carrier), r.Outcome(), c.Group(r.Group), e2eDescribe(r.Err))
	}
	e2eLogSince(t, c, s, since, append([]string{host}, e2eHealthNeedles...)...)
}

// ------------------------------------------------------------------ S3

// e2eFailureExpect is what a failure case asserts: whether each stream
// fails, and the snell error code a reuse stream must carry (0: none
// asserted).
type e2eFailureExpect struct {
	ReuseCode byte
	FreshCode byte
}

func TestE2EChainS3FailureSurface(t *testing.T) {
	// 0x08 "host is unreachable" is what the core sends a reuse stream for
	// naive.ErrDestinationUnreachable: the exits' 502 for a refused port, an
	// unresolvable name, and a dial that ran out its 5s connect timeout.
	t.Run("a-new-refused", func(t *testing.T) {
		e2eFailureSurface(t, "S3a", "a1.refuse.test", "a2.refuse.test", nil, nil, 15*time.Second, e2eFailureExpect{ReuseCode: 0x08, FreshCode: 0x08})
	})
	t.Run("b-decided-refused", func(t *testing.T) {
		e2eFailureSurface(t, "S3b", "b1.test", "b2.test", func(c *e2eChain) {
			for _, host := range []string{"b1.test", "b2.test"} {
				group := c.Decide(host, 3)
				require.GreaterOrEqual(t, group, 0, "harness: %s must be decided first", host)
			}
			for _, link := range c.Remote {
				require.NoError(t, link.SetRefuse(true))
			}
		}, func(c *e2eChain) {
			for _, link := range c.Remote {
				require.NoError(t, link.SetRefuse(false))
			}
		}, 15*time.Second, e2eFailureExpect{ReuseCode: 0x08, FreshCode: 0x08})
	})
	t.Run("c-nxdomain", func(t *testing.T) {
		e2eFailureSurface(t, "S3c", "c1.nx.test", "c2.nx.test", nil, nil, 15*time.Second, e2eFailureExpect{ReuseCode: 0x08, FreshCode: 0x08})
	})
	t.Run("e-new-dial-hangs", func(t *testing.T) {
		e2eFailureSurface(t, "S3e", "e1.hang.test", "e2.hang.test", nil, nil, 15*time.Second, e2eFailureExpect{ReuseCode: 0x08, FreshCode: 0x08})
	})
	t.Run("d-silent", func(t *testing.T) {
		// The destination answers nothing and then closes: the code is
		// measured, not asserted.
		e2eFailureSurface(t, "S3d", "d1.silent.test", "d2.silent.test", nil, nil, 25*time.Second, e2eFailureExpect{})
	})
}

func e2eFailureSurface(t *testing.T, s, freshHost, reuseHost string, prepare, restore func(*e2eChain), limit time.Duration, expect e2eFailureExpect) {
	c := startE2EChain(t, e2eChainConfig{})
	c.Warm()
	// A reuse session up and idle before the failing stream.
	warm := c.Handshake(e2eTLSOptions{Host: "reuse-warm.test", Reuse: true})
	require.NoError(t, warm.Err, "harness: the reuse session must work before the case")
	if prepare != nil {
		prepare(c)
	}
	time.Sleep(200 * time.Millisecond)
	since := time.Now()
	var fresh, reuse e2eTLSResult
	var acceptedBefore, acceptedAfter int64
	report := func(mode string, r e2eTLSResult) {
		e2eMetric(t, s, mode+"_elapsed_ms", e2eMs(r.Elapsed), "host=%s outcome=%s stage=%s carried=%s", r.Host, r.Outcome(), r.Stage, c.Group(r.Group))
		e2eMetric(t, s, mode+"_first_read", e2eMs(r.FirstReadAt), "n=%d err=%s", r.FirstReadN, e2eDescribe(r.FirstReadErr))
		e2eMetric(t, s, mode+"_error", r.Outcome(), "%s", e2eDescribe(r.Err))
	}
	if s == "S3d" {
		// Both wait out the silence; run them side by side.
		acceptedBefore = c.Client.Accepted.Load()
		var wait sync.WaitGroup
		wait.Add(2)
		go func() { defer wait.Done(); fresh = c.Handshake(e2eTLSOptions{Host: freshHost, Cap: limit}) }()
		go func() {
			defer wait.Done()
			reuse = c.Handshake(e2eTLSOptions{Host: reuseHost, Reuse: true, Cap: limit})
		}()
		wait.Wait()
		acceptedBefore++ // the fresh stream's own connection
	} else {
		fresh = c.Handshake(e2eTLSOptions{Host: freshHost, Cap: limit})
		acceptedBefore = c.Client.Accepted.Load()
		reuse = c.Handshake(e2eTLSOptions{Host: reuseHost, Reuse: true, Cap: limit})
	}
	report("fresh", fresh)
	report("reuse", reuse)
	if restore != nil {
		restore(c)
	}
	time.Sleep(100 * time.Millisecond)
	next := c.Handshake(e2eTLSOptions{Host: "reuse-next.test", Reuse: true, Cap: 15 * time.Second})
	acceptedAfter = c.Client.Accepted.Load()
	e2eMetric(t, s, "reuse_session_survived", acceptedAfter == acceptedBefore && next.Err == nil,
		"next reuse stream outcome=%s; client->core connections opened for it: %d (0 = same session)", next.Outcome(), acceptedAfter-acceptedBefore)
	e2eLogSince(t, c, s, since, append([]string{freshHost, reuseHost}, e2eHealthNeedles...)...)

	require.Error(t, fresh.Err, "no group can carry %s: the fresh stream must fail", freshHost)
	require.False(t, fresh.CapHit, "the fresh stream must fail before the client's cap")
	require.Error(t, reuse.Err, "no group can carry %s: the reuse stream must fail", reuseHost)
	require.False(t, reuse.CapHit, "the reuse stream must fail before the client's cap")
	if expect.FreshCode != 0 {
		var serverError *snell.ServerResponseError
		require.ErrorAs(t, fresh.Err, &serverError, "a fresh stream gets a worded snell reply, not a bare close")
		require.Equal(t, expect.FreshCode, serverError.Code, "snell reply: %s", serverError.Message)
	}
	if expect.ReuseCode != 0 {
		var serverError *snell.ServerResponseError
		require.ErrorAs(t, reuse.Err, &serverError, "a reuse stream gets a worded snell reply, not a bare close")
		require.Equal(t, expect.ReuseCode, serverError.Code, "snell reply: %s", serverError.Message)
	}
	require.NoError(t, next.Err, "harness: a reuse stream must work after the case")
}

// ------------------------------------------------------------------ S4

// e2eAttempt is one connection of a stalled-path run.
func e2eAttempt(t *testing.T, c *e2eChain, s, name, host string, started time.Time, cap time.Duration) e2eTLSResult {
	begin := time.Now()
	r := c.Handshake(e2eTLSOptions{Host: host, Cap: cap})
	e2eMetric(t, s, name+"_ms", e2eMs(r.Elapsed), "opened at +%s outcome=%s stage=%s carried=%s err=%s",
		e2eMs(begin.Sub(started)), r.Outcome(), r.Stage, c.Group(r.Group), e2eDescribe(r.Err))
	return r
}

// e2eHedgeBound is the most a ClientHello connection to a decided
// destination may take when its group's path stalls before the CONNECT is
// answered: the hedge delay (clamped to 300ms..2s) plus the next group.
const e2eHedgeBound = 2 * time.Second

// e2eRequireRescued asserts that every connection of a stalled-carrier run
// completed elsewhere within e2eHedgeBound and that the core hedged, and
// reports the distribution.
func e2eRequireRescued(t *testing.T, c *e2eChain, s string, carrier int, since time.Time, results []e2eTLSResult) {
	t.Helper()
	var elapsed []time.Duration
	for i, r := range results {
		require.NoError(t, r.Err, "%s connection %d: %s", s, i+1, e2eDescribe(r.Err))
		require.Less(t, r.Elapsed, e2eHedgeBound, "%s connection %d took %s", s, i+1, e2eMs(r.Elapsed))
		require.NotEqual(t, carrier, r.Group, "%s connection %d completed on the stalled group", s, i+1)
		elapsed = append(elapsed, r.Elapsed)
	}
	min, p50, p95, max := e2eQuantiles(elapsed)
	e2eMetric(t, s, "rescued_ms", fmt.Sprintf("min=%s p50=%s p95=%s max=%s", e2eMs(min), e2eMs(p50), e2eMs(p95), e2eMs(max)), "n=%d", len(elapsed))
	hedged := c.Log.Grep(since, "hedged ")
	e2eMetric(t, s, "hedged_lines", len(hedged), "")
	require.NotEmpty(t, hedged, "the core must log the hedge")
}

// e2eAwaitLog waits up to limit for a core log line containing needle and
// reports when it came.
func e2eAwaitLog(t *testing.T, c *e2eChain, s, name string, since time.Time, limit time.Duration, needle string) bool {
	t.Helper()
	for time.Since(since) < limit {
		if lines := c.Log.Grep(since, needle); len(lines) > 0 {
			e2eMetric(t, s, name, "+"+e2eMs(lines[0].At.Sub(since)), "%s", lines[0].Text)
			return true
		}
		time.Sleep(50 * time.Millisecond)
	}
	e2eMetric(t, s, name, "none", "no %q within %s", needle, limit)
	return false
}

func TestE2EChainS4StalledConnect(t *testing.T) {
	const s = "S4"
	c := startE2EChain(t, e2eChainConfig{})
	c.Warm()
	host := e2eHost("s4")
	carrier := c.Decide(host, 3)
	require.GreaterOrEqual(t, carrier, 0, "harness: the destination must be decided")
	for range 2 {
		require.NoError(t, c.Handshake(e2eTLSOptions{Host: host}).Err)
	}
	// A second destination on the same group, for a plain-HTTP connection:
	// the hold after a hedge is per destination, so this one still goes
	// to the stalled group.
	rawHost := e2eHost("s4raw")
	require.Equal(t, carrier, c.Decide(rawHost, 3), "harness: the second destination must be on the same group")
	e2eMetric(t, s, "decided_group", c.Group(carrier), "sink counters per exit %v", c.Dest.Handshakes(host))
	stalled := time.Now()
	c.Local[carrier].Stall(e2eStallAll)
	var round []e2eTLSResult
	for i := 1; i <= 5; i++ {
		round = append(round, e2eAttempt(t, c, s, fmt.Sprintf("i_sequential_%d", i), host, stalled, 12*time.Second))
	}
	e2eLogSince(t, c, s+"i", stalled, e2eHealthNeedles...)
	if os.Getenv("E2E_VERBOSE") != "" {
		e2eLogSince(t, c, s+"i-all", stalled, "")
	}
	e2eMetric(t, s+"i", "passed_over_by_hedge", len(c.Log.Grep(stalled, "by=hedge")), "core lines with by=hedge (the hedges and the pass-overs that follow)")
	// The first connection pays the hedge delay; the hold after the hedge
	// sends the following ones straight to another group.
	e2eRequireRescued(t, c, s+"i", carrier, stalled, round[:1])
	for i, r := range round[1:] {
		require.NoError(t, r.Err, "connection %d", i+2)
		require.NotEqual(t, carrier, r.Group, "connection %d went to the stalled group", i+2)
		require.Less(t, r.Elapsed, 250*time.Millisecond, "connection %d took %s: it should not wait for the stalled group", i+2, e2eMs(r.Elapsed))
	}
	c.Local[carrier].Unstall()
	released := time.Now()
	defer func() {
		e2eLogSince(t, c, s+"ii-recovery", released, "reachable again", "is unreachable", "let back in")
	}()
	back := false
	for time.Since(released) < 25*time.Second {
		r := c.Handshake(e2eTLSOptions{Host: host, Cap: 5 * time.Second})
		if r.Err == nil && r.Group == carrier {
			back = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	e2eMetric(t, s, "ii_back_on_carrier", back, "%s carries the destination again %s after un-stalling (%s after the stall began)", c.Group(carrier), e2eMs(time.Since(released)), e2eMs(time.Since(stalled)))
	require.True(t, back, "the destination must come back to %s once its path does", c.Group(carrier))
	stalled = time.Now()
	c.Local[carrier].Stall(e2eStallAll)
	round = make([]e2eTLSResult, 5)
	var wait sync.WaitGroup
	for i := range 5 {
		wait.Add(1)
		go func() {
			defer wait.Done()
			round[i] = e2eAttempt(t, c, s, fmt.Sprintf("ii_concurrent_%d", i+1), host, stalled, 12*time.Second)
		}()
	}
	wait.Wait()
	e2eLogSince(t, c, s+"ii", stalled, e2eHealthNeedles...)
	if os.Getenv("E2E_VERBOSE") != "" {
		e2eLogSince(t, c, s+"ii-all", stalled, "")
	}
	e2eRequireRescued(t, c, s+"ii", carrier, stalled, round)

	// The unhedged class, last because it keeps the stalled group busy long
	// enough to have it condemned: a plain-HTTP opening is not a
	// ClientHello, to a destination still on the stalled group. Measured.
	rawStart := time.Now()
	raw := c.Raw(rawHost, "GET / HTTP/1.1\r\nHost: x\r\n\r\n", 35*time.Second)
	e2eMetric(t, s+"iii", "plain_http_ms", e2eMs(raw.Elapsed), "opened at +%s into the stall, outcome=%s carried=%s first_read=+%s err=%s",
		e2eMs(rawStart.Sub(stalled)), raw.Outcome(), c.Group(raw.Group), e2eMs(raw.FirstReadAt), e2eDescribe(raw.Err))
	e2eLogSince(t, c, s+"iii-http", rawStart, append([]string{rawHost}, e2eHealthNeedles...)...)
	e2eConnectionLog(t, c, s+"iii-http-conn", rawStart, rawHost)
}

// e2eConnectionLog prints every core line of the connection whose inbound
// line names host, found by its log id.
func e2eConnectionLog(t *testing.T, c *e2eChain, s string, since time.Time, host string) {
	for _, line := range c.Log.Grep(since, "inbound connection to "+host) {
		start := strings.Index(line.Text, "[")
		end := strings.Index(line.Text, " ")
		if start < 0 {
			continue
		}
		if rest := line.Text[start:]; strings.Contains(rest, " ") {
			end = start + strings.Index(rest, " ")
		}
		e2eLogSince(t, c, s, since, line.Text[start:end+1])
	}
}

// TestE2EChainS4StalledConcurrentFirst is round ii of S4 without its
// history: a fresh chain, decided, stalled once, then five concurrent
// connections.
func TestE2EChainS4StalledConcurrentFirst(t *testing.T) {
	e2eStalledConcurrentFirst(t)
}

// The session to the selected group's proxy is gone when its link goes quiet,
// so the first tunnel's stream never comes up. On loopback the bound on a leg
// coming up (derived from what the leg has cost) runs out before the hedge's
// delay does, and the connection fails over: no hedge is involved. What is
// asserted is the client's view, including that its second flight gets
// through: the banner comes only after the server has the client's Finished.
// (A write parked in the first tunnel across a hedge's adoption is covered in
// protocol/group, TestAWriteParkedOnTheFirstTunnelReturnsWhenABackupIsAdopted.)
func TestE2EChainS4StalledColdSession(t *testing.T) {
	const s = "S4cold"
	c := startE2EChain(t, e2eChainConfig{})
	c.Warm()
	host := e2eHost("s4k")
	carrier := c.Decide(host, 3)
	require.GreaterOrEqual(t, carrier, 0, "harness: the destination must be decided")
	stalled := time.Now()
	c.Local[carrier].Stall(e2eStallAll)
	c.Local[carrier].KillConnections()
	for i := 1; i <= 3; i++ {
		r := e2eAttempt(t, c, s, fmt.Sprintf("sequential_%d", i), host, stalled, 15*time.Second)
		e2eMetric(t, s, fmt.Sprintf("banner_%d_ms", i), e2eMs(r.Banner), "")
		require.NoError(t, r.Err, "%s connection %d: %s", s, i, e2eDescribe(r.Err))
		require.NotEqual(t, carrier, r.Group, "%s connection %d completed on the stalled group", s, i)
		require.Less(t, r.Banner, e2eHedgeBound, "%s connection %d: the client's second flight was held for %s", s, i, e2eMs(r.Banner))
	}
	e2eMetric(t, s, "hedged_lines", len(c.Log.Grep(stalled, "hedged ")), "")
	e2eMetric(t, s, "failed_over_lines", len(c.Log.Grep(stalled, "failed over ")), "")
	e2eLogSince(t, c, s, stalled, append([]string{host}, e2eHealthNeedles...)...)
}

// The class no hedge covers, alone on a member that has just gone quiet: an
// opening that is not a ClientHello. Its own wait suspects the member after
// 3s, and the member's condemnation ends the wait (it used to run to the
// settle bound, 30s, on a member condemned at 4s).
func TestE2EChainS4StalledPlainHTTP(t *testing.T) {
	const s = "S4http"
	c := startE2EChain(t, e2eChainConfig{})
	c.Warm()
	host := e2eHost("s4p")
	carrier := c.Decide(host, 3)
	require.GreaterOrEqual(t, carrier, 0, "harness: the destination must be decided")
	stalled := time.Now()
	c.Local[carrier].Stall(e2eStallAll)
	raw := c.Raw(host, "GET / HTTP/1.1\r\nHost: x\r\n\r\n", 35*time.Second)
	e2eMetric(t, s, "plain_http_ms", e2eMs(raw.Elapsed), "outcome=%s carried=%s err=%s", raw.Outcome(), c.Group(raw.Group), e2eDescribe(raw.Err))
	e2eAwaitLog(t, c, s, "member_condemned_at", stalled, 40*time.Second, "is unreachable")
	e2eLogSince(t, c, s, stalled, append([]string{host}, e2eHealthNeedles...)...)
	require.Less(t, raw.Elapsed, 12*time.Second, "the connection outlived its member's condemnation")
	if raw.Err == nil {
		require.NotEqual(t, carrier, raw.Group, "answered through the stalled group")
	}
	// And the next one does not go to the condemned member.
	next := c.Raw(host, "GET / HTTP/1.1\r\nHost: x\r\n\r\n", 10*time.Second)
	e2eMetric(t, s, "next_plain_http_ms", e2eMs(next.Elapsed), "outcome=%s carried=%s err=%s", next.Outcome(), c.Group(next.Group), e2eDescribe(next.Err))
	require.NoError(t, next.Err)
	require.NotEqual(t, carrier, next.Group)
}

func e2eStalledConcurrentFirst(t *testing.T) {
	const s = "S4ii-fresh"
	c := startE2EChain(t, e2eChainConfig{})
	c.Warm()
	host := e2eHost("s4c")
	carrier := c.Decide(host, 3)
	require.GreaterOrEqual(t, carrier, 0, "harness: the destination must be decided")
	e2eMetric(t, s, "decided_group", c.Group(carrier), "")
	stalled := time.Now()
	c.Local[carrier].Stall(e2eStallAll)
	round := make([]e2eTLSResult, 5)
	var wait sync.WaitGroup
	for i := range 5 {
		wait.Add(1)
		go func() {
			defer wait.Done()
			round[i] = e2eAttempt(t, c, s, fmt.Sprintf("concurrent_%d", i+1), host, stalled, 12*time.Second)
		}()
	}
	wait.Wait()
	e2eRequireRescued(t, c, s, carrier, stalled, round)
	// The quiet member is suspected at once and probed; report when it is
	// condemned.
	e2eAwaitLog(t, c, s, "member_condemned_at", stalled, 12*time.Second, "is unreachable")
	e2eLogSince(t, c, s, stalled, append([]string{"open TCP connection"}, e2eHealthNeedles...)...)
}

func TestE2EChainS4StalledRemote(t *testing.T) {
	// iii-a: the exit's dial to the destination hangs (the name resolves at
	// that exit to 127.0.0.2, which drops SYNs; the exit's connect timeout
	// is 5s). iii-b: the dial completes and the leg then carries nothing.
	t.Run("iii-a-dial-hangs", func(t *testing.T) { e2eDialHangs(t, false) })
	t.Run("iii-a2-dial-hangs-link", func(t *testing.T) { e2eDialHangs(t, true) })
	t.Run("iii-b-leg-stalled", func(t *testing.T) {
		// The CONNECT is answered and the destination's leg then carries
		// nothing, which the hedge does not cover by design: the silence
		// watch does, and at the end of its wait the handshake is offered
		// to the next group. Three in a row set the group aside.
		const s = "S4iii-b"
		c := startE2EChain(t, e2eChainConfig{})
		c.Warm()
		host := e2eHost("s4r")
		carrier := c.Decide(host, 3)
		require.GreaterOrEqual(t, carrier, 0, "harness: the destination must be decided")
		e2eMetric(t, s, "decided_group", c.Group(carrier), "")
		stalled := time.Now()
		c.Remote[carrier].Stall(e2eStallNew)
		for i := 1; i <= 5; i++ {
			r := e2eAttempt(t, c, s, fmt.Sprintf("sequential_%d", i), host, stalled, 12*time.Second)
			require.NoError(t, r.Err, "%s connection %d: %s", s, i, e2eDescribe(r.Err))
			require.NotEqual(t, carrier, r.Group, "%s connection %d completed on the stalled group", s, i)
			if i <= 3 {
				// The silence wait (3s + 2×RTT, at most 5s) and a handshake.
				require.Less(t, r.Elapsed, 6*time.Second, "%s connection %d took %s", s, i, e2eMs(r.Elapsed))
			} else {
				require.Less(t, r.Elapsed, 500*time.Millisecond, "%s connection %d, after the group was set aside, took %s", s, i, e2eMs(r.Elapsed))
			}
		}
		require.Len(t, c.Log.Grep(stalled, "by=rescue"), 3, "one rescue per strike")
		require.NotEmpty(t, c.Log.Grep(stalled, "set aside "+c.Group(carrier)))
		e2eLogSince(t, c, s, stalled, append([]string{host, "no answer to a handshake"}, e2eHealthNeedles...)...)
	})
}

// e2eDialHangs: the decided group's exit can no longer complete its dial to
// the destination, through DNS (127.0.0.2) or through the remote link.
func e2eDialHangs(t *testing.T, viaLink bool) {
	s := "S4iii-a"
	host := fmt.Sprintf("s4-%d.dyn.test", time.Now().UnixNano()%1000000)
	if viaLink {
		s, host = "S4iii-a2", e2eHost("s4h")
	}
	c := startE2EChain(t, e2eChainConfig{})
	c.Warm()
	carrier := c.Decide(host, 3)
	require.GreaterOrEqual(t, carrier, 0, "harness: the destination must be decided")
	e2eMetric(t, s, "decided_group", c.Group(carrier), "")
	stalled := time.Now()
	if viaLink {
		require.NoError(t, c.Remote[carrier].SetMode(e2eLinkBlackhole))
	} else {
		c.DNS[carrier].SetDyn([4]byte{127, 0, 0, 2}, false)
	}
	var round []e2eTLSResult
	for i := 1; i <= 5; i++ {
		round = append(round, e2eAttempt(t, c, s, fmt.Sprintf("sequential_%d", i), host, stalled, 12*time.Second))
	}
	e2eRequireRescued(t, c, s, carrier, stalled, round)
	e2eAwaitLog(t, c, s, "member_condemned_at", stalled, 12*time.Second, "is unreachable")
	e2eLogSince(t, c, s, stalled, append([]string{host}, e2eHealthNeedles...)...)
}

// ------------------------------------------------------------------ S8

func e2eQuantiles(values []time.Duration) (min, p50, p95, max time.Duration) {
	if len(values) == 0 {
		return
	}
	sorted := append([]time.Duration(nil), values...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	at := func(q float64) time.Duration { return sorted[int(q*float64(len(sorted)-1)+0.5)] }
	return sorted[0], at(0.5), at(0.95), sorted[len(sorted)-1]
}

// e2eBatch runs n handshakes to host, sequentially or all at once, and
// returns their durations and the groups that carried them.
func e2eBatch(t *testing.T, c *e2eChain, host string, n int, concurrent bool) ([]time.Duration, map[string]int, int) {
	results := make([]e2eTLSResult, n)
	if concurrent {
		var wait sync.WaitGroup
		for i := range n {
			wait.Add(1)
			go func() {
				defer wait.Done()
				results[i] = c.Handshake(e2eTLSOptions{Host: host, Cap: 15 * time.Second})
			}()
		}
		wait.Wait()
	} else {
		for i := range n {
			results[i] = c.Handshake(e2eTLSOptions{Host: host, Cap: 15 * time.Second})
		}
	}
	var elapsed []time.Duration
	groups := map[string]int{}
	failed := 0
	for _, r := range results {
		if r.Err != nil {
			failed++
			t.Logf("S8 failed connection: %s", e2eDescribe(r.Err))
			continue
		}
		elapsed = append(elapsed, r.Elapsed)
		groups[c.Group(r.Group)]++
	}
	return elapsed, groups, failed
}

func e2eReportBatch(t *testing.T, s, name string, elapsed []time.Duration, groups map[string]int, failed int) {
	t.Helper()
	min, p50, p95, max := e2eQuantiles(elapsed)
	e2eMetric(t, s, name+"_ttfb", fmt.Sprintf("p50=%s p95=%s max=%s", e2eMs(p50), e2eMs(p95), e2eMs(max)),
		"min=%s n=%d failed=%d groups=%v", e2eMs(min), len(elapsed), failed, groups)
}

func TestE2EChainS8SteadyState(t *testing.T) {
	t.Run("healthy", func(t *testing.T) {
		// No fault anywhere: the hedge must never fire.
		const s = "S8"
		c := startE2EChain(t, e2eChainConfig{})
		c.Warm()
		host := e2eHost("s8")
		require.GreaterOrEqual(t, c.Decide(host, 3), 0, "harness: the destination must be decided")
		since := time.Now()
		elapsed, groups, failed := e2eBatch(t, c, host, 200, false)
		e2eReportBatch(t, s, "sequential_200", elapsed, groups, failed)
		require.Zero(t, failed)
		elapsed, groups, failed = e2eBatch(t, c, host, 50, true)
		e2eReportBatch(t, s, "concurrent_50", elapsed, groups, failed)
		require.Zero(t, failed)
		hedged := e2eLogSince(t, c, s, since, "hedged ")
		e2eMetric(t, s, "hedged_lines", len(hedged), "must be 0 on a healthy path")
		require.Empty(t, hedged, "the hedge fired on a healthy path")
	})
	t.Run("g1-delay-raised", func(t *testing.T) {
		// g1's one-way delay goes from 5ms to 60ms behind smart's back: its
		// snapshot expects a faster CONNECT than g1 now gives. Measured only.
		const s = "S8slow"
		c := startE2EChain(t, e2eChainConfig{})
		c.Warm()
		host := e2eHost("s8s")
		carrier := c.Decide(host, 3)
		require.GreaterOrEqual(t, carrier, 0, "harness: the destination must be decided")
		elapsed, groups, failed := e2eBatch(t, c, host, 20, false)
		e2eReportBatch(t, s, "before_20", elapsed, groups, failed)
		since := time.Now()
		c.Local[0].SetOneWay(60 * time.Millisecond)
		elapsed, groups, failed = e2eBatch(t, c, host, 100, false)
		e2eReportBatch(t, s, "after_sequential_100", elapsed, groups, failed)
		elapsed, groups, failed = e2eBatch(t, c, host, 20, true)
		e2eReportBatch(t, s, "after_concurrent_20", elapsed, groups, failed)
		hedged := c.Log.Grep(since, "hedged ")
		e2eMetric(t, s, "hedged_lines", len(hedged), "after g1 went from 5ms to 60ms one-way")
		lines := e2eLogSince(t, c, s, since, "hedged ", "re-racing", "failed over", "switch", "member ", "race "+host)
		_ = lines
	})
}

// ------------------------------------------------------------------ S10

// TestE2EChainS10FalseHedge looks for hedges on a healthy but slow selected
// group: g1 at 50ms one-way (g2 80ms, g3 120ms, so g1 stays selected), its
// CONNECT round trip about 100ms, and each variant adds one kind of
// legitimate slowness. Measured only.
func TestE2EChainS10FalseHedge(t *testing.T) {
	t.Run("1-warm", func(t *testing.T) {
		e2eFalseHedge(t, "S10warm", e2eHost("s10w"), 0, nil, nil)
	})
	t.Run("2-cold-session", func(t *testing.T) {
		// g1's naive session is cut right before each connection: TCP, TLS
		// and h2 to the exit are set up again under it.
		e2eFalseHedge(t, "S10cold", e2eHost("s10c"), 0, nil, func(c *e2eChain) {
			c.Local[0].KillConnections()
			time.Sleep(20 * time.Millisecond)
		})
	})
	for _, delay := range []time.Duration{200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond} {
		t.Run(fmt.Sprint("3-dns-", delay), func(t *testing.T) {
			// One decided .dyn.test host; g1's exit resolves it again on
			// every dial (its DNS cache is off) and its resolver answers late.
			host := fmt.Sprintf("s10d-%d.dyn.test", time.Now().UnixNano()%1000000)
			e2eFalseHedge(t, fmt.Sprint("S10dns", delay.Milliseconds()), host, 0, func(c *e2eChain) {
				c.DNS[0].SetDelay(delay)
			}, nil)
		})
	}
	for _, delay := range []time.Duration{150 * time.Millisecond, 400 * time.Millisecond} {
		t.Run(fmt.Sprint("4-connect-", delay), func(t *testing.T) {
			// Decided while g1's exit connects at once; then its resolver puts
			// a SYN-dropping address first, so every dial g1's exit makes
			// spends delay (its connect_timeout) before it connects.
			host := fmt.Sprintf("s10k-%d.slow.test", time.Now().UnixNano()%1000000)
			e2eFalseHedge(t, fmt.Sprint("S10connect", delay.Milliseconds()), host, delay, func(c *e2eChain) {
				c.DNS[0].SetSlowConnect(true)
			}, nil)
		})
	}
}

func e2eFalseHedge(t *testing.T, s, host string, slowConnect time.Duration, setup, before func(*e2eChain)) {
	c := startE2EChain(t, e2eChainConfig{LocalDelay: []time.Duration{50 * time.Millisecond, 80 * time.Millisecond, 120 * time.Millisecond}, SlowConnect: slowConnect})
	c.Warm()
	carrier := c.Decide(host, 3)
	require.Equal(t, 0, carrier, "harness: g1 must be the selected group")
	for range 2 {
		require.NoError(t, c.Handshake(e2eTLSOptions{Host: host}).Err)
	}
	if setup != nil {
		setup(c)
	}
	queries := c.DNS[0].Queries.Load()
	since := time.Now()
	var elapsed []time.Duration
	groups := map[string]int{}
	for i := 1; i <= 30; i++ {
		if before != nil {
			before(c)
		}
		opened := time.Since(since)
		r := c.Handshake(e2eTLSOptions{Host: host, Cap: 15 * time.Second})
		e2eMetric(t, s, fmt.Sprintf("conn_%02d_ms", i), e2eMs(r.Elapsed), "opened at +%s outcome=%s carried=%s", e2eMs(opened), r.Outcome(), c.Group(r.Group))
		if r.Err == nil {
			elapsed = append(elapsed, r.Elapsed)
			groups[c.Group(r.Group)]++
		}
	}
	min, p50, p95, max := e2eQuantiles(elapsed)
	e2eMetric(t, s, "ttfb", fmt.Sprintf("p50=%s p95=%s max=%s", e2eMs(p50), e2eMs(p95), e2eMs(max)), "min=%s ok=%d/30 groups=%v", e2eMs(min), len(elapsed), groups)
	e2eMetric(t, s, "hedges_fired", len(c.Log.Grep(since, "hedged ")), "of 30 connections")
	e2eMetric(t, s, "by_hedge_lines", len(c.Log.Grep(since, "by=hedge")), "hedges plus pass-overs")
	e2eMetric(t, s, "verifying_lines", len(c.Log.Grep(since, "verifying")), "")
	e2eMetric(t, s, "unreachable_lines", len(c.Log.Grep(since, "is unreachable")), "")
	e2eMetric(t, s, "g1_dns_queries", c.DNS[0].Queries.Load()-queries, "queries g1's exit made during the 30 connections")
	e2eLogSince(t, c, s, since, "hedged ", "verifying", "is unreachable", "reachable again", "suspect", "re-racing", "set aside", "failed over", "race "+host)
	if measured := c.Log.Grep(since, "measured "+host); len(measured) > 0 {
		e2eMetric(t, s, "last_measured", len(measured), "%s", measured[len(measured)-1].Text)
	}
	e2eLogSince(t, c, s+"-passover", since, "by=hedge")
	if os.Getenv("E2E_VERBOSE") != "" {
		e2eLogSince(t, c, s+"-all", since, "")
	}
}

// ------------------------------------------------------------------ S11

// TestE2EChainS11Congestion: g1's core<->exit link is throttled to
// 150 KB/s and kept full by one bulk download while handshakes to two
// decided destinations on g1 arrive every 500ms. The member is delivering
// all along: it must never be condemned.
func TestE2EChainS11Congestion(t *testing.T) {
	e2eCongestion(t, "S11", 0)
}

// TestE2EChainS11CongestionSlowClient is the same with the download's client
// reading at half the link's rate, so that what the core reads for it has
// been waiting and proves nothing about the member (see replayConn.behind in
// protocol/group). The member may be taken out of service while it answers
// nothing in time. What it must not be is treated as dead: the download and
// every connection it carries finish on it, and it is back in service once
// it answers.
func TestE2EChainS11CongestionSlowClient(t *testing.T) {
	e2eCongestion(t, "S11slow", 75<<10)
}

// e2eCongestion is S11; clientRate is what the download's client reads per
// second, zero for as fast as it arrives.
func e2eCongestion(t *testing.T, s string, clientRate int) {
	const bulkSize = 4 << 20
	c := startE2EChain(t, e2eChainConfig{})
	c.Warm()
	hostA, hostB := e2eHost("s11a"), e2eHost("s11b")
	require.Equal(t, 0, c.Decide(hostA, 3), "harness: %s must be on g1", hostA)
	require.Equal(t, 0, c.Decide(hostB, 3), "harness: %s must be on g1", hostB)
	c.Local[0].SetRate(e2eUp, 150<<10)
	c.Local[0].SetRate(e2eDown, 150<<10)
	since := time.Now()
	type bulkResult struct {
		group   int
		n       int64
		elapsed time.Duration
		err     error
	}
	bulkDone := make(chan bulkResult, 1)
	go func() {
		r := c.Handshake(e2eTLSOptions{Host: hostA, Command: fmt.Sprint("GET ", bulkSize), Keep: true, Cap: 15 * time.Second})
		if r.Err != nil {
			bulkDone <- bulkResult{group: r.Group, elapsed: time.Since(since), err: r.Err}
			return
		}
		_ = r.Conn.SetDeadline(time.Now().Add(120 * time.Second))
		var n int64
		var err error
		if clientRate == 0 {
			n, err = io.CopyN(io.Discard, r.Reader, bulkSize)
		} else {
			chunk := make([]byte, clientRate/20)
			for n < bulkSize && err == nil {
				var read int
				read, err = r.Reader.Read(chunk)
				n += int64(read)
				time.Sleep(50 * time.Millisecond)
			}
			if n == bulkSize {
				err = nil
			}
		}
		r.Conn.Close()
		bulkDone <- bulkResult{group: r.Group, n: n, elapsed: time.Since(since), err: err}
	}()
	time.Sleep(time.Second)
	type probe struct {
		host   string
		opened time.Duration
		r      e2eTLSResult
	}
	probes := make([]probe, 40)
	var wait sync.WaitGroup
	for i := range 40 {
		host := hostA
		if i%2 == 1 {
			host = hostB
		}
		time.Sleep(time.Until(since.Add(time.Second + time.Duration(i)*500*time.Millisecond)))
		wait.Add(1)
		go func() {
			defer wait.Done()
			opened := time.Since(since)
			probes[i] = probe{host: host, opened: opened, r: c.Handshake(e2eTLSOptions{Host: host, Cap: 15 * time.Second})}
		}()
	}
	wait.Wait()
	var elapsed []time.Duration
	groups := map[string]int{}
	for i, p := range probes {
		label := "A"
		if p.host == hostB {
			label = "B"
		}
		e2eMetric(t, s, fmt.Sprintf("conn_%02d_%s_ms", i+1, label), e2eMs(p.r.Elapsed), "opened at +%s outcome=%s carried=%s err=%s",
			e2eMs(p.opened), p.r.Outcome(), c.Group(p.r.Group), e2eDescribe(p.r.Err))
		if p.r.Err == nil {
			elapsed = append(elapsed, p.r.Elapsed)
			groups[c.Group(p.r.Group)]++
		}
	}
	min, p50, p95, max := e2eQuantiles(elapsed)
	e2eMetric(t, s, "ttfb", fmt.Sprintf("p50=%s p95=%s max=%s", e2eMs(p50), e2eMs(p95), e2eMs(max)), "min=%s ok=%d/40 groups=%v", e2eMs(min), len(elapsed), groups)
	bulk := <-bulkDone
	e2eMetric(t, s, "bulk", bulk.err == nil && bulk.n == bulkSize, "%d of %d bytes on %s, ended at +%s err=%s",
		bulk.n, bulkSize, c.Group(bulk.group), e2eMs(bulk.elapsed), e2eDescribe(bulk.err))
	hedged := c.Log.Grep(since, "hedged ")
	unreachable := c.Log.Grep(since, "is unreachable")
	e2eMetric(t, s, "hedges_fired", len(hedged), "of 40 connections")
	e2eMetric(t, s, "by_hedge_lines", len(c.Log.Grep(since, "by=hedge")), "")
	e2eMetric(t, s, "unreachable_lines", len(unreachable), "must be 0 with a client that keeps up: the member is delivering")
	e2eMetric(t, s, "congested_lines", len(c.Log.Grep(since, "is congested")), "probes excused because the member was delivering")
	e2eMetric(t, s, "ended_lines", len(c.Log.Grep(since, "connections it was carrying")), "must be 0: nothing the member carries is ended")
	e2eLogSince(t, c, s, since, "hedged ", "verifying", "is unreachable", "reachable again", "congested", "re-racing", "set aside", "failed over", "carrying")
	require.NoError(t, bulk.err, "the download through the congested member was cut")
	require.EqualValues(t, bulkSize, bulk.n, "the download through the congested member was cut")
	require.Empty(t, c.Log.Grep(since, "connections it was carrying"), "connections of a member that was only congested were ended")
	if clientRate == 0 {
		require.Empty(t, unreachable, "a member delivering a bulk download was condemned")
		return
	}
	if len(unreachable) > 0 {
		e2eAwaitLog(t, c, s, "member_back_at", since, time.Since(since)+40*time.Second, "reachable again")
		require.NotEmpty(t, c.Log.Grep(since, "reachable again"), "a congested member taken out of service was not let back in")
	}
}

// ------------------------------------------------------------------ S13

// TestE2EChainS13NothingNewAnswered: g1's exit goes on carrying what it has
// and answers nothing new. Its dials hang, to the destination and to the
// addresses smart's probes ask for, while a download through it keeps
// arriving and its client keeps up. Neither S11 makes a probe of the member
// fail, so this is where the congestion excuse is held to: the probe's
// silence must be read as a member too busy to answer, for as long as a
// connection would wait for it, and whatever the member carries must outlive
// even the verdict that ends that patience.
func TestE2EChainS13NothingNewAnswered(t *testing.T) {
	e2eNothingNew(t, "S13", 0)
}

// TestE2EChainS13NothingNewAnsweredSlowClient is the same on a link that is
// not throttled, with the download's client taking 100 KB/s of it, and the
// exit answering again after ten seconds. What the core reads for that client was
// waiting, and proves nothing about the member (replayConn.behind in
// protocol/group): the member is out of service while it answers nothing,
// but it is not dead, and nothing it carries may be ended; once it answers
// it is back.
func TestE2EChainS13NothingNewAnsweredSlowClient(t *testing.T) {
	e2eNothingNew(t, "S13slow", 100<<10)
}

// e2eNothingNew is S13; clientRate is what the download's client reads per
// second, zero for as fast as it arrives.
func e2eNothingNew(t *testing.T, s string, clientRate int) {
	c := startE2EChain(t, e2eChainConfig{})
	c.Warm()
	hostA, hostB := e2eHost("s13a"), e2eHost("s13b")
	require.Equal(t, 0, c.Decide(hostA, 3), "harness: %s must be on g1", hostA)
	require.Equal(t, 0, c.Decide(hostB, 3), "harness: %s must be on g1", hostB)
	if clientRate == 0 {
		c.Local[0].SetRate(e2eDown, 300<<10)
	}

	// A connection that says and hears nothing until the end.
	idle := c.Handshake(e2eTLSOptions{Host: hostA, Keep: true, Command: "ECHO"})
	require.NoError(t, idle.Err)
	require.Equal(t, 0, idle.Group, "harness: the idle connection rides g1")
	defer idle.Conn.Close()

	// The download, read until the scenario stops it.
	bulk := c.Handshake(e2eTLSOptions{Host: hostA, Keep: true, Command: "GET 1000000000"})
	require.NoError(t, bulk.Err)
	require.Equal(t, 0, bulk.Group, "harness: the download rides g1")
	var bulkBytes atomic.Int64
	stop, bulkDone := make(chan struct{}), make(chan error, 1)
	go func() {
		chunk := make([]byte, 16<<10)
		if clientRate > 0 {
			chunk = make([]byte, clientRate/20)
		}
		for {
			select {
			case <-stop:
				bulkDone <- nil
				return
			default:
			}
			_ = bulk.Conn.SetReadDeadline(time.Now().Add(20 * time.Second))
			n, err := bulk.Reader.Read(chunk)
			bulkBytes.Add(int64(n))
			if err != nil {
				bulkDone <- err
				return
			}
			if clientRate > 0 {
				time.Sleep(50 * time.Millisecond)
			}
		}
	}()
	defer bulk.Conn.Close()

	// A slow client's backlog reaches the core once the buffers between
	// them are full.
	lead, hold := 2*time.Second, 38*time.Second
	if clientRate > 0 {
		lead, hold = 6*time.Second, 10*time.Second
	}
	time.Sleep(lead)
	before := bulkBytes.Load()
	since := time.Now()
	require.NoError(t, c.Probe[0].SetMode(e2eLinkBlackhole))
	require.NoError(t, c.Remote[0].SetMode(e2eLinkBlackhole))
	restored := false
	restore := func() {
		if !restored {
			restored = true
			require.NoError(t, c.Probe[0].SetMode(e2eLinkOpen))
			require.NoError(t, c.Remote[0].SetMode(e2eLinkOpen))
		}
	}
	defer restore()

	// What a device in use adds: a new handshake every 500ms, each of which
	// g1 leaves unanswered while its exit's dials hang.
	total := hold + 28*time.Second
	if clientRate == 0 {
		total = hold
	}
	var wait sync.WaitGroup
	groups := map[string]int{}
	var groupsAccess sync.Mutex
	for i := 0; time.Since(since) < total; i++ {
		if clientRate > 0 && time.Since(since) >= hold {
			restore()
		}
		wait.Add(1)
		go func() {
			defer wait.Done()
			r := c.Handshake(e2eTLSOptions{Host: hostB, Cap: 12 * time.Second})
			groupsAccess.Lock()
			groups[r.Outcome()+" "+c.Group(r.Group)]++
			groupsAccess.Unlock()
		}()
		time.Sleep(500 * time.Millisecond)
	}
	wait.Wait()
	close(stop)
	bulkErr := <-bulkDone

	congested := c.Log.Grep(since, "is congested")
	unreachable := c.Log.Grep(since, "is unreachable: next hop")
	refused := c.Log.Grep(since, "is unreachable: destination unreachable")
	back := c.Log.Grep(since, "reachable again")
	ended := c.Log.Grep(since, "connections it was carrying")
	e2eMetric(t, s, "new_handshakes", fmt.Sprint(groups), "opened while g1 answered nothing new")
	e2eMetric(t, s, "download_bytes_meanwhile", bulkBytes.Load()-before, "err=%s", e2eDescribe(bulkErr))
	e2eMetric(t, s, "congested_lines", len(congested), "probes excused because the member was delivering")
	if len(unreachable) > 0 {
		e2eMetric(t, s, "member_condemned_at", "+"+e2eMs(unreachable[0].At.Sub(since)), "%s", unreachable[0].Text)
	} else {
		e2eMetric(t, s, "member_condemned_at", "none", "on a probe left unanswered")
	}
	if len(refused) > 0 {
		e2eMetric(t, s, "member_refused_at", "+"+e2eMs(refused[0].At.Sub(since)), "%s", refused[0].Text)
	}
	if len(back) > 0 {
		e2eMetric(t, s, "member_back_at", "+"+e2eMs(back[0].At.Sub(since)), "the exit answered again at +%s", e2eMs(hold))
	}
	e2eMetric(t, s, "ended_lines", len(ended), "must be 0: nothing the member carries is ended")
	e2eLogSince(t, c, s, since, e2eHealthNeedles...)

	require.NoError(t, bulkErr, "the download through a member that still carried it was cut")
	require.Greater(t, bulkBytes.Load()-before, int64(1<<20), "the download stopped arriving")
	require.Empty(t, ended, "connections of a member that was not dead were ended")
	_ = idle.Conn.SetDeadline(time.Now().Add(10 * time.Second))
	_, err := fmt.Fprint(idle.Conn, "still here\n")
	require.NoError(t, err)
	line, err := idle.Reader.ReadString('\n')
	require.NoError(t, err, "the idle connection the member carried was ended")
	require.Equal(t, "still here\n", line)

	if clientRate == 0 {
		require.NotEmpty(t, congested, "a probe left unanswered by a member that was delivering was not excused")
		if len(unreachable) > 0 {
			require.Greater(t, unreachable[0].At.Sub(since), 25*time.Second,
				"a member that was delivering was condemned before the long probe had run out")
		}
		return
	}
	require.NotEmpty(t, unreachable, "a member answering nothing, with nothing known to arrive, stayed in service")
	require.Less(t, unreachable[0].At.Sub(since), 12*time.Second, "a member answering nothing stayed in service")
	require.NotEmpty(t, back, "a member that answered again was not let back in")
}

// TestE2EChainS13UploadFillsItsUplink: an upload through g1 over an uplink of
// 1 MB/s that queues four megabytes. Whatever is asked of g1 meanwhile waits
// behind what the upload has already written, longer than a probe does, and
// nothing comes back for the upload to show its member alive. What shows it
// is the uplink taking what it is given: the member must be excused as a
// congested one is, and nothing it carries ended.
func TestE2EChainS13UploadFillsItsUplink(t *testing.T) {
	const s, size = "S13up", 32 << 20
	// One session per member, so that everything asked of g1 shares the
	// upload's connection, as it shares its uplink when that is the queue.
	// The harness's links queue per connection, and the adaptive pool would
	// put a probe on a session of its own.
	c := startE2EChain(t, e2eChainConfig{MemberExtra: `"insecure_concurrency":1,`})
	c.Warm()
	hostA, hostB := e2eHost("s13u"), e2eHost("s13v")
	require.Equal(t, 0, c.Decide(hostA, 3), "harness: %s must be on g1", hostA)
	require.Equal(t, 0, c.Decide(hostB, 3), "harness: %s must be on g1", hostB)
	idle := c.Handshake(e2eTLSOptions{Host: hostA, Keep: true, Command: "ECHO"})
	require.NoError(t, idle.Err)
	require.Equal(t, 0, idle.Group, "harness: the idle connection rides g1")
	defer idle.Conn.Close()
	r := c.Handshake(e2eTLSOptions{Host: hostA, Command: fmt.Sprint("PUT ", size), Keep: true, Cap: 15 * time.Second})
	require.NoError(t, r.Err)
	require.Equal(t, 0, r.Group, "harness: the upload rides g1")
	defer r.Conn.Close()
	c.Local[0].SetRate(e2eUp, 1<<20)
	c.Local[0].SetQueue(e2eUp, 4<<20)

	since := time.Now()
	var moved atomic.Int64
	done := make(chan error, 1)
	go func() {
		_ = r.Conn.SetDeadline(time.Now().Add(120 * time.Second))
		chunk := make([]byte, 16<<10)
		for moved.Load() < size {
			n, err := r.Conn.Write(chunk[:min(int64(len(chunk)), size-moved.Load())])
			moved.Add(int64(n))
			if err != nil {
				done <- err
				return
			}
		}
		_, err := io.ReadFull(r.Reader, make([]byte, 3))
		done <- err
	}()

	// What a device in use adds: a new handshake every 500ms, whose CONNECT
	// g1 answers only once it has got past the upload.
	var wait sync.WaitGroup
	groups := map[string]int{}
	var groupsAccess sync.Mutex
	var err error
	for running := true; running; {
		wait.Add(1)
		go func() {
			defer wait.Done()
			h := c.Handshake(e2eTLSOptions{Host: hostB, Cap: 12 * time.Second})
			groupsAccess.Lock()
			groups[h.Outcome()+" "+c.Group(h.Group)]++
			groupsAccess.Unlock()
		}()
		select {
		case err = <-done:
			running = false
		case <-time.After(500 * time.Millisecond):
		}
	}
	elapsed := time.Since(since)
	wait.Wait()
	// A verdict reached as the upload ended is written a moment after it.
	time.Sleep(time.Second)

	congested := c.Log.Grep(since, "is congested")
	unreachable := c.Log.Grep(since, "is unreachable: next hop")
	ended := c.Log.Grep(since, "connections it was carrying")
	e2eMetric(t, s, "upload", fmt.Sprint(err == nil), "%d of %d bytes, acknowledged at +%s, err=%s", moved.Load(), size, e2eMs(elapsed), e2eDescribe(err))
	e2eMetric(t, s, "new_handshakes", fmt.Sprint(groups), "opened while the upload filled g1's uplink")
	e2eMetric(t, s, "congested_lines", len(congested), "probes excused because the member was taking what it was sent")
	if len(unreachable) > 0 {
		e2eMetric(t, s, "member_condemned_at", "+"+e2eMs(unreachable[0].At.Sub(since)), "%s", unreachable[0].Text)
	} else {
		e2eMetric(t, s, "member_condemned_at", "none", "")
	}
	e2eMetric(t, s, "ended_lines", len(ended), "must be 0: nothing the member carries is ended")
	e2eLogSince(t, c, s, since, e2eHealthNeedles...)

	require.NoError(t, err, "an upload its tunnel was still taking was ended")
	require.Equal(t, int64(size), moved.Load())
	require.Empty(t, unreachable, "a member taking an upload was condemned for the probe waiting behind it")
	require.Empty(t, ended, "connections of a member that was not dead were ended")
	require.NotEmpty(t, congested, "harness: no probe was left waiting behind the upload")
	_ = idle.Conn.SetDeadline(time.Now().Add(20 * time.Second))
	_, err = fmt.Fprint(idle.Conn, "still here\n")
	require.NoError(t, err)
	line, err := idle.Reader.ReadString('\n')
	require.NoError(t, err, "the idle connection the member carried was ended")
	require.Equal(t, "still here\n", line)
}

// ------------------------------------------------------------------ S9

// TestE2EChainS9Goroutines runs the hedging scenarios twice and counts
// goroutines around the second run, after the hedge's loser listening (up to
// 10s) has had time to end.
func TestE2EChainS9Goroutines(t *testing.T) {
	const s = "S9"
	body := func(t *testing.T) {
		e2eStalledConcurrentFirst(t)
		e2eDialHangs(t, false)
	}
	t.Run("warm-up", body)
	settle := func() int {
		time.Sleep(12 * time.Second)
		runtime.GC()
		return runtime.NumGoroutine()
	}
	before := settle()
	t.Run("measured", body)
	after := settle()
	for range 10 {
		if after <= before+2 {
			break
		}
		time.Sleep(time.Second)
		after = runtime.NumGoroutine()
	}
	e2eMetric(t, s, "goroutines", after-before, "before=%d after=%d (12s+ settle each)", before, after)
	if after > before+10 {
		path := filepath.Join(e2eProfileDir(t), "S9-goroutines.txt")
		file, err := os.Create(path)
		require.NoError(t, err)
		_ = pprof.Lookup("goroutine").WriteTo(file, 1)
		file.Close()
		t.Errorf("goroutines grew by %d across one run (dump: %s)", after-before, path)
	}
}

// ------------------------------------------------------------------ S12

// e2eEstablished is one connection of S12, opened before the stall.
type e2eEstablished struct {
	name  string
	ended atomic.Int64 // nanoseconds after the stall, 0 while it stands
	err   atomic.Value // string
	bytes atomic.Int64
}

func (e *e2eEstablished) end(stalled time.Time, err error) {
	if e.ended.CompareAndSwap(0, int64(time.Since(stalled))) {
		e.err.Store(e2eDescribe(err))
	}
}

// e2eEstablishedOptions is what S12 has open beside the connections every
// variant has.
type e2eEstablishedOptions struct {
	// Busy adds what a device in use adds: a new handshake to the same
	// destination every 500ms.
	Busy bool
	// Backlog adds a download whose reader is slower than its source, so
	// that the core holds megabytes for it and goes on handing them over
	// after the leg has gone dark.
	Backlog bool
	// Limit is how long after the stall each client waits.
	Limit time.Duration
}

// e2eEstablishedResult is when each of S12's connections ended, after the
// stall; a connection that outlasted the limit is absent.
type e2eEstablishedResult struct {
	Ended     map[string]time.Duration
	Condemned time.Duration // 0 when the member never was
	Chain     *e2eChain
	Carrier   int
	Stalled   time.Time
}

// e2eEstablishedRun opens connections that are past their first byte on the
// decided group (one exchanging lines, one idle, one downloading from a
// source slower than it reads, and a UDP flow that has been answered),
// stalls that group's leg under them and reports when each client learns its
// connection is gone.
func e2eEstablishedRun(t *testing.T, s string, o e2eEstablishedOptions) e2eEstablishedResult {
	c := startE2EChain(t, e2eChainConfig{})
	c.Warm()
	host := e2eHost("s12")
	carrier := c.Decide(host, 3)
	require.GreaterOrEqual(t, carrier, 0, "harness: the destination must be decided")
	e2eMetric(t, s, "decided_group", c.Group(carrier), "")
	limit := o.Limit

	open := func(command string) e2eTLSResult {
		r := c.Handshake(e2eTLSOptions{Host: host, Keep: true, Command: command})
		require.NoError(t, r.Err, "harness: an established connection must open")
		require.Equal(t, carrier, r.Group, "harness: established connections ride the decided group")
		return r
	}
	var stalledAt atomic.Int64
	sinceStall := func() time.Time { return time.Unix(0, stalledAt.Load()) }
	pingerEnd, idleEnd, udpEnd, dripEnd := &e2eEstablished{name: "pinger"}, &e2eEstablished{name: "idle"}, &e2eEstablished{name: "udp"}, &e2eEstablished{name: "drip"}
	backlogEnd := &e2eEstablished{name: "backlog"}
	conns := []*e2eEstablished{pingerEnd, idleEnd, udpEnd, dripEnd}
	var wait sync.WaitGroup

	// pinger: a line out, the same line back, every 400ms.
	pinger := open("ECHO")
	wait.Add(1)
	go func() {
		defer wait.Done()
		defer pinger.Conn.Close()
		for i := 0; ; i++ {
			_ = pinger.Conn.SetDeadline(time.Now().Add(limit))
			if _, err := fmt.Fprintf(pinger.Conn, "ping-%d\n", i); err != nil {
				pingerEnd.end(sinceStall(), err)
				return
			}
			if _, err := pinger.Reader.ReadString('\n'); err != nil {
				pingerEnd.end(sinceStall(), err)
				return
			}
			pingerEnd.bytes.Add(1)
			time.Sleep(400 * time.Millisecond)
		}
	}()
	// drip: a download whose source is slower than its reader, so what it
	// reads has just arrived.
	drip := open("DRIP")
	wait.Add(1)
	go func() {
		defer wait.Done()
		defer drip.Conn.Close()
		chunk := make([]byte, 16<<10)
		for {
			_ = drip.Conn.SetReadDeadline(time.Now().Add(limit))
			n, err := drip.Reader.Read(chunk)
			dripEnd.bytes.Add(int64(n))
			if err != nil {
				dripEnd.end(sinceStall(), err)
				return
			}
		}
	}()
	if o.Backlog {
		// backlog: a download whose reader is slower than its source. It
		// reads on after the stall, out of what the core holds for it, and
		// is given up at the limit.
		conns = append(conns, backlogEnd)
		download := open("GET 1000000000000")
		wait.Add(1)
		go func() {
			defer wait.Done()
			defer download.Conn.Close()
			chunk := make([]byte, 16<<10)
			for {
				_ = download.Conn.SetReadDeadline(time.Now().Add(limit))
				n, err := download.Reader.Read(chunk)
				backlogEnd.bytes.Add(int64(n))
				if err != nil {
					backlogEnd.end(sinceStall(), err)
					return
				}
				if at := stalledAt.Load(); at != 0 && time.Since(time.Unix(0, at)) > limit {
					backlogEnd.end(sinceStall(), os.ErrDeadlineExceeded)
					return
				}
				time.Sleep(20 * time.Millisecond)
			}
		}()
	}
	// idle: past its banner, saying and hearing nothing.
	idle := open("")
	wait.Add(1)
	go func() {
		defer wait.Done()
		defer idle.Conn.Close()
		_ = idle.Conn.SetReadDeadline(time.Now().Add(limit + 3*time.Second))
		_, err := idle.Reader.ReadByte()
		idleEnd.end(sinceStall(), err)
	}()
	// udp: a flow that has been answered, sending on.
	flow, err := c.UDPFlow(t.Context())
	require.NoError(t, err)
	_, udpGroup, err := flow.Exchange(host, "before", 5*time.Second)
	require.NoError(t, err, "harness: the UDP flow must be answered before the stall")
	require.Equal(t, carrier, udpGroup, "harness: the UDP flow rides the decided group")

	time.Sleep(1500 * time.Millisecond)
	stalled := time.Now()
	stalledAt.Store(stalled.UnixNano())
	c.Local[carrier].Stall(e2eStallAll)
	wait.Add(1)
	go func() {
		defer wait.Done()
		defer flow.Close()
		for i := 0; time.Since(stalled) < limit; i++ {
			_, _, err := flow.Exchange(host, fmt.Sprint("after-", i), 500*time.Millisecond)
			if err != nil && !errors.Is(err, os.ErrDeadlineExceeded) {
				udpEnd.end(stalled, err)
				return
			}
			if err == nil {
				udpEnd.bytes.Add(1)
			}
		}
		udpEnd.end(stalled, os.ErrDeadlineExceeded)
	}()
	if o.Busy {
		wait.Add(1)
		go func() {
			defer wait.Done()
			for i := 0; time.Since(stalled) < limit-2*time.Second; i++ {
				r := c.Handshake(e2eTLSOptions{Host: host, Cap: 12 * time.Second})
				if i < 3 || r.Err != nil {
					e2eMetric(t, s, fmt.Sprintf("new_%02d_ms", i), e2eMs(r.Elapsed), "opened beside the stall; outcome=%s carried=%s", r.Outcome(), c.Group(r.Group))
				}
				time.Sleep(500 * time.Millisecond)
			}
		}()
	}
	wait.Wait()
	result := e2eEstablishedResult{Ended: map[string]time.Duration{}, Chain: c, Carrier: carrier, Stalled: stalled}
	for _, e := range conns {
		at := time.Duration(e.ended.Load())
		text, _ := e.err.Load().(string)
		capHit := strings.Contains(text, "is=deadline")
		if !capHit {
			result.Ended[e.name] = at
		}
		e2eMetric(t, s, e.name+"_ended_ms", e2eMs(at), "after the stall; cap_hit=%v units=%d err=%s", capHit, e.bytes.Load(), text)
	}
	if lines := c.Log.Grep(stalled, "is unreachable: next hop"); len(lines) > 0 {
		result.Condemned = lines[0].At.Sub(stalled)
	}
	e2eAwaitLog(t, c, s, "member_condemned_at", stalled, time.Since(stalled)+100*time.Millisecond, "is unreachable: next hop")
	e2eLogSince(t, c, s, stalled, e2eHealthNeedles...)
	return result
}

// e2eRequireEnded fails unless each named connection of S12 was ended, and
// within the bound.
func e2eRequireEnded(t *testing.T, r e2eEstablishedResult, within time.Duration, names ...string) {
	t.Helper()
	for _, name := range names {
		at, ended := r.Ended[name]
		if !ended {
			t.Errorf("%s was still open when its client gave up: nothing told it that its member had gone dark", name)
		} else if at > within {
			t.Errorf("%s learned that its member had gone dark %s after the stall, want within %s", name, e2eMs(at), within)
		}
	}
}

// TestE2EChainS12Established: what a member going dark does to what it
// already carries, with something new still being opened through it. A leg
// gone dark fails nothing, so without help each connection waits for as long
// as its client does; before a condemnation ended what the member carried,
// the three TCP connections here waited 20 s for the transport to give the
// session up and the UDP flow as long.
func TestE2EChainS12EstablishedBusy(t *testing.T) {
	r := e2eEstablishedRun(t, "S12busy", e2eEstablishedOptions{Busy: true, Limit: 30 * time.Second})
	require.NotZero(t, r.Condemned, "the member whose leg went dark was never condemned")
	require.Less(t, r.Condemned, 10*time.Second, "the member whose leg went dark stayed in service")
	e2eRequireEnded(t, r, 10*time.Second, "pinger", "idle", "drip", "udp")
}

// TestE2EChainS12EstablishedQuiet is the same with nothing new opened: only
// what was already open can notice. Nothing did before a write into a
// carried connection was given three seconds to be answered; the heartbeat
// came round up to eighty seconds later.
func TestE2EChainS12EstablishedQuiet(t *testing.T) {
	r := e2eEstablishedRun(t, "S12quiet", e2eEstablishedOptions{Limit: 30 * time.Second})
	require.NotZero(t, r.Condemned, "the member whose leg went dark was never condemned")
	require.Less(t, r.Condemned, 12*time.Second, "the member whose leg went dark stayed in service")
	e2eRequireEnded(t, r, 12*time.Second, "pinger", "idle", "drip", "udp")
}

// TestE2EChainS12EstablishedBacklog adds a client slower than its download.
// What it goes on reading after the stall arrived before it, and read as the
// member still delivering it held the member in service for as long as the
// backlog lasted: 20.7 s with new connections beside it, 39.4 s without.
// The member must be out of service as fast as without the download. What it
// carries in silence is ended later than that, when the member is known to
// be dead and not behind a queue; see Smart.outlast.
func TestE2EChainS12EstablishedBacklog(t *testing.T) {
	r := e2eEstablishedRun(t, "S12backlog", e2eEstablishedOptions{Backlog: true, Limit: 50 * time.Second})
	require.NotZero(t, r.Condemned, "the member whose leg went dark was never condemned")
	require.Less(t, r.Condemned, 12*time.Second, "a backlog being read out kept a dead member in service")
	e2eRequireEnded(t, r, 45*time.Second, "pinger", "idle", "drip", "udp")
}

// TestE2EChainS12EstablishedUpload: the leg goes dark under an upload that
// was filling its uplink, after a probe has been excused for waiting behind
// it. Everything that excuses such a member (S13up) is evidence of the leg
// taking what it is given, and a leg gone dark takes nothing: the write the
// upload has out stays out, and the member has to be condemned as one that
// went quiet is, not kept for as long as an upload's queue is given.
func TestE2EChainS12EstablishedUpload(t *testing.T) {
	const s = "S12upload"
	c := startE2EChain(t, e2eChainConfig{MemberExtra: `"insecure_concurrency":1,`})
	c.Warm()
	hostA, hostB := e2eHost("s12u"), e2eHost("s12v")
	require.Equal(t, 0, c.Decide(hostA, 3), "harness: %s must be on g1", hostA)
	require.Equal(t, 0, c.Decide(hostB, 3), "harness: %s must be on g1", hostB)
	var stalledAt atomic.Int64
	type ending struct {
		after time.Duration
		err   error
	}
	sinceStall := func() time.Duration { return time.Since(time.Unix(0, stalledAt.Load())) }

	idle := c.Handshake(e2eTLSOptions{Host: hostA, Keep: true, Command: "ECHO"})
	require.NoError(t, idle.Err)
	require.Equal(t, 0, idle.Group, "harness: the idle connection rides g1")
	defer idle.Conn.Close()
	idleEnd := make(chan ending, 1)
	go func() {
		_ = idle.Conn.SetReadDeadline(time.Now().Add(150 * time.Second))
		_, err := idle.Reader.ReadByte()
		idleEnd <- ending{sinceStall(), err}
	}()

	upload := c.Handshake(e2eTLSOptions{Host: hostA, Command: "PUT 1000000000", Keep: true, Cap: 15 * time.Second})
	require.NoError(t, upload.Err)
	require.Equal(t, 0, upload.Group, "harness: the upload rides g1")
	defer upload.Conn.Close()
	c.Local[0].SetRate(e2eUp, 1<<20)
	c.Local[0].SetQueue(e2eUp, 4<<20)
	since := time.Now()
	uploadEnd := make(chan ending, 1)
	go func() {
		_ = upload.Conn.SetDeadline(time.Now().Add(150 * time.Second))
		chunk := make([]byte, 16<<10)
		for {
			if _, err := upload.Conn.Write(chunk); err != nil {
				uploadEnd <- ending{sinceStall(), err}
				return
			}
		}
	}()

	// What a device in use adds: a new handshake every 500ms.
	stop := make(chan struct{})
	var wait sync.WaitGroup
	groups := map[string]int{}
	var groupsAccess sync.Mutex
	wait.Add(1)
	go func() {
		defer wait.Done()
		for {
			select {
			case <-stop:
				return
			case <-time.After(500 * time.Millisecond):
			}
			wait.Add(1)
			go func() {
				defer wait.Done()
				h := c.Handshake(e2eTLSOptions{Host: hostB, Cap: 12 * time.Second})
				if stalledAt.Load() != 0 {
					groupsAccess.Lock()
					groups[h.Outcome()+" "+c.Group(h.Group)]++
					groupsAccess.Unlock()
				}
			}()
		}
	}()

	require.True(t, e2eAwaitLog(t, c, s, "excused_at", since, 30*time.Second, "is congested"),
		"harness: no probe was excused for waiting behind the upload")
	time.Sleep(2 * time.Second)
	stalled := time.Now()
	stalledAt.Store(stalled.UnixNano())
	c.Local[0].Stall(e2eStallAll)

	condemned := e2eAwaitLog(t, c, s, "member_condemned_at", stalled, 70*time.Second, "is unreachable: next hop")
	var condemnedAfter time.Duration
	if lines := c.Log.Grep(stalled, "is unreachable: next hop"); len(lines) > 0 {
		condemnedAfter = lines[0].At.Sub(stalled)
	}
	told := func(name string, end chan ending, limit time.Duration) (time.Duration, bool) {
		select {
		case e := <-end:
			e2eMetric(t, s, name+"_ended_ms", e2eMs(e.after), "after the stall; err=%s", e2eDescribe(e.err))
			return e.after, true
		case <-time.After(limit):
			e2eMetric(t, s, name+"_ended_ms", "never", "still open %s after the stall", e2eMs(time.Since(stalled)))
			return 0, false
		}
	}
	idleAfter, idleTold := told("idle", idleEnd, 5*time.Second)
	uploadAfter, uploadTold := told("upload", uploadEnd, 45*time.Second)
	close(stop)
	wait.Wait()
	e2eMetric(t, s, "new_handshakes", fmt.Sprint(groups), "opened after the stall")
	e2eLogSince(t, c, s, stalled, e2eHealthNeedles...)

	require.True(t, condemned, "the member whose leg went dark under an upload was never condemned")
	require.Less(t, condemnedAfter, 10*time.Second, "the member whose leg went dark under an upload stayed in service")
	require.True(t, idleTold, "the idle connection was not told that its member had gone dark")
	require.Less(t, idleAfter, 11*time.Second)
	require.True(t, uploadTold, "the upload was not told that its member had gone dark")
	require.Less(t, uploadAfter, 60*time.Second)
}

// TestE2EChainS12EstablishedAfterUpload: the leg goes dark three seconds
// after an upload through it was acknowledged, with nothing new opened
// through the member. For half a minute after an upload a silence may be its
// queue (smartMember.tailing), so this is what that patience costs when the
// member has died instead: it is noticed when the half minute is over, not
// after three seconds.
func TestE2EChainS12EstablishedAfterUpload(t *testing.T) {
	e2eAfterUpload(t, "S12after", false)
}

// TestE2EChainS12EstablishedAfterUploadBusy is the same with a new
// connection opened every 500ms throughout, which is what has a probe
// excused behind the upload while it runs and so keeps the member excused
// after it.
func TestE2EChainS12EstablishedAfterUploadBusy(t *testing.T) {
	e2eAfterUpload(t, "S12afterbusy", true)
}

func e2eAfterUpload(t *testing.T, s string, busy bool) {
	const size = 8 << 20
	c := startE2EChain(t, e2eChainConfig{MemberExtra: `"insecure_concurrency":1,`})
	c.Warm()
	hostA, hostB := e2eHost("s12w"), e2eHost("s12x")
	require.Equal(t, 0, c.Decide(hostA, 3), "harness: %s must be on g1", hostA)
	require.Equal(t, 0, c.Decide(hostB, 3), "harness: %s must be on g1", hostB)
	var stalledAt atomic.Int64
	type ending struct {
		after time.Duration
		err   error
	}
	sinceStall := func() time.Duration { return time.Since(time.Unix(0, stalledAt.Load())) }
	open := func(name string) e2eTLSResult {
		r := c.Handshake(e2eTLSOptions{Host: hostA, Keep: true, Command: "ECHO"})
		require.NoError(t, r.Err)
		require.Equal(t, 0, r.Group, "harness: the %s connection rides g1", name)
		t.Cleanup(func() { r.Conn.Close() })
		return r
	}

	// idle says and hears nothing; pinger sends a line a second and waits
	// for it to come back.
	idle, pinger := open("idle"), open("pinger")
	idleEnd, pingerEnd := make(chan ending, 1), make(chan ending, 1)
	go func() {
		_ = idle.Conn.SetReadDeadline(time.Now().Add(150 * time.Second))
		_, err := idle.Reader.ReadByte()
		idleEnd <- ending{sinceStall(), err}
	}()
	go func() {
		_ = pinger.Conn.SetDeadline(time.Now().Add(150 * time.Second))
		for {
			if _, err := fmt.Fprint(pinger.Conn, "ping\n"); err != nil {
				pingerEnd <- ending{sinceStall(), err}
				return
			}
			if _, err := pinger.Reader.ReadString('\n'); err != nil {
				pingerEnd <- ending{sinceStall(), err}
				return
			}
			time.Sleep(time.Second)
		}
	}()

	stop := make(chan struct{})
	var wait sync.WaitGroup
	if busy {
		wait.Add(1)
		go func() {
			defer wait.Done()
			for {
				select {
				case <-stop:
					return
				case <-time.After(500 * time.Millisecond):
				}
				wait.Add(1)
				go func() {
					defer wait.Done()
					c.Handshake(e2eTLSOptions{Host: hostB, Cap: 12 * time.Second})
				}()
			}
		}()
	}

	upload := c.Handshake(e2eTLSOptions{Host: hostA, Command: fmt.Sprint("PUT ", size), Keep: true, Cap: 15 * time.Second})
	require.NoError(t, upload.Err)
	require.Equal(t, 0, upload.Group, "harness: the upload rides g1")
	defer upload.Conn.Close()
	c.Local[0].SetRate(e2eUp, 1<<20)
	c.Local[0].SetQueue(e2eUp, 4<<20)
	since := time.Now()
	_ = upload.Conn.SetDeadline(time.Now().Add(60 * time.Second))
	chunk := make([]byte, 16<<10)
	for moved := 0; moved < size; {
		n, err := upload.Conn.Write(chunk[:min(len(chunk), size-moved)])
		require.NoError(t, err, "harness: the upload must complete")
		moved += n
	}
	_, err := io.ReadFull(upload.Reader, make([]byte, 3))
	require.NoError(t, err, "harness: the upload must be acknowledged")
	e2eMetric(t, s, "upload_acknowledged_at", "+"+e2eMs(time.Since(since)), "%d bytes", size)
	e2eMetric(t, s, "congested_lines", len(c.Log.Grep(since, "is congested")), "probes excused behind the upload while it ran")

	time.Sleep(3 * time.Second)
	stalled := time.Now()
	stalledAt.Store(stalled.UnixNano())
	c.Local[0].Stall(e2eStallAll)

	condemned := e2eAwaitLog(t, c, s, "member_condemned_at", stalled, 75*time.Second, "is unreachable: next hop")
	var condemnedAfter time.Duration
	if lines := c.Log.Grep(stalled, "is unreachable: next hop"); len(lines) > 0 {
		condemnedAfter = lines[0].At.Sub(stalled)
	}
	told := func(name string, end chan ending) (time.Duration, bool) {
		select {
		case e := <-end:
			e2eMetric(t, s, name+"_ended_ms", e2eMs(e.after), "after the stall; err=%s", e2eDescribe(e.err))
			return e.after, true
		case <-time.After(time.Until(stalled.Add(80 * time.Second))):
			e2eMetric(t, s, name+"_ended_ms", "never", "still open %s after the stall", e2eMs(time.Since(stalled)))
			return 0, false
		}
	}
	idleAfter, idleTold := told("idle", idleEnd)
	pingerAfter, pingerTold := told("pinger", pingerEnd)
	close(stop)
	wait.Wait()
	e2eLogSince(t, c, s, stalled, e2eHealthNeedles...)

	require.True(t, condemned, "the member whose leg went dark after an upload was never condemned")
	require.Less(t, condemnedAfter, 35*time.Second, "the member whose leg went dark after an upload stayed in service")
	require.True(t, idleTold, "the idle connection was not told that its member had gone dark")
	require.True(t, pingerTold, "the connection exchanging lines was not told that its member had gone dark")
	require.Less(t, max(idleAfter, pingerAfter), 36*time.Second)
}

// ------------------------------------------------------------------ S5

func TestE2EChainS5SlowThroughput(t *testing.T) {
	const s = "S5"
	const size = 1536 << 10
	c := startE2EChain(t, e2eChainConfig{})
	c.Local[0].SetRate(e2eUp, 150<<10)
	c.Local[0].SetRate(e2eDown, 150<<10)
	c.Warm()
	host := e2eHost("s5")
	carrier := c.Decide(host, 3)
	require.GreaterOrEqual(t, carrier, 0, "harness: the destination must be decided")
	e2eMetric(t, s, "decided_group", c.Group(carrier), "g1 lowest latency, its core<->exit link 150KB/s each way")
	since := time.Now()
	left := false
	for i := 1; i <= 8; i++ {
		start := time.Now()
		r := c.Handshake(e2eTLSOptions{Host: host, Command: fmt.Sprint("GET ", size), Keep: true, Cap: 10 * time.Second})
		if r.Err != nil {
			e2eMetric(t, s, fmt.Sprintf("download_%d", i), "error", "%s", e2eDescribe(r.Err))
			continue
		}
		if r.Group != 0 {
			left = true
		}
		_ = r.Conn.SetDeadline(start.Add(14 * time.Second))
		n, err := io.CopyN(io.Discard, r.Reader, size)
		r.Conn.Close()
		elapsed := time.Since(start)
		e2eMetric(t, s, fmt.Sprintf("download_%d_ms", i), e2eMs(elapsed), "1.5MB carried by %s: %d bytes, %.0f KB/s, handshake %s, err=%s",
			c.Group(r.Group), n, float64(n)/1024/elapsed.Seconds(), e2eMs(r.Elapsed), e2eDescribe(err))
	}
	e2eMetric(t, s, "left_g1", left, "")
	e2eLogSince(t, c, s, since, e2eHealthNeedles...)
}

// ------------------------------------------------------------------ S6

func TestE2EChainS6UDP(t *testing.T) {
	const s = "S6"
	c := startE2EChain(t, e2eChainConfig{})
	c.Warm()
	since := time.Now()
	exchange := func(name, host, note string) int {
		flow, err := c.UDPFlow(t.Context())
		require.NoError(t, err)
		defer flow.Close()
		rtt, group, err := flow.Exchange(host, "first", 5*time.Second)
		e2eMetric(t, s, name+"_first_reply_ms", e2eMs(rtt), "%s; answered through %s err=%v", note, c.Group(group), err)
		rtt2, group2, err := flow.Exchange(host, "second", 5*time.Second)
		e2eMetric(t, s, name+"_second_reply_ms", e2eMs(rtt2), "same flow; answered through %s err=%v", c.Group(group2), err)
		return group
	}
	exchange("i_no_tcp", e2eHost("u1"), "host with no TCP history (static ranking)")
	host := e2eHost("u2")
	tcpGroup := c.Decide(host, 3)
	require.GreaterOrEqual(t, tcpGroup, 0, "harness: the host's TCP must be decided")
	udpGroup := exchange("i_tcp_decided", host, fmt.Sprintf("host whose TCP was just decided on %s", c.Group(tcpGroup)))
	require.GreaterOrEqual(t, udpGroup, 0, "harness: the baseline UDP exchange must work")
	e2eLogSince(t, c, s+"i", since, "udp to", "packet to")

	stalled := time.Now()
	c.Local[udpGroup].Stall(e2eStallAll)
	var wait sync.WaitGroup
	for i := range 20 {
		wait.Add(1)
		go func() {
			defer wait.Done()
			time.Sleep(time.Until(stalled.Add(time.Duration(i) * time.Second)))
			opened := time.Since(stalled)
			flow, err := c.UDPFlow(t.Context())
			if err != nil {
				e2eMetric(t, s, fmt.Sprintf("ii_flow_%02d", i), "error", "opened at +%s: %v", e2eMs(opened), err)
				return
			}
			defer flow.Close()
			rtt, group, err := flow.Exchange(host, fmt.Sprint("flow-", i), 4*time.Second)
			outcome := "reply"
			if err != nil {
				outcome = "none"
			}
			e2eMetric(t, s, fmt.Sprintf("ii_flow_%02d_ms", i), e2eMs(rtt), "opened at +%s, %s stalled: %s through %s err=%v",
				e2eMs(opened), c.Group(udpGroup), outcome, c.Group(group), err)
		}()
	}
	wait.Wait()
	e2eLogSince(t, c, s+"ii", stalled, append([]string{"udp to", "packet to"}, e2eHealthNeedles...)...)
	if os.Getenv("E2E_VERBOSE") != "" {
		e2eLogSince(t, c, s+"ii-all", stalled.Add(16*time.Second), "")
	}
}

// ------------------------------------------------------------------ S7

func e2eProfileDir(t *testing.T) string {
	dir := os.Getenv("E2E_PROF_DIR")
	if dir == "" {
		dir = filepath.Join(os.TempDir(), "e2e-prof")
	}
	require.NoError(t, os.MkdirAll(dir, 0o755))
	return dir
}

func TestE2EChainS7BulkDownload(t *testing.T) { e2eBulk(t, "S7down", false) }
func TestE2EChainS7BulkUpload(t *testing.T)   { e2eBulk(t, "S7up", true) }

func e2eBulk(t *testing.T, s string, upload bool) {
	const size = 300 << 20
	c := startE2EChain(t, e2eChainConfig{NoLinks: true, LogLevel: "warn"})
	c.Warm()
	host := e2eHost("bulk")
	require.GreaterOrEqual(t, c.Decide(host, 3), 0)
	command := fmt.Sprint("GET ", size)
	if upload {
		command = fmt.Sprint("PUT ", size)
	}
	profilePath := filepath.Join(e2eProfileDir(t), s+".pprof")
	profile, err := os.Create(profilePath)
	require.NoError(t, err)
	defer profile.Close()
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	// 1000 Hz rather than 100: one run is about half a second.
	runtime.SetCPUProfileRate(1000)
	require.NoError(t, pprof.StartCPUProfile(profile))
	start := time.Now()
	r := c.Handshake(e2eTLSOptions{Host: host, Command: command, Keep: true, Cap: 15 * time.Second})
	require.NoError(t, r.Err)
	_ = r.Conn.SetDeadline(time.Now().Add(80 * time.Second))
	var moved int64
	if upload {
		chunk := make([]byte, 64<<10)
		for moved < size {
			n, err := r.Conn.Write(chunk[:min(int64(len(chunk)), size-moved)])
			moved += int64(n)
			if err != nil {
				break
			}
		}
		reply := make([]byte, 3)
		_, err = io.ReadFull(r.Reader, reply)
	} else {
		moved, err = io.CopyN(io.Discard, r.Reader, size)
	}
	elapsed := time.Since(start)
	pprof.StopCPUProfile()
	runtime.ReadMemStats(&after)
	r.Conn.Close()
	require.NoError(t, err, "harness: the transfer must complete")
	mb := float64(moved) / (1 << 20)
	e2eMetric(t, s, "throughput_MBps", fmt.Sprintf("%.1f", mb/elapsed.Seconds()), "%d MB in %s over one TLS connection, no links, core log warn, carried by %s",
		moved>>20, e2eMs(elapsed), c.Group(r.Group))
	e2eMetric(t, s, "alloc_bytes_per_MB", (after.TotalAlloc-before.TotalAlloc)/uint64(mb), "whole process (client, core, exits, destination), TotalAlloc delta")
	e2eMetric(t, s, "mallocs_per_MB", (after.Mallocs-before.Mallocs)/uint64(mb), "")
	e2eMetric(t, s, "gc_cycles", after.NumGC-before.NumGC, "")
	e2eMetric(t, s, "cpu_profile", profilePath, "go tool pprof -top -nodecount=45 %s", profilePath)
	if os.Getenv("E2E_PPROF_TOP") != "" {
		out, err := exec.Command("go", "tool", "pprof", "-top", "-nodecount=45", profilePath).CombinedOutput()
		if err == nil {
			t.Logf("pprof top:\n%s", out)
		}
	}
}
