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
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing-box"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/protocol/naive"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/protocol/socks"

	"github.com/stretchr/testify/require"
)

// probeThrough sends one smart heartbeat through a naive outbound of instance
// and returns what came back.
func probeThrough(t *testing.T, instance *box.Box, tag string) (naive.ConnMeasurement, error) {
	t.Helper()
	outbound, loaded := instance.Outbound().Outbound(tag)
	require.True(t, loaded, tag)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	conn, err := outbound.DialContext(naive.WithProbe(ctx), N.NetworkTCP, naive.ProbeDestination())
	if err != nil {
		return naive.ConnMeasurement{}, err
	}
	defer conn.Close()
	measured, isMeasured := conn.(naive.MeasuredConn)
	require.True(t, isMeasured)
	return measured.Measure(ctx)
}

func chainClients(t *testing.T, instance *box.Box, tag string) int {
	t.Helper()
	inbound, loaded := instance.Inbound().Get(tag)
	require.True(t, loaded, tag)
	return inbound.(interface{ ChainClients() int }).ChainClients()
}

// A client names the hops behind its first proxy: client → A → B → C →
// destination, with A and B rejecting everything their own routes see, so the
// only way anything arrives is out of C. Over h2 and h3, plain and through
// smart, TCP and UDP over TCP; heartbeats are answered at C; a hop A will not
// carry and a dead C are reported as A's next hop being unreachable; next-hop
// clients are pooled per (hop, rest of the chain) and closed when idle.
func TestNaiveDynamicChain(t *testing.T) {
	for _, quic := range []bool{false, true} {
		t.Run(fmt.Sprint("quic=", quic), func(t *testing.T) {
			caPem, certPem, keyPem := createSelfSignedCertificate(t, "127.0.0.1")
			caContent, err := os.ReadFile(caPem)
			require.NoError(t, err)
			caJSON, _ := json.Marshal(string(caContent))
			network, scheme := "tcp", "https"
			if quic {
				network, scheme = "udp", "quic"
			}
			inbound := func(tag string, port uint16, chain bool) string {
				// Every relay trusts the test CA for its next hops; only A
				// narrows where they may be. B and C allow any host.
				allowlist := ""
				if chain {
					allowlist = `"allowed_hosts":["127.0.0.1"],`
				}
				chainOption := fmt.Sprintf(`,"chain":{%s"certificate":[%s],"idle_timeout":"2s"}`, allowlist, caJSON)
				return fmt.Sprintf(`{"type":"naive","tag":%q,"listen":"127.0.0.1","listen_port":%d,"network":%q,
					"users":[{"username":"sekai","password":"pass,word"}],
					"tls":{"enabled":true,"certificate_path":%q,"key_path":%q}%s}`,
					tag, port, network, certPem, keyPem, chainOption)
			}
			hop := func(host string, port uint16) string {
				return fmt.Sprintf("%s://sekai:pass%%2Cword@%s:%d", scheme, host, port)
			}
			portA, portB, portC := c26Port(t), c26Port(t), c26Port(t)
			boxC := startC26Box(t, fmt.Sprintf(`{"log":{"level":"warn"},"inbounds":[%s],
				"outbounds":[{"type":"direct","tag":"direct"}],"route":{"final":"direct"}}`, inbound("in-c", portC, false)))
			// A relay's own rules let it reach its next hop's port and reject
			// everything else, the destination included: next hops are held
			// to the rules, and traffic can only leave at C.
			relay := func(tag string, port uint16, allowlist bool, next uint16) *box.Box {
				return startC26Box(t, fmt.Sprintf(`{"log":{"level":"warn"},"inbounds":[%s],
					"outbounds":[{"type":"direct","tag":"direct"}],
					"route":{"rules":[{"inbound":[%q],"port":[%d],"action":"route","outbound":"direct"},
						{"inbound":[%q],"action":"reject"}],"final":"direct"}}`, inbound(tag, port, allowlist), tag, next, tag))
			}
			// B carries chains with no allowlist: on by default, to any host.
			boxB := relay("in-b", portB, false, portC)
			boxA := relay("in-a", portA, true, portB)

			outbound := func(tag string, hops ...string) string {
				chain, _ := json.Marshal(hops)
				return fmt.Sprintf(`{"type":"naive","tag":%q,"server":"127.0.0.1","server_port":%d,"quic":%v,
					"username":"sekai","password":"pass,word","udp_over_tcp":{"enabled":true},"chain":%s,
					"tls":{"enabled":true,"certificate":[%s]}}`, tag, portA, quic, chain, caJSON)
			}
			plainPort, smartPort, shortPort := c26Port(t), c26Port(t), c26Port(t)
			client := startC26Box(t, fmt.Sprintf(`{"log":{"level":"warn"},"inbounds":[
					{"type":"mixed","tag":"m-plain","listen":"127.0.0.1","listen_port":%d},
					{"type":"mixed","tag":"m-short","listen":"127.0.0.1","listen_port":%d}],
				"outbounds":[%s,%s,%s,%s,%s,{"type":"direct","tag":"direct"}],
				"route":{"rules":[
					{"inbound":["m-plain"],"action":"route","outbound":"n-plain"},
					{"inbound":["m-short"],"action":"route","outbound":"n-short"}],"final":"direct"}}`,
				plainPort, shortPort,
				outbound("n-plain", hop("127.0.0.1", portB), hop("127.0.0.1", portC)),
				outbound("n-short", hop("127.0.0.1", portC)),
				outbound("n-evil", hop("127.0.0.2", portB), hop("127.0.0.1", portC)),
				outbound("n-deep", hop("127.0.0.1", portB), hop("127.0.0.1", portB), hop("127.0.0.1", portB),
					hop("127.0.0.1", portB), hop("127.0.0.1", portC)),
				outbound("n-a")))

			// The smart group probes through A and B on its own schedule, and a
			// probe of a cold member may take its whole 10s budget, holding the
			// pooled clients in use meanwhile. It lives in a box of its own,
			// closed before the pools are expected to go idle.
			smartClient := startC26Box(t, fmt.Sprintf(`{"log":{"level":"warn"},"inbounds":[
					{"type":"mixed","tag":"m-smart","listen":"127.0.0.1","listen_port":%d}],
				"outbounds":[%s,{"type":"smart","tag":"smart","groups":[{"tag":"g","outbounds":["n-smart"]}]}],
				"route":{"final":"smart"}}`,
				smartPort, outbound("n-smart", hop("127.0.0.1", portB), hop("127.0.0.1", portC))))

			t.Run("traffic leaves at the last hop", func(t *testing.T) {
				testSuit(t, plainPort, testPort)
			})
			t.Run("smart", func(t *testing.T) {
				testTCP(t, smartPort, testPort)
			})
			t.Run("heartbeat is answered at the last hop", func(t *testing.T) {
				measurement, err := probeThrough(t, client, "n-plain")
				require.NoError(t, err)
				require.True(t, measurement.HasSpan && measurement.HasRemote)
				require.Positive(t, measurement.ServerSpan, "A waited for B and C: answered by A it would be 0")
				require.Zero(t, measurement.RemoteDial, "and nothing was dialed at the end")
			})
			t.Run("next-hop clients are pooled", func(t *testing.T) {
				testTCP(t, plainPort, testPort)
				testTCP(t, smartPort, testPort)
				require.Equal(t, 1, chainClients(t, boxA, "in-a"), "one client to B with C behind it, shared")
				require.Equal(t, 1, chainClients(t, boxB, "in-b"))
			})
			t.Run("a hop A's own rules reject is refused", func(t *testing.T) {
				// A may reach B's port only; a chain that skips B is a CONNECT
				// to C from A, which A's rules reject.
				_, err := probeThrough(t, client, "n-short")
				require.True(t, errors.Is(err, naive.ErrNextHopUnreachable), "%v", err)
				require.Equal(t, 1, chainClients(t, boxA, "in-a"), "and nothing was built for it")
			})
			t.Run("without a chain the heartbeat is answered where the route ends", func(t *testing.T) {
				// A's own route rejects everything: a heartbeat with no hops
				// behind A is answered by A, exactly as an exit always has.
				measurement, err := probeThrough(t, client, "n-a")
				require.NoError(t, err)
				require.Zero(t, measurement.ServerSpan)
			})
			t.Run("a hop A does not allow is refused", func(t *testing.T) {
				_, err := probeThrough(t, client, "n-evil")
				require.True(t, errors.Is(err, naive.ErrNextHopUnreachable), "%v", err)
			})
			t.Run("a chain longer than max_hops is refused", func(t *testing.T) {
				_, err := probeThrough(t, client, "n-deep")
				require.True(t, errors.Is(err, naive.ErrNextHopUnreachable), "%v", err)
			})
			t.Run("idle clients are closed", func(t *testing.T) {
				require.NoError(t, smartClient.Close())
				require.Eventually(t, func() bool {
					return chainClients(t, boxA, "in-a") == 0 && chainClients(t, boxB, "in-b") == 0
				}, 15*time.Second, 100*time.Millisecond)
				testTCP(t, plainPort, testPort)
			})
			t.Run("a dead last hop fails the heartbeat", func(t *testing.T) {
				require.NoError(t, boxC.Close())
				_, err := probeThrough(t, client, "n-plain")
				require.True(t, errors.Is(err, naive.ErrNextHopUnreachable), "%v", err)
			})
		})
	}
}

// The heartbeat goes to the end of a configured chain too: relay 1 (naive in →
// naive out) forwards it to relay 2 (naive in → direct), which answers it. A
// relay that routes to direct answers itself, as every exit always has.
func TestNaiveConfiguredChainForwardsHeartbeats(t *testing.T) {
	for _, quic := range []bool{false, true} {
		t.Run(fmt.Sprint("quic=", quic), func(t *testing.T) {
			caPem, certPem, keyPem := createSelfSignedCertificate(t, "example.org")
			caContent, err := os.ReadFile(caPem)
			require.NoError(t, err)
			caJSON, _ := json.Marshal(string(caContent))
			network := "tcp"
			if quic {
				network = "udp"
			}
			inbound := func(tag string, port uint16) string {
				return fmt.Sprintf(`{"type":"naive","tag":%q,"listen":"127.0.0.1","listen_port":%d,"network":%q,
					"users":[{"username":"sekai","password":"password"}],
					"tls":{"enabled":true,"server_name":"example.org","certificate_path":%q,"key_path":%q}}`, tag, port, network, certPem, keyPem)
			}
			outbound := func(tag string, port uint16) string {
				return fmt.Sprintf(`{"type":"naive","tag":%q,"server":"127.0.0.1","server_port":%d,"quic":%v,
					"username":"sekai","password":"password","tls":{"enabled":true,"server_name":"example.org","certificate":[%s]}}`, tag, port, quic, caJSON)
			}
			relay1, relay2 := c26Port(t), c26Port(t)
			exit := startC26Box(t, fmt.Sprintf(`{"log":{"level":"warn"},"inbounds":[%s],"outbounds":[{"type":"direct","tag":"direct"}],"route":{"final":"direct"}}`,
				inbound("in2", relay2)))
			startC26Box(t, fmt.Sprintf(`{"log":{"level":"warn"},"inbounds":[%s],"outbounds":[%s,{"type":"direct","tag":"direct"}],"route":{"final":"next"}}`,
				inbound("in1", relay1), outbound("next", relay2)))
			client := startC26Box(t, fmt.Sprintf(`{"log":{"level":"warn"},"outbounds":[%s,%s,{"type":"direct","tag":"direct"}]}`,
				outbound("via-relay", relay1), outbound("to-exit", relay2)))

			measurement, err := probeThrough(t, client, "to-exit")
			require.NoError(t, err)
			require.Zero(t, measurement.ServerSpan, "an exit answers its heartbeat itself")

			measurement, err = probeThrough(t, client, "via-relay")
			require.NoError(t, err)
			require.Positive(t, measurement.ServerSpan, "the relay waited for the exit's answer")
			require.True(t, measurement.HasRemote)
			require.Zero(t, measurement.RemoteDial)

			require.NoError(t, exit.Close())
			_, err = probeThrough(t, client, "via-relay")
			require.True(t, errors.Is(err, naive.ErrNextHopUnreachable),
				"answered by the relay this would still pass with its exit gone: %v", err)
		})
	}
}

// The next-hop client a relay pools grows and shrinks its own connection
// pools with the tunnels it carries, the same way a configured naive outbound
// does (TestNaiveSelfAdaptivePools): one tunnel through client → A → C is one
// pool on A's client to C, nine at once are two, and it falls back to one.
func TestNaiveDynamicChainAdaptivePools(t *testing.T) {
	caPem, certPem, keyPem := createSelfSignedCertificate(t, "127.0.0.1")
	caContent, err := os.ReadFile(caPem)
	require.NoError(t, err)
	caJSON, _ := json.Marshal(string(caContent))
	startNaiveEcho(t)
	inbound := func(tag string, port uint16) string {
		return fmt.Sprintf(`{"type":"naive","tag":%q,"listen":"127.0.0.1","listen_port":%d,"network":"tcp",
			"users":[{"username":"sekai","password":"password"}],"chain":{"certificate":[%s]},
			"tls":{"enabled":true,"certificate_path":%q,"key_path":%q}}`, tag, port, caJSON, certPem, keyPem)
	}
	portA, portC, mixedPort := c26Port(t), c26Port(t), c26Port(t)
	startC26Box(t, fmt.Sprintf(`{"log":{"level":"warn"},"inbounds":[%s],"outbounds":[{"type":"direct","tag":"direct"}]}`, inbound("in-c", portC)))
	boxA := startC26Box(t, fmt.Sprintf(`{"log":{"level":"warn"},"inbounds":[%s],"outbounds":[{"type":"direct","tag":"direct"}],
		"route":{"rules":[{"inbound":["in-a"],"port":[%d],"action":"route","outbound":"direct"},{"inbound":["in-a"],"action":"reject"}]}}`, inbound("in-a", portA), portC))
	startC26Box(t, fmt.Sprintf(`{"log":{"level":"warn"},"inbounds":[{"type":"mixed","tag":"m","listen":"127.0.0.1","listen_port":%d}],
		"outbounds":[{"type":"naive","tag":"n","server":"127.0.0.1","server_port":%d,"username":"sekai","password":"password",
			"chain":["https://sekai:password@127.0.0.1:%d"],"tls":{"enabled":true,"certificate":[%s]}}],
		"route":{"final":"n"}}`, mixedPort, portA, portC, caJSON))

	inA, loaded := boxA.Inbound().Get("in-a")
	require.True(t, loaded)
	pools := func() []int { return inA.(*naive.Inbound).ChainConnectionPools() }

	exchange := func() net.Conn {
		dialer := socks.NewClient(N.SystemDialer, M.ParseSocksaddrHostPort("127.0.0.1", mixedPort), socks.Version5, "", "")
		conn, err := dialer.DialContext(globalCtx, "tcp", M.ParseSocksaddrHostPort("127.0.0.1", testPort))
		require.NoError(t, err)
		_, err = conn.Write([]byte("ping"))
		require.NoError(t, err)
		reply := make([]byte, 4)
		_, err = io.ReadFull(conn, reply)
		require.NoError(t, err)
		return conn
	}
	single := exchange()
	require.Equal(t, []int{1}, pools(), "a lone tunnel is one pool on A's client to C")
	var held []net.Conn
	var access sync.Mutex
	var wait sync.WaitGroup
	for range 8 {
		wait.Add(1)
		go func() {
			defer wait.Done()
			conn := exchange()
			access.Lock()
			held = append(held, conn)
			access.Unlock()
		}()
	}
	wait.Wait()
	require.Equal(t, []int{2}, pools(), "nine concurrent tunnels grow A's client to C to two pools")
	single.Close()
	for _, conn := range held {
		conn.Close()
	}
	require.Eventually(t, func() bool {
		current := pools()
		return len(current) == 1 && current[0] == 1
	}, 5*time.Second, 50*time.Millisecond, "and it shrinks back once the burst drains")
}

var _ adapter.Inbound = (*naive.Inbound)(nil)
