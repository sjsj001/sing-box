//go:build with_naive_outbound

package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"testing"

	"github.com/sagernet/sing-box/protocol/naive"
	M "github.com/sagernet/sing/common/metadata"

	"github.com/stretchr/testify/require"
)

// A relay whose configured next hop is a stock server — one that, like
// naiveproxy or Caddy, dials the heartbeat address and answers 502 — answers
// the heartbeat itself, as relays did before heartbeats were forwarded. Real
// traffic the stock server refuses is still refused.
func TestNaiveConfiguredChainToAStockExit(t *testing.T) {
	caPem, certPem, keyPem := createSelfSignedCertificate(t, "127.0.0.1")
	caContent, err := os.ReadFile(caPem)
	require.NoError(t, err)
	caJSON, _ := json.Marshal(string(caContent))

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	stock := &http.Server{Handler: http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.WriteHeader(http.StatusBadGateway)
	})}
	go stock.ServeTLS(listener, certPem, keyPem)
	t.Cleanup(func() { stock.Close() })
	stockPort := listener.Addr().(*net.TCPAddr).Port

	relayPort := c26Port(t)
	startC26Box(t, fmt.Sprintf(`{"log":{"level":"warn"},
		"inbounds":[{"type":"naive","tag":"in-r","listen":"127.0.0.1","listen_port":%d,
			"users":[{"username":"sekai","password":"password"}],
			"tls":{"enabled":true,"certificate_path":%q,"key_path":%q}}],
		"outbounds":[{"type":"naive","tag":"stock","server":"127.0.0.1","server_port":%d,
			"username":"u","password":"p","tls":{"enabled":true,"certificate":[%s]}}],
		"route":{"final":"stock"}}`, relayPort, certPem, keyPem, stockPort, caJSON))
	client := startC26Box(t, fmt.Sprintf(`{"log":{"level":"warn"},
		"outbounds":[{"type":"naive","tag":"n-r","server":"127.0.0.1","server_port":%d,
			"username":"sekai","password":"password","tls":{"enabled":true,"certificate":[%s]}}]}`, relayPort, caJSON))

	measurement, err := probeThrough(t, client, "n-r")
	require.NoError(t, err, "a stock next hop answering 502 is up: the relay answers")
	require.True(t, measurement.HasSpan)

	outbound, _ := client.Outbound().Outbound("n-r")
	conn, err := outbound.DialContext(t.Context(), "tcp", M.ParseSocksaddr("example.com:443"))
	if err == nil {
		_, _ = conn.Write([]byte("x"))
		measured, isMeasured := conn.(naive.MeasuredConn)
		require.True(t, isMeasured)
		_, err = measured.Measure(t.Context())
		conn.Close()
	}
	require.True(t, errors.Is(err, naive.ErrDestinationUnreachable), "traffic it refuses stays refused: %v", err)
}

// A relay holds a client-named next hop to its rules: the outbound a rule
// picks for that user and address carries the dial. One user's hop is routed
// through a SOCKS hop on the relay itself and reaches C; another's through a
// SOCKS outbound to nothing, and fails — so the dial did go through it.
func TestNaiveChainHopFollowsTheRules(t *testing.T) {
	for _, quic := range []bool{false, true} {
		for _, host := range []string{"exit.example", "127.0.0.2"} {
			t.Run(fmt.Sprintf("quic=%t/%s", quic, host), func(t *testing.T) {
				caPem, certPem, keyPem := createSelfSignedCertificate(t, "127.0.0.1")
				caContent, err := os.ReadFile(caPem)
				require.NoError(t, err)
				caJSON, _ := json.Marshal(string(caContent))
				exitCA, exitCert, exitKey := createSelfSignedCertificate(t, host)
				exitTrust, err := os.ReadFile(exitCA)
				require.NoError(t, err)
				exitCAJSON, err := json.Marshal(string(exitTrust))
				require.NoError(t, err)
				network, scheme := "tcp", "https"
				if quic {
					network, scheme = "udp", "quic"
				}
				portA, portC, portVia, portDead := c26Port(t), c26Port(t), c26Port(t), c26Port(t)
				startC26Box(t, fmt.Sprintf(`{"log":{"level":"warn"},
				"inbounds":[{"type":"naive","tag":"in-c","listen":"127.0.0.1","listen_port":%d,"network":%q,
					"users":[{"username":"sekai","password":"password"}],
					"tls":{"enabled":true,"certificate_path":%q,"key_path":%q}}],
				"outbounds":[{"type":"direct","tag":"direct"}]}`, portC, network, exitCert, exitKey))
				startC26Box(t, fmt.Sprintf(`{"log":{"level":"warn"},
				"inbounds":[{"type":"naive","tag":"in-a","listen":"127.0.0.1","listen_port":%d,"network":%q,
					"users":[{"username":"good","password":"password"},{"username":"bad","password":"password"}],
					"tls":{"enabled":true,"certificate_path":%q,"key_path":%q},
					"chain":{"certificate":[%s]}},
					{"type":"mixed","tag":"m-via","listen":"127.0.0.1","listen_port":%d}],
				"outbounds":[{"type":"direct","tag":"direct"},
					{"type":"socks","tag":"via","server":"127.0.0.1","server_port":%d},
					{"type":"socks","tag":"dead","server":"127.0.0.1","server_port":%d}],
				"route":{"rules":[
					{"inbound":["in-a"],"auth_user":["good"],"port":[443],"action":"route","override_address":"127.0.0.1","override_port":%d,"outbound":"via"},
					{"inbound":["in-a"],"auth_user":["bad"],"port":[443],"action":"route","override_address":"127.0.0.1","override_port":%d,"outbound":"dead"},
					{"inbound":["in-a"],"action":"reject"}],"final":"direct"}}`,
					portA, network, certPem, keyPem, exitCAJSON, portVia, portVia, portDead, portC, portC))
				outbound := func(tag, user string) string {
					chain, _ := json.Marshal([]string{scheme + "://sekai:password@" + host + ":443"})
					return fmt.Sprintf(`{"type":"naive","tag":%q,"server":"127.0.0.1","server_port":%d,"quic":%v,
					"username":%q,"password":"password","chain":%s,"tls":{"enabled":true,"certificate":[%s]}}`,
						tag, portA, quic, user, chain, caJSON)
				}
				clientPort := c26Port(t)
				client := startC26Box(t, fmt.Sprintf(`{"log":{"level":"warn"},
				"inbounds":[{"type":"mixed","tag":"m","listen":"127.0.0.1","listen_port":%d}],
				"outbounds":[%s,%s],"route":{"final":"n-good"}}`, clientPort, outbound("n-good", "good"), outbound("n-bad", "bad")))

				testTCP(t, clientPort, testPort)
				_, err = probeThrough(t, client, "n-good")
				require.NoError(t, err)
				_, err = probeThrough(t, client, "n-bad")
				require.True(t, errors.Is(err, naive.ErrNextHopUnreachable), "the dial went through the dead outbound: %v", err)
			})
		}
	}
}
