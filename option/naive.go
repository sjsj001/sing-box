package option

import (
	"github.com/sagernet/sing/common/auth"
	"github.com/sagernet/sing/common/byteformats"
	"github.com/sagernet/sing/common/json/badoption"
)

type NaiveInboundOptions struct {
	ListenOptions
	Users                 []auth.User        `json:"users,omitempty"`
	Network               NetworkList        `json:"network,omitempty"`
	QUICCongestionControl string             `json:"quic_congestion_control,omitempty" enum:"bbr,cubic,reno"`
	SendQueueTarget       badoption.Duration `json:"send_queue_target,omitempty"`
	Chain                 *NaiveChainOptions `json:"chain,omitempty"`
	InboundTLSOptionsContainer
}

// NaiveChainOptions lets clients name the next hops behind this inbound.
type NaiveChainOptions struct {
	AllowedHosts    badoption.Listable[string] `json:"allowed_hosts,omitempty"`
	MaxHops         int                        `json:"max_hops,omitempty"`
	MaxClients      int                        `json:"max_clients,omitempty"`
	IdleTimeout     badoption.Duration         `json:"idle_timeout,omitempty"`
	Certificate     badoption.Listable[string] `json:"certificate,omitempty"`
	CertificatePath string                     `json:"certificate_path,omitempty"`
}

type NaiveOutboundOptions struct {
	DialerOptions
	ServerOptions
	Username                 string                     `json:"username,omitempty"`
	Password                 string                     `json:"password,omitempty"`
	InsecureConcurrency      int                        `json:"insecure_concurrency,omitempty"`
	ExtraHeaders             badoption.HTTPHeader       `json:"extra_headers,omitempty"`
	ReceiveWindow            *byteformats.MemoryBytes   `json:"stream_receive_window,omitempty"`
	UDPOverTCP               *UDPOverTCPOptions         `json:"udp_over_tcp,omitempty"`
	QUIC                     bool                       `json:"quic,omitempty"`
	QUICCongestionControl    string                     `json:"quic_congestion_control,omitempty" enum:"bbr,bbr2,cubic,reno"`
	QUICSessionReceiveWindow *byteformats.MemoryBytes   `json:"quic_session_receive_window,omitempty"`
	Chain                    badoption.Listable[string] `json:"chain,omitempty"`
	OutboundTLSOptionsContainer
}
