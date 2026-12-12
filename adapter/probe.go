package adapter

import (
	"context"
	"net"

	N "github.com/sagernet/sing/common/network"
)

// ProbeAnswer answers a smart heartbeat at this node, the way an exit always
// has: 200 with a connect ack that says nothing was dialed. It owns conn and
// onClose from the moment it is called.
type ProbeAnswer func(conn net.Conn, onClose N.CloseHandlerFunc)

type probeAnswerKey struct{}

// WithProbeAnswer marks a connection as a heartbeat the router may forward or
// answer. The naive inbound sets it only for clients that budget a heartbeat
// for the whole chain; see protocol/naive.
func WithProbeAnswer(ctx context.Context, answer ProbeAnswer) context.Context {
	return context.WithValue(ctx, probeAnswerKey{}, answer)
}

// ProbeAnswerFromContext returns the answer WithProbeAnswer put on ctx, or nil.
func ProbeAnswerFromContext(ctx context.Context) ProbeAnswer {
	answer, _ := ctx.Value(probeAnswerKey{}).(ProbeAnswer)
	return answer
}
