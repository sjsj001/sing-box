package route

import (
	"context"
	"net"

	"github.com/sagernet/sing-box/adapter"
	C "github.com/sagernet/sing-box/constant"
	R "github.com/sagernet/sing-box/route/rule"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio/deadline"
	E "github.com/sagernet/sing/common/exceptions"
	N "github.com/sagernet/sing/common/network"
)

// routeProbe carries a smart heartbeat to the last naive hop of a configured
// chain, or answers it here.
//
// Only one outcome forwards: the rules resolve to a naive outbound, which
// dials the heartbeat address on the next proxy, and that proxy decides the
// same way. Every other outcome — a rule error, reject, hijack, an outbound
// that is missing, a group that resolves to nothing, any leaf that is not
// naive — answers here, exactly as an exit answered before heartbeats were
// forwarded. Failing instead would turn a healthy exit's heartbeat into a
// refusal, and smart condemns members on refusals.
//
// Nothing of the connection is read: there is no payload to sniff, and the
// rules never resolve the heartbeat address (matchRule skips resolve for it),
// which would only ever fail and would put the heartbeat on the wire as a DNS
// query. Trackers and the interrupt group are left out on purpose: a
// heartbeat is not traffic, and it lives for one round trip.
func (r *Router) routeProbe(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc, answer adapter.ProbeAnswer) {
	outbound := r.probeNextHop(ctx, &metadata)
	if outbound == nil {
		answer(conn, onClose)
		return
	}
	r.logger.DebugContext(ctx, "forward heartbeat to outbound/", outbound.Type(), "[", outbound.Tag(), "]")
	if deadline.NeedAdditionalReadDeadline(conn) {
		conn = deadline.NewConn(conn)
	}
	r.connection.NewConnection(ctx, outbound, conn, metadata, onClose)
}

// probeNextHop is the naive outbound a heartbeat should be forwarded to, or nil
// when it should be answered here.
func (r *Router) probeNextHop(ctx context.Context, metadata *adapter.InboundContext) adapter.Outbound {
	//nolint:staticcheck
	if metadata.InboundDetour != "" {
		return nil
	}
	metadata.Network = N.NetworkTCP
	selectedRule, _, buffers, _, err := r.matchRule(ctx, metadata, nil, nil)
	buf.ReleaseMulti(buffers)
	if err != nil {
		return nil
	}
	var selected adapter.Outbound
	if selectedRule == nil {
		selected = r.outbound.Default()
	} else {
		switch action := selectedRule.Action().(type) {
		case *R.RuleActionRoute:
			selected, _ = r.outbound.Outbound(action.Outbound)
		case *R.RuleActionBypass:
			if action.Outbound != "" {
				selected, _ = r.outbound.Outbound(action.Outbound)
			}
		}
	}
	if selected == nil {
		return nil
	}
	chain := peekOutbound(selected, N.NetworkTCP)
	if len(chain) == 0 {
		return nil
	}
	leaf := chain[len(chain)-1]
	if leaf == nil || leaf.Type() != C.TypeNaive {
		return nil
	}
	if _, isHandler := leaf.(adapter.ConnectionHandler); isHandler {
		return nil
	}
	if selectedRule != nil {
		metadata.RouteRule = selectedRule.String()
	}
	metadata.RouteOutbound = selected.Tag()
	metadata.OutboundChain = chain
	return leaf
}

// peekOutbound walks groups to the outbound they would use now without
// choosing one: a heartbeat is not traffic, and resolveOutbound's
// SelectConnection is a choice — a load-balance group counts it as activity
// and advances its round robin. A group that only knows its member once it
// picks one for a connection reports no member here, and the heartbeat is
// answered locally.
func peekOutbound(outbound adapter.Outbound, network string) []adapter.Outbound {
	chain := []adapter.Outbound{outbound}
	for {
		if handlesConnection(outbound, network) {
			break
		}
		group, isGroup := outbound.(adapter.OutboundGroup)
		if !isGroup {
			break
		}
		outbound = group.Selected(network)
		if outbound == nil {
			return nil
		}
		chain = append(chain, outbound)
	}
	if !common.Contains(outbound.Network(), network) {
		return nil
	}
	return chain
}

// MatchChainHop applies this router's rules to a next hop a naive relay was
// asked to reach for a client: the same rules a plain CONNECT from that user
// to that address meets. It returns the outbound the rules pick — a reject, a
// DNS hijack, or an outbound that is missing or cannot carry the hop's
// network refuses the hop. The relay then dials the hop through that outbound,
// so a rule that sends a user's traffic through a detour sends their chain
// through it too. Address and port overrides are returned in metadata.Destination.
func (r *Router) MatchChainHop(ctx context.Context, metadata *adapter.InboundContext) (adapter.Outbound, error) {
	selectedRule, _, buffers, _, err := r.matchRule(ctx, metadata, nil, nil)
	buf.ReleaseMulti(buffers)
	if err != nil {
		return nil, err
	}
	var selected adapter.Outbound
	if selectedRule == nil {
		selected = r.outbound.Default()
	} else {
		switch action := selectedRule.Action().(type) {
		case *R.RuleActionRoute:
			selected, _ = r.outbound.Outbound(action.Outbound)
		case *R.RuleActionBypass:
			if action.Outbound != "" {
				selected, _ = r.outbound.Outbound(action.Outbound)
			}
		case *R.RuleActionReject:
			// Not action.Error: its reply method answers nil, which would
			// read as a route with no outbound.
			return nil, E.New("rejected by rule ", selectedRule.String())
		default:
			return nil, E.New("rule ", selectedRule.String(), " does not route ", metadata.Destination)
		}
	}
	if selected == nil {
		return nil, E.New("no outbound for ", metadata.Destination)
	}
	if !common.Contains(selected.Network(), metadata.Network) {
		return nil, E.New(metadata.Network, " is not supported by outbound: ", selected.Tag())
	}
	return selected, nil
}
