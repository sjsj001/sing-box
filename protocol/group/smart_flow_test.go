package group

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

// A member gone dark swallows datagrams without a failure anywhere, and a UDP
// flow has no CONNECT whose silence could be noticed: until the heartbeat came
// round, every flow rode along onto it.
func TestAUDPFlowNothingAnswersHasItsMemberChecked(t *testing.T) {
	for name, test := range map[string]struct {
		during    func(member *smartMember, flow interface{ Close() error }, send func())
		suspected bool
	}{
		"nothing came back": {
			during:    func(*smartMember, interface{ Close() error }, func()) {},
			suspected: true,
		},
		"another connection through the member delivered": {
			during: func(member *smartMember, _ interface{ Close() error }, _ func()) {
				time.Sleep(time.Second)
				member.noteDelivered()
			},
		},
		"the flow was closed first": {
			during: func(_ *smartMember, flow interface{ Close() error }, _ func()) {
				time.Sleep(time.Second)
				flow.Close()
			},
		},
		"the member was already condemned": {
			during: func(member *smartMember, _ interface{ Close() error }, _ func()) {
				member.healthy.Store(false)
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, member, destination, send := datagramFixture(t)
				// A probe already in flight keeps the suspicion from dialing
				// the fixture; suspectedAt still records it.
				member.probing.Store(true)
				opened := time.Now()
				flow, err := s.ListenPacket(context.Background(), destination)
				require.NoError(t, err)
				defer flow.Close()
				test.during(member, flow, send)
				time.Sleep(2 * settleSuspicion)
				synctest.Wait()
				if test.suspected {
					require.Equal(t, opened.Add(settleSuspicion).UnixNano(), member.suspectedAt.Load())
				} else {
					require.Zero(t, member.suspectedAt.Load())
				}
			})
		})
	}
}

// The same for a flow dialed as a connection, and an answer on the flow itself
// is a delivery like any other.
func TestAnAnsweredUDPFlowIsNotSuspected(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, member, destination, send := datagramFixture(t)
		member.probing.Store(true)
		flow, err := s.DialContext(context.Background(), "udp", destination)
		require.NoError(t, err)
		defer flow.Close()
		time.Sleep(time.Second)
		send()
		_, err = flow.Read(make([]byte, 64))
		require.NoError(t, err)
		time.Sleep(2 * settleSuspicion)
		synctest.Wait()
		require.Zero(t, member.suspectedAt.Load())
	})
	synctest.Test(t, func(t *testing.T) {
		s, member, destination, _ := datagramFixture(t)
		member.probing.Store(true)
		flow, err := s.DialContext(context.Background(), "udp", destination)
		require.NoError(t, err)
		defer flow.Close()
		time.Sleep(2 * settleSuspicion)
		synctest.Wait()
		require.NotZero(t, member.suspectedAt.Load())
	})
}
