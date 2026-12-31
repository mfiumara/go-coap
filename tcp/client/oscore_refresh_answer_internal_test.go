package client

import (
	"context"
	"testing"
	"time"

	"github.com/plgd-dev/go-coap/v3/message"
	"github.com/plgd-dev/go-coap/v3/message/codes"
	"github.com/plgd-dev/go-coap/v3/message/pool"
	"github.com/plgd-dev/go-coap/v3/net/oscore"
	"github.com/plgd-dev/go-coap/v3/options/config"
	"github.com/stretchr/testify/require"
)

// refresh sends the registration of the observation of p again, and returns
// its exchange.
func (p *tcpOSCOREObservePeer) refresh(t *testing.T) oscore.Exchange {
	t.Helper()
	req, err := p.cc.NewObserveRequest(context.Background(), "/owned")
	require.NoError(t, err)
	defer p.cc.ReleaseMessage(req)
	req.SetToken(p.token)
	require.NoError(t, p.cc.WriteMessage(req))
	request, exchange := p.request(t)
	observe, err := request.Options.Observe()
	require.NoError(t, err)
	require.Zero(t, observe)
	return exchange
}

// refuse passes cc a response to exchange that refuses it: an error without
// Observe.
func (p *tcpOSCOREObservePeer) refuse(t *testing.T, exchange oscore.Exchange, options message.Options) {
	t.Helper()
	response, err := p.server.ProtectResponseWithPartialIV(message.Message{
		Code: codes.NotFound, Token: p.token, Options: options, Payload: []byte("refused-refused-"),
	}, exchange)
	require.NoError(t, err)
	msg := p.cc.AcquireMessage(context.Background())
	msg.SetMessage(response)
	msg.SetType(message.Unset)
	p.cc.ProcessReceivedMessage(msg)
}

// The response that refuses a refresh of the registration arrives while the
// observation is deregistered. It has no Observe, but it is verified with the
// exchange of the refresh, so the deregistration does not take it: it gets its
// own response.
func TestTCPOSCORERefusalOfRefreshDoesNotAnswerDeregistration(t *testing.T) {
	for _, tt := range []struct {
		name    string
		newPeer func(t *testing.T) *tcpOSCOREObservePeer
		// blocks sends the refusal in blocks, the first of which arrives.
		blocks bool
	}{
		{name: "plain", newPeer: func(t *testing.T) *tcpOSCOREObservePeer { return newTCPOSCOREObservePeer(t) }},
		{name: "context replaced", newPeer: func(t *testing.T) *tcpOSCOREObservePeer {
			return newTCPOSCOREObservePeer(t, func(cfg *Config) {
				// A processor replaces the context of received messages.
				cfg.ProcessReceivedMessage = func(req *pool.Message, cc *Conn, handler config.HandlerFunc[*Conn]) {
					req.SetContext(context.Background())
					cc.ProcessReceivedMessageWithHandler(req, handler)
				}
			})
		}},
		{name: "block-wise", newPeer: func(t *testing.T) *tcpOSCOREObservePeer {
			p, _ := newTCPOSCOREBlockwisePeer(t)
			return p
		}},
		{name: "block-wise in blocks", blocks: true, newPeer: func(t *testing.T) *tcpOSCOREObservePeer {
			p, _ := newTCPOSCOREBlockwisePeer(t)
			return p
		}},
	} {
		for _, with := range []struct {
			name       string
			deregister deregisterFunc
		}{{"Do", deregisterWithDo}, {"Cancel", deregisterWithCancel}} {
			t.Run(tt.name+"/"+with.name, func(t *testing.T) {
				p := tt.newPeer(t)
				obs := p.observeWith(t, func(*pool.Message) {})
				refreshed := p.refresh(t)
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				wait := with.deregister(ctx, t, p, obs)
				_, exchange := p.request(t)
				var options message.Options
				if tt.blocks {
					options = block2Options(t, true)
				}
				p.refuse(t, refreshed, options)
				p.requireNoFrame(t, "the refusal was continued")
				msg, err := p.lateResponse(exchange, "deregistered", nil)
				require.NoError(t, err)
				p.cc.ProcessReceivedMessage(msg)
				wait(t, "deregistered")
			})
		}
	}
}

// The rest of the response that refuses the refresh is requested before the
// deregistration is sent, and handled after it. It does not answer the
// deregistration either.
func TestTCPOSCORERestOfRefusalOfRefreshDoesNotAnswerDeregistration(t *testing.T) {
	for name, deregister := range map[string]deregisterFunc{"Do": deregisterWithDo, "Cancel": deregisterWithCancel} {
		t.Run(name, func(t *testing.T) {
			p, _, hold, held := newTCPOSCOREHoldingBlockwisePeer(t)
			obs := p.observe(t)
			p.refuse(t, p.refresh(t), block2Options(t, true))
			rest := p.holdLateResponse(t, hold, held, p.requestBlock1(t), "REFUSED", blockNOptions(t, 1, false))
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			wait := deregister(ctx, t, p, obs)
			_, exchange := p.request(t)
			p.cc.ProcessReceivedMessageWithHandler(rest, p.cc.handle)
			msg, err := p.lateResponse(exchange, "deregistered", nil)
			require.NoError(t, err)
			p.cc.ProcessReceivedMessage(msg)
			wait(t, "deregistered")
		})
	}
}

// Once the refresh was accepted, a response without Observe is the final one of
// the observation, and completes the deregistration, as without a refresh.
func TestTCPOSCOREFinalResponseAfterAcceptedRefreshCompletesDeregistration(t *testing.T) {
	p := newTCPOSCOREObservePeer(t)
	obs := p.observe(t)
	refreshed := p.refresh(t)
	p.respond(t, refreshed, codes.Content, true)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	wait := deregisterWithDo(ctx, t, p, obs)
	p.request(t)
	msg, err := p.lateResponse(refreshed, "final", nil)
	require.NoError(t, err)
	p.cc.ProcessReceivedMessage(msg)
	wait(t, "final")
}

// Without a deregistration the refusal of a refresh ends the observation.
func TestTCPOSCORERefusalOfRefreshEndsObservation(t *testing.T) {
	p := newTCPOSCOREObservePeer(t)
	obs := p.observe(t)
	p.refuse(t, p.refresh(t), nil)
	require.Eventually(t, obs.Canceled, time.Second, time.Millisecond)
}
