package blockwise

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/plgd-dev/go-coap/v3/internal/observationinstance"
	"github.com/plgd-dev/go-coap/v3/message"
	"github.com/plgd-dev/go-coap/v3/message/codes"
	"github.com/plgd-dev/go-coap/v3/message/pool"
	"github.com/plgd-dev/go-coap/v3/net/responsewriter"
	"github.com/stretchr/testify/require"
)

// A reassembled response answers a registration if its first block does,
// whether the rest is fetched with the token of the registration or, for a
// notification, with a token of its own.
func TestReassembledResponseAnswersRegistrationAsItsFirstBlock(t *testing.T) {
	body := bytes.Repeat([]byte("0123456789abcdef"), 2)
	token := message.Token("observed")
	for _, tt := range []struct{ notification, restWhole bool }{{}, {notification: true}, {notification: true, restWhole: true}} {
		for _, answers := range []bool{false, true} {
			t.Run(fmt.Sprintf("notification=%t/restWhole=%t/answers=%t", tt.notification, tt.restWhole, answers), func(t *testing.T) {
				cc := newTestClient()
				bw := New(cc, time.Minute, func(err error) { t.Error(err) }, func(message.Token) (*pool.Message, bool) {
					request := cc.AcquireMessage(context.Background())
					request.SetCode(codes.GET)
					request.SetToken(token)
					request.SetObserve(0)
					return request, true
				})
				var delivered []bool
				receive := func(resp *pool.Message) *pool.Message {
					w := responsewriter.New(cc.AcquireMessage(context.Background()), cc)
					bw.HandleWithResult(w, resp, SZX16, 1152, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 5683},
						func(_ *responsewriter.ResponseWriter[*testClient], r *pool.Message) {
							delivered = append(delivered, r.AnswersRegistration())
						})
					return w.Message()
				}
				first := blockOf(t, body, token, 0)
				if tt.notification {
					first.SetObserve(5)
				}
				first.SetMatchedByMessageID(true)
				first.SetAnswersRegistration(answers)
				next := receive(first)
				require.Equal(t, codes.GET, next.Code(), "the rest of the response is fetched")
				require.Empty(t, delivered)
				last := blockOf(t, body, next.Token(), 1)
				if tt.restWhole {
					// The server answers with the representation in one message.
					last.Remove(message.Block2)
				}
				last.SetMatchedByMessageID(true)
				receive(last)
				require.Equal(t, []bool{answers}, delivered)
			})
		}
	}
}

// endingExchange is the Do of an exchange that ends while a response verified
// with it is handled.
type endingExchange struct{ returned bool }

func (e *endingExchange) Returned() bool { return e.returned }

// A block of a late notification that answers no request in flight anymore, as
// it is found once the observation was looked up, fetches nothing: that
// observation may be a later one with the token.
func TestLateBlockOfReleasedExchangeFetchesNothing(t *testing.T) {
	body := bytes.Repeat([]byte("0123456789abcdef"), 2)
	token := message.Token("observed")
	for _, ends := range []bool{false, true} {
		t.Run(fmt.Sprintf("ends=%t", ends), func(t *testing.T) {
			cc := newTestClient()
			exchange := &endingExchange{}
			bw := New(cc, time.Minute, func(err error) { t.Error(err) }, func(message.Token) (*pool.Message, bool) {
				exchange.returned = ends
				request := cc.AcquireMessage(context.Background())
				request.SetCode(codes.GET)
				request.SetToken(token)
				request.SetObserve(0)
				return request, true
			})
			deregistration := cc.AcquireMessage(context.Background())
			deregistration.SetCode(codes.GET)
			deregistration.SetToken(token)
			deregistration.SetObserve(1)
			remote := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 5683}
			passedOn := 0
			var reply codes.Code
			_, err := bw.Do(deregistration, SZX16, 1152, remote, func(*pool.Message) (*pool.Message, error) {
				late := blockOf(t, body, token, 0)
				late.SetObserve(5)
				late.SetContext(observationinstance.WithExchange(context.Background(), exchange))
				w := responsewriter.New(cc.AcquireMessage(context.Background()), cc)
				bw.HandleWithResult(w, late, SZX16, 1152, remote,
					func(*responsewriter.ResponseWriter[*testClient], *pool.Message) { passedOn++ })
				reply = w.Message().Code()
				return nil, context.Canceled
			})
			require.ErrorIs(t, err, context.Canceled)
			if ends {
				require.NotEqual(t, codes.GET, reply)
				require.Equal(t, 1, passedOn, "it goes on as received")
				return
			}
			require.Equal(t, codes.GET, reply, "the rest is fetched")
			require.Zero(t, passedOn)
		})
	}
}

// A block other than the first of a late notification is dropped, not added to
// the response to the deregistration that is received in blocks on the same
// token.
func TestLateBlockOfNotificationIsNotAddedToResponseToDeregistration(t *testing.T) {
	body := bytes.Repeat([]byte("0123456789abcdef"), 2)
	notified := bytes.Repeat([]byte("fedcba9876543210"), 2)
	token := message.Token("observed")
	cc := newTestClient()
	bw := New(cc, time.Minute, func(err error) { t.Error(err) }, func(message.Token) (*pool.Message, bool) {
		request := cc.AcquireMessage(context.Background())
		request.SetCode(codes.GET)
		request.SetToken(token)
		request.SetObserve(0)
		return request, true
	})
	deregistration := cc.AcquireMessage(context.Background())
	deregistration.SetCode(codes.GET)
	deregistration.SetToken(token)
	deregistration.SetObserve(1)
	remote := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 5683}
	var delivered [][]byte
	receive := func(resp *pool.Message) codes.Code {
		w := responsewriter.New(cc.AcquireMessage(context.Background()), cc)
		bw.HandleWithResult(w, resp, SZX16, 1152, remote,
			func(_ *responsewriter.ResponseWriter[*testClient], r *pool.Message) {
				got, err := r.ReadBody()
				require.NoError(t, err)
				delivered = append(delivered, got)
			})
		return w.Message().Code()
	}
	_, err := bw.Do(deregistration, SZX16, 1152, remote, func(*pool.Message) (*pool.Message, error) {
		require.Equal(t, codes.GET, receive(blockOf(t, body, token, 0)), "the rest of the response is fetched")
		late := blockOf(t, notified, token, 1)
		late.SetObserve(5)
		receive(late)
		require.Empty(t, delivered)
		receive(blockOf(t, body, token, 1))
		return nil, context.Canceled
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, [][]byte{body}, delivered)
}
