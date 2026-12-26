// Package connect reaches an A2A agent at a URL, for a program that serves
// it with package a2amcp.
//
//	client, card, err := connect.Dial(ctx, "https://reviewer.example", connect.Options{Token: token})
//
// Requests go to the URL's own origin, its scheme, host and port, and
// nowhere else, with a token or without: an endpoint a card names elsewhere
// is not used, a card that names none there is refused, and no redirect to
// another origin is followed.
//
// A token goes in the Authorization header and is in no URL, message or
// error. Over http it goes to this machine alone, localhost or a loopback
// address: a URL elsewhere with one is refused. Without a token an http URL
// may be any host's, and the messages then cross the network in the clear.
package connect

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2aclient"
	"github.com/a2aproject/a2a-go/v2/a2aclient/agentcard"
	"github.com/a2aproject/a2a-go/v2/a2acompat/a2av0"
)

// maxCard is the most bytes a card may have.
const maxCard = 1 << 20

// Options tunes [Dial]. The zero value is usable.
type Options struct {
	// Token goes in the Authorization header of requests to the URL's
	// origin; empty sends none.
	Token string
	// Transport carries every request; nil is [http.DefaultTransport]. The
	// token, the redirect rule and the card's bound stay in front of it, so
	// it sees the token.
	Transport http.RoundTripper
}

// Dial reads the card of the agent at rawURL and makes its client. The card
// is read from /.well-known/agent-card.json when the URL has no path, else
// from the URL itself. Agents that speak A2A 1.0 or 0.3 work, over JSON-RPC
// or HTTP+JSON.
//
// The URL is http or https and holds no user or password; it may hold a
// query. With a token it is https, or http to loopback.
//
// Only the card is bounded, at 1 MiB. A reply of the agent's is not: the
// client returned reads it whole.
func Dial(ctx context.Context, rawURL string, o Options) (*a2aclient.Client, *a2a.AgentCard, error) {
	u, err := url.Parse(rawURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, nil, errors.New("url is not an http or https URL")
	}
	if u.User != nil {
		return nil, nil, errors.New("url holds a user or password, which would be sent as Basic auth: give a token instead")
	}
	if host := u.Hostname(); o.Token != "" && u.Scheme == "http" && !strings.EqualFold(host, "localhost") && !net.ParseIP(host).IsLoopback() {
		return nil, nil, fmt.Errorf("url is http to %s, which is not loopback: the token would cross the network in the clear; use https", host)
	}
	next := cmp.Or(o.Transport, http.DefaultTransport)
	hc := &http.Client{Transport: bearer{next: next, origin: origin(u), token: o.Token}, CheckRedirect: sameOrigin}

	bounded := *hc
	bounded.Transport = capped{hc.Transport}
	cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	resolver := &agentcard.Resolver{Client: &bounded, CardParser: a2av0.NewAgentCardParser()}
	card, err := resolver.Resolve(cctx, rawURL)
	if big := (*http.MaxBytesError)(nil); errors.As(err, &big) {
		return nil, nil, errors.New("the card is larger than 1 MiB")
	}
	if err != nil {
		return nil, nil, err
	}
	card.SupportedInterfaces = slices.DeleteFunc(card.SupportedInterfaces, func(i *a2a.AgentInterface) bool {
		at, err := url.Parse(i.URL)
		return err != nil || origin(at) != origin(u)
	})
	if len(card.SupportedInterfaces) == 0 {
		return nil, nil, fmt.Errorf("the card names no endpoint at %s, the origin of its url, and no other is used", origin(u))
	}

	client, err := a2aclient.NewFromCard(ctx, card,
		a2aclient.WithDefaultsDisabled(),
		a2aclient.WithJSONRPCTransport(hc),
		a2aclient.WithRESTTransport(hc),
		a2av0.WithJSONRPCTransport(a2av0.JSONRPCTransportConfig{Client: hc}),
		a2aclient.WithCompatTransport(a2av0.Version, a2a.TransportProtocolHTTPJSON,
			a2av0.NewRESTTransportFactory(a2av0.RESTTransportConfig{Client: hc})),
	)
	if err != nil {
		return nil, nil, err
	}
	return client, card, nil
}

// origin is u's scheme, host and port, the port stated.
func origin(u *url.URL) string {
	port := u.Port()
	if port == "" {
		port = map[string]string{"http": "80", "https": "443"}[u.Scheme]
	}
	return strings.ToLower(u.Scheme + "://" + net.JoinHostPort(u.Hostname(), port))
}

// sameOrigin refuses a redirect that leaves the origin first asked.
func sameOrigin(r *http.Request, via []*http.Request) error {
	switch first := origin(via[0].URL); {
	case origin(r.URL) != first:
		return fmt.Errorf("a redirect from %s to %s is not followed", first, origin(r.URL))
	case len(via) >= 10:
		return errors.New("stopped after 10 redirects")
	}
	return nil
}

// bearer puts the token on requests to its origin, and on no other.
type bearer struct {
	next          http.RoundTripper
	origin, token string
}

func (b bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	if b.token != "" && origin(r.URL) == b.origin {
		r = r.Clone(r.Context())
		r.Header.Set("Authorization", "Bearer "+b.token)
	}
	return b.next.RoundTrip(r)
}

// capped bounds the body of each response, which the card's fetch asks.
type capped struct{ next http.RoundTripper }

func (c capped) RoundTrip(r *http.Request) (*http.Response, error) {
	res, err := c.next.RoundTrip(r)
	if err == nil {
		res.Body = http.MaxBytesReader(nil, res.Body, maxCard)
	}
	return res, err
}
