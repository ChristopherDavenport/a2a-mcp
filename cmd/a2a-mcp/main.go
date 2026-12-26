// Command a2a-mcp serves over stdio, as an MCP server, the A2A agents of a
// JSON file:
//
//	{"agents": {"reviewer": {"url": "https://host.example", "token_env": "REVIEWER_TOKEN"}}}
//
// An agent's card is read from its url: from /.well-known/agent-card.json
// when the url has no path, else from the url itself. Agents that speak
// A2A 1.0 or 0.3 work, over JSON-RPC or HTTP+JSON.
//
//	a2a-mcp agents.json
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"slices"
	"time"

	a2amcp "github.com/ChristopherDavenport/a2a-mcp"
	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2aclient"
	"github.com/a2aproject/a2a-go/v2/a2aclient/agentcard"
	"github.com/a2aproject/a2a-go/v2/a2acompat/a2av0"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type config struct {
	Agents map[string]entry `json:"agents"`
}

type entry struct {
	URL string `json:"url"`
	// TokenEnv names the environment variable holding the bearer token.
	TokenEnv string `json:"token_env,omitempty"`
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: a2a-mcp agents.json")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	agents, err := load(ctx, os.Args[1], a2amcp.Options{})
	if err != nil {
		log.Fatal(err)
	}
	server, err := agents.Server()
	if err != nil {
		log.Fatal(err)
	}
	if err := server.Run(ctx, &mcp.StdioTransport{}); err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}

// load makes the set of the agents the file at path names.
func load(ctx context.Context, path string, o a2amcp.Options) (*a2amcp.Agents, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var cfg config
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if len(cfg.Agents) == 0 {
		return nil, fmt.Errorf("%s: no agents", path)
	}
	agents := a2amcp.New(o)
	for _, name := range slices.Sorted(maps.Keys(cfg.Agents)) {
		client, card, err := dial(ctx, cfg.Agents[name])
		if err == nil {
			err = agents.Add(name, client, card)
		}
		if err != nil {
			return nil, fmt.Errorf("agent %q: %w", name, err)
		}
	}
	return agents, nil
}

// dial reads an agent's card and makes its client.
func dial(ctx context.Context, e entry) (*a2aclient.Client, *a2a.AgentCard, error) {
	u, err := url.Parse(e.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, nil, errors.New("url is not an http or https URL")
	}
	hc := &http.Client{}
	if e.TokenEnv != "" {
		token := os.Getenv(e.TokenEnv)
		if token == "" {
			return nil, nil, fmt.Errorf("the environment variable %s is empty", e.TokenEnv)
		}
		hc.Transport = bearer{scheme: u.Scheme, host: u.Host, token: token}
	}
	cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	resolver := &agentcard.Resolver{Client: hc, CardParser: a2av0.NewAgentCardParser()}
	card, err := resolver.Resolve(cctx, e.URL)
	if err != nil {
		return nil, nil, err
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

// bearer puts the token on requests to the agent's own scheme and host,
// and on no other: not on a redirect elsewhere, nor where a card points
// elsewhere.
type bearer struct {
	scheme, host, token string
}

func (b bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Scheme == b.scheme && r.URL.Host == b.host {
		r = r.Clone(r.Context())
		r.Header.Set("Authorization", "Bearer "+b.token)
	}
	return http.DefaultTransport.RoundTrip(r)
}
