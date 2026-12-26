package main

import (
	"context"
	"encoding/json"
	"io"
	"iter"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	a2amcp "github.com/ChristopherDavenport/a2a-mcp"
	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2acompat/a2av0"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type echo struct{}

func (echo) Execute(_ context.Context, x *a2asrv.ExecutorContext) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) {
		yield(a2a.NewMessage(a2a.MessageRoleAgent, a2a.NewTextPart("heard "+x.Message.Parts[0].Text())), nil)
	}
}

func (echo) Cancel(context.Context, *a2asrv.ExecutorContext) iter.Seq2[a2a.Event, error] {
	return func(func(a2a.Event, error) bool) {}
}

// seen records the Authorization header of each request by path.
type seen struct {
	mu   sync.Mutex
	auth map[string]string
}

func (s *seen) wrap(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		if s.auth == nil {
			s.auth = map[string]string{}
		}
		s.auth[r.URL.Path] += r.Header.Get("Authorization") + ";"
		s.mu.Unlock()
		if strings.Contains(r.URL.String(), "secret") {
			panic("the token is in a URL")
		}
		h.ServeHTTP(w, r)
	})
}

// agentServer serves echo and its card, in the 1.0 form or the 0.3 one.
func agentServer(t *testing.T, old bool, record *seen) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	srv := httptest.NewServer(record.wrap(mux))
	t.Cleanup(srv.Close)
	h := a2asrv.NewHandler(echo{})
	card := &a2a.AgentCard{Name: "echo", Description: "Echoes.", SupportedInterfaces: []*a2a.AgentInterface{
		{URL: srv.URL + "/rpc", ProtocolBinding: a2a.TransportProtocolJSONRPC, ProtocolVersion: a2a.Version},
	}}
	if old {
		mux.Handle("/rpc", a2av0.NewJSONRPCHandler(h))
		mux.HandleFunc(a2asrv.WellKnownAgentCardPath, func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name": "echo", "description": "Echoes, the old way.", "protocolVersion": "0.3.0",
				"url": srv.URL + "/rpc", "preferredTransport": "JSONRPC",
			})
		})
		return srv
	}
	mux.Handle("/rpc", a2asrv.NewJSONRPCHandler(h))
	mux.Handle(a2asrv.WellKnownAgentCardPath, a2asrv.NewStaticAgentCardHandler(card))
	return srv
}

func write(t *testing.T, v any) string {
	t.Helper()
	data, ok := v.(string)
	if !ok {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		data = string(b)
	}
	path := filepath.Join(t.TempDir(), "agents.json")
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func call(t *testing.T, agents *a2amcp.Agents, tool string, args map[string]any) string {
	t.Helper()
	server, err := agents.Server()
	if err != nil {
		t.Fatal(err)
	}
	ct, st := mcp.NewInMemoryTransports()
	if _, err := server.Connect(context.Background(), st, nil); err != nil {
		t.Fatal(err)
	}
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "t", Version: "0"}, nil).Connect(context.Background(), ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cs.Close() })
	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	for _, c := range res.Content {
		if tc, ok := c.(*mcp.TextContent); ok {
			b.WriteString(tc.Text)
		}
	}
	return b.String()
}

func TestAgentsOfAFile(t *testing.T) {
	var newer, older seen
	one, two := agentServer(t, false, &newer), agentServer(t, true, &older)
	t.Setenv("ECHO_TOKEN", "secret-token")
	agents, err := load(context.Background(), write(t, config{Agents: map[string]entry{
		"new": {URL: one.URL, TokenEnv: "ECHO_TOKEN"},
		"old": {URL: two.URL},
	}}), a2amcp.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"new", "old"} {
		got := call(t, agents, "send", map[string]any{"agent": name, "input": "hi"})
		if !strings.Contains(got, "  | heard hi") {
			t.Errorf("%s: %s", name, got)
		}
	}
	for path, auth := range newer.auth {
		if strings.Trim(auth, ";") == "" || strings.ReplaceAll(auth, "Bearer secret-token;", "") != "" {
			t.Errorf("%s: Authorization %q", path, auth)
		}
	}
	for path, auth := range older.auth {
		if strings.Trim(auth, ";") != "" {
			t.Errorf("an agent without a token got %q at %s", auth, path)
		}
	}
}

// The token does not follow a redirect to another host, nor a card that
// points to one.
func TestTheTokenStaysAtItsHost(t *testing.T) {
	var elsewhere seen
	other := httptest.NewServer(elsewhere.wrap(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"name":"x","supportedInterfaces":[]}`)
	})))
	defer other.Close()
	var here seen
	first := httptest.NewServer(here.wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+"/card", http.StatusFound)
	})))
	defer first.Close()
	t.Setenv("TOKEN", "secret-token")
	_, err := load(context.Background(), write(t, config{Agents: map[string]entry{"a": {URL: first.URL, TokenEnv: "TOKEN"}}}), a2amcp.Options{})
	if err == nil {
		t.Error("a card with no interface was taken")
	}
	if got := here.auth[a2asrv.WellKnownAgentCardPath]; got != "Bearer secret-token;" {
		t.Errorf("here: %q", got)
	}
	if got := elsewhere.auth["/card"]; got != ";" {
		t.Errorf("elsewhere got %q", got)
	}
}

func TestAFileThatDoesNotLoad(t *testing.T) {
	for name, c := range map[string]struct{ file, say string }{
		"empty":    {`{}`, "no agents"},
		"unknown":  {`{"agents":{"a":{"url":"http://x","token":"t"}}}`, "unknown field"},
		"no url":   {`{"agents":{"a":{"url":"x"}}}`, "not an http"},
		"no token": {`{"agents":{"a":{"url":"http://x","token_env":"NOT_SET_ANYWHERE"}}}`, "NOT_SET_ANYWHERE is empty"},
		"no card":  {`{"agents":{"a":{"url":"http://127.0.0.1:1"}}}`, `agent "a"`},
	} {
		_, err := load(context.Background(), write(t, c.file), a2amcp.Options{})
		if err == nil || !strings.Contains(err.Error(), c.say) {
			t.Errorf("%s: %v", name, err)
		}
	}
}
