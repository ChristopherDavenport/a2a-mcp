package connect

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"iter"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2acompat/a2av0"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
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

// server records the Authorization header of each request by path.
type server struct {
	*httptest.Server
	mux  *http.ServeMux
	mu   sync.Mutex
	auth map[string]string
}

func serve(t *testing.T) *server {
	t.Helper()
	s := &server{mux: http.NewServeMux(), auth: map[string]string{}}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.auth[r.URL.Path] += r.Header.Get("Authorization") + ";"
		s.mu.Unlock()
		if strings.Contains(r.URL.String(), "secret") {
			t.Error("the token is in a URL")
		}
		s.mux.ServeHTTP(w, r)
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *server) got() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]string{}
	for k, v := range s.auth {
		out[k] = v
	}
	return out
}

// agent serves echo at /rpc.
func (s *server) agent() *server {
	s.mux.Handle("/rpc", a2asrv.NewJSONRPCHandler(a2asrv.NewHandler(echo{})))
	return s
}

// card serves a card naming the endpoints.
func (s *server) card(description string, endpoints ...string) *server {
	c := &a2a.AgentCard{Name: "echo", Description: description}
	for _, e := range endpoints {
		c.SupportedInterfaces = append(c.SupportedInterfaces, &a2a.AgentInterface{URL: e, ProtocolBinding: a2a.TransportProtocolJSONRPC, ProtocolVersion: a2a.Version})
	}
	s.mux.Handle(a2asrv.WellKnownAgentCardPath, a2asrv.NewStaticAgentCardHandler(c))
	return s
}

// say dials url and gives the text of the agent's answer to "hi".
func say(t *testing.T, url, token string) string {
	t.Helper()
	client, _, err := Dial(context.Background(), url, Options{Token: token})
	if err != nil {
		t.Fatal(err)
	}
	res, err := client.SendMessage(context.Background(), &a2a.SendMessageRequest{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("hi"))})
	if err != nil {
		t.Fatal(err)
	}
	m, ok := res.(*a2a.Message)
	if !ok {
		t.Fatalf("answered %T", res)
	}
	return m.Parts[0].Text()
}

// refused dials url and wants an error saying each of the words.
func refused(t *testing.T, url, token string, words ...string) {
	t.Helper()
	_, _, err := Dial(context.Background(), url, Options{Token: token})
	if err == nil {
		t.Errorf("dialled %s", url)
		return
	}
	for _, w := range words {
		if !strings.Contains(err.Error(), w) {
			t.Errorf("error %q lacks %q", err, w)
		}
	}
	if strings.Contains(err.Error(), "secret") {
		t.Errorf("the error holds the token: %v", err)
	}
}

func TestTheTokenGoesToEveryRequestOfItsAgent(t *testing.T) {
	s := serve(t).agent()
	s.card("Echoes.", s.URL+"/rpc")
	if got := say(t, s.URL, "secret-token"); got != "heard hi" {
		t.Errorf("answer %q", got)
	}
	got := s.got()
	if len(got) != 2 {
		t.Errorf("requests %v", got)
	}
	for path, auth := range got {
		if auth != "Bearer secret-token;" {
			t.Errorf("%s: Authorization %q", path, auth)
		}
	}
}

func TestNoTokenSendsNone(t *testing.T) {
	s := serve(t).agent()
	s.card("Echoes.", s.URL+"/rpc")
	say(t, s.URL, "")
	for path, auth := range s.got() {
		if auth != ";" {
			t.Errorf("%s: Authorization %q", path, auth)
		}
	}
}

func TestAnAgentThatSpeaks03(t *testing.T) {
	s := serve(t)
	s.mux.Handle("/rpc", a2av0.NewJSONRPCHandler(a2asrv.NewHandler(echo{})))
	s.mux.HandleFunc(a2asrv.WellKnownAgentCardPath, func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"name": "echo", "protocolVersion": "0.3.0", "url": s.URL + "/rpc", "preferredTransport": "JSONRPC"})
	})
	if got := say(t, s.URL, "secret-token"); got != "heard hi" {
		t.Errorf("answer %q", got)
	}
}

// A2A 0.3's schema gives JSONRPC as the default of preferredTransport.
func TestACardOf03ThatNamesNoTransport(t *testing.T) {
	for name, more := range map[string]map[string]any{
		"alone":              {},
		"with no version":    {"protocolVersion": ""},
		"with others listed": {"additionalInterfaces": []any{map[string]any{"url": "https://elsewhere.example", "transport": "GRPC"}}},
	} {
		t.Run(name, func(t *testing.T) {
			s := serve(t)
			s.mux.Handle("/rpc", a2av0.NewJSONRPCHandler(a2asrv.NewHandler(echo{})))
			card := map[string]any{"name": "echo", "protocolVersion": "0.3.0", "url": s.URL + "/rpc"}
			maps.Copy(card, more)
			s.mux.HandleFunc(a2asrv.WellKnownAgentCardPath, func(w http.ResponseWriter, _ *http.Request) {
				_ = json.NewEncoder(w).Encode(card)
			})
			if got := say(t, s.URL, ""); got != "heard hi" {
				t.Errorf("answer %q", got)
			}
		})
	}
}

// Where the card is read, by the URL's path: under it, or at a .json itself,
// and at the URL when nothing is under it.
func TestWhereTheCardIsRead(t *testing.T) {
	const under = "/.well-known/agent-card.json"
	for name, c := range map[string]struct {
		// path is the URL's, at the card's; with status under answers that
		// for a card that is not there.
		path, at string
		status   int
		asked    []string
	}{
		"no path":                  {"", under, 404, []string{under}},
		"a path":                   {"/reviewer", "/reviewer" + under, 404, []string{"/reviewer" + under}},
		"a slash after it":         {"/reviewer/", "/reviewer" + under, 404, []string{"/reviewer" + under}},
		"a .json":                  {"/cards/reviewer.json", "/cards/reviewer.json", 404, []string{"/cards/reviewer.json"}},
		"the url itself":           {"/reviewer", "/reviewer", 404, []string{"/reviewer" + under, "/reviewer"}},
		"neither":                  {"/reviewer", "", 404, []string{"/reviewer" + under, "/reviewer"}},
		"no path and no card":      {"/", "", 404, []string{under}},
		"a .json that is not":      {"/reviewer.json", "", 404, []string{"/reviewer.json"}},
		"another error is not 404": {"/reviewer", "/reviewer", 403, []string{"/reviewer" + under}},
	} {
		t.Run(name, func(t *testing.T) {
			s := serve(t).agent()
			var asked []string
			card := a2asrv.NewStaticAgentCardHandler(&a2a.AgentCard{Name: "echo", SupportedInterfaces: []*a2a.AgentInterface{
				{URL: s.URL + "/rpc", ProtocolBinding: a2a.TransportProtocolJSONRPC, ProtocolVersion: a2a.Version},
			}})
			s.mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
				asked = append(asked, r.URL.Path)
				if r.URL.RawQuery != "tenant=a" {
					t.Errorf("%s has the query %q", r.URL.Path, r.URL.RawQuery)
				}
				if r.URL.Path != c.at {
					w.WriteHeader(c.status)
					return
				}
				card.ServeHTTP(w, r)
			})
			at := s.URL + c.path + "?tenant=a"
			if found := c.at != "" && c.status == http.StatusNotFound; found {
				if got := say(t, at, ""); got != "heard hi" {
					t.Errorf("answer %q", got)
				}
			} else {
				refused(t, at, "", fmt.Sprintf("status: %d", c.status))
			}
			if !slices.Equal(asked, c.asked) {
				t.Errorf("asked %q", asked)
			}
		})
	}
}

// A card that sends its caller to another origin is refused, with a token or
// without, and nothing goes there: the messages are not the card's to send
// anywhere.
func TestACardThatPointsElsewhere(t *testing.T) {
	for name, token := range map[string]string{"with a token": "secret-token", "without": ""} {
		t.Run(name, func(t *testing.T) {
			other := serve(t).agent()
			here := serve(t)
			here.card("Echoes.", other.URL+"/rpc")
			refused(t, here.URL, token, "no endpoint at "+here.URL)
			if got := other.got(); len(got) != 0 {
				t.Errorf("elsewhere got %v", got)
			}
		})
	}
}

// Of the endpoints a card names, those elsewhere are not used.
func TestOnlyTheEndpointAtHomeIsUsed(t *testing.T) {
	for name, token := range map[string]string{"with a token": "secret-token", "without": ""} {
		t.Run(name, func(t *testing.T) {
			other := serve(t).agent()
			here := serve(t).agent()
			here.card("Echoes.", other.URL+"/rpc", here.URL+"/rpc")
			if got := say(t, here.URL, token); got != "heard hi" {
				t.Errorf("answer %q", got)
			}
			if got := other.got(); len(got) != 0 {
				t.Errorf("elsewhere got %v", got)
			}
		})
	}
}

// A user or password in the URL would go as Basic auth; a query is part of the
// address.
func TestAURLWithAUserIsRefused(t *testing.T) {
	s := serve(t).agent()
	s.card("Echoes.", s.URL+"/rpc")
	for _, userinfo := range []string{"user:secret@", "secret@", "@"} {
		refused(t, strings.Replace(s.URL, "http://", "http://"+userinfo, 1), "", "user or password")
	}
	if got := s.got(); len(got) != 0 {
		t.Errorf("requests %v", got)
	}
	if got := say(t, s.URL+"/?tenant=a", ""); got != "heard hi" {
		t.Errorf("answer %q", got)
	}
}

// through counts what a transport of the caller's carries.
type through struct {
	mu   sync.Mutex
	auth []string
}

func (c *through) RoundTrip(r *http.Request) (*http.Response, error) {
	c.mu.Lock()
	c.auth = append(c.auth, r.Header.Get("Authorization"))
	c.mu.Unlock()
	return http.DefaultTransport.RoundTrip(r)
}

func TestAGivenTransportCarriesEveryRequest(t *testing.T) {
	s := serve(t).agent()
	s.card("Echoes.", s.URL+"/rpc")
	var given through
	client, _, err := Dial(context.Background(), s.URL, Options{Token: "secret-token", Transport: &given})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.SendMessage(context.Background(), &a2a.SendMessageRequest{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("hi"))}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(given.auth, []string{"Bearer secret-token", "Bearer secret-token"}) {
		t.Errorf("the transport carried %q", given.auth)
	}
}

// The redirect rule and the card's bound hold in front of it.
func TestAGivenTransportIsHeldToTheRules(t *testing.T) {
	other := serve(t)
	away := serve(t)
	away.mux.HandleFunc(a2asrv.WellKnownAgentCardPath, func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+a2asrv.WellKnownAgentCardPath, http.StatusFound)
	})
	big := serve(t)
	big.card(strings.Repeat("x", 1<<20), big.URL+"/rpc")
	for url, word := range map[string]string{away.URL: "redirect", big.URL: "larger than 1 MiB"} {
		var given through
		_, _, err := Dial(context.Background(), url, Options{Transport: &given})
		if err == nil || !strings.Contains(err.Error(), word) || len(given.auth) != 1 {
			t.Errorf("%s: err %v after %d requests", word, err, len(given.auth))
		}
	}
	if got := other.got(); len(got) != 0 {
		t.Errorf("elsewhere got %v", got)
	}
}

func TestARedirectToAnotherOriginIsNotFollowed(t *testing.T) {
	for name, token := range map[string]string{"with a token": "secret-token", "without": ""} {
		t.Run(name, func(t *testing.T) {
			other := serve(t)
			other.card("Echoes.", other.URL+"/rpc")
			here := serve(t)
			here.mux.HandleFunc(a2asrv.WellKnownAgentCardPath, func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, other.URL+a2asrv.WellKnownAgentCardPath, http.StatusFound)
			})
			refused(t, here.URL, token, "redirect", other.Listener.Addr().String())
			if got := other.got(); len(got) != 0 {
				t.Errorf("elsewhere got %v", got)
			}
		})
	}
}

// Nor is an agent's answer to a message followed elsewhere with it.
func TestAMessageIsNotRedirectedElsewhere(t *testing.T) {
	other := serve(t).agent()
	here := serve(t)
	here.card("Echoes.", here.URL+"/rpc")
	here.mux.HandleFunc("/rpc", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+"/rpc", http.StatusTemporaryRedirect)
	})
	client, _, err := Dial(context.Background(), here.URL, Options{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.SendMessage(context.Background(), &a2a.SendMessageRequest{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("hi"))})
	if err == nil || len(other.got()) != 0 {
		t.Errorf("err %v, elsewhere got %v", err, other.got())
	}
}

func TestARedirectAtTheSameOriginIsFollowed(t *testing.T) {
	s := serve(t).agent()
	s.mux.HandleFunc(a2asrv.WellKnownAgentCardPath, func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/card", http.StatusFound)
	})
	s.mux.HandleFunc("/card", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(a2a.AgentCard{Name: "echo", SupportedInterfaces: []*a2a.AgentInterface{
			{URL: s.URL + "/rpc", ProtocolBinding: a2a.TransportProtocolJSONRPC, ProtocolVersion: a2a.Version},
		}})
	})
	say(t, s.URL, "secret-token")
	if got := s.got()["/card"]; got != "Bearer secret-token;" {
		t.Errorf("Authorization %q", got)
	}
}

// A card too large is said to be so in our words, at the path of 1.0 and at
// the one 0.3 agents used, whichever form it has.
func TestATooLargeCardIsSaidSo(t *testing.T) {
	s := serve(t)
	s.card(strings.Repeat("x", 1<<20), s.URL+"/rpc")
	s.mux.HandleFunc("/.well-known/agent.json", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"name": "echo", "description": strings.Repeat("x", 1<<20), "protocolVersion": "0.3.0", "url": s.URL + "/rpc", "preferredTransport": "JSONRPC"})
	})
	for _, url := range []string{s.URL, s.URL + "/.well-known/agent.json"} {
		_, _, err := Dial(context.Background(), url, Options{})
		if err == nil || err.Error() != "the card is larger than 1 MiB" {
			t.Errorf("%s: %v", url, err)
		}
	}
}

func TestACardIsBounded(t *testing.T) {
	for name, size := range map[string]int{"within": 1<<20 - 4096, "over": 1<<20 + 1} {
		t.Run(name, func(t *testing.T) {
			s := serve(t)
			s.card(strings.Repeat("x", size), s.URL+"/rpc")
			if name == "over" {
				refused(t, s.URL, "", "larger than 1 MiB")
			} else if _, _, err := Dial(context.Background(), s.URL, Options{}); err != nil {
				t.Error(err)
			}
		})
	}
}

// An answer of the agent's is not bounded as its card is.
func TestAnAnswerIsNotBounded(t *testing.T) {
	s := serve(t)
	s.card("Echoes.", s.URL+"/rpc")
	s.mux.HandleFunc("/rpc", func(w http.ResponseWriter, r *http.Request) {
		var req struct{ ID any }
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"jsonrpc":"2.0","id":`)
		_ = json.NewEncoder(w).Encode(req.ID)
		_, _ = io.WriteString(w, `,"result":{"message":{"messageId":"m","role":"ROLE_AGENT","parts":[{"text":"`+strings.Repeat("x", 2<<20)+`"}]}}}`)
	})
	if got := say(t, s.URL, ""); len(got) != 2<<20 {
		t.Errorf("%d bytes", len(got))
	}
}

func TestAnOriginStatesItsPort(t *testing.T) {
	at := func(s string) string {
		u, err := url.Parse(s)
		if err != nil {
			t.Fatal(err)
		}
		return origin(u)
	}
	for _, same := range [][2]string{{"https://Host/a", "HTTPS://host:443/b"}, {"http://h", "http://h:80"}, {"http://[::1]:80", "http://[::1]"}} {
		if at(same[0]) != at(same[1]) {
			t.Errorf("%s is %s, %s is %s", same[0], at(same[0]), same[1], at(same[1]))
		}
	}
	for _, other := range [][2]string{{"http://h", "https://h"}, {"http://h", "http://h:81"}, {"http://h", "http://g"}} {
		if at(other[0]) == at(other[1]) {
			t.Errorf("%s and %s are both %s", other[0], other[1], at(other[0]))
		}
	}
}

// sent answers every request with a card at the host asked, and keeps the
// Authorization header of each.
type sent struct{ auth []string }

func (s *sent) RoundTrip(r *http.Request) (*http.Response, error) {
	s.auth = append(s.auth, r.Header.Get("Authorization"))
	card, err := json.Marshal(a2a.AgentCard{Name: "echo", SupportedInterfaces: []*a2a.AgentInterface{
		{URL: r.URL.Scheme + "://" + r.URL.Host + "/rpc", ProtocolBinding: a2a.TransportProtocolJSONRPC, ProtocolVersion: a2a.Version},
	}})
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(card)), Request: r}, err
}

// A token goes over http only to this machine; nothing is asked of another.
func TestATokenOverHTTP(t *testing.T) {
	for _, c := range []struct {
		url, token string
		refused    bool
	}{
		{url: "http://localhost:8080", token: "secret-token"},
		{url: "http://LocalHost", token: "secret-token"},
		{url: "http://127.0.0.1:8080", token: "secret-token"},
		{url: "http://[::1]:8080", token: "secret-token"},
		{url: "http://reviewer.example", token: "secret-token", refused: true},
		{url: "http://localhost.example", token: "secret-token", refused: true},
		{url: "http://192.0.2.1", token: "secret-token", refused: true},
		{url: "http://reviewer.example"},
		{url: "https://reviewer.example", token: "secret-token"},
	} {
		t.Run(c.url+" "+c.token, func(t *testing.T) {
			var got sent
			_, _, err := Dial(context.Background(), c.url, Options{Token: c.token, Transport: &got})
			if c.refused {
				if err == nil || !strings.Contains(err.Error(), "not loopback") || !strings.Contains(err.Error(), "in the clear") || len(got.auth) != 0 {
					t.Errorf("err %v after %d requests", err, len(got.auth))
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			want := ""
			if c.token != "" {
				want = "Bearer " + c.token
			}
			if len(got.auth) != 1 || got.auth[0] != want {
				t.Errorf("Authorization %q", got.auth)
			}
		})
	}
}

func TestAURLThatIsNone(t *testing.T) {
	for _, u := range []string{"", "x", "ftp://x", "http://"} {
		refused(t, u, "", "not an http")
	}
}
