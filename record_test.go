package a2amcp_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	a2amcp "github.com/ChristopherDavenport/a2a-mcp"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agenttool/mcpclient"
	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2aclient"
)

// reached is the record of a result, nil for none.
func reached(t *testing.T, r agenttool.Result) *a2amcp.Reached {
	t.Helper()
	rec, err := agenttool.RecordOf(r.Details)
	if err != nil {
		t.Fatal(err)
	}
	if rec == nil {
		return nil
	}
	if rec.NS != a2amcp.ReachedNS {
		t.Fatalf("a record of %q", rec.NS)
	}
	var out a2amcp.Reached
	if err := json.Unmarshal(rec.Data, &out); err != nil {
		t.Fatal(err)
	}
	return &out
}

// callee checks that a send's result says it reached the agent, for its task
// and context.
func (r *rig) callee(res agenttool.Result) {
	r.t.Helper()
	task, contextID := ids(r.t, res)
	want := a2amcp.Reached{URL: r.agent.srv.URL, Task: task, Context: contextID, Relation: a2amcp.RelationSubsession}
	if got := reached(r.t, res); got == nil || !reflect.DeepEqual(*got, want) {
		r.t.Errorf("record %+v, want %+v, of\n%s", got, want, text(res))
	}
}

func TestASendSaysWhomItReached(t *testing.T) {
	for name, so := range map[string]serveOptions{"streaming": {}, "polled": {noStreaming: true}, "0.3": {v03: true}} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, a2amcp.Options{}, so)
			s := r.connect()
			res := s.send("slow one", "")
			if res.Task == nil {
				t.Fatal("no MCP task")
			}
			r.callee(res)
			r.agent.release("one")
			if st := end(t, res); st.Result == nil || reached(t, *st.Result) != nil {
				t.Errorf("the end says again whom the call reached: %+v", st.Result)
			}
			// A message is an answer with no task.
			r.callee(s.send("message with-context", ""))

			// The answer to a question is a call of its own.
			asked := s.send("ask", "")
			ended(t, asked)
			task, _ := ids(t, asked)
			r.callee(s.send("Ann", fmt.Sprintf(`"task":%q`, task)))
		})
	}
}

func TestAMessageToAWorkingTaskSaysWhomItReached(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	res := s.send("steer", "")
	task, _ := ids(t, res)
	eventually(t, "the agent takes messages", r.agent.takes)
	r.callee(s.send("left", fmt.Sprintf(`"task":%q`, task)))
	ended(t, res)

	// So has one from a client that takes no tasks.
	s.tasks = nil
	r.callee(s.send("slow later", ""))
}

func TestNoRecordOfAMessageNotTaken(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	first := s.send("echo x", "")
	ended(t, first)
	task, _ := ids(t, first)
	for name, res := range map[string]agenttool.Result{
		"to an ended task":    s.send("more", fmt.Sprintf(`"task":%q`, task)),
		"the list of agents":  s.call("agents", `{}`),
		"a send to no agent":  s.call("agent_send", `{"agent":"nobody","input":"x"}`),
		"an unknown argument": s.call("agent_send", `{"agent":"fake","input":"x","conversation":"y"}`),
	} {
		if got := reached(t, res); got != nil {
			t.Errorf("%s: record %+v", name, got)
		}
	}
}

func TestACancelSentIsSaid(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	check := func(what string, res *agenttool.Result, of agenttool.Result) {
		t.Helper()
		task, contextID := ids(t, of)
		want := a2amcp.Reached{URL: r.agent.srv.URL, Task: task, Context: contextID, Cancel: a2amcp.CancelSent}
		if res == nil {
			t.Fatalf("%s: no result", what)
		}
		if got := reached(t, *res); got == nil || !reflect.DeepEqual(*got, want) {
			t.Errorf("%s: record %+v, want %+v", what, got, want)
		}
	}
	mine := s.send("slow mine", "")
	if err := mine.Task.Cancel(context.Background()); err != nil {
		t.Fatal(err)
	}
	st := end(t, mine)
	if st.Status != agenttool.TaskCancelled {
		t.Fatalf("status %s", st.Status)
	}
	check("the MCP task", st.Result, mine)

	other := s.send("slow other", "")
	task, _ := ids(t, other)
	res := s.task("agent_cancel", task)
	check("agent_cancel", &res, other)
	if st := end(t, other); st.Status != agenttool.TaskCancelled || st.Result != nil {
		t.Errorf("a task whose cancel its client did not send says one: %+v", st)
	}
}

// The endpoint is the client's own, whatever the card lists beside it.
func TestTheEndpointIsTheClients(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	other := &a2a.AgentInterface{URL: "https://elsewhere.example/a2a", ProtocolBinding: a2a.TransportProtocolGRPC, ProtocolVersion: a2a.Version}
	listed := *r.agent.card
	listed.SupportedInterfaces = append([]*a2a.AgentInterface{other}, listed.SupportedInterfaces...)
	unlisted := *r.agent.card
	unlisted.SupportedInterfaces = []*a2a.AgentInterface{other}
	client := r.agent.client(t)
	bare, err := a2aclient.NewFromEndpoints(context.Background(), r.agent.card.SupportedInterfaces)
	if err != nil {
		t.Fatal(err)
	}
	cardless, err := a2aclient.NewFromEndpoints(context.Background(), r.agent.card.SupportedInterfaces)
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		client *a2aclient.Client
		card   *a2a.AgentCard
		url    string
	}{
		"neither":  {cardless, &unlisted, ""},
		"listed":   {client, &listed, r.agent.srv.URL},
		"no card":  {bare, &listed, r.agent.srv.URL},
		"unlisted": {client, &unlisted, ""},
	} {
		if err := r.agents.Add(name, tc.client, tc.card); err != nil {
			t.Fatal(err)
		}
		res := r.connect().call("agent_send", fmt.Sprintf(`{"agent":%q,"input":"echo x"}`, name))
		if got := reached(t, res); got == nil || got.URL != tc.url || got.Task == "" {
			t.Errorf("%s: record %+v, want url %q", name, got, tc.url)
		}
		if strings.Contains(text(res), r.agent.srv.URL) {
			t.Errorf("%s: a model reads the URL: %s", name, text(res))
		}
	}
	if client.Card() != r.agent.card {
		t.Error("the client's card was changed")
	}
	if bare.Card() != &listed {
		t.Errorf("the client that had no card holds %+v, not the one it was added with", bare.Card())
	}
	if cardless.Card() != nil {
		t.Errorf("a client was given a card that does not list its endpoint: %+v", cardless.Card())
	}
}

// origins are the origins of a result's record, "" for a result with none.
func origins(t *testing.T, r *a2amcp.Reached) string {
	t.Helper()
	if r == nil {
		return ""
	}
	raw, err := json.Marshal(r.Origins)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestAnAgentsOriginsComeBesideItsWords(t *testing.T) {
	const script = `script origin:{"agentturn.origin":{"session":"s","entry":"early"}};whole:first findings;` +
		`origin:{"agentturn.origin":{"session":"s","entry":"said"}};say:half way;wait:go;` +
		`origin:{"agentturn.origin":{"session":"s","entry":"last"}};whole:the report;whole:it again;done:all done`
	for name, so := range map[string]serveOptions{"1.0": {}, "0.3": {v03: true}} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, a2amcp.Options{}, so)
			s := r.connect(mcpclient.WithEvents())
			mine := s.events()
			res := s.send(script, "")
			task, contextID := ids(t, res)
			r.callee(res)
			for typ, want := range map[string]string{
				a2amcp.MessageEvent:  `[{"entry":"said","session":"s"}]`,
				a2amcp.ArtifactEvent: `[{"entry":"early","session":"s"}]`,
			} {
				var got []mcpclient.EventOccurrence
				eventually(t, typ, func() bool { got = append(got, mine.poll(typ)...); return len(got) > 0 })
				rec, _ := got[0].Meta[mcpclient.RecordMetaKey].(map[string]any)
				data, _ := rec["data"].(string)
				var said a2amcp.Reached
				if err := json.Unmarshal([]byte(data), &said); err != nil || rec["ns"] != a2amcp.ReachedNS || said.URL != r.agent.srv.URL || said.Task != task || said.Context != contextID || said.Relation != "" || origins(t, &said) != want {
					t.Errorf("%s: _meta %v, %v, want origins %s", typ, got[0].Meta, err, want)
				}
				if strings.Contains(string(got[0].Data), `"entry"`) {
					t.Errorf("%s: the origin is in the data: %s", typ, got[0].Data)
				}
			}
			r.agent.release("go")
			end := end(t, res)
			// The first artifact came as an event, with its own.
			if got := origins(t, reached(t, *end.Result)); got != `[{"entry":"said","session":"s"},{"entry":"last","session":"s"}]` {
				t.Errorf("the end's origins %s", got)
			}
			read := s.task("agent_read", task)
			if rec := reached(t, read); rec == nil || rec.Relation != "" || rec.Task != task || origins(t, rec) != `[{"entry":"last","session":"s"},{"entry":"early","session":"s"}]` {
				t.Errorf("agent_read's record %+v", rec)
			}
			for _, r := range []agenttool.Result{res, *end.Result, read} {
				if strings.Contains(text(r), "agentturn.origin") || strings.Contains(text(r), `"last"`) {
					t.Errorf("a model reads an origin:\n%s", text(r))
				}
			}
		})
	}
}

// An event says whose words it gives though the agent, as one elsewhere, says
// nothing of where it wrote them. So does an agent_read, whose call began none of
// the work; the end of the work is the send's that did, and has no record.
func TestAnEventSaysWhoseWordsItGives(t *testing.T) {
	for name, so := range map[string]serveOptions{"1.0": {}, "0.3": {v03: true}} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, a2amcp.Options{}, so)
			s := r.connect(mcpclient.WithEvents())
			mine := s.events()
			res := s.send(`script whole:first findings;say:half way;wait:go;done:all done`, "")
			task, contextID := ids(t, res)
			for _, typ := range []string{a2amcp.MessageEvent, a2amcp.ArtifactEvent} {
				var got []mcpclient.EventOccurrence
				eventually(t, typ, func() bool { got = append(got, mine.poll(typ)...); return len(got) > 0 })
				want := fmt.Sprintf(`{"url":%q,"task":%q,"context":%q}`, r.agent.srv.URL, task, contextID)
				if rec := got[0].Record; rec == nil || rec.NS != a2amcp.ReachedNS || string(rec.Data) != want {
					t.Errorf("%s: record %+v, want %s", typ, rec, want)
				}
			}
			r.agent.release("go")
			if got := reached(t, *end(t, res).Result); got != nil {
				t.Errorf("the end's record %+v", got)
			}
			want := a2amcp.Reached{URL: r.agent.srv.URL, Task: task, Context: contextID}
			if got := reached(t, s.task("agent_read", task)); got == nil || !reflect.DeepEqual(*got, want) {
				t.Errorf("agent_read's record %+v, want %+v", got, want)
			}
		})
	}
}

// Two agents may be at one URL, where only the task tells their work apart. What
// one says of the other's task, which a model asked it about, is not put under it;
// its own it knows.
func TestARefusalNamesNoOtherAgentsTask(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	other := &losing{RoundTripper: http.DefaultTransport}
	client, err := a2aclient.NewFromCard(context.Background(), r.agent.card, a2aclient.WithJSONRPCTransport(&http.Client{Transport: other}))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.agents.Add("other", client, r.agent.card); err != nil {
		t.Fatal(err)
	}
	s := r.connect()
	mine := s.send("slow mine", "")
	task, _ := ids(t, mine)
	theirs := s.call("agent_send", `{"agent":"other","input":"slow theirs"}`)
	own, _ := ids(t, theirs)
	other.lose.Store(true)
	for tool, args := range map[string]string{"agent_read": "", "agent_cancel": "", "agent_send": `,"input":"more"`} {
		res := s.call(tool, fmt.Sprintf(`{"agent":"other","task":%q%s}`, task, args))
		if got := reached(t, res); got == nil || !res.IsError || !reflect.DeepEqual(*got, a2amcp.Reached{URL: r.agent.srv.URL}) {
			t.Errorf("%s: record %+v of\n%s", tool, got, text(res))
		}
	}
	res := s.call("agent_read", fmt.Sprintf(`{"agent":"other","task":%q}`, own))
	if got := reached(t, res); got == nil || !res.IsError || !reflect.DeepEqual(*got, a2amcp.Reached{URL: r.agent.srv.URL, Task: own}) {
		t.Errorf("a read of its own: record %+v of\n%s", got, text(res))
	}
	r.agent.release("mine")
	r.agent.release("theirs")
	ended(t, mine)
}

// losing answers each request as an agent that knows no such task does, once lose
// is set.
type losing struct {
	http.RoundTripper
	lose atomic.Bool
}

func (l *losing) RoundTrip(req *http.Request) (*http.Response, error) {
	if !l.lose.Load() {
		return l.RoundTripper.RoundTrip(req)
	}
	var call struct {
		ID json.RawMessage `json:"id"`
	}
	if err := json.NewDecoder(req.Body).Decode(&call); err != nil {
		return nil, err
	}
	_ = req.Body.Close()
	body := fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"error":{"code":-32001,"message":"task not found"}}`, call.ID)
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: req}, nil
}

// What an agent says as it refuses is its words too, of no work: the record has no
// relation. An agent that cannot be reached said none.
func TestARefusalSaysWhoRefused(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	first := s.send("echo x", "")
	ended(t, first)
	task, _ := ids(t, first)
	work := s.send("slow busy", "")
	working, _ := ids(t, work)
	for what, tc := range map[string]struct {
		res  agenttool.Result
		task string
	}{
		"a read of no task":                  {s.task("agent_read", "nothing"), ""},
		"a cancel of none":                   {s.task("agent_cancel", "nothing"), ""},
		"a cancel of a task that ended":      {s.task("agent_cancel", task), ""},
		"a message to no task":               {s.send("more", `"task":"nothing"`), ""},
		"a message a working task takes not": {s.send("faster", fmt.Sprintf(`"task":%q`, working)), working},
	} {
		if got := reached(t, tc.res); got == nil || !tc.res.IsError || !reflect.DeepEqual(*got, a2amcp.Reached{URL: r.agent.srv.URL, Task: tc.task}) {
			t.Errorf("%s: record %+v", what, got)
		}
	}
	r.agent.release("busy")
	ended(t, work)
	r.agent.srv.Close()
	if res := s.task("agent_read", task); !res.IsError || reached(t, res) != nil {
		t.Errorf("an agent that is gone: %+v", res)
	}
}

func TestAnOriginThatIsNoSmallObjectIsDropped(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	big := strings.Repeat("x", 600)
	for _, origin := range []string{`"text"`, `7`, `[{"session":"s"}]`, `{"session":"` + big + `"}`, `null`} {
		res := s.send(`script origin:{"agentturn.origin":`+origin+`};whole:words;done:`, "")
		st := end(t, res)
		if got := reached(t, *st.Result); got != nil && got.Origins != nil {
			t.Errorf("%.20s: origins %s", origin, got.Origins)
		}
	}
}

// The harness's metadata goes with each message, and no key of the message's own
// is taken from it.
func TestTheHarnesssMetadataGoesWithEachMessage(t *testing.T) {
	p := newPerson()
	r := &rig{t: t, agents: a2amcp.New(a2amcp.Options{Approve: p.approve}), agent: serve(t, serveOptions{extension: true})}
	with := a2amcp.WithMessageMetadata(func(_ context.Context, msg *a2a.Message) map[string]any {
		return map[string]any{"harness": "for " + msg.ContextID, "agentturn.steer": "no"}
	})
	if err := r.agents.Add("fake", r.agent.client(t), r.agent.card, with); err != nil {
		t.Fatal(err)
	}
	s := r.connect()
	first := s.send("steer", `"context":"mine"`)
	task, _ := ids(t, first)
	eventually(t, "the agent takes messages", r.agent.takes)
	s.send("left", fmt.Sprintf(`"task":%q`, task))
	ended(t, first)
	asked := s.send("escalate one", `"context":"mine"`)
	receive(t, "the question", p.asked)
	p.says <- &a2amcp.Decision{Approve: true}
	ended(t, asked)

	r.agent.mu.Lock()
	defer r.agent.mu.Unlock()
	msgs := append(append([]*a2a.Message(nil), r.agent.received...), r.agent.steered...)
	if len(msgs) != 4 {
		t.Fatalf("%d messages", len(msgs))
	}
	for i, m := range msgs {
		if m.Metadata["harness"] != "for mine" {
			t.Errorf("message %d: metadata %v", i, m.Metadata)
		}
	}
	if m := r.agent.steered[0]; m.Metadata["agentturn.steer"] != true {
		t.Errorf("the steer's own mark was replaced: %v", m.Metadata)
	}
}
