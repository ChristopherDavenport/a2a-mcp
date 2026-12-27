package a2amcp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	a2amcp "github.com/ChristopherDavenport/a2a-mcp"
	"github.com/ChristopherDavenport/a2a-mcp/connect"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
)

func TestTheToolsNamesAndHints(t *testing.T) {
	got := map[string]agenttool.Annotations{}
	for _, tool := range newRig(t, a2amcp.Options{}, serveOptions{}).connect().remote.Tools() {
		got[tool.Name()] = agenttool.AnnotationsOf(tool)
	}
	reads, acts := agenttool.Annotations{ReadOnly: true, OpenWorld: true}, agenttool.Annotations{Destructive: true, OpenWorld: true}
	for name, want := range map[string]agenttool.Annotations{"agents": reads, "agent_send": acts, "agent_read": reads, "agent_cancel": acts} {
		if got[name] != want {
			t.Errorf("%s: %+v", name, got[name])
		}
	}
	if len(got) != 4 {
		t.Errorf("tools %v", got)
	}
}

// An agent of 0.3 takes a message to a working task and says nothing on its
// stream until the task's next event: the message is known to be taken.
func TestAMessageToAWorkingTaskNothingFollows(t *testing.T) {
	for name, so := range map[string]serveOptions{"streaming": {}, "0.3": {v03: true}, "polled": {noStreaming: true}} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, a2amcp.Options{}, so)
			r.agent.bare = true
			_, task := r.begun("steer")
			eventually(t, "the agent takes messages", r.agent.takes)
			s := r.restart(a2amcp.Options{Wait: time.Second}).connect()
			res := s.send("held", fmt.Sprintf(`"task":%q`, task))
			if res.IsError || res.Task == nil {
				t.Fatalf("not followed: %s", text(res))
			}
			want(t, text(res), task, "working", "The answer follows")
			r.agent.release("held")
			want(t, ended(t, res), "completed", "  | steered: held")
		})
	}
}

// Two messages at once to a task nothing follows have one follow and one MCP
// task between them.
func TestTwoMessagesAtOnceToATaskNothingFollows(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	_, task := r.begun("pair go")
	eventually(t, "the agent takes messages", r.agent.takes)
	s := r.restart(a2amcp.Options{}).connect()
	// Neither message goes on to the agent before both are on their way.
	working := *r.agent.handler.Load()
	var both sync.WaitGroup
	both.Add(2)
	var held http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		if strings.Contains(string(body), `"SendMessage"`) {
			both.Done()
			both.Wait()
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		working.ServeHTTP(w, r)
	})
	r.agent.handler.Store(&held)
	results := make(chan agenttool.Result, 2)
	for _, input := range []string{"left", "right"} {
		go func() { results <- s.send(input, fmt.Sprintf(`"task":%q`, task)) }()
	}
	first, second := receive(t, "one send", results), receive(t, "the other", results)
	if first.Task == nil {
		first, second = second, first
	}
	if first.Task == nil || second.Task != nil {
		t.Fatalf("not one MCP task: %s\n%s", text(first), text(second))
	}
	want(t, text(second), task, "Sent. The answer comes with the task already running.")
	r.agent.release("go")
	want(t, ended(t, first), "completed", "  | both: ")
}

func TestARefusedMessageLeavesNothingFollowing(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{v03: true})
	_, task := r.begun("slow busy")
	s := r.restart(a2amcp.Options{}).connect()
	want(t, text(s.send("faster", fmt.Sprintf(`"task":%q`, task))), task, "refused", "not taken")
	reads := func() int {
		r.agent.mu.Lock()
		defer r.agent.mu.Unlock()
		return len(r.agent.histories) + r.agent.subscribes
	}
	before := reads()
	time.Sleep(150 * time.Millisecond)
	if n := reads() - before; n != 0 {
		t.Errorf("%d reads more", n)
	}
}

// gives calls agent_send in the background, on a context that cancel ends.
func (s *session) gives(input string) (cancel context.CancelFunc, result <-chan string) {
	s.t.Helper()
	ctx, cancel := context.WithCancel(s.ctx())
	out := make(chan string, 1)
	for _, tool := range s.remote.Tools() {
		if tool.Name() == "agent_send" {
			go func() {
				res, err := tool.Execute(ctx, agenttool.Call{ID: fmt.Sprint(calls.Add(1)), Args: fmt.Appendf(nil, `{"agent":"fake","input":%q}`, input)})
				out <- fmt.Sprint(text(res), err)
			}()
		}
	}
	return cancel, out
}

func TestACallCancelledBeforeTheAgentNamedATask(t *testing.T) {
	for name, noStreaming := range map[string]bool{"streaming": false, "polled": true} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, a2amcp.Options{}, serveOptions{noStreaming: noStreaming})
			cancel, result := r.connect().gives("late one")
			eventually(t, "the agent has the message", func() bool { return len(r.agent.messages()) == 1 })
			cancel()
			receive(t, "the call returns", result)
			time.Sleep(50 * time.Millisecond)
			r.agent.release("one")
			eventually(t, "the task is cancelled", func() bool { return len(r.agent.cancels()) == 1 })
		})
	}
}

// A task whose first word is that it waits is cancelled too, and nobody is asked
// to allow what it waits for.
func TestACancelledCallsTaskThatWaitsAtOnce(t *testing.T) {
	for name, noStreaming := range map[string]bool{"streaming": false, "polled": true} {
		t.Run(name, func(t *testing.T) {
			p := newPerson()
			r := newRig(t, a2amcp.Options{Approve: p.approve}, serveOptions{noStreaming: noStreaming})
			cancel, result := r.connect().gives("rests one")
			eventually(t, "the agent has the message", func() bool { return len(r.agent.messages()) == 1 })
			cancel()
			receive(t, "the call returns", result)
			time.Sleep(50 * time.Millisecond)
			r.agent.release("one")
			eventually(t, "the task is cancelled", func() bool { return len(r.agent.cancels()) == 1 })
			if len(p.asked) != 0 {
				t.Error("asked")
			}
		})
	}
}

// Neither an agent forgotten nor a wait that ran out has the task cancelled.
func TestATaskNamedLateIsLeft(t *testing.T) {
	for _, name := range []string{"forgotten", "waited"} {
		t.Run(name, func(t *testing.T) {
			o := a2amcp.Options{}
			if name == "waited" {
				o.Wait = 100 * time.Millisecond
			}
			r := newRig(t, o, serveOptions{})
			cancel, result := r.connect().gives("late two")
			eventually(t, "the agent has the message", func() bool { return len(r.agent.messages()) == 1 })
			if name == "forgotten" {
				cancel()
				receive(t, "the call returns", result)
				time.Sleep(50 * time.Millisecond)
				r.agents.Forget("fake")
			} else {
				defer cancel()
				want(t, receive(t, "the call returns", result), "did not answer within")
			}
			r.agent.release("two")
			time.Sleep(150 * time.Millisecond)
			if c := r.agent.cancels(); len(c) != 0 {
				t.Errorf("canceled %v", c)
			}
		})
	}
}

// A URL may hold a secret, and a redirect names another's address: neither is
// a model's to read.
func TestAnErrorNamesNoURL(t *testing.T) {
	agent := serve(t, serveOptions{})
	other := httptest.NewServer(http.NotFoundHandler())
	defer other.Close()
	var fail atomic.Pointer[http.HandlerFunc]
	mux := http.NewServeMux()
	srv := httptest.NewServer(mux)
	defer srv.Close()
	defer srv.CloseClientConnections()
	mux.HandleFunc("/s3cret/rpc", func(w http.ResponseWriter, r *http.Request) {
		if f := fail.Load(); f != nil {
			(*f)(w, r)
			return
		}
		(*agent.handler.Load()).ServeHTTP(w, r)
	})
	agent.card.SupportedInterfaces[0].URL = srv.URL + "/s3cret/rpc?key=s3cret"
	mux.Handle(a2asrv.WellKnownAgentCardPath, a2asrv.NewStaticAgentCardHandler(agent.card))
	client, card, err := connect.Dial(context.Background(), srv.URL, connect.Options{})
	if err != nil {
		t.Fatal(err)
	}
	r := &rig{t: t, agents: a2amcp.New(a2amcp.Options{}), agent: agent}
	if err := r.agents.Add("fake", client, card); err != nil {
		t.Fatal(err)
	}
	s := r.connect()
	res := s.send("slow on", "")
	task, _ := ids(t, res)
	if task == "" {
		t.Fatalf("no task: %s", text(res))
	}
	for name, f := range map[string]struct {
		do   http.HandlerFunc
		says string
	}{
		"broken off": {func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }, `[url]`},
		"sent away": {func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, other.URL+"/s3cret?key=s3cret", http.StatusTemporaryRedirect)
		}, "a redirect from [url] to [url] is not followed"},
		"said by it": {func(w http.ResponseWriter, r *http.Request) {
			var req struct{ ID any }
			_ = json.NewDecoder(r.Body).Decode(&req)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "error": map[string]any{"code": -32603, "message": "no route for http://" + r.Host + r.URL.String()}})
		}, "no route for [url]"},
	} {
		fail.Store(&f.do)
		got := map[string]string{
			"new work": text(s.send("echo x", "")), "a message": text(s.send("more", fmt.Sprintf(`"task":%q`, task))),
			"read": text(s.task("agent_read", task)), "cancel": text(s.task("agent_cancel", task)),
		}
		for of, words := range got {
			want(t, words, f.says)
			if strings.Contains(words, "s3cret") || strings.Contains(words, "://") {
				t.Errorf("%s, %s: %s", name, of, words)
			}
		}
		if err := res.Task.Cancel(context.Background()); err != nil && strings.Contains(err.Error(), "://") {
			t.Errorf("%s, the MCP task's cancel: %v", name, err)
		}
	}
}

// files is a file's parts in a message as the agent got it, after the text.
func files(m *a2a.Message) (got []string) {
	for _, p := range m.Parts[1:] {
		got = append(got, fmt.Sprintf("%s %s %s", p.Filename, p.MediaType, p.Raw()))
	}
	return got
}

func TestFilesInAMessage(t *testing.T) {
	const two = `"files":[{"name":"a.png","media_type":"image/png","data":"iVBORw=="},{"data":"aGk="}]`
	expect := []string{"a.png image/png \x89PNG", "  hi"}
	for name, so := range map[string]serveOptions{"streaming": {}, "0.3": {v03: true}, "polled": {noStreaming: true}} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, a2amcp.Options{}, so)
			s := r.connect()
			asked := s.send("ask", two)
			want(t, ended(t, asked), "input-required")
			task, _ := ids(t, asked)
			answer := s.send("Ann", fmt.Sprintf(`"task":%q,%s`, task, two))
			want(t, ended(t, answer), "completed")
			working := s.send("steer", "")
			task, _ = ids(t, working)
			eventually(t, "the agent takes messages", r.agent.takes)
			s.send("left", fmt.Sprintf(`"task":%q,%s`, task, two))
			want(t, ended(t, working), "completed")
			r.agent.mu.Lock()
			defer r.agent.mu.Unlock()
			for of, m := range map[string]*a2a.Message{"new work": r.agent.received[0], "an answer": r.agent.received[1], "to work": r.agent.steered[0]} {
				if got := files(m); !slices.Equal(got, expect) {
					t.Errorf("%s: %q", of, got)
				}
			}
		})
	}
}

func TestFilesThatAreRefused(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	for name, c := range map[string]struct{ files, says string }{
		"not base64":     {`{"data":"aGk="},{"name":"s3cret.txt","data":"s3cret!!"}`, "the data of file 2 is not base64"},
		"empty":          {`{"data":"aGk="},{"name":"a.txt","data":""}`, `file 2 ("a.txt") is empty; send the message without it. Nothing was sent`},
		"empty, no name": {`{"data":""}`, "file 1 is empty; send the message without it. Nothing was sent"},
		"data missing":   {`{"name":"a.txt"}`, `missing properties: ["data"]`},
		"too many":       {strings.TrimSuffix(strings.Repeat(`{"data":"aGk="},`, 11), ","), "11 files are more than the 10"},
		"a url":          {`{"data":"aGk=","url":"https://x.example"}`, `unknown field "url"`},
	} {
		res := s.send("echo x", `"files":[`+c.files+`]`)
		want(t, text(res), c.says)
		if !res.IsError || strings.Contains(text(res), "s3cret") {
			t.Errorf("%s: %s", name, text(res))
		}
	}
	want(t, text(s.send("", `"files":[{"data":"aGk="}]`)), "input is empty")
	if n := len(r.agent.messages()); n != 0 {
		t.Errorf("the agent was sent %d messages", n)
	}
}

// Only the agent's own answer says that a message was not taken.
func TestAMessageIsSaidNotTakenOnlyByTheAgent(t *testing.T) {
	const unknown, untaken = "It is not known whether the agent took the message.", "The message was not taken."
	for name, c := range map[string]struct {
		fail        http.HandlerFunc
		says, cause string
	}{
		"never answered": {func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }, unknown, ""},
		"broken off":     {func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }, unknown, "EOF"},
		"a gateway's": {func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "broken", http.StatusBadGateway)
		}, unknown, "502 Bad Gateway"},
		"refused": {func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":"1","error":{"code":-32600,"message":"no more today"}}`))
		}, untaken, "no more today"},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, a2amcp.Options{Wait: 300 * time.Millisecond}, serveOptions{})
			s := r.connect()
			asked := s.send("ask", "")
			ended(t, asked)
			question, _ := ids(t, asked)
			working, _ := ids(t, s.send("slow on", ""))
			r.agent.failSends(c.fail)
			for of, res := range map[string]agenttool.Result{
				"new work":  s.send("echo x", ""),
				"an answer": s.send("Ann", fmt.Sprintf(`"task":%q`, question)),
				"to work":   s.send("more", fmt.Sprintf(`"task":%q`, working)),
			} {
				got := text(res)
				want(t, got, c.says, c.cause)
				if !res.IsError || strings.Contains(got, unknown) && strings.Contains(got, untaken) {
					t.Errorf("%s: %s", of, got)
				}
				if shows := strings.Contains(got, "agent_read shows the task."); shows != (c.says == unknown && of != "new work") {
					t.Errorf("%s: names agent_read %t: %s", of, shows, got)
				}
			}
		})
	}
}
