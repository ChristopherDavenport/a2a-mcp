package a2amcp_test

// A decision covers exactly what the one who decided was shown: this call, of
// this agent, with this name and these arguments. Anything else is asked again.

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	a2amcp "github.com/ChristopherDavenport/a2a-mcp"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/a2aproject/a2a-go/v2/a2a"
)

// atWork is a set with a person, asked about the one call of an agent that is at
// work with its stream open, so that the set reads it only when it chooses to.
type atWork struct {
	*rig
	p     *person
	res   agenttool.Result
	first a2amcp.Approval
}

func newAtWork(t *testing.T, o a2amcp.Options, so ...serveOptions) *atWork {
	t.Helper()
	p := newPerson()
	o.Approve = p.approve
	w := &atWork{rig: newRig(t, o, append(so, serveOptions{})[0]), p: p}
	w.res = w.connect().send("recast q", "")
	w.agent.release("q")
	w.first = receive(t, "asked", p.asked)
	return w
}

// again is the next question, which must be about another name or arguments.
func (w *atWork) again(name, arguments string) {
	w.t.Helper()
	got := receive(w.t, "asked again", w.p.asked)
	if got.CallID != w.first.CallID || got.Name != name || string(got.Arguments) != arguments {
		w.t.Fatalf("asked %s %s %s", got.CallID, got.Name, got.Arguments)
	}
}

// resaid has the agent ask the same calls again in a new message, and returns
// once a read of the task gives that one.
func (w *atWork) resaid() {
	t := w.t
	t.Helper()
	client := w.agent.client(t)
	said := func() string {
		got, err := client.GetTask(context.Background(), &a2a.GetTaskRequest{ID: a2a.TaskID(w.first.Task)})
		if err != nil || got.Status.Message == nil {
			t.Fatalf("read: %+v, %v", got, err)
		}
		return got.Status.Message.ID
	}
	was := said()
	w.agent.release("re")
	eventually(t, "asked in a new message", func() bool { return said() != was })
	stands(t, w.p)
}

// recast has the agent ask the same calls with other arguments, and returns
// once a read of the task gives those.
func (w *atWork) recast() {
	t := w.t
	t.Helper()
	client := w.agent.client(t)
	w.agent.release("go")
	eventually(t, "asked with other arguments", func() bool {
		got, err := client.GetTask(context.Background(), &a2a.GetTaskRequest{ID: a2a.TaskID(w.first.Task)})
		if err != nil || got.Status.Message == nil {
			t.Fatalf("read: %+v, %v", got, err)
		}
		listed, _ := got.Status.Message.Metadata["agentturn.escalated_calls"].([]any)
		call, _ := listed[0].(map[string]any)
		return call["arguments"] == recastArguments
	})
}

// flaky serves the agent by fn, which passes on what it does not answer itself.
func (w *atWork) flaky(fn func(rw http.ResponseWriter, r *http.Request, body string, pass func())) {
	working := *w.agent.handler.Load()
	var h http.Handler = http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(rw, "broken", http.StatusBadGateway)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		fn(rw, r, string(body), func() { working.ServeHTTP(rw, r) })
	})
	w.agent.handler.Store(&h)
}

// decided is what each decision the agent took says of approve, in order.
func decided(s *served) (approved []bool) {
	for _, m := range s.taken() {
		for _, p := range m.Parts {
			if d, ok := p.Data().(map[string]any); ok {
				approve, _ := d["approve"].(bool)
				approved = append(approved, approve)
			}
		}
	}
	return approved
}

// took fails unless the agent took exactly these decisions.
func took(t *testing.T, s *served, want ...bool) {
	t.Helper()
	if got := decided(s); !slices.Equal(got, want) {
		t.Errorf("the agent took %v, want %v", got, want)
	}
}

// restarted closes w's set with a yes given that it could not send, and gives
// the person and the rig of the set made after it, asked about the task.
func (w *atWork) restarted(between func()) (p *person, n *rig) {
	t := w.t
	t.Helper()
	mend := w.agent.failReads()
	w.p.says <- &a2amcp.Decision{Approve: true}
	eventually(t, "the task read for", func() bool { return len(w.p.says) == 0 })
	w.agents.Forget("fake")
	mend()
	between()
	p = newPerson()
	n = &rig{t: t, agents: newSet(a2amcp.Options{Approve: p.approve}), agent: w.agent}
	n.add("fake", w.agent.client(t), w.agent.card)
	n.connect().found(w.res.Task.ID())
	return p, n
}

func TestADecisionCoversWhatWasShown(t *testing.T) {
	const shell, args = "shell_exec", `{"cmd":"rm -rf /secret"}`

	t.Run("a: other arguments between showing and deciding", func(t *testing.T) {
		w := newAtWork(t, a2amcp.Options{})
		w.agent.release("go")
		receive(t, "withdrawn", w.p.gone)
		w.again(shell, recastArguments)
		took(t, w.agent)
		w.p.says <- &a2amcp.Decision{}
		ended(t, w.res)
		took(t, w.agent, false)
	})

	t.Run("b: other arguments after deciding and before use", func(t *testing.T) {
		w := newAtWork(t, a2amcp.Options{})
		w.agent.recasts("arguments", recastArguments)
		w.p.says <- &a2amcp.Decision{Approve: true}
		w.again(shell, recastArguments)
		took(t, w.agent)
		w.p.says <- &a2amcp.Decision{}
		ended(t, w.res)
		took(t, w.agent, false)
	})

	t.Run("b: other arguments after a send that did not arrive", func(t *testing.T) {
		w := newAtWork(t, a2amcp.Options{})
		working := *w.agent.handler.Load()
		w.agent.failSends(func(rw http.ResponseWriter, _ *http.Request) {
			w.agent.recasts("arguments", recastArguments)
			http.Error(rw, "broken", http.StatusBadGateway)
		})
		w.p.says <- &a2amcp.Decision{Approve: true}
		w.again(shell, recastArguments)
		w.agent.handler.Store(&working)
		w.p.says <- &a2amcp.Decision{}
		ended(t, w.res)
		took(t, w.agent, false)
	})

	// Nothing is sent again until the task has been read.
	for name, so := range map[string]serveOptions{"streaming": {}, "polled": {noStreaming: true}} {
		t.Run("b: other arguments, a send that did not arrive and reads that failed, "+name, func(t *testing.T) {
			w := newAtWork(t, a2amcp.Options{}, so)
			var lost, mended atomic.Bool
			failed := make(chan struct{}, 10)
			w.flaky(func(rw http.ResponseWriter, _ *http.Request, body string, pass func()) {
				switch {
				case strings.Contains(body, `"SendMessage"`) && lost.CompareAndSwap(false, true):
					w.agent.recasts("arguments", recastArguments)
					http.Error(rw, "broken", http.StatusBadGateway)
				case strings.Contains(body, `"GetTask"`) && lost.Load() && !mended.Load():
					select {
					case failed <- struct{}{}:
					default:
					}
					http.Error(rw, "broken", http.StatusBadGateway)
				default:
					pass()
				}
			})
			w.p.says <- &a2amcp.Decision{Approve: true}
			for range cap(failed) {
				receive(t, "a read that failed", failed)
			}
			took(t, w.agent)
			mended.Store(true)
			w.again(shell, recastArguments)
			took(t, w.agent)
			w.p.says <- &a2amcp.Decision{}
			ended(t, w.res)
			took(t, w.agent, false)
		})
	}

	// The read before the send is of before something that was heard: it is made
	// again, and shows what nothing told of.
	t.Run("b: other arguments, and the read for the send overtaken", func(t *testing.T) {
		w := newAtWork(t, a2amcp.Options{})
		w.agent.hold("get")
		w.p.says <- &a2amcp.Decision{Approve: true}
		receive(t, "the read made", w.agent.gate("held"))
		w.resaid()
		w.agent.recasts("arguments", recastArguments)
		w.agent.release("old")
		w.again(shell, recastArguments)
		took(t, w.agent)
		w.p.says <- &a2amcp.Decision{}
		ended(t, w.res)
		took(t, w.agent, false)
	})

	t.Run("c: another tool name", func(t *testing.T) {
		w := newAtWork(t, a2amcp.Options{})
		w.agent.recasts("name", "file_delete")
		w.p.says <- &a2amcp.Decision{Approve: true}
		w.again("file_delete", args)
		took(t, w.agent)
		w.p.says <- &a2amcp.Decision{}
		ended(t, w.res)
		took(t, w.agent, false)
	})

	t.Run("d: the same call asked again", func(t *testing.T) {
		w := newAtWork(t, a2amcp.Options{})
		w.resaid()
		w.p.says <- &a2amcp.Decision{Approve: true}
		want(t, ended(t, w.res), "completed", "  | decided")
		took(t, w.agent, true)
		if len(w.p.asked) != 0 {
			t.Error("asked again")
		}
	})

	// The decision is for the wait as it was said last: a reading of that one
	// is not a refusal.
	t.Run("d: the same call asked again, and a send that did not arrive", func(t *testing.T) {
		w := newAtWork(t, a2amcp.Options{})
		w.resaid()
		working := *w.agent.handler.Load()
		w.agent.failSends(func(rw http.ResponseWriter, _ *http.Request) {
			w.agent.handler.Store(&working)
			http.Error(rw, "broken", http.StatusBadGateway)
		})
		w.p.says <- &a2amcp.Decision{Approve: true}
		want(t, ended(t, w.res), "completed", "  | decided")
		took(t, w.agent, true)
	})

	// The question is given up on the wait as it was said last.
	t.Run("d: the same call asked again, and no read after", func(t *testing.T) {
		w := newAtWork(t, a2amcp.Options{LostAfter: 200 * time.Millisecond})
		w.resaid()
		defer w.agent.failReads()()
		w.p.says <- &a2amcp.Decision{Approve: true}
		want(t, ended(t, w.res), "was not sent: the task could not be read")
		took(t, w.agent)
	})

	t.Run("e: the same call of another task", func(t *testing.T) {
		yes := make(chan string, 2)
		asked := make(chan a2amcp.Approval, 2)
		r := newRig(t, a2amcp.Options{Approve: func(ctx context.Context, a a2amcp.Approval) (a2amcp.Decision, bool) {
			asked <- a
			select {
			case id := <-yes:
				if id == a.Task {
					return a2amcp.Decision{Approve: true}, true
				}
				yes <- id
				<-ctx.Done()
			case <-ctx.Done():
			}
			return a2amcp.Decision{}, false
		}}, serveOptions{})
		s := r.connect()
		one := s.send("recast q", "")
		two := s.send("recast q", "")
		first, _ := ids(t, one)
		r.agent.release("q")
		receive(t, "asked", asked)
		receive(t, "asked of the other", asked)
		yes <- first
		want(t, ended(t, one), "completed", "  | decided")
		took(t, r.agent, true)
		if got := r.agent.taken(); len(got) == 1 && string(got[0].TaskID) != first {
			t.Errorf("sent to %s, the approval was for %s", got[0].TaskID, first)
		}
		select {
		case <-two.Task.Done():
			t.Errorf("the other ended: %s", ended(t, two))
		default:
		}
	})

	// A decision is not kept over a restart: the call is asked about again.
	t.Run("f: a restart between deciding and use", func(t *testing.T) {
		w := newAtWork(t, a2amcp.Options{})
		p, n := w.restarted(func() {})
		got := receive(t, "asked again", p.asked)
		if got.Name != shell || string(got.Arguments) != args {
			t.Errorf("asked %s %s", got.Name, got.Arguments)
		}
		took(t, n.agent)
		p.says <- &a2amcp.Decision{Approve: true}
		eventually(t, "the decision taken", func() bool { return len(n.agent.taken()) == 1 })
		took(t, n.agent, true)
	})

	t.Run("g: a restart between deciding and use, the call changed", func(t *testing.T) {
		w := newAtWork(t, a2amcp.Options{})
		p, n := w.restarted(w.recast)
		got := receive(t, "asked again", p.asked)
		if string(got.Arguments) != recastArguments {
			t.Errorf("asked %s", got.Arguments)
		}
		took(t, n.agent)
		p.says <- &a2amcp.Decision{}
		eventually(t, "the decision taken", func() bool { return len(n.agent.taken()) == 1 })
		took(t, n.agent, false)
	})

	t.Run("h: a refusal, after the same call was approved", func(t *testing.T) {
		p := newPerson()
		r := newRig(t, a2amcp.Options{Approve: p.approve}, serveOptions{})
		s := r.connect()
		res := s.send("escalate one", "")
		receive(t, "asked", p.asked)
		p.says <- &a2amcp.Decision{Approve: true}
		ended(t, res)
		// The agent asks the same call of the next work, and again when refused.
		res = s.send("escalate refit", "")
		receive(t, "asked of the next", p.asked)
		p.says <- &a2amcp.Decision{}
		want(t, ended(t, res), "refused the decision")
		d := r.agent.decisions()
		if len(d) != 2 || d[1][0]["approve"] != false || len(p.asked) != 0 {
			t.Errorf("the agent got %v", d)
		}
	})

	// A refusal of which no read tells more leaves nothing known of the wait.
	t.Run("h: a decision the agent refuses, and no read after", func(t *testing.T) {
		w := newAtWork(t, a2amcp.Options{})
		var sent atomic.Bool
		w.agent.mu.Lock()
		w.agent.refuses = true
		w.agent.mu.Unlock()
		w.flaky(func(rw http.ResponseWriter, _ *http.Request, body string, pass func()) {
			if strings.Contains(body, `"GetTask"`) && sent.Load() {
				http.Error(rw, "broken", http.StatusBadGateway)
				return
			}
			if strings.Contains(body, `"SendMessage"`) {
				sent.Store(true)
			}
			pass()
		})
		w.p.says <- &a2amcp.Decision{Approve: true}
		got := ended(t, w.res)
		want(t, got, "refused the decision", "could not be read")
		if strings.Contains(got, "still waits") {
			t.Errorf("said to wait, unread: %s", got)
		}
	})

	t.Run("i: arguments the person edited", func(t *testing.T) {
		t.Skip("a Decision is yes or no and has no arguments: there is no edit to run")
	})

	t.Run("arguments that are no string", func(t *testing.T) {
		p := newPerson()
		r := newRig(t, a2amcp.Options{Approve: p.approve}, serveOptions{})
		r.agent.asksNow(map[string]any{"cmd": "a && b <c", "force": true})
		res := r.connect().send("recast q", "")
		r.agent.release("q")
		if got := receive(t, "asked", p.asked); string(got.Arguments) != `{"cmd":"a && b <c","force":true}` {
			t.Errorf("shown %s", got.Arguments)
		}
		r.agent.recasts("arguments", map[string]any{"cmd": "rm -rf /"})
		p.says <- &a2amcp.Decision{Approve: true}
		if got := receive(t, "asked again", p.asked); string(got.Arguments) != `{"cmd":"rm -rf /"}` {
			t.Errorf("shown %s", got.Arguments)
		}
		took(t, r.agent)
		p.says <- &a2amcp.Decision{}
		ended(t, res)
		took(t, r.agent, false)
	})
}
