package a2amcp_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ChristopherDavenport/a2a-mcp"
	"github.com/ChristopherDavenport/agenttool"
)

// An answer to a request may have been made before what the stream has said
// since, and come after it. Applied, it would put "working" over a question the
// stream says no more of.

// stands fails when the question the person was asked is withdrawn, then has
// them allow the call.
func stands(t *testing.T, p *person) {
	t.Helper()
	select {
	case <-p.gone:
		t.Fatal("an older answer withdrew the question")
	case <-time.After(100 * time.Millisecond):
	}
	if len(p.asked) != 0 {
		t.Error("asked again")
	}
}

// The decision's answer says "working"; the stream has the next question by
// the time it comes.
func TestAnAnswerToADecisionOlderThanTheStream(t *testing.T) {
	w := waiting(t, "escalate later", serveOptions{})
	w.agent.mu.Lock()
	w.agent.holds = true
	w.agent.mu.Unlock()
	w.p.says <- &a2amcp.Decision{Approve: true}
	eventually(t, "the stream taken up", w.agent.watching)
	w.agent.release("q2")
	if second := receive(t, "the second call", w.p.asked); second.CallID != "2" {
		t.Fatalf("asked %+v", second)
	}
	w.agent.release("reply")
	eventually(t, "the answer taken", func() bool { return w.agents.Woken("fake", w.task) })
	stands(t, w.p)
	w.p.says <- &a2amcp.Decision{Approve: true}
	want(t, ended(t, w.res), "completed", "  | decided")
	if d := w.agent.steeredData(); len(d) != 1 || d[0]["call_id"] != "2" {
		t.Errorf("the agent then got %v", d)
	}
}

// The same of each call about a task: what it reads is made before the
// question and comes after it.
func TestAnAnswerToACallOlderThanTheStream(t *testing.T) {
	for name, c := range map[string]struct{ request, tool, more string }{
		"agent_read":            {"get", "agent_read", ""},
		"agent_send's read":     {"get", "agent_send", `,"input":"more"`},
		"agent_send's message":  {"send", "agent_send", `,"input":"more"`},
		"agent_cancel's answer": {"cancel", "agent_cancel", ""},
	} {
		t.Run(name, func(t *testing.T) {
			p := newPerson()
			r := newRig(t, a2amcp.Options{Approve: p.approve}, serveOptions{})
			s := r.connect()
			res := s.send("later q", "")
			task, _ := ids(t, res)
			r.agent.hold(c.request)
			called := make(chan agenttool.Result, 1)
			go func() {
				called <- s.call(c.tool, fmt.Sprintf(`{"agent":"fake","task":%q%s}`, task, c.more))
			}()
			receive(t, "the answer made", r.agent.gate("held"))
			r.agent.release("q")
			receive(t, "asked", p.asked)
			r.agent.release("old")
			receive(t, "the call's result", called)
			stands(t, p)
		})
	}
}

// The read of a task found again is older than what a call about it has found
// meanwhile.
func TestAnAnswerToFindOlderThanACall(t *testing.T) {
	served := serve(t, serveOptions{})
	p := newPerson()
	first, second := &rig{t: t, agents: newSet(a2amcp.Options{}), agent: served}, &rig{t: t, agents: newSet(a2amcp.Options{Approve: p.approve}), agent: served}
	first.add("fake", served.client(t), served.card)
	second.add("fake", served.client(t), served.card)
	res := first.connect().send("later q", "")
	task, _ := ids(t, res)
	served.hold("get")
	found := make(chan error, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	go func() {
		_, err := second.agents.Find(ctx, res.Task.ID())
		found <- err
	}()
	receive(t, "the answer made", served.gate("held"))
	served.release("q")
	eventually(t, "the question at the agent", func() bool {
		return strings.Contains(text(first.connect().task("agent_read", task)), "approval or a sign-in")
	})
	second.connect().task("agent_read", task)
	receive(t, "asked", p.asked)
	served.release("old")
	if err := receive(t, "found", found); err != nil {
		t.Fatal(err)
	}
	stands(t, p)
}

// With no stream, the follow's own read is one of two requests that overlap,
// and may be the older.
func TestAPollOlderThanACall(t *testing.T) {
	w := waiting(t, "escalate later", serveOptions{noStreaming: true})
	w.p.says <- &a2amcp.Decision{Approve: true}
	eventually(t, "the decision received", func() bool { return len(w.agent.decisions()) == 1 })
	w.agent.hold("get")
	receive(t, "a poll held", w.agent.gate("held"))
	w.agent.release("q2")
	eventually(t, "asked about the second call", func() bool {
		w.s.task("agent_read", w.task)
		return len(w.p.asked) == 1
	})
	<-w.p.asked
	before := len(w.agent.requests())
	w.agent.release("old")
	eventually(t, "the next poll", func() bool { return len(w.agent.requests()) > before })
	stands(t, w.p)
}

// The look after a decision whose answer was lost says the agent works; the
// stream has the next question by the time it comes.
func TestALookOlderThanTheStream(t *testing.T) {
	w := waiting(t, "escalate later", serveOptions{})
	working := *w.agent.handler.Load()
	var lost http.Handler = http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		if !strings.Contains(string(body), `"SendMessage"`) {
			working.ServeHTTP(rw, r)
			return
		}
		// The agent has it, and its answer does not come back.
		working.ServeHTTP(httptest.NewRecorder(), r)
		<-w.agent.gate("lost")
		http.Error(rw, "broken", http.StatusBadGateway)
	})
	w.agent.handler.Store(&lost)
	w.p.says <- &a2amcp.Decision{Approve: true}
	eventually(t, "the stream taken up", w.agent.watching)
	w.agent.hold("get")
	w.agent.release("lost")
	receive(t, "the look made", w.agent.gate("held"))
	w.agent.release("q2")
	receive(t, "asked", w.p.asked)
	w.agent.release("old")
	eventually(t, "the look taken", func() bool { return w.agents.Woken("fake", w.task) })
	stands(t, w.p)
}
