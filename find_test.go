package a2amcp_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	a2amcp "github.com/ChristopherDavenport/a2a-mcp"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/a2aproject/a2a-go/v2/a2a"
)

// restart is a new set over the same agent, as after a restart: the old set
// follows nothing more.
func (r *rig) restart(o a2amcp.Options) *rig {
	r.t.Helper()
	r.agents.Forget("fake")
	n := &rig{t: r.t, agents: newSet(o), agent: r.agent}
	n.add("fake", r.agent.client(r.t), r.agent.card)
	return n
}

// find asks for the task with an MCP task id, as a resumed client does.
func (s *session) find(id string) (agenttool.Task, error) {
	return s.remote.ResumeTask(s.ctx(), id)
}

func (s *session) found(id string) agenttool.Task {
	s.t.Helper()
	task, err := s.find(id)
	if err != nil {
		s.t.Fatalf("find %q: %v", id, err)
	}
	return task
}

func state(t *testing.T, task agenttool.Task) agenttool.TaskState {
	t.Helper()
	st, err := task.State(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return st
}

// outcome waits for a found task to end and gives its result's text.
func outcome(t *testing.T, task agenttool.Task) string {
	t.Helper()
	return ended(t, agenttool.Result{Task: task})
}

// begun sends input and gives the MCP task's id and the A2A task's.
func (r *rig) begun(input string) (id, task string) {
	r.t.Helper()
	res := r.connect().send(input, "")
	if res.Task == nil {
		r.t.Fatalf("no MCP task: %s", text(res))
	}
	task, _ = ids(r.t, res)
	return res.Task.ID(), task
}

func TestAWorkingTaskIsFound(t *testing.T) {
	for name, so := range map[string]serveOptions{"streaming": {}, "polled": {noStreaming: true}, "0.3": {v03: true}} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, a2amcp.Options{}, so)
			id, task := r.begun("slow one")
			if !strings.HasPrefix(id, "fake/"+task+"/") {
				t.Errorf("the MCP task's id is %q", id)
			}
			found := r.restart(a2amcp.Options{}).connect().found(id)
			eventually(t, "it is read", func() bool {
				st := state(t, found)
				return st.Status == agenttool.TaskWorking && st.Message == "working"
			})
			// An answer nobody asked for is taken and dropped.
			if err := found.(agenttool.TaskAnswerer).Answer(context.Background(), "q1", agenttool.Answer{Action: agenttool.ActionCancel}); err != nil {
				t.Error(err)
			}
			r.agent.release("one")
			want(t, outcome(t, found), task, "completed", "  | done one")
		})
	}
}

func TestATaskThatEndedWhileAway(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	id, task := r.begun("slow two")
	again := r.restart(a2amcp.Options{})
	r.agent.release("two")
	eventually(t, "the agent ends it", func() bool {
		got, err := r.agent.client(t).GetTask(context.Background(), &a2a.GetTaskRequest{ID: a2a.TaskID(task)})
		return err == nil && got.Status.State == a2a.TaskStateCompleted
	})
	s := again.connect()
	want(t, outcome(t, s.found(id)), task, "completed", "  | done two")
	// And again: it is served still.
	want(t, outcome(t, s.found(id)), "  | done two")
}

func TestATaskThatAsksIsFound(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	id, task := r.begun("asks q")
	again := r.restart(a2amcp.Options{})
	r.agent.release("q")
	s := again.connect()
	got := s.found(id)
	want(t, outcome(t, got), task, "input-required", "  | which one?")
	answer := s.send("that", fmt.Sprintf(`"task":%q`, task))
	want(t, ended(t, answer), "completed", "  | hello that")
}

func TestAFoundApprovalIsAskedAgain(t *testing.T) {
	for name, so := range map[string]serveOptions{"streaming": {}, "polled": {noStreaming: true}, "0.3": {v03: true}} {
		t.Run(name, func(t *testing.T) {
			w := waiting(t, "escalate one", so)
			id := w.res.Task.ID()
			p := newPerson()
			s := w.rig.restart(a2amcp.Options{Approve: p.approve}).connect()
			receive(t, "the old question is withdrawn", w.p.gone)
			found := s.found(id)
			if a := receive(t, "asked again", p.asked); a.CallID != "1" || a.Task != w.task {
				t.Errorf("asked %+v", a)
			}
			want(t, state(t, found).Message, "waits for an approval")
			p.says <- &a2amcp.Decision{Approve: true}
			want(t, outcome(t, found), "completed", "  | decided")
			if len(p.asked) != 0 || len(w.agent.decisions()) != 1 {
				t.Errorf("asked %d more times, sent %d", len(p.asked), len(w.agent.decisions()))
			}
		})
	}
}

func TestAFoundApprovalWithNoApprove(t *testing.T) {
	w := waiting(t, "escalate one", serveOptions{})
	s := w.rig.restart(a2amcp.Options{}).connect()
	got := outcome(t, s.found(w.res.Task.ID()))
	want(t, got, w.task, "input-required", "approval or a sign-in")
	nothingShown(t, got)
}

func TestAnIDThatNamesNoTask(t *testing.T) {
	for name, so := range map[string]serveOptions{"1.0": {}, "0.3": {v03: true}} {
		t.Run(name, func(t *testing.T) {
			s := newRig(t, a2amcp.Options{}, so).connect()
			for _, id := range []string{
				"fake/nothing/x", // a task the agent does not know
				"ghost/t/x",      // an agent this server does not have
				"", "abc", "fake/t", "fake/t/x/y", "fake//x", "fake/t/", "fake/%zz/x", "%zz/t/x",
				"fake/" + strings.Repeat("t", 257) + "/x",
			} {
				if _, err := s.find(id); !errors.Is(err, agenttool.ErrTaskLost) {
					t.Errorf("find %q: %v", id, err)
				}
			}
		})
	}
}

func TestAnAgentThatIsAwayAtTheFind(t *testing.T) {
	for name, bare := range map[string]bool{"a snapshot first": false, "none, as a2a-go 0.3": true} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, a2amcp.Options{}, serveOptions{})
			r.agent.bare = bare
			id, task := r.begun("slow back")
			s := r.restart(a2amcp.Options{}).connect()
			r.agent.fail()
			found := s.found(id)
			if st := state(t, found); st.Status != agenttool.TaskWorking || st.Message != "not read yet" {
				t.Errorf("state %s: %s", st.Status, st.Message)
			}
			r.agent.comesBack()
			// The state is learned while the work goes on.
			eventually(t, "it is read", func() bool {
				return state(t, found).Message == "working"
			})
			r.agent.release("back")
			want(t, outcome(t, found), task, "completed", "  | done back")
		})
	}
}

// An agent that is back between a read that failed and the subscribe is read
// again: its stream alone may say nothing.
func TestAnAgentBackBetweenTheReadAndTheSubscribe(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	r.agent.bare = true
	id, task := r.begun("slow back")
	s := r.restart(a2amcp.Options{}).connect()
	r.agent.fail()
	found := s.found(id)
	var back atomic.Bool
	var handler http.Handler = http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, err := io.ReadAll(req.Body)
		req.Body = io.NopCloser(bytes.NewReader(body))
		away := !back.Load()
		if err != nil || strings.Contains(string(body), `"GetTask"`) {
			back.Store(true)
		}
		if away {
			http.Error(w, "broken", http.StatusBadGateway)
			return
		}
		(*r.agent.working).ServeHTTP(w, req)
	})
	r.agent.handler.Store(&handler)
	eventually(t, "it is read", func() bool { return state(t, found).Message == "working" })
	r.agent.release("back")
	want(t, outcome(t, found), task, "completed", "  | done back")
}

// A stream lost is taken up from a read: what changed while the agent could
// not be heard is seen with no further word from it, though a resubscribe
// gives no snapshot.
func TestWhatChangedWhileAStreamWasLostIsSeen(t *testing.T) {
	for input, c := range map[string]struct{ state, says string }{
		"guards lost": {"auth-required", "approval or a sign-in"},
		"slow lost":   {"completed", "  | done lost"},
	} {
		t.Run(input, func(t *testing.T) {
			r := newRig(t, a2amcp.Options{}, serveOptions{})
			r.agent.bare = true
			s := r.connect()
			res := s.send(input, "")
			time.Sleep(50 * time.Millisecond)
			// Nothing gets through from here until "read" is released.
			r.agent.mu.Lock()
			r.agent.holdsReads = true
			r.agent.mu.Unlock()
			r.agent.srv.CloseClientConnections()
			time.Sleep(50 * time.Millisecond)
			r.agent.release("lost")
			time.Sleep(50 * time.Millisecond)
			r.agent.release("read")
			want(t, ended(t, res), c.state, c.says)
			// A task seen to rest by a read is not subscribed to.
			if n := r.agent.subscribed(); n != 0 {
				t.Errorf("subscribed %d times", n)
			}
		})
	}
}

func TestAnAgentThatNeverComesBack(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	id, task := r.begun("slow never")
	s := r.restart(a2amcp.Options{LostAfter: 200 * time.Millisecond}).connect()
	r.agent.fail()
	want(t, outcome(t, s.found(id)), task, "lost", "Contact with the agent was lost")
}

func TestAFoundTaskIsCancelled(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	id, task := r.begun("slow c")
	found := r.restart(a2amcp.Options{}).connect().found(id)
	if err := found.Cancel(context.Background()); err != nil {
		t.Fatal(err)
	}
	if st := end(t, agenttool.Result{Task: found}); st.Status != agenttool.TaskCancelled {
		t.Errorf("status %s", st.Status)
	}
	if c := r.agent.cancels(); len(c) != 1 || string(c[0]) != task {
		t.Errorf("canceled %v", c)
	}
}

func TestSendToAFoundTaskJoinsIt(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	id, task := r.begun("steer")
	eventually(t, "the agent takes messages", r.agent.takes)
	s := r.restart(a2amcp.Options{}).connect()
	found := s.found(id)
	joined := s.send("held", fmt.Sprintf(`"task":%q`, task))
	if joined.Task != nil {
		t.Error("a second MCP task for one task")
	}
	want(t, text(joined), "comes with the task already running")
	r.agent.release("held")
	want(t, outcome(t, found), "completed", "  | steered: held")
}

func TestTwoFindsAtOnceAskOnce(t *testing.T) {
	w := waiting(t, "escalate one", serveOptions{})
	id := w.res.Task.ID()
	p := newPerson()
	s := w.rig.restart(a2amcp.Options{Approve: p.approve}).connect()
	receive(t, "the old question is withdrawn", w.p.gone)
	// Both finds are under way before either has read the task.
	w.agent.mu.Lock()
	w.agent.holdsReads = true
	w.agent.mu.Unlock()
	var both sync.WaitGroup
	tasks := make(chan agenttool.Task, 2)
	for range 2 {
		both.Go(func() {
			task, err := s.find(id)
			if err != nil {
				t.Error(err)
			}
			tasks <- task
		})
	}
	time.Sleep(200 * time.Millisecond)
	w.agent.release("read")
	both.Wait()
	receive(t, "asked", p.asked)
	time.Sleep(200 * time.Millisecond)
	if len(p.asked) != 0 {
		t.Fatal("asked twice for one wait")
	}
	p.says <- &a2amcp.Decision{Approve: true}
	for range 2 {
		want(t, outcome(t, <-tasks), "completed")
	}
}

func TestAnEarlierStretchShowsTheWorkNow(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	first := s.send("asks early", "")
	if first.Task == nil {
		t.Fatalf("no MCP task: %s", text(first))
	}
	task, _ := ids(t, first)
	r.agent.release("early")
	want(t, ended(t, first), "input-required")
	second := s.send("busy later", fmt.Sprintf(`"task":%q`, task))
	if second.Task == nil {
		t.Fatalf("no MCP task: %s", text(second))
	}
	if first.Task.ID() == second.Task.ID() {
		t.Fatal("two stretches have one id")
	}
	after := r.restart(a2amcp.Options{}).connect()
	later, early := after.found(second.Task.ID()), after.found(first.Task.ID())
	for _, found := range []agenttool.Task{later, early} {
		if st := state(t, found); st.Status != agenttool.TaskWorking {
			t.Errorf("status %s: %s", st.Status, st.Message)
		}
	}
	r.agent.release("later")
	want(t, outcome(t, later), "completed", "  | done later")
	want(t, outcome(t, early), "completed", "  | done later")
}

func TestANameWithAnyMarks(t *testing.T) {
	const name = `a/b %2F c`
	agent := serve(t, serveOptions{})
	set := func() *rig {
		r := &rig{t: t, agents: newSet(a2amcp.Options{}), agent: agent}
		r.add(name, agent.client(t), agent.card)
		return r
	}
	old := set()
	res := old.connect().call("agent_send", fmt.Sprintf(`{"agent":%q,"input":"slow marks"}`, name))
	if res.Task == nil {
		t.Fatalf("no MCP task: %s", text(res))
	}
	old.agents.Forget(name)
	found := set().connect().found(res.Task.ID())
	agent.release("marks")
	want(t, outcome(t, found), fmt.Sprintf("agent %q", name), "  | done marks")
}
