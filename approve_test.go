package a2amcp_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	a2amcp "github.com/ChristopherDavenport/a2a-mcp"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2aclient"
	"github.com/a2aproject/a2a-go/v2/a2acompat/a2av0"
)

// person decides what a set asks: nil on says is no decision.
type person struct {
	asked chan a2amcp.Approval
	says  chan *a2amcp.Decision
	// gone is told each question withdrawn before it was answered.
	gone chan struct{}
}

func newPerson() *person {
	return &person{asked: make(chan a2amcp.Approval, 8), says: make(chan *a2amcp.Decision, 8), gone: make(chan struct{}, 8)}
}

func (p *person) approve(ctx context.Context, a a2amcp.Approval) (a2amcp.Decision, bool) {
	p.asked <- a
	select {
	case d := <-p.says:
		if d == nil {
			return a2amcp.Decision{}, false
		}
		return *d, true
	case <-ctx.Done():
		p.gone <- struct{}{}
		return a2amcp.Decision{}, false
	}
}

func receive[T any](t *testing.T, what string, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(10 * time.Second):
		t.Fatalf("never: %s", what)
		panic("unreachable")
	}
}

// waits is a rig with a person, whose agent was sent work that asks to be
// allowed something, and the person asked.
type waits struct {
	*rig
	s     *session
	p     *person
	res   agenttool.Result
	task  string
	first a2amcp.Approval
}

func waiting(t *testing.T, input string, so serveOptions) *waits {
	t.Helper()
	p := newPerson()
	r := newRig(t, a2amcp.Options{Approve: p.approve}, so)
	w := &waits{rig: r, s: r.connect(), p: p}
	w.res = w.s.send(input, "")
	w.first = receive(t, "asked", p.asked)
	w.task, _ = ids(t, w.res)
	return w
}

// nothingShown fails when a text holds anything of a call.
func nothingShown(t *testing.T, texts ...string) {
	t.Helper()
	for _, s := range texts {
		if strings.Contains(s, "shell_exec") || strings.Contains(s, "rm -rf") || strings.Contains(s, "the policy asks") {
			t.Errorf("a model was shown the call:\n%s", s)
		}
	}
}

func TestAnApprovalIsDecidedByTheHarness(t *testing.T) {
	for name, so := range map[string]serveOptions{"1.0": {}, "0.3": {v03: true}, "polled": {noStreaming: true}} {
		t.Run(name, func(t *testing.T) {
			w := waiting(t, "escalate one", so)
			_, contextID := ids(t, w.res)
			got := w.first
			if got.Agent != "fake" || got.Task != w.task || got.Context != contextID || got.CallID != "1" ||
				got.Name != "shell_exec" || string(got.Arguments) != `{"cmd":"rm -rf /secret"}` || got.Reason != "the policy asks" {
				t.Errorf("asked %+v", got)
			}
			// While the person thinks: the MCP task works and says why, and
			// nothing else is blocked.
			st, err := w.res.Task.State(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if st.Status != agenttool.TaskWorking {
				t.Errorf("status %s", st.Status)
			}
			read := text(w.s.task("agent_read", w.task))
			want(t, read, "approval or a sign-in")
			refusal := w.s.send("yes", fmt.Sprintf(`"task":%q`, w.task))
			want(t, text(refusal), "Nothing was sent")
			nothingShown(t, read, text(refusal), st.Message, text(w.res))
			// Reads of the same wait ask no second time.
			time.Sleep(150 * time.Millisecond)
			if len(w.p.asked) != 0 {
				t.Error("asked again")
			}
			w.p.says <- &a2amcp.Decision{Approve: true}
			final := ended(t, w.res)
			want(t, final, "completed", "  | decided")
			nothingShown(t, final, text(w.s.task("agent_read", w.task)))
			d := w.agent.decisions()
			if len(d) != 1 || len(d[0]) != 1 || d[0][0]["type"] != "agentturn.approval" || d[0][0]["call_id"] != "1" || d[0][0]["approve"] != true {
				t.Errorf("the agent got %v", d)
			}
			if _, ok := d[0][0]["by"]; ok {
				t.Error("a decider was named unasked")
			}
		})
	}
}

func TestTheStatusOfATaskThatWaitsSaysSo(t *testing.T) {
	w := waiting(t, "escalate one", serveOptions{})
	eventually(t, "the status message", func() bool {
		st, err := w.res.Task.State(context.Background())
		return err == nil && strings.Contains(st.Message, "waits for an approval")
	})
	w.p.says <- &a2amcp.Decision{Approve: true}
	ended(t, w.res)
}

func TestARefusalWithANote(t *testing.T) {
	w := waiting(t, "escalate one", serveOptions{})
	w.p.says <- &a2amcp.Decision{Note: "not that directory", By: "human"}
	want(t, ended(t, w.res), "completed")
	d := w.agent.decisions()[0][0]
	if d["approve"] != false || d["note"] != "not that directory" || d["by"] != "human" {
		t.Errorf("the agent got %v", d)
	}
}

func TestNoDecisionLeavesTheTaskWaiting(t *testing.T) {
	w := waiting(t, "escalate one", serveOptions{})
	w.p.says <- nil
	got := ended(t, w.res)
	want(t, got, w.task, "input-required", "approval or a sign-in")
	nothingShown(t, got)
	if d := w.agent.decisions(); len(d) != 0 {
		t.Errorf("sent %v", d)
	}
}

func TestTwoCallsInOneWait(t *testing.T) {
	w := waiting(t, "escalate two", serveOptions{})
	w.p.says <- &a2amcp.Decision{Approve: true}
	if second := receive(t, "the second call", w.p.asked); second.CallID != "2" {
		t.Errorf("asked %+v", second)
	}
	w.p.says <- &a2amcp.Decision{}
	ended(t, w.res)
	d := w.agent.decisions()
	if len(d) != 1 || len(d[0]) != 2 || d[0][0]["approve"] != true || d[0][1]["approve"] != false || d[0][1]["call_id"] != "2" {
		t.Errorf("the agent got %v", d)
	}
}

func TestOneCallUndecidedSendsNone(t *testing.T) {
	w := waiting(t, "escalate two", serveOptions{})
	w.p.says <- &a2amcp.Decision{Approve: true}
	receive(t, "the second call", w.p.asked)
	w.p.says <- nil
	want(t, ended(t, w.res), "input-required", "approval or a sign-in")
	if d := w.agent.decisions(); len(d) != 0 {
		t.Errorf("sent %v", d)
	}
}

func TestASecondWait(t *testing.T) {
	for name, noStreaming := range map[string]bool{"streaming": false, "polled": true} {
		t.Run(name, func(t *testing.T) {
			w := waiting(t, "escalate again", serveOptions{noStreaming: noStreaming})
			w.p.says <- &a2amcp.Decision{Approve: true}
			if again := receive(t, "asked again", w.p.asked); again.CallID != "2" {
				t.Errorf("asked %+v", again)
			}
			w.p.says <- &a2amcp.Decision{}
			want(t, ended(t, w.res), "completed", "  | decided")
			if d := w.agent.decisions(); len(d) != 2 || d[1][0]["approve"] != false {
				t.Errorf("the agent got %v", d)
			}
		})
	}
}

// What ends the wait while the person thinks withdraws the question, and no
// decision is sent.
func TestAWaitThatEndsWithdrawsTheQuestion(t *testing.T) {
	ctx := context.Background()
	for name, finish := range map[string]func(w *waits){
		"cancelled by the caller": func(w *waits) {
			if err := w.res.Task.Cancel(ctx); err != nil {
				w.s.t.Fatal(err)
			}
		},
		"cancelled by the tool": func(w *waits) { w.s.task("agent_cancel", w.task) },
		"ended by the agent": func(w *waits) {
			if _, err := w.agent.client(w.s.t).CancelTask(ctx, &a2a.CancelTaskRequest{ID: a2a.TaskID(w.task)}); err != nil {
				w.s.t.Fatal(err)
			}
		},
		"answered elsewhere": func(w *waits) {
			m := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewDataPart(map[string]any{"type": "agentturn.approval", "call_id": "1", "approve": false}))
			m.TaskID = a2a.TaskID(w.task)
			if _, err := w.agent.client(w.s.t).SendMessage(ctx, &a2a.SendMessageRequest{Message: m}); err != nil {
				w.s.t.Fatal(err)
			}
		},
		"forgotten": func(w *waits) { w.agents.Forget("fake") },
	} {
		t.Run(name, func(t *testing.T) {
			w := waiting(t, "escalate one", serveOptions{})
			before := len(w.agent.decisions())
			finish(w)
			receive(t, "withdrawn", w.p.gone)
			st := end(t, w.res)
			if st.Result != nil {
				nothingShown(t, text(*st.Result))
			}
			// A decision that comes after is dropped.
			w.p.says <- &a2amcp.Decision{Approve: true}
			time.Sleep(50 * time.Millisecond)
			sent := len(w.agent.decisions()) - before
			if name == "answered elsewhere" {
				sent--
			}
			if sent != 0 {
				t.Errorf("sent %d decisions", sent)
			}
		})
	}
}

// A wait that changes while the harness is asked about it is asked about anew,
// and the decision on what was shown before is not sent.
func TestAWaitThatChangesWhileItIsAskedAbout(t *testing.T) {
	for name, change := range map[string]func(t *testing.T, r *rig, p *person){
		// The same status message, with another argument.
		"the stream tells": func(t *testing.T, r *rig, p *person) {
			r.agent.release("go")
			receive(t, "withdrawn", p.gone)
		},
		// The stream says nothing of it.
		"only a read shows it": func(_ *testing.T, r *rig, p *person) {
			r.agent.recasts("arguments", recastArguments)
			p.says <- &a2amcp.Decision{Approve: true}
		},
	} {
		t.Run(name, func(t *testing.T) {
			p := newPerson()
			r := newRig(t, a2amcp.Options{Approve: p.approve}, serveOptions{})
			res := r.connect().send("recast q", "")
			r.agent.release("q")
			first := receive(t, "asked", p.asked)
			change(t, r, p)
			again := receive(t, "asked again", p.asked)
			if again.CallID != first.CallID || string(again.Arguments) != recastArguments {
				t.Fatalf("asked %+v", again)
			}
			if got := r.agent.taken(); len(got) != 0 {
				t.Fatalf("the decision on the call as it was is sent: %d messages", len(got))
			}
			p.says <- &a2amcp.Decision{Note: "no"}
			want(t, ended(t, res), "completed", "  | decided")
			got := r.agent.taken()
			if len(got) != 1 {
				t.Fatalf("%d messages were taken, want the one decision", len(got))
			}
			if d := got[0].Parts[0].Data().(map[string]any); d["approve"] != false || d["note"] != "no" {
				t.Errorf("the agent got %v", d)
			}
		})
	}
}

// A read made before the wait changed, and taken after, does not bring the
// call back as it was.
func TestAReadOlderThanAChangedWait(t *testing.T) {
	p := newPerson()
	r := newRig(t, a2amcp.Options{Approve: p.approve}, serveOptions{})
	s := r.connect()
	res := s.send("recast q", "")
	task, _ := ids(t, res)
	r.agent.release("q")
	receive(t, "asked", p.asked)
	r.agent.hold("get")
	read := make(chan struct{})
	go func() {
		defer close(read)
		s.task("agent_read", task)
	}()
	receive(t, "the read made", r.agent.gate("held"))
	r.agent.release("go")
	receive(t, "withdrawn", p.gone)
	receive(t, "asked again", p.asked)
	r.agent.release("old")
	receive(t, "the read answered", read)
	stands(t, p)
	p.says <- &a2amcp.Decision{Approve: true}
	ended(t, res)
}

// A decision whose task cannot be read before it is sent is given up in time,
// and not sent.
func TestADecisionThatCannotBeReadForIsGivenUp(t *testing.T) {
	p := newPerson()
	r := newRig(t, a2amcp.Options{Approve: p.approve, LostAfter: 200 * time.Millisecond}, serveOptions{})
	res := r.connect().send("recast q", "")
	r.agent.release("q")
	receive(t, "asked", p.asked)
	// Reads alone fail: the stream stays, and no poll is made beside it.
	defer r.agent.failReads()()
	p.says <- &a2amcp.Decision{Approve: true}
	got := ended(t, res)
	want(t, got, "was not sent: the task could not be read")
	if strings.Contains(got, "still waits") {
		t.Errorf("said to wait, unread: %s", got)
	}
	if got := r.agent.taken(); len(got) != 0 {
		t.Errorf("sent %d messages", len(got))
	}
}

// A decision that got no answer, of a task that then cannot be read, is not
// said to be undecided.
func TestADecisionThatMayHaveArrived(t *testing.T) {
	p := newPerson()
	r := newRig(t, a2amcp.Options{Approve: p.approve, Wait: time.Second, LostAfter: 200 * time.Millisecond}, serveOptions{})
	res := r.connect().send("recast q", "")
	r.agent.release("q")
	receive(t, "asked", p.asked)
	r.agent.failSends(func(w http.ResponseWriter, _ *http.Request) {
		r.agent.failReads()
		http.Error(w, "broken", http.StatusBadGateway)
	})
	p.says <- &a2amcp.Decision{Approve: true}
	got := ended(t, res)
	want(t, got, "not known whether the agent took the decision")
	if strings.Contains(got, "still waits") {
		t.Errorf("said to wait, unread: %s", got)
	}
}

// A decision that cannot be sent is sent when the agent is back, and is not
// asked for again.
func TestADecisionWaitsForTheAgent(t *testing.T) {
	w := waiting(t, "escalate one", serveOptions{})
	mend := w.agent.fail()
	w.p.says <- &a2amcp.Decision{Approve: true}
	time.Sleep(150 * time.Millisecond)
	select {
	case <-w.res.Task.Done():
		t.Fatalf("ended: %s", ended(t, w.res))
	default:
	}
	mend()
	want(t, ended(t, w.res), "completed", "  | decided")
	if d := w.agent.decisions(); len(d) != 1 || d[0][0]["approve"] != true {
		t.Errorf("the agent got %v", d)
	}
	if len(w.p.asked) != 0 {
		t.Error("asked again")
	}
}

// The agent fails each send, or takes the request and never replies: it may
// have the decision, though a read still shows the wait.
func TestADecisionWithNoAnswer(t *testing.T) {
	for name, fail := range map[string]http.HandlerFunc{
		"broken": func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "broken", http.StatusBadGateway) },
		"silent": func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() },
		// The connection is reset once the request is read.
		"reset": func(w http.ResponseWriter, _ *http.Request) {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				return
			}
			_ = conn.(*net.TCPConn).SetLinger(0)
			_ = conn.Close()
		},
	} {
		t.Run(name, func(t *testing.T) {
			p := newPerson()
			r := newRig(t, a2amcp.Options{Approve: p.approve, Wait: time.Second, LostAfter: 200 * time.Millisecond}, serveOptions{})
			s := r.connect()
			res := s.send("escalate one", "")
			receive(t, "asked", p.asked)
			r.agent.failSends(fail)
			p.says <- &a2amcp.Decision{Approve: true}
			got := ended(t, res)
			want(t, got, "input-required", "it may have arrived, and the task still waited when it was read")
			if strings.Contains(got, "could not be sent") || strings.Contains(got, "still waits") {
				t.Errorf("more is said than is known: %s", got)
			}
			nothingShown(t, got)
		})
	}
}

// nowhere is a port nothing can listen at, so that no connection to it is made.
// The port of a server that was closed is not one: another server may get it.
const nowhere = "127.0.0.1:0"

// sendsNowhere is a client's way to an agent that takes its messages elsewhere,
// to where no connection is made, from the send after the first after.
type sendsNowhere struct {
	after int32
	// first is called before the first send taken elsewhere.
	first func()
	sends atomic.Int32
}

func (n *sendsNowhere) RoundTrip(r *http.Request) (*http.Response, error) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, err
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	if strings.Contains(string(body), `"SendMessage"`) || strings.Contains(string(body), `"message/send"`) {
		if at := n.sends.Add(1) - n.after; at > 0 {
			if at == 1 && n.first != nil {
				n.first()
			}
			r = r.Clone(r.Context())
			r.URL.Host, r.Host = nowhere, nowhere
		}
	}
	return http.DefaultTransport.RoundTrip(r)
}

// That a decision was not sent is said only where no send of it can have
// arrived: where no connection was made for any of them.
func TestADecisionWithNoConnection(t *testing.T) {
	const unsent = "The decision could not be sent to the agent: the task still waits."
	broken := func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "broken", http.StatusBadGateway) }
	for name, c := range map[string]struct {
		so serveOptions
		// arrive is how many sends reach the agent, which fails them.
		arrive int32
		unread bool
		want   []string
	}{
		"none made":      {want: []string{"auth-required", unsent}},
		"none made, 0.3": {so: serveOptions{v03: true}, want: []string{"auth-required", unsent}},
		"made once": {arrive: 1, want: []string{
			"auth-required", "it may have arrived, and the task still waited when it was read"}},
		"none made, and no read": {unread: true, want: []string{
			"The decision could not be sent to the agent, and the task could not be read."}},
		"made once, and no read": {arrive: 1, unread: true, want: []string{
			"It is not known whether the agent took the decision"}},
	} {
		t.Run(name, func(t *testing.T) {
			p := newPerson()
			agent := serve(t, c.so)
			way := &sendsNowhere{after: c.arrive}
			if c.unread {
				way.first = func() { agent.failReads() }
			}
			client, err := a2aclient.NewFromCard(context.Background(), agent.card,
				a2av0.WithJSONRPCTransport(a2av0.JSONRPCTransportConfig{Client: &http.Client{Transport: way}}),
				a2aclient.WithJSONRPCTransport(&http.Client{Transport: way}))
			if err != nil {
				t.Fatal(err)
			}
			r := &rig{t: t, agents: newSet(a2amcp.Options{Approve: p.approve, Wait: time.Second, LostAfter: 200 * time.Millisecond}), agent: agent}
			r.add("fake", client, agent.card)
			// Its stream stays, so no poll gives the task up beside the send.
			res := r.connect().send("recast q", "")
			agent.release("q")
			receive(t, "asked", p.asked)
			if c.arrive > 0 {
				agent.failSends(broken)
			}
			p.says <- &a2amcp.Decision{Approve: true}
			got := ended(t, res)
			want(t, got, c.want...)
			for _, claim := range []string{"could not be sent", "still waits"} {
				if !slices.ContainsFunc(c.want, func(w string) bool { return strings.Contains(w, claim) }) && strings.Contains(got, claim) {
					t.Errorf("%q is said, which is not known: %s", claim, got)
				}
			}
			nothingShown(t, got)
			if d := agent.decisions(); len(d) != 0 {
				t.Errorf("the agent got %v", d)
			}
		})
	}
}

// A wait no decision can be sent for ends in words, as one does with no
// Approve.
func TestAWaitThatIsNotAsked(t *testing.T) {
	for _, input := range []string{"escalate noname", "escalate pending", "approve go"} {
		t.Run(input, func(t *testing.T) {
			p := newPerson()
			r := newRig(t, a2amcp.Options{Approve: p.approve}, serveOptions{})
			s := r.connect()
			got := ended(t, s.send(input, ""))
			want(t, got, "approval or a sign-in")
			if len(p.asked) != 0 {
				t.Error("asked")
			}
		})
	}
}

// At an agent without the extension a message may cross a question and be
// taken for its answer: the work is followed on.
func TestAMessageThatCrossesAQuestion(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	res := s.send("cross", "")
	task, _ := ids(t, res)
	eventually(t, "the agent takes messages", r.agent.takes)
	crossed := s.send("wait go", fmt.Sprintf(`"task":%q`, task))
	if crossed.Task == nil {
		t.Fatalf("no MCP task for the work: %s", text(crossed))
	}
	want(t, ended(t, res), "input-required", "  | which way?")
	r.agent.release("go")
	want(t, ended(t, crossed), "completed", "  | hello wait go")
}

// A decision the agent will not take is not sent again, and no other is
// asked for.
func TestADecisionTheAgentRefuses(t *testing.T) {
	w := waiting(t, "escalate one", serveOptions{})
	w.agent.mu.Lock()
	w.agent.refuses = true
	w.agent.mu.Unlock()
	w.p.says <- &a2amcp.Decision{Approve: true, By: "human"}
	got := ended(t, w.res)
	want(t, got, "input-required", "refused the decision", "still waits")
	nothingShown(t, got)
	if len(w.p.asked) != 0 {
		t.Error("asked again")
	}
}

// The rule for an answer the agent does not take up is the rule for a
// decision.
func TestADecisionNotTaken(t *testing.T) {
	p := newPerson()
	r := newRig(t, a2amcp.Options{Approve: p.approve, Wait: 300 * time.Millisecond}, serveOptions{})
	r.agent.deaf = true
	res := r.connect().send("escalate one", "")
	receive(t, "asked", p.asked)
	p.says <- &a2amcp.Decision{Approve: true}
	got := ended(t, res)
	want(t, got, "input-required", "did not take the answer", "still waits")
	nothingShown(t, got)
	if len(p.asked) != 0 {
		t.Error("asked again")
	}
}

// agentturn's front/a2a does not fail a decision that does not fit: it
// replies with the wait again. No one is asked twice for that.
func TestADecisionAnsweredWithTheSameWaitIsRefused(t *testing.T) {
	for name, noStreaming := range map[string]bool{"streaming": false, "polled": true} {
		t.Run(name, func(t *testing.T) {
			w := waiting(t, "escalate refit", serveOptions{noStreaming: noStreaming})
			w.p.says <- &a2amcp.Decision{Approve: true}
			got := ended(t, w.res)
			want(t, got, "input-required", "refused the decision", "still waits")
			nothingShown(t, got)
			if len(w.p.asked) != 0 || len(w.agent.decisions()) != 1 {
				t.Errorf("asked %d more times, sent %d", len(w.p.asked), len(w.agent.decisions()))
			}
		})
	}
}

// A read may see the wait again before the reply that says it is a refusal.
func TestARefusalReadBeforeItsReply(t *testing.T) {
	w := waiting(t, "escalate refit", serveOptions{})
	w.agent.mu.Lock()
	w.agent.holds = true
	w.agent.mu.Unlock()
	w.p.says <- &a2amcp.Decision{Approve: true}
	eventually(t, "the decision arrives", func() bool { return len(w.agent.decisions()) == 1 })
	time.Sleep(50 * time.Millisecond)
	w.s.task("agent_read", w.task)
	time.Sleep(50 * time.Millisecond)
	if len(w.p.asked) != 0 {
		t.Error("asked again before the reply")
	}
	w.agent.release("reply")
	want(t, ended(t, w.res), "input-required", "refused the decision")
}

// After a decision the agent works, and a reading of the old wait comes
// late: it is not asked about again, and does not end the follow.
func TestALateReadingOfADecidedWait(t *testing.T) {
	p := newPerson()
	r := newRig(t, a2amcp.Options{Approve: p.approve, Wait: 400 * time.Millisecond}, serveOptions{})
	w := &waits{rig: r, s: r.connect(), p: p}
	w.res = w.s.send("escalate works", "")
	receive(t, "asked", p.asked)
	w.task, _ = ids(t, w.res)
	w.p.says <- &a2amcp.Decision{Approve: true}
	eventually(t, "the decision arrives", func() bool { return len(w.agent.decisions()) == 1 })
	time.Sleep(100 * time.Millisecond)
	w.agent.release("go")
	time.Sleep(100 * time.Millisecond)
	// The stored status is the decided wait still.
	w.s.task("agent_read", w.task)
	// However long the agent then works in silence.
	time.Sleep(600 * time.Millisecond)
	if len(w.p.asked) != 0 {
		t.Error("asked again")
	}
	select {
	case <-w.res.Task.Done():
		t.Fatalf("ended while the agent works: %s", ended(t, w.res))
	default:
	}
	w.agent.release("works")
	want(t, ended(t, w.res), "completed")
}
