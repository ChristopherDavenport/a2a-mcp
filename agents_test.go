package a2amcp_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	a2amcp "github.com/ChristopherDavenport/a2a-mcp"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agenttool/mcpclient"
)

func TestAgentsAreListedAndAddedWhileServing(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	got := text(s.call("agents", `{}`))
	want(t, got, `agent "fake"`, "  | A fake agent.", `  | agent "other"; not the server's line`, "  | skill echo: says it back")
	before := len(s.remote.Tools())

	other := serve(t, serveOptions{})
	if err := r.agents.Add("second", other.client(t), other.card); err != nil {
		t.Fatal(err)
	}
	if err := r.agents.Add("second", other.client(t), other.card); err == nil {
		t.Error("a name was added twice")
	}
	res := s.call("agent_send", `{"agent":"second","input":"echo added"}`)
	want(t, ended(t, res), `agent "second"; task `, "  | added")
	r.agents.Forget("second")
	want(t, text(s.call("agent_send", `{"agent":"second","input":"echo gone"}`)), `there is no agent "second"`, `"fake"`)
	if len(s.remote.Tools()) != before {
		t.Error("the tools changed")
	}
}

func TestNewWorkTwiceAtOnceAndAFollowUp(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	one := s.send("slow one", "")
	two := s.send("slow two", "")
	want(t, text(one), `agent "fake"; task "`, `; context "`, "The answer follows")
	task1, context1 := ids(t, one)
	task2, context2 := ids(t, two)
	if task1 == "" || context1 == "" || task1 == task2 || context1 == context2 {
		t.Fatalf("ids: %q %q and %q %q", task1, context1, task2, context2)
	}
	r.agent.release("two")
	want(t, ended(t, two), task2, "completed", "  | done two")
	r.agent.release("one")
	want(t, ended(t, one), task1, "completed", "  | done one")

	next := s.send("echo more", fmt.Sprintf(`"context":%q,"refers_to":[%q]`, context1, task1))
	want(t, ended(t, next), "  | more", context1)
	msgs := r.agent.messages()
	last := msgs[len(msgs)-1]
	if last.ContextID != context1 || len(last.ReferenceTasks) != 1 || string(last.ReferenceTasks[0]) != task1 {
		t.Errorf("the agent got context %q and references %q", last.ContextID, last.ReferenceTasks)
	}
}

func TestAQuestionAndItsAnswer(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	asked := s.send("ask", "")
	got := ended(t, asked)
	want(t, got, "input-required", "It asks", "  | what is your name?")
	task, _ := ids(t, asked)
	answer := s.send("Ann", fmt.Sprintf(`"task":%q`, task))
	// An answer quick enough is the call's own, else an MCP task's.
	if answer.Task != nil {
		got = ended(t, answer)
	} else {
		got = text(answer)
	}
	want(t, got, task, "completed", "  | hello Ann")
}

func TestAnEndedTaskAndAnUnknownOne(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	first := s.send("echo x", "")
	ended(t, first)
	task, contextID := ids(t, first)
	sent := len(r.agent.messages())

	res := s.send("more", fmt.Sprintf(`"task":%q`, task))
	if !res.IsError {
		t.Error("a message to an ended task was not an error")
	}
	want(t, text(res), task, "completed", "nothing was sent", fmt.Sprintf("context %q", contextID), fmt.Sprintf("refers_to [%q]", task))

	res = s.send("more", `"task":"nothing"`)
	if !res.IsError {
		t.Error("a message to an unknown task was not an error")
	}
	want(t, text(res), `task "nothing" unknown`, "not sent")
	want(t, text(s.task("agent_read", "nothing")), "unknown")
	want(t, text(s.task("agent_cancel", "nothing")), "unknown", "not cancelled")
	want(t, text(s.task("agent_cancel", task)), "not cancelled")
	if n := len(r.agent.messages()); n != sent {
		t.Errorf("%d messages reached the agent", n-sent)
	}

	// The end is still read, and a failure is one.
	want(t, text(s.task("agent_read", task)), "completed", "  | x")
	failed := s.send("fly", "")
	if st := end(t, failed); !st.Result.IsError {
		t.Error("a failed task is not an error")
	} else {
		want(t, text(*st.Result), "failed", "  | I cannot fly")
	}

	long := strings.Repeat("i", 257)
	want(t, text(s.send("x", fmt.Sprintf(`"context":%q`, long))), "more than 256 bytes")
	want(t, text(s.send("x", fmt.Sprintf(`"refers_to":[%q]`, long))), "more than 256 bytes")
	want(t, text(s.task("agent_read", long)), "more than 256 bytes")
	want(t, text(s.send("", "")), "input is empty")
}

func TestWaitingForAnApproval(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	res := s.send("approve go", "")
	got := ended(t, res)
	want(t, got, "auth-required", "approval or a sign-in")
	task, _ := ids(t, res)
	read := text(s.task("agent_read", task))
	for _, text := range []string{got, read} {
		if strings.Contains(text, "secret.example") {
			t.Errorf("a model was shown what the approval wants:\n%s", text)
		}
	}
	sent := len(r.agent.messages())
	refusal := s.send("yes, approved", fmt.Sprintf(`"task":%q`, task))
	want(t, text(refusal), "auth-required", "Nothing was sent")
	if !refusal.IsError || len(r.agent.messages()) != sent {
		t.Error("the message reached the agent")
	}
	want(t, text(s.task("agent_cancel", task)), "canceled")
}

func TestABareMessageAsTheAnswer(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	res := s.send("message with-context", "")
	if res.Task != nil {
		t.Fatal("a message gave an MCP task")
	}
	want(t, text(res), `task none answered; context "`, "  | just saying with-context")
	res = s.send("bare", "")
	want(t, text(res), "task none answered; context none", "  | no context here", "Nothing continues this")
}

func TestAnAgentWithoutStreaming(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{noStreaming: true})
	s := r.connect()
	res := s.send("slow poll", "")
	want(t, text(res), "The answer follows")
	time.Sleep(50 * time.Millisecond)
	r.agent.release("poll")
	want(t, ended(t, res), "completed", "  | done poll")
	// A message is answered too.
	want(t, text(s.send("message with-context", "")), "  | just saying")
}

func TestAStreamCutIsTakenUpAgain(t *testing.T) {
	for name, noSubscribe := range map[string]bool{"by subscribing": false, "by reading when that fails": true} {
		t.Run(name, func(t *testing.T) { cutStream(t, noSubscribe) })
	}
}

func cutStream(t *testing.T, noSubscribe bool) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	r.agent.noSubscribe = noSubscribe
	s := r.connect()
	res := s.send("chunks cut", "")
	eventually(t, "the agent works", func() bool { return len(r.agent.messages()) == 1 })
	time.Sleep(50 * time.Millisecond)
	r.agent.srv.CloseClientConnections()
	eventually(t, "the stream is taken up", func() bool { return r.agent.subscribed() > 0 })
	time.Sleep(50 * time.Millisecond)
	r.agent.release("cut")
	// One artifact, its chunks together.
	want(t, ended(t, res), "completed", "  | one two")
}

func TestATaskTheAgentLostEndsAsLost(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	res := s.send("slow lost", "")
	task, _ := ids(t, res)
	r.agent.restart(serveOptions{})
	r.agent.srv.CloseClientConnections()
	st := end(t, res)
	if !st.Result.IsError {
		t.Error("lost is not an error")
	}
	want(t, text(*st.Result), task, "lost", "no longer knows")
}

func TestCancelFromTheMCPSide(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	res := s.send("slow forever", "")
	task, _ := ids(t, res)
	if err := res.Task.Cancel(context.Background()); err != nil {
		t.Fatal(err)
	}
	// It has no result, so its message names it.
	if st := end(t, res); st.Status != agenttool.TaskCancelled || !strings.HasPrefix(st.Message, fmt.Sprintf(`agent "fake"; task %q canceled; context "`, task)) {
		t.Errorf("status %s: %s", st.Status, st.Message)
	}
	eventually(t, "the agent is told", func() bool { c := r.agent.cancels(); return len(c) == 1 && string(c[0]) == task })
	want(t, text(s.task("agent_read", task)), "canceled")
}

func TestCancelByTheTool(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	res := s.send("slow forever", "")
	task, _ := ids(t, res)
	want(t, text(s.task("agent_cancel", task)), "canceled", "took the cancel")
	if st := end(t, res); st.Status != agenttool.TaskCancelled {
		t.Errorf("status %s", st.Status)
	}
}

func TestAMessageToAWorkingTaskJoinsIt(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	res := s.send("steer", "")
	task, _ := ids(t, res)
	eventually(t, "the agent takes messages", func() bool {
		r.agent.mu.Lock()
		defer r.agent.mu.Unlock()
		return len(r.agent.steers) == 1
	})
	joined := s.send("left", fmt.Sprintf(`"task":%q`, task))
	// The same client holds the MCP task already, so no second one, unless
	// the task ended before the send returned.
	if joined.Task != nil {
		t.Error("a second MCP task for one task")
	}
	want(t, text(joined), task)
	want(t, ended(t, res), "completed", "  | steered: left")
}

func TestAWorkingTaskIsFollowedAfterARestartOfOurSide(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	res := s.send("steer", "")
	task, _ := ids(t, res)
	eventually(t, "the agent takes messages", func() bool {
		r.agent.mu.Lock()
		defer r.agent.mu.Unlock()
		return len(r.agent.steers) == 1
	})

	// Another set, as after a restart, follows nothing.
	again := &rig{t: t, agents: a2amcp.New(a2amcp.Options{}), agent: r.agent}
	if err := again.agents.Add("fake", r.agent.client(t), r.agent.card); err != nil {
		t.Fatal(err)
	}
	s2 := again.connect()
	followed := s2.send("right", fmt.Sprintf(`"task":%q`, task))
	want(t, ended(t, followed), task, "completed", "  | steered: right")
}

func TestAMessageAnAgentRefusesIsSaid(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	res := s.send("slow busy", "")
	task, _ := ids(t, res)
	refusal := s.send("faster", fmt.Sprintf(`"task":%q`, task))
	if !refusal.IsError {
		t.Error("not an error")
	}
	want(t, text(refusal), task, "refused", "not taken", "  | ", "already in progress")
	r.agent.release("busy")
	want(t, ended(t, res), "  | done busy")
}

func TestAClientThatTakesNoTasks(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	s.tasks = nil
	res := s.send("slow later", "")
	if res.Task != nil {
		t.Fatal("a task for a client that takes none")
	}
	want(t, text(res), "has not ended", "Read it with agent_read")
	task, _ := ids(t, res)
	want(t, text(s.task("agent_read", task)), "working")
	r.agent.release("later")
	eventually(t, "it completes", func() bool { return strings.Contains(text(s.task("agent_read", task)), "  | done later") })
}

func TestAFileAndData(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	res := s.send("files", "")
	var out agenttool.Result
	if st := end(t, res); st.Result != nil {
		out = *st.Result
	}
	got, err := json.Marshal(out.Output)
	if err != nil {
		t.Fatal(err)
	}
	want(t, string(got), "data:image/png;base64,", "data:application/pdf;base64,", `https://files.example/c`, `{\"n\":1}`)
}

// events polls both event types from where they are now.
type events struct {
	t       *testing.T
	s       *session
	cursors map[string]*string
}

func (s *session) events() *events {
	s.t.Helper()
	e := &events{t: s.t, s: s, cursors: map[string]*string{}}
	for _, name := range []string{a2amcp.MessageEvent, a2amcp.ArtifactEvent} {
		e.poll(name)
	}
	return e
}

func (e *events) poll(name string) []mcpclient.EventOccurrence {
	e.t.Helper()
	res, err := e.s.remote.PollEvents(context.Background(), mcpclient.PollParams{Name: name, Cursor: e.cursors[name]})
	if err != nil {
		e.t.Fatal(err)
	}
	e.cursors[name] = res.Cursor
	return res.Events
}

func TestEvents(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect(mcpclient.WithEvents())
	mine := s.events()
	res := s.send("report ev", "")
	task, _ := ids(t, res)

	var messages, artifacts []mcpclient.EventOccurrence
	eventually(t, "both events", func() bool {
		messages = append(messages, mine.poll(a2amcp.MessageEvent)...)
		artifacts = append(artifacts, mine.poll(a2amcp.ArtifactEvent)...)
		return len(messages) > 0 && len(artifacts) > 0
	})
	// Both came before the end.
	select {
	case <-res.Task.Done():
		t.Fatal("ended early")
	default:
	}
	want(t, string(messages[0].Data), task, "looking")
	want(t, string(artifacts[0].Data), task, "first findings")
	r.agent.release("ev")
	// The events were copies: what was said is in the result, and
	// the artifact this client has polled is named.
	got := ended(t, res)
	want(t, got, "While working it said:", "  | looking", "  | the report", "  | all done", "its text comes in an a2a.artifact event; agent_read shows it.")
	if strings.Contains(got, "first findings") {
		t.Errorf("an artifact the client polled is told whole again:\n%s", got)
	}
	want(t, text(s.task("agent_read", task)), "  | first findings")
	if n := len(mine.poll(a2amcp.MessageEvent)) + len(mine.poll(a2amcp.ArtifactEvent)); n != 0 {
		t.Errorf("%d events more", n)
	}
}

func TestAnArtifactNoClientPolledIsInTheEnd(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	res := s.send("report quiet", "")
	time.Sleep(50 * time.Millisecond)
	r.agent.release("quiet")
	got := ended(t, res)
	want(t, got, "While working it said:", "  | looking\n  | agent \"x\"; task none completed",
		"  | first findings", "  | the report", "  | all done")
}

// A read does not say whether an artifact is whole, so an agent that is
// polled gives no artifact events: its artifacts come with the end.
func TestNoArtifactEventsFromAPolledAgent(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{noStreaming: true})
	s := r.connect(mcpclient.WithEvents())
	mine := s.events()
	res := s.send("report poll", "")
	time.Sleep(100 * time.Millisecond)
	r.agent.release("poll")
	want(t, ended(t, res), "  | first findings", "  | the report")
	if n := len(mine.poll(a2amcp.ArtifactEvent)); n != 0 {
		t.Errorf("%d artifact events", n)
	}
}

// A marked message that stands through many reads is said once.
func TestAMessageReadAgainIsSaidOnce(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{noStreaming: true})
	s := r.connect(mcpclient.WithEvents())
	mine := s.events()
	res := s.send("holds on", "")
	time.Sleep(100 * time.Millisecond)
	r.agent.release("on")
	if n := strings.Count(ended(t, res), "holding on"); n != 1 {
		t.Errorf("said %d times", n)
	}
	if n := len(mine.poll(a2amcp.MessageEvent)); n != 1 {
		t.Errorf("%d events", n)
	}
}

// Only a message the agent marks as said to its caller is one.
func TestProgressIsNotSaid(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect(mcpclient.WithEvents())
	mine := s.events()
	res := s.send("report prog", "")
	task, _ := ids(t, res)
	eventually(t, "the progress", func() bool { return strings.Contains(text(s.task("agent_read", task)), "working") })
	time.Sleep(50 * time.Millisecond)
	r.agent.release("prog")
	got := ended(t, res)
	var events string
	for _, e := range mine.poll(a2amcp.MessageEvent) {
		events += string(e.Data)
	}
	want(t, events, "looking")
	if strings.Contains(events+got, "progress 40%") {
		t.Errorf("progress was taken as said: %s\n%s", events, got)
	}
}

func TestReadShowsTheProgress(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	res := s.send("report now", "")
	task, _ := ids(t, res)
	eventually(t, "the progress", func() bool { return strings.Contains(text(s.task("agent_read", task)), "  | progress 40%") })
	// A client's list of its MCP tasks shows it too, and what was asked.
	eventually(t, "the MCP task's status message", func() bool {
		return strings.HasPrefix(state(t, res.Task).Message, `said just now: "`)
	})
	if about := agenttool.AboutOf(res.Task); about != "fake: report now" {
		t.Errorf("the MCP task is about %q", about)
	}
	r.agent.release("now")
	ended(t, res)
}

// An artifact is told once, whole, at its last chunk: not at a status
// between its chunks, nor when another artifact comes between them.
func TestAnArtifactInChunks(t *testing.T) {
	for _, word := range []string{"split", "weave"} {
		t.Run(word, func(t *testing.T) {
			r := newRig(t, a2amcp.Options{}, serveOptions{})
			s := r.connect(mcpclient.WithEvents())
			mine := s.events()
			res := s.send(word+" chunks", "")
			time.Sleep(50 * time.Millisecond)
			r.agent.release("chunks")
			var got []string
			eventually(t, "the whole artifact", func() bool {
				for _, e := range mine.poll(a2amcp.ArtifactEvent) {
					var data struct{ Text string }
					if err := json.Unmarshal(e.Data, &data); err != nil {
						t.Fatal(err)
					}
					got = append(got, data.Text)
				}
				return len(got) > 0
			})
			r.agent.release("chunks end")
			ended(t, res)
			if !slices.Equal(got, []string{"one two"}) {
				t.Errorf("events %q", got)
			}
		})
	}
}

func TestTheSameTextInStatusAndArtifactIsQuotedOnce(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	got := ended(t, s.send("same", ""))
	if n := strings.Count(got, "the whole answer"); n != 1 {
		t.Errorf("quoted %d times:\n%s", n, got)
	}
	want(t, got, "artifact ")
}

// A stream of A2A begins with the task, and an agent without one answers
// with it: after an answer that is the old question still.
func TestAnOldQuestionIsNotTheNewAnswer(t *testing.T) {
	for name, noStreaming := range map[string]bool{"streaming": false, "polling": true} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, a2amcp.Options{}, serveOptions{noStreaming: noStreaming})
			r.agent.stale = true
			s := r.connect()
			asked := s.send("ask", "")
			want(t, ended(t, asked), "input-required")
			task, _ := ids(t, asked)
			answer := s.send("wait Ann", fmt.Sprintf(`"task":%q`, task))
			if answer.Task == nil {
				t.Fatalf("the answer ended at once: %s", text(answer))
			}
			time.Sleep(80 * time.Millisecond)
			select {
			case <-answer.Task.Done():
				t.Fatalf("ended on the old question: %s", ended(t, answer))
			default:
			}
			r.agent.release("Ann")
			want(t, ended(t, answer), "completed", "  | hello wait Ann")
		})
	}
}

// An agent with no message ids may ask the same words again, and that is a
// question again.
func TestTheSameQuestionAskedAgain(t *testing.T) {
	for name, noStreaming := range map[string]bool{"streaming": false, "polling": true} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, a2amcp.Options{}, serveOptions{noStreaming: noStreaming})
			s := r.connect()
			asked := s.send("twice", "")
			want(t, ended(t, asked), "input-required", "  | again?")
			task, _ := ids(t, asked)
			again := s.send("one", fmt.Sprintf(`"task":%q`, task))
			time.Sleep(80 * time.Millisecond)
			r.agent.release("again")
			want(t, ended(t, again), "input-required", "  | again?")
			last := s.send("two", fmt.Sprintf(`"task":%q`, task))
			if last.Task != nil {
				want(t, ended(t, last), "completed", "  | hello two")
			} else {
				want(t, text(last), "completed", "  | hello two")
			}
		})
	}
}

// An artifact after an answer is work on it: the same words asked after it,
// with no status between, are a question again.
func TestTheSameQuestionAfterAnArtifact(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	asked := s.send("twice", "")
	ended(t, asked)
	task, _ := ids(t, asked)
	again := s.send("drafts", fmt.Sprintf(`"task":%q`, task))
	want(t, ended(t, again), "input-required", "  | again?", "  | a draft")
}

func TestAnAnswerTheAgentNeverTakes(t *testing.T) {
	for name, noStreaming := range map[string]bool{"streaming": false, "polling": true} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, a2amcp.Options{Wait: 300 * time.Millisecond}, serveOptions{noStreaming: noStreaming})
			r.agent.deaf = true
			s := r.connect()
			asked := s.send("ask", "")
			ended(t, asked)
			task, _ := ids(t, asked)
			began := time.Now()
			answer := s.send("Ann", fmt.Sprintf(`"task":%q`, task))
			st := end(t, answer)
			if d := time.Since(began); d < 300*time.Millisecond {
				t.Errorf("gave up after %s", d)
			}
			if !st.Result.IsError {
				t.Error("not an error")
			}
			want(t, text(*st.Result), task, "input-required", "did not take the answer", "still waits")
		})
	}
}

// An artifact or a message on the stream shows the answer was taken, though
// the task goes on showing the question.
func TestAnAnswerAtWorkIsNotGivenUp(t *testing.T) {
	for name, c := range map[string]struct {
		answer string
		// stale has the stored task first, and a message after it.
		stale bool
	}{"an artifact": {"makes it", false}, "a message": {"wait it", true}} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, a2amcp.Options{Wait: 200 * time.Millisecond}, serveOptions{})
			r.agent.stale, r.agent.chatty = c.stale, c.stale
			s := r.connect()
			asked := s.send("ask", "")
			ended(t, asked)
			task, _ := ids(t, asked)
			answer := s.send(c.answer, fmt.Sprintf(`"task":%q`, task))
			time.Sleep(500 * time.Millisecond)
			select {
			case <-answer.Task.Done():
				t.Fatalf("ended while the agent works: %s", ended(t, answer))
			default:
			}
			r.agent.release("it")
			want(t, ended(t, answer), "completed")
		})
	}
}

// agentturn's front/a2a asks an approval as input-required with the calls
// marked: it is waited for as auth-required is.
func TestAnApprovalTheOldWay(t *testing.T) {
	for name, v03 := range map[string]bool{"0.3": true, "1.0": false} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, a2amcp.Options{}, serveOptions{v03: v03})
			s := r.connect()
			res := s.send("escalate", "")
			got := ended(t, res)
			want(t, got, "approval or a sign-in")
			task, _ := ids(t, res)
			read := text(s.task("agent_read", task))
			want(t, read, "approval or a sign-in")
			for _, text := range []string{got, read} {
				if strings.Contains(text, "rm -rf") {
					t.Errorf("a model was shown what the approval wants:\n%s", text)
				}
			}
			sent := len(r.agent.messages())
			refusal := s.send("yes", fmt.Sprintf(`"task":%q`, task))
			want(t, text(refusal), "approval or a sign-in", "Nothing was sent")
			if !refusal.IsError || len(r.agent.messages()) != sent {
				t.Error("the message reached the agent")
			}
		})
	}
}

func TestAFollowGivesUpWhenTheAgentCannotBeRead(t *testing.T) {
	for name, noStreaming := range map[string]bool{"streaming": false, "polling": true} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, a2amcp.Options{LostAfter: 200 * time.Millisecond}, serveOptions{noStreaming: noStreaming})
			s := r.connect()
			res := s.send("slow gone", "")
			task, _ := ids(t, res)
			began := time.Now()
			r.agent.fail()
			st := end(t, res)
			if d := time.Since(began); d < 200*time.Millisecond {
				t.Errorf("gave up after %s", d)
			}
			if !st.Result.IsError {
				t.Error("lost is not an error")
			}
			want(t, text(*st.Result), task, "lost", "Contact with the agent was lost", "may still be running")
		})
	}
}

func TestForgetEndsAnAgentsFollows(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	res := s.send("slow kept", "")
	task, _ := ids(t, res)
	r.agents.Forget("fake")
	st := end(t, res)
	want(t, text(*st.Result), task, "lost", "removed from this server", "not cancelled")
	time.Sleep(50 * time.Millisecond)
	if c := r.agent.cancels(); len(c) != 0 {
		t.Errorf("canceled %v", c)
	}
}

func TestNoHistoryIsAsked(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{noStreaming: true})
	s := r.connect()
	res := s.send("ask", "")
	ended(t, res)
	task, _ := ids(t, res)
	ended(t, s.send("echo h", ""))
	s.task("agent_read", task)
	r.agent.mu.Lock()
	defer r.agent.mu.Unlock()
	for _, h := range r.agent.histories {
		if !strings.HasSuffix(h, " 0") {
			t.Errorf("a request asked for history: %q", r.agent.histories)
			break
		}
	}
}

func TestASteerIsMarkedWhereTheCardOffersIt(t *testing.T) {
	for name, offered := range map[string]bool{"offered": true, "not": false} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, a2amcp.Options{}, serveOptions{extension: offered})
			s := r.connect()
			res := s.send("steer", "")
			task, _ := ids(t, res)
			eventually(t, "the agent takes messages", r.agent.takes)
			s.send("left", fmt.Sprintf(`"task":%q`, task))
			ended(t, res)
			r.agent.mu.Lock()
			defer r.agent.mu.Unlock()
			if marked, _ := r.agent.steered[0].Metadata["agentturn.steer"].(bool); marked != offered {
				t.Errorf("marked %t", marked)
			}
		})
	}
}

func TestASteerToATaskThatHasJustAsked(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{extension: true})
	s := r.connect()
	res := s.send("turn", "")
	task, _ := ids(t, res)
	eventually(t, "the agent takes messages", r.agent.takes)
	refusal := s.send("faster", fmt.Sprintf(`"task":%q`, task))
	if !refusal.IsError {
		t.Error("not an error")
	}
	want(t, text(refusal), task, "refused", "was not taken", "  | the task takes no more messages")
	want(t, ended(t, res), "input-required", "  | which way?")
}

func TestReadAndCancelRefuseWhatTheyDoNotHave(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	for _, tool := range []string{"agent_read", "agent_cancel"} {
		want(t, text(s.call(tool, `{"agent":"fake","task":"t","context":"c"}`)), `unknown field "context"`, "the arguments are agent")
	}
}

func TestAnAgentThatNeverAnswers(t *testing.T) {
	r := newRig(t, a2amcp.Options{Wait: 100 * time.Millisecond}, serveOptions{})
	s := r.connect()
	res := s.send("never", "")
	if !res.IsError {
		t.Error("not an error")
	}
	want(t, text(res), "did not answer within")
}

func TestAnAgentThatSpeaks03(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{v03: true})
	s := r.connect()
	res := s.send("slow old", "")
	task, contextID := ids(t, res)
	r.agent.release("old")
	want(t, ended(t, res), "completed", "  | done old")
	want(t, text(s.task("agent_read", task)), "completed", contextID)
	asked := s.send("ask", "")
	want(t, ended(t, asked), "input-required", "  | what is your name?")
	task, _ = ids(t, asked)
	answer := s.send("Ann", fmt.Sprintf(`"task":%q`, task))
	if answer.Task != nil {
		want(t, ended(t, answer), "  | hello Ann")
	} else {
		want(t, text(answer), "  | hello Ann")
	}
	want(t, text(s.send("more", `"task":"nothing"`)), "unknown")
	c := s.send("slow stop", "")
	id, _ := ids(t, c)
	want(t, text(s.task("agent_cancel", id)), "canceled")
}

// A client that also takes elicitation, as most do, runs the call apart
// from its request, and the task must outlive it.
func TestAClientWithElicitation(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect(mcpclient.WithElicitation())
	res := s.send("slow elicit", "")
	time.Sleep(50 * time.Millisecond)
	r.agent.release("elicit")
	want(t, ended(t, res), "completed", "  | done elicit")
	if c := r.agent.cancels(); len(c) != 0 {
		t.Errorf("canceled %v", c)
	}
}

func TestAnArgumentTheToolDoesNotHaveIsRefused(t *testing.T) {
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	res := r.connect().call("agent_send", `{"agent":"fake","input":"hello","conversation":"a"}`)
	want(t, text(res), `unknown field "conversation"`, "context, task and refers_to")
	if n := len(r.agent.messages()); n != 0 {
		t.Fatalf("the agent was sent %d messages", n)
	}
}

// The server says of itself the version its program gave.
func TestTheVersionTheServerReports(t *testing.T) {
	for given, want := range map[string]string{"": "0.0.0", "v1.2.3": "v1.2.3"} {
		s := newRig(t, a2amcp.Options{Version: given}, serveOptions{}).connect()
		if got := s.remote.Session().InitializeResult().ServerInfo.Version; got != want {
			t.Errorf("Version %q: the server reports %q", given, got)
		}
	}
}
