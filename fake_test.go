package a2amcp_test

// Agents written with plain a2a-go, served over HTTP, and an MCP client on
// the other side of the server.

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"iter"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	a2amcp "github.com/ChristopherDavenport/a2a-mcp"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agenttool/mcpclient"
	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2aclient"
	"github.com/a2aproject/a2a-go/v2/a2acompat/a2av0"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// fake is an agent whose work is chosen by the message's first word.
type fake struct {
	mu       sync.Mutex
	gates    map[string]chan struct{}
	steers   map[a2a.TaskID]chan string
	received []*a2a.Message
	canceled []a2a.TaskID
	// subscribes counts the streams taken up again, which fail when
	// noSubscribe is set.
	subscribes  int
	noSubscribe bool
	// stale has an answered question's task sent first as it was stored,
	// which A2A allows.
	stale bool
	// deaf has it sent and no more: the answer is never taken up.
	deaf bool
	// chatty has a stale task followed by a message.
	chatty bool
	// field and value are set by recasts, and now by asksNow.
	field      string
	value, now any
	// steered are the messages taken by a working task, and histories the
	// history length each request asked for, -1 for none said.
	steered   []*a2a.Message
	histories []string
	// refuses has a message answered with invalid params.
	refuses bool
	// holds has the reply to a message kept back until "reply" is released.
	holds bool
	// holdsReads has each read of a task, and each resubscribe, kept back
	// until "read" is released.
	holdsReads bool
	// bare has a resubscribe begin with no snapshot of the task, as a2a-go
	// v0.3.15's does, and with it the stream of a message a working task takes.
	bare bool
	// approvals are the parts of each decision received.
	approvals [][]map[string]any
	// holdNext names the request whose next answer is made at once and given
	// only when "old" is released: "get", "cancel", "send", a message to a
	// working task, or "snapshot" or "second", an event of a resubscribe. With
	// "subscribing" that event is not made before. "held" is closed as the
	// request is kept.
	holdNext string
	// watched counts the times a stream of subscribe has said a task works.
	watched int
}

func (f *fake) hold(request string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.holdNext = request
}

func (f *fake) watching() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.watched > 0
}

func saysWorking(ev a2a.Event) bool {
	switch e := ev.(type) {
	case *a2a.Task:
		return e.Status.State == a2a.TaskStateWorking
	case *a2a.TaskStatusUpdateEvent:
		return e.Status.State == a2a.TaskStateWorking
	}
	return false
}

// keep keeps back the answer of a request, already made, until "old" is released.
func (f *fake) keep(ctx context.Context, request string) {
	f.mu.Lock()
	held := f.holdNext == request
	if held {
		f.holdNext = ""
	}
	f.mu.Unlock()
	if !held {
		return
	}
	close(f.gate("held"))
	select {
	case <-f.gate("old"):
	case <-ctx.Done():
	}
}

// steeredData is the data of the first part of each message a working task took.
func (f *fake) steeredData() (data []map[string]any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, m := range f.steered {
		d, _ := m.Parts[0].Data().(map[string]any)
		data = append(data, d)
	}
	return data
}

// requests are the sends and reads received, oldest first.
func (f *fake) requests() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.histories...)
}

func (f *fake) decisions() [][]map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([][]map[string]any(nil), f.approvals...)
}

// taken are the messages a working task took.
func (f *fake) taken() []*a2a.Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.steered)
}

func (f *fake) history(method string, n *int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	got := -1
	if n != nil {
		got = *n
	}
	f.histories = append(f.histories, fmt.Sprintf("%s %d", method, got))
}

func (f *fake) subscribed() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.subscribes
}

func newFake() *fake {
	return &fake{gates: map[string]chan struct{}{}, steers: map[a2a.TaskID]chan string{}}
}

func (f *fake) gate(name string) chan struct{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.gates[name] == nil {
		f.gates[name] = make(chan struct{})
	}
	return f.gates[name]
}

func (f *fake) release(name string) { close(f.gate(name)) }

func (f *fake) messages() []*a2a.Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*a2a.Message(nil), f.received...)
}

func (f *fake) cancels() []a2a.TaskID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]a2a.TaskID(nil), f.canceled...)
}

func textOf(m *a2a.Message) string {
	var s []string
	for _, p := range m.Parts {
		s = append(s, p.Text())
	}
	return strings.Join(s, "")
}

func (f *fake) Execute(ctx context.Context, x *a2asrv.ExecutorContext) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) {
		f.mu.Lock()
		f.received = append(f.received, x.Message)
		f.mu.Unlock()
		word, rest, _ := strings.Cut(textOf(x.Message), " ")
		say := func(s string) *a2a.Message {
			return a2a.NewMessageForTask(a2a.MessageRoleAgent, x, a2a.NewTextPart(s))
		}
		status := func(state a2a.TaskState, m *a2a.Message) bool {
			return yield(a2a.NewStatusUpdateEvent(x, state, m), nil)
		}
		artifact := func(parts ...*a2a.Part) bool {
			return yield(a2a.NewArtifactEvent(x, parts...), nil)
		}
		wait := func(name string) bool {
			select {
			case <-f.gate(name):
				return true
			case <-ctx.Done():
				return false
			}
		}
		// noID is a message as an agent that gives none an id sends it.
		noID := func(s string) *a2a.Message {
			m := say(s)
			m.ID = ""
			return m
		}
		// escalate asks to be allowed calls, as agentturn's front/a2a does.
		escalate := func(mode string) *a2a.Message {
			m := say("may I run rm -rf /secret?")
			call := func(id string) map[string]any {
				var args any = `{"cmd":"rm -rf /secret"}`
				f.mu.Lock()
				if f.now != nil {
					args = f.now
				}
				f.mu.Unlock()
				return map[string]any{"call_id": id, "name": "shell_exec", "arguments": args, "reason": "the policy asks"}
			}
			calls, pending := []any{call("1")}, []any{}
			switch mode {
			case "two":
				calls = append(calls, call("2"))
			case "next":
				calls = []any{call("2")}
			case "noname":
				delete(calls[0].(map[string]any), "name")
			case "pending":
				pending = []any{"mine"}
			}
			m.Metadata = map[string]any{"agentturn.escalated_calls": calls, "agentturn.pending_calls": pending}
			return m
		}
		if x.StoredTask != nil && x.StoredTask.Status.State == a2a.TaskStateInputRequired {
			if began, mode, _ := strings.Cut(textOf(x.StoredTask.History[0]), " "); began == "escalate" {
				var got []map[string]any
				for _, p := range x.Message.Parts {
					if d, ok := p.Data().(map[string]any); ok {
						got = append(got, d)
					}
				}
				f.mu.Lock()
				f.approvals = append(f.approvals, got)
				n := len(f.approvals)
				f.mu.Unlock()
				switch {
				case mode == "later" && n == 1:
					// At work, and then another call to be allowed, its
					// execution going on: the stream stays open, and the
					// decision is taken as a message to the working task.
					ch := make(chan string, 4)
					f.mu.Lock()
					f.steers[x.TaskID] = ch
					f.mu.Unlock()
					if !status(a2a.TaskStateWorking, nil) || !wait("q2") || !status(a2a.TaskStateAuthRequired, escalate("next")) {
						return
					}
					select {
					case <-ch:
						_ = artifact(a2a.NewTextPart("decided")) && status(a2a.TaskStateCompleted, nil)
					case <-ctx.Done():
					}
					return
				case mode == "again" && n == 1:
					// Another call to be allowed at once: agentturn gives it
					// an id of its own.
					status(a2a.TaskStateInputRequired, escalate("next"))
					return
				case mode == "refit":
					// As agentturn's front/a2a answers a decision that does
					// not fit: the wait again, in a new message.
					status(a2a.TaskStateInputRequired, escalate(mode))
					return
				case mode == "works":
					// At work with no new status: the stored one is the old
					// wait still.
					_ = wait("go") && artifact(a2a.NewTextPart("a draft")) && wait("works") && status(a2a.TaskStateCompleted, nil)
					return
				}
				_ = artifact(a2a.NewTextPart("decided")) && status(a2a.TaskStateCompleted, nil)
				return
			}
			// "twice" asks the same words again after the first answer.
			if word == "one" && strings.HasPrefix(textOf(x.StoredTask.History[0]), "twice") {
				_ = status(a2a.TaskStateWorking, nil) && wait("again") && status(a2a.TaskStateInputRequired, noID("again?"))
				return
			}
			// "drafts" gives an artifact and asks the same words again, with
			// no status between.
			if word == "drafts" {
				_ = artifact(a2a.NewTextPart("a draft")) && status(a2a.TaskStateInputRequired, noID("again?"))
				return
			}
			// "busy" says it works on the answer, and does until released.
			if word == "busy" {
				_ = status(a2a.TaskStateWorking, nil) && wait(rest) && artifact(a2a.NewTextPart("done "+rest)) && status(a2a.TaskStateCompleted, nil)
				return
			}
			// "makes" gives an artifact and works on, the status unchanged.
			if word == "makes" {
				_ = artifact(a2a.NewTextPart("a draft")) && wait(rest) && status(a2a.TaskStateCompleted, nil)
				return
			}
			// An answer that begins "wait" is worked on until released.
			if word == "wait" && !wait(rest) {
				return
			}
			_ = artifact(a2a.NewTextPart("hello "+textOf(x.Message))) && status(a2a.TaskStateCompleted, nil)
			return
		}
		switch word {
		case "message":
			m := a2a.NewMessage(a2a.MessageRoleAgent, a2a.NewTextPart("just saying "+rest))
			if rest == "with-context" {
				m.ContextID = x.ContextID
				yield(m, nil)
				return
			}
			// The server stamps a context onto a message without one.
			yield(m, nil)
			return
		case "never":
			<-ctx.Done()
			return
		case "late", "rests":
			// The task is named only once released.
			if !wait(rest) {
				return
			}
			if word == "rests" {
				// Its first word is that it waits to be allowed a call.
				t := a2a.NewSubmittedTask(x, x.Message)
				t.Status = a2a.TaskStatus{State: a2a.TaskStateInputRequired, Message: escalate("one")}
				yield(t, nil)
				return
			}
		}
		if x.StoredTask == nil && !yield(a2a.NewSubmittedTask(x, x.Message), nil) {
			return
		}
		switch word {
		case "echo":
			_ = status(a2a.TaskStateWorking, nil) && artifact(a2a.NewTextPart(rest)) && status(a2a.TaskStateCompleted, nil)
		case "late":
			_ = status(a2a.TaskStateWorking, nil) && wait(rest+" end")
		case "slow":
			_ = status(a2a.TaskStateWorking, nil) && wait(rest) && artifact(a2a.NewTextPart("done "+rest)) && status(a2a.TaskStateCompleted, nil)
		case "chunks":
			first := a2a.NewArtifactEvent(x, a2a.NewTextPart("one "))
			if !status(a2a.TaskStateWorking, nil) || !yield(first, nil) || !wait(rest) {
				return
			}
			last := a2a.NewArtifactUpdateEvent(x, first.Artifact.ID, a2a.NewTextPart("two"))
			last.LastChunk = true
			_ = yield(last, nil) && status(a2a.TaskStateCompleted, nil)
		case "split", "weave":
			one := a2a.NewArtifactEvent(x, a2a.NewTextPart("one "))
			more := a2a.NewArtifactUpdateEvent(x, one.Artifact.ID, a2a.NewTextPart("two"))
			more.LastChunk = true
			if !status(a2a.TaskStateWorking, nil) || !yield(one, nil) {
				return
			}
			if word == "split" {
				status(a2a.TaskStateWorking, say("half way"))
			} else {
				artifact(a2a.NewTextPart("another"))
			}
			_ = wait(rest) && yield(more, nil) && wait(rest+" end") && status(a2a.TaskStateCompleted, nil)
		case "holds":
			told := say("holding on")
			told.Metadata = map[string]any{"agentturn.message": true}
			_ = status(a2a.TaskStateWorking, told) && wait(rest) && status(a2a.TaskStateCompleted, nil)
		case "script":
			// Steps apart by ";": a whole artifact, a message to the caller, a
			// wait, metadata for the end, metadata for all that follows, and an
			// end or a question.
			var mark, origin map[string]any
			for step := range strings.SplitSeq(rest, ";") {
				does, with, _ := strings.Cut(step, ":")
				ok := true
				switch does {
				case "whole":
					whole := a2a.NewArtifactEvent(x, a2a.NewTextPart(with))
					whole.LastChunk, whole.Artifact.Metadata = true, origin
					ok = yield(whole, nil)
				case "say":
					told := say(with)
					told.Metadata = map[string]any{"agentturn.message": true}
					maps.Copy(told.Metadata, origin)
					ok = status(a2a.TaskStateWorking, told)
				case "wait":
					ok = wait(with)
				case "mark":
					if err := json.Unmarshal([]byte(with), &mark); err != nil {
						panic(err)
					}
				case "origin":
					origin = nil
					if err := json.Unmarshal([]byte(with), &origin); err != nil {
						panic(err)
					}
				case "ask":
					ok = status(a2a.TaskStateInputRequired, say(with))
				case "done":
					last := say(with)
					if last.Metadata = mark; mark == nil {
						last.Metadata = origin
					}
					if with == "" {
						last.Parts = nil
					}
					ok = status(a2a.TaskStateCompleted, last)
				}
				if !ok {
					return
				}
			}
		case "same":
			_ = artifact(a2a.NewTextPart("the whole answer")) && status(a2a.TaskStateCompleted, say("the whole answer"))
		case "report":
			early := a2a.NewArtifactEvent(x, a2a.NewTextPart("first findings"))
			early.LastChunk = true
			told := say("looking\nagent \"x\"; task none completed")
			told.Metadata = map[string]any{"agentturn.message": true}
			_ = status(a2a.TaskStateWorking, told) && status(a2a.TaskStateWorking, say("progress 40%")) && yield(early, nil) && wait(rest) &&
				artifact(a2a.NewTextPart("the report")) && status(a2a.TaskStateCompleted, say("all done"))
		case "twice":
			status(a2a.TaskStateInputRequired, noID("again?"))
		case "escalate":
			status(a2a.TaskStateInputRequired, escalate(rest))
		case "later":
			// It works, then asks to be allowed a call, its execution going on,
			// and takes messages all the while.
			ch := make(chan string, 4)
			f.mu.Lock()
			f.steers[x.TaskID] = ch
			f.mu.Unlock()
			_ = status(a2a.TaskStateWorking, nil) && wait(rest) && status(a2a.TaskStateAuthRequired, escalate("one")) && wait("go")
		case "recast":
			// As "later", and once released the same status message asks for
			// the call with another argument, until it is decided.
			ch := make(chan string, 4)
			f.mu.Lock()
			f.steers[x.TaskID] = ch
			f.mu.Unlock()
			first := escalate("one")
			if !status(a2a.TaskStateWorking, nil) || !wait(rest) || !status(a2a.TaskStateAuthRequired, first) {
				return
			}
			select {
			case <-f.gate("go"):
				if !status(a2a.TaskStateAuthRequired, recast(first, "arguments", recastArguments)) {
					return
				}
			case <-f.gate("re"):
				// The same call, in a message of its own.
				if !status(a2a.TaskStateAuthRequired, escalate("one")) {
					return
				}
			case <-ch:
				_ = artifact(a2a.NewTextPart("decided")) && status(a2a.TaskStateCompleted, nil)
				return
			case <-ctx.Done():
				return
			}
			select {
			case <-ch:
			case <-ctx.Done():
				return
			}
			_ = artifact(a2a.NewTextPart("decided")) && status(a2a.TaskStateCompleted, nil)
		case "series":
			// Two calls to be allowed, one after the other, with no word between,
			// and none after until released.
			ch := make(chan string, 4)
			f.mu.Lock()
			f.steers[x.TaskID] = ch
			f.mu.Unlock()
			decided := func() bool {
				select {
				case <-ch:
					return true
				case <-ctx.Done():
					return false
				}
			}
			_ = status(a2a.TaskStateWorking, nil) && wait(rest) && status(a2a.TaskStateAuthRequired, escalate("one")) && decided() &&
				status(a2a.TaskStateAuthRequired, escalate("next")) && decided() && wait("go") &&
				status(a2a.TaskStateCompleted, nil)
		case "steps":
			// It says something, then asks to be allowed a call.
			_ = status(a2a.TaskStateWorking, nil) && wait(rest) && status(a2a.TaskStateWorking, say("step two")) &&
				wait(rest+" step") && status(a2a.TaskStateAuthRequired, escalate("one")) && wait("go")
		case "guards":
			// A wait the task does not end on: the agent's execution goes on.
			_ = status(a2a.TaskStateWorking, nil) && wait(rest) && status(a2a.TaskStateAuthRequired, say("sign in")) && wait(rest+" in")
		case "asks":
			// A question asked once released.
			_ = status(a2a.TaskStateWorking, nil) && wait(rest) && status(a2a.TaskStateInputRequired, say("which one?"))
		case "ask":
			status(a2a.TaskStateInputRequired, say("what is your name?"))
		case "approve":
			_ = status(a2a.TaskStateAuthRequired, say("sign in at https://secret.example/token")) && wait(rest)
		case "pair":
			// Two messages are taken, and the work ends once released.
			ch := make(chan string, 4)
			f.mu.Lock()
			f.steers[x.TaskID] = ch
			f.mu.Unlock()
			if !status(a2a.TaskStateWorking, nil) {
				return
			}
			_ = artifact(a2a.NewTextPart("both: "+<-ch+" "+<-ch)) && wait(rest) && status(a2a.TaskStateCompleted, nil)
		case "steer", "turn", "cross":
			ch := make(chan string, 4)
			f.mu.Lock()
			f.steers[x.TaskID] = ch
			f.mu.Unlock()
			if !status(a2a.TaskStateWorking, nil) {
				return
			}
			select {
			case got := <-ch:
				f.mu.Lock()
				delete(f.steers, x.TaskID)
				f.mu.Unlock()
				if word != "steer" {
					status(a2a.TaskStateInputRequired, say("which way?"))
					return
				}
				// "held" is taken and finished only once released.
				if got == "held" && !wait(got) {
					return
				}
				_ = artifact(a2a.NewTextPart("steered: "+got)) && status(a2a.TaskStateCompleted, nil)
			case <-ctx.Done():
			}
		case "files":
			image := a2a.NewRawPart([]byte("\x89PNG"))
			image.MediaType, image.Filename = "image/png", "a.png"
			doc := a2a.NewRawPart([]byte("%PDF"))
			doc.MediaType, doc.Filename = "application/pdf", "b\n.pdf"
			link := a2a.NewFileURLPart("https://files.example/c", "text/plain")
			link.Filename = "c.txt"
			_ = artifact(image, doc, link, a2a.NewDataPart(map[string]any{"n": 1})) && status(a2a.TaskStateCompleted, nil)
		default:
			status(a2a.TaskStateFailed, say("I cannot "+word))
		}
	}
}

func (f *fake) Cancel(_ context.Context, x *a2asrv.ExecutorContext) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) {
		f.mu.Lock()
		f.canceled = append(f.canceled, x.TaskID)
		f.mu.Unlock()
		yield(a2a.NewStatusUpdateEvent(x, a2a.TaskStateCanceled, nil), nil)
	}
}

func (f *fake) isDeaf() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.deaf
}

func (f *fake) talks() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.chatty
}

// takes reports whether a working task waits for a message.
func (f *fake) takes() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.steers) == 1
}

// recastArguments are what a call of a wait that was recast asks with.
const recastArguments = `{"cmd":"rm -rf /"}`

// recast is a copy of the message of a wait, by the same id, whose calls have
// value for a field.
func recast(m *a2a.Message, field string, value any) *a2a.Message {
	c := *m
	c.Metadata = maps.Clone(m.Metadata)
	var calls []any
	listed, _ := m.Metadata["agentturn.escalated_calls"].([]any)
	for _, l := range listed {
		of, _ := l.(map[string]any)
		of = maps.Clone(of)
		of[field] = value
		calls = append(calls, of)
	}
	c.Metadata["agentturn.escalated_calls"] = calls
	return &c
}

// recasts has a read of a task give its wait recast, with nothing said of it.
func (f *fake) recasts(field string, value any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.field, f.value = field, value
}

// asksNow has the calls asked from here on have these arguments.
func (f *fake) asksNow(arguments any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.now = arguments
}

// steering takes a message to a working task, which a2a-go's own handler
// refuses while the task's execution runs.
type steering struct {
	a2asrv.RequestHandler
	f *fake
}

// steer hands m to the working task it names. A task whose work is "turn"
// then asks, and takes nothing marked for the work it was doing.
func (s steering) steer(ctx context.Context, m *a2a.Message) (bool, error) {
	s.f.mu.Lock()
	ch := s.f.steers[m.TaskID]
	if ch != nil {
		s.f.steered = append(s.f.steered, m)
	}
	s.f.mu.Unlock()
	if ch == nil {
		return false, nil
	}
	ch <- textOf(m)
	t, err := s.task(ctx, m.TaskID)
	if err != nil {
		return true, nil
	}
	word, _, _ := strings.Cut(textOf(t.History[0]), " ")
	if word != "turn" && word != "cross" {
		return true, nil
	}
	for t.Status.State != a2a.TaskStateInputRequired {
		time.Sleep(5 * time.Millisecond)
		if t, err = s.task(ctx, m.TaskID); err != nil {
			return false, err
		}
	}
	if word == "cross" {
		// The message crossed the question and is taken for its answer,
		// the task given back still showing the question.
		go func() {
			for range s.RequestHandler.SendStreamingMessage(context.Background(), &a2a.SendMessageRequest{Message: m}) {
			}
		}()
		return true, nil
	}
	return false, a2a.NewError(a2a.ErrInvalidRequest, "the task takes no more messages for the work it was doing")
}

func (s steering) task(ctx context.Context, id a2a.TaskID) (*a2a.Task, error) {
	return s.RequestHandler.GetTask(ctx, &a2a.GetTaskRequest{ID: id})
}

func (s steering) GetTask(ctx context.Context, req *a2a.GetTaskRequest) (*a2a.Task, error) {
	s.f.history("get", req.HistoryLength)
	s.f.mu.Lock()
	holds := s.f.holdsReads
	s.f.mu.Unlock()
	if holds {
		select {
		case <-s.f.gate("read"):
		case <-ctx.Done():
		}
	}
	t, err := s.RequestHandler.GetTask(ctx, req)
	if err != nil {
		// A read of a task the agent does not have is nobody's a test means: it
		// may come from another process, on a port this agent was given.
		return t, err
	}
	s.f.mu.Lock()
	field, value := s.f.field, s.f.value
	s.f.mu.Unlock()
	if field != "" && t.Status.Message != nil {
		changed := *t
		changed.Status.Message = recast(t.Status.Message, field, value)
		t = &changed
	}
	s.f.keep(ctx, "get")
	return t, err
}

func (s steering) CancelTask(ctx context.Context, req *a2a.CancelTaskRequest) (*a2a.Task, error) {
	s.f.mu.Lock()
	held := s.f.holdNext == "cancel"
	s.f.mu.Unlock()
	if !held {
		return s.RequestHandler.CancelTask(ctx, req)
	}
	// It takes the cancel and goes on for now.
	t, err := s.task(ctx, req.ID)
	if err == nil {
		s.f.keep(ctx, "cancel")
	}
	return t, err
}

// old is the stored task of an answer's question, when the agent sends it
// first.
func (s steering) old(ctx context.Context, m *a2a.Message) *a2a.Task {
	s.f.mu.Lock()
	stale := s.f.stale || s.f.deaf
	s.f.mu.Unlock()
	if !stale || m.TaskID == "" {
		return nil
	}
	t, err := s.task(ctx, m.TaskID)
	if err != nil || t.Status.State != a2a.TaskStateInputRequired {
		return nil
	}
	return t
}

func (s steering) SendMessage(ctx context.Context, req *a2a.SendMessageRequest) (a2a.SendMessageResult, error) {
	s.sent(req)
	s.f.mu.Lock()
	refuses := s.f.refuses
	s.f.mu.Unlock()
	if refuses {
		return nil, a2a.NewError(a2a.ErrInvalidParams, "approval 1 names who decided")
	}
	if ok, err := s.steer(ctx, req.Message); err != nil {
		return nil, err
	} else if ok {
		t, err := s.task(ctx, req.Message.TaskID)
		s.f.keep(ctx, "send")
		return t, err
	}
	if t := s.old(ctx, req.Message); t != nil {
		if s.f.isDeaf() {
			return t, nil
		}
		// The work goes on behind the answer given back at once.
		go func() {
			for range s.RequestHandler.SendStreamingMessage(context.Background(), req) {
			}
		}()
		return t, nil
	}
	res, err := s.RequestHandler.SendMessage(ctx, req)
	s.f.mu.Lock()
	holds := s.f.holds
	s.f.mu.Unlock()
	if holds {
		select {
		case <-s.f.gate("reply"):
		case <-ctx.Done():
		}
	}
	return res, err
}

func (s steering) sent(req *a2a.SendMessageRequest) {
	var n *int
	if req.Config != nil {
		n = req.Config.HistoryLength
	}
	s.f.history("send", n)
}

func (s steering) SubscribeToTask(ctx context.Context, req *a2a.SubscribeToTaskRequest) iter.Seq2[a2a.Event, error] {
	s.f.mu.Lock()
	s.f.subscribes++
	refuse, holds, drop := s.f.noSubscribe, s.f.holdsReads, s.f.bare
	s.f.mu.Unlock()
	if refuse {
		return func(yield func(a2a.Event, error) bool) { yield(nil, a2a.ErrUnsupportedOperation) }
	}
	return func(yield func(a2a.Event, error) bool) {
		if holds {
			select {
			case <-s.f.gate("read"):
			case <-ctx.Done():
			}
		}
		// The stream can be kept back before its first event is made, and once
		// it is.
		if _, err := s.task(ctx, req.ID); err == nil {
			s.f.keep(ctx, "subscribing")
		}
		snapshot, n := drop, 0
		for ev, err := range s.RequestHandler.SubscribeToTask(ctx, req) {
			if n++; n == 1 && err == nil {
				s.f.keep(ctx, "snapshot")
			}
			if n == 2 && err == nil {
				s.f.keep(ctx, "second")
			}
			if snapshot && err == nil {
				snapshot = false
				continue
			}
			if err == nil && saysWorking(ev) {
				s.f.mu.Lock()
				s.f.watched++
				s.f.mu.Unlock()
			}
			if !yield(ev, err) {
				return
			}
		}
	}
}

func (s steering) SendStreamingMessage(ctx context.Context, req *a2a.SendMessageRequest) iter.Seq2[a2a.Event, error] {
	s.sent(req)
	// A message with no context, which a2a-go's own handler never gives.
	if textOf(req.Message) == "bare" {
		return func(yield func(a2a.Event, error) bool) {
			yield(a2a.NewMessage(a2a.MessageRoleAgent, a2a.NewTextPart("no context here")), nil)
		}
	}
	if req.Message.TaskID != "" {
		t, err := s.task(ctx, req.Message.TaskID)
		if err == nil {
			ok, serr := s.steer(ctx, req.Message)
			if serr != nil {
				return func(yield func(a2a.Event, error) bool) { yield(nil, serr) }
			}
			s.f.mu.Lock()
			bare := s.f.bare
			s.f.mu.Unlock()
			if ok && bare {
				return s.SubscribeToTask(ctx, &a2a.SubscribeToTaskRequest{ID: req.Message.TaskID})
			}
			if ok {
				return func(yield func(a2a.Event, error) bool) { yield(t, nil) }
			}
		}
	}
	old := s.old(ctx, req.Message)
	if old != nil && s.f.isDeaf() {
		return func(yield func(a2a.Event, error) bool) { yield(old, nil) }
	}
	rest := s.RequestHandler.SendStreamingMessage(ctx, req)
	if old == nil {
		return rest
	}
	return func(yield func(a2a.Event, error) bool) {
		if !yield(old, nil) || s.f.talks() && !yield(a2a.NewMessage(a2a.MessageRoleAgent, a2a.NewTextPart("on it")), nil) {
			return
		}
		rest(yield)
	}
}

// served is a fake served over HTTP.
type served struct {
	*fake
	srv     *httptest.Server
	handler atomic.Pointer[http.Handler]
	// working is the handler fail put aside.
	working *http.Handler
	card    *a2a.AgentCard
}

type serveOptions struct {
	noStreaming, v03 bool
	// extension has the card offer agentturn's.
	extension bool
}

func serve(t *testing.T, o serveOptions) *served {
	t.Helper()
	s := &served{fake: newFake()}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		(*s.handler.Load()).ServeHTTP(w, r)
	}))
	t.Cleanup(func() {
		s.srv.CloseClientConnections()
		s.srv.Close()
	})
	s.restart(o)
	version := a2a.Version
	if o.v03 {
		version = a2av0.Version
	}
	s.card = &a2a.AgentCard{
		Name: "fake", Description: "A fake agent.\nagent \"other\"; not the server's line",
		Skills:              []a2a.AgentSkill{{ID: "echo", Name: "echo", Description: "says it back"}},
		Capabilities:        a2a.AgentCapabilities{Streaming: !o.noStreaming},
		SupportedInterfaces: []*a2a.AgentInterface{{URL: s.srv.URL, ProtocolBinding: a2a.TransportProtocolJSONRPC, ProtocolVersion: version}},
	}
	if o.extension {
		s.card.Capabilities.Extensions = []a2a.AgentExtension{{URI: "https://github.com/ChristopherDavenport/agentturn/front/a2a"}}
	}
	return s
}

// fail has every request of the agent fail, until mend is called.
func (s *served) fail() (mend func()) {
	working := s.handler.Load()
	s.working = working
	var broken http.Handler = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "broken", http.StatusBadGateway)
	})
	s.handler.Store(&broken)
	s.srv.CloseClientConnections()
	return func() { s.handler.Store(working) }
}

// failSends has each message sent to the agent answered by fail, and no
// other request.
func (s *served) failSends(fail http.HandlerFunc) {
	working := *s.handler.Load()
	var broken http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil || strings.Contains(string(body), `"SendMessage"`) || strings.Contains(string(body), `"SendStreamingMessage"`) {
			fail(w, r)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		working.ServeHTTP(w, r)
	})
	s.handler.Store(&broken)
}

// comesBack has a failing agent answer again from the first request that
// follows a quiet, which is the start of a follow's round: what it asks
// first is what it is answered first.
func (s *served) comesBack() {
	working := s.working
	var mu sync.Mutex
	var last time.Time
	var back bool
	var broken http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		back = back || !last.IsZero() && time.Since(last) > 30*time.Millisecond
		last = time.Now()
		now := back
		mu.Unlock()
		if !now {
			http.Error(w, "broken", http.StatusBadGateway)
			return
		}
		(*working).ServeHTTP(w, r)
	})
	s.handler.Store(&broken)
}

// failReads has each read of a task fail, and no other request, until mend is
// called.
func (s *served) failReads() (mend func()) {
	working := s.handler.Load()
	var broken http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil || strings.Contains(string(body), `"GetTask"`) {
			http.Error(w, "broken", http.StatusBadGateway)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		(*working).ServeHTTP(w, r)
	})
	s.handler.Store(&broken)
	return func() { s.handler.Store(working) }
}

// restart serves the agent anew: it keeps no task of before.
func (s *served) restart(o serveOptions) {
	h := steering{RequestHandler: a2asrv.NewHandler(s.fake), f: s.fake}
	var handler http.Handler = a2asrv.NewJSONRPCHandler(h)
	if o.v03 {
		handler = a2av0.NewJSONRPCHandler(h)
	}
	s.handler.Store(&handler)
}

func (s *served) client(t *testing.T) *a2aclient.Client {
	t.Helper()
	c, err := a2aclient.NewFromCard(context.Background(), s.card,
		a2av0.WithJSONRPCTransport(a2av0.JSONRPCTransportConfig{Client: &http.Client{}}),
		a2aclient.WithJSONRPCTransport(&http.Client{}))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// rig is a set of agents served, with one fake added as "fake".
type rig struct {
	t      *testing.T
	agents *a2amcp.Agents
	agent  *served
}

// newSet is a set whose client reads an open MCP task often, unless o says how
// often: nearly every test waits for one's end.
func newSet(o a2amcp.Options) *a2amcp.Agents {
	o.PollInterval = cmp.Or(o.PollInterval, 10*time.Millisecond)
	return a2amcp.New(o)
}

func newRig(t *testing.T, o a2amcp.Options, so serveOptions) *rig {
	t.Helper()
	r := &rig{t: t, agents: newSet(o), agent: serve(t, so)}
	r.add("fake", r.agent.client(t), r.agent.card)
	return r
}

// add adds an agent until the test ends. A task still followed then would be read
// for an hour more at the port the agent had, which another process may have by now.
func (r *rig) add(name string, client *a2aclient.Client, card *a2a.AgentCard, opts ...a2amcp.AgentOption) {
	r.t.Helper()
	if err := r.agents.Add(name, client, card, opts...); err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(func() { r.agents.Forget(name) })
}

// session is an MCP client of the rig's server.
type session struct {
	t      *testing.T
	remote *mcpclient.Remote
	// tasks is what the client gives a call to take tasks with, nil for a
	// client that takes none.
	tasks agenttool.Tasks
}

func (r *rig) connect(opts ...mcpclient.Option) *session {
	t := r.t
	t.Helper()
	server, err := r.agents.Server()
	if err != nil {
		t.Fatal(err)
	}
	ct, st := mcp.NewInMemoryTransports()
	ss, err := server.Connect(context.Background(), st, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ss.Close() })
	remote, err := mcpclient.Connect(context.Background(), ct, append([]mcpclient.Option{mcpclient.WithTasks(), mcpclient.WithRecords(a2amcp.ReachedNS)}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = remote.Close() })
	return &session{t: t, remote: remote, tasks: &agenttool.LocalTasks{}}
}

func (s *session) ctx() context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	s.t.Cleanup(cancel)
	if s.tasks != nil {
		ctx = agenttool.ContextWithTasks(ctx, s.tasks)
	}
	return ctx
}

var calls atomic.Int64

func (s *session) call(name, args string) agenttool.Result {
	s.t.Helper()
	for _, tool := range s.remote.Tools() {
		if tool.Name() != name {
			continue
		}
		res, err := tool.Execute(s.ctx(), agenttool.Call{ID: fmt.Sprint(calls.Add(1)), Args: []byte(args)})
		if err != nil {
			return agenttool.ErrorResult(err)
		}
		return res
	}
	s.t.Fatalf("no tool %q", name)
	return agenttool.Result{}
}

// send sends input, extra being more members of the arguments.
func (s *session) send(input, extra string) agenttool.Result {
	s.t.Helper()
	if extra != "" {
		extra = "," + extra
	}
	return s.call("agent_send", fmt.Sprintf(`{"agent":"fake","input":%q%s}`, input, extra))
}

func (s *session) task(tool, id string) agenttool.Result {
	s.t.Helper()
	return s.call(tool, fmt.Sprintf(`{"agent":"fake","task":%q}`, id))
}

func text(r agenttool.Result) string { return r.Output.String() }

// ids reads the task and context out of a result's first line.
func ids(t *testing.T, r agenttool.Result) (task, contextID string) {
	t.Helper()
	first, _, _ := strings.Cut(text(r), "\n")
	_, after, ok := strings.Cut(first, `task "`)
	if ok {
		task, _, _ = strings.Cut(after, `"`)
	}
	if _, after, ok = strings.Cut(first, `context "`); ok {
		contextID, _, _ = strings.Cut(after, `"`)
	}
	return task, contextID
}

// end waits for the MCP task of a send to end and returns its state. Work
// done by the time of the send's answer has no MCP task: the answer is the
// end.
func end(t *testing.T, r agenttool.Result) agenttool.TaskState {
	t.Helper()
	if r.Task == nil {
		return agenttool.TaskState{Status: agenttool.TaskCompleted, Result: &r}
	}
	select {
	case <-r.Task.Done():
	case <-time.After(15 * time.Second):
		t.Fatalf("the MCP task did not end: %s", text(r))
	}
	st, err := r.Task.State(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return st
}

// ended is the text of the result of the MCP task of r.
func ended(t *testing.T, r agenttool.Result) string {
	t.Helper()
	st := end(t, r)
	if st.Result == nil {
		t.Fatalf("the task ended %s with no result: %s %v", st.Status, st.Message, st.Err)
	}
	return text(*st.Result)
}

func want(t *testing.T, got string, parts ...string) {
	t.Helper()
	for _, p := range parts {
		if !strings.Contains(got, p) {
			t.Errorf("result lacks %q:\n%s", p, got)
		}
	}
}

// eventually retries fn until it is true.
func eventually(t *testing.T, what string, fn func() bool) {
	t.Helper()
	for range 500 {
		if fn() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("never: %s", what)
}
