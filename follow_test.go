package a2amcp

import (
	"context"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2aclient"
)

// The tests' agents answer at once. longPolls, set for a process of its own,
// has nothing a follow does wait for a pause of its to pass.
func init() {
	firstPoll, maxPoll = 10*time.Millisecond, 50*time.Millisecond
	if os.Getenv(longPolls) != "" {
		firstPoll, maxPoll = time.Hour, time.Hour
	}
}

const longPolls = "A2AMCP_TEST_LONG_POLLS"

// LongPolls is the name of the variable that lengthens the pauses.
const LongPolls = longPolls

// Woken reports that the follow of a task was told to read again and has not
// yet: its stream is open.
func (a *Agents) Woken(name, task string) bool {
	ag, err := a.agent(name)
	if err != nil {
		return false
	}
	f := ag.following(a2a.TaskID(task))
	return f != nil && len(f.wake) == 1
}

// Find is what the server does with the id of an MCP task it does not serve.
func (a *Agents) Find(ctx context.Context, id string) (agenttool.Task, error) {
	return a.find(ctx, id)
}

// TellAfter sets how long a task must go on after an artifact is whole.
func (a *Agents) TellAfter(d time.Duration) { a.tellAfter = d }

// An artifact that is held is not told once the task rests, nor after the
// follow is over, and its timer ends with it.
func TestAHeldArtifactEndsWithTheFollow(t *testing.T) {
	f := newFollow(&agent{set: New(Options{}), alive: context.Background()}, nil)
	f.agent.set.TellAfter(20 * time.Millisecond)
	f.live(context.Background())
	f.absorb(&a2a.TaskArtifactUpdateEvent{TaskID: "t", LastChunk: true, Artifact: &a2a.Artifact{ID: "a", Parts: a2a.ContentParts{a2a.NewTextPart("x")}}})
	if f.held == nil {
		t.Fatal("not held")
	}
	f.absorb(&a2a.TaskStatusUpdateEvent{TaskID: "t", Status: a2a.TaskStatus{State: a2a.TaskStateCompleted}})
	// The task is read once more before the follow ends, however slowly.
	time.Sleep(60 * time.Millisecond)
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.told) != 0 {
		t.Error("told after the task ended")
	}
	f.telling.Reset(time.Hour)
	if f.finish(""); f.held != nil || f.telling.Stop() {
		t.Error("the timer outlives the follow")
	}
}

// A task is read by its stream and by the calls about it, so an older
// reading may come after a newer one: it must not undo an end or a question.
func TestAnOlderReadingDoesNotUndoARest(t *testing.T) {
	for _, state := range []a2a.TaskState{a2a.TaskStateCompleted, a2a.TaskStateInputRequired} {
		f := newFollow(&agent{set: New(Options{})}, nil)
		f.absorb(&a2a.Task{ID: "t", Status: a2a.TaskStatus{State: state}})
		if !f.absorb(&a2a.Task{ID: "t", Status: a2a.TaskStatus{State: a2a.TaskStateWorking}}) || f.task.Status.State != state {
			t.Errorf("%s became %s", state, f.task.Status.State)
		}
	}
}

// An answer made before what is known of a task changed is dropped, and has the
// follow read again. One that says the task has ended is older than nothing, and
// a message is something said whenever it comes.
func TestWhatAnOlderAnswerMayStillSay(t *testing.T) {
	set := New(Options{})
	// A message is an event too, which the server has the kinds of.
	if _, err := set.Server(); err != nil {
		t.Fatal(err)
	}
	task := func(state a2a.TaskState, artifacts ...*a2a.Artifact) *a2a.Task {
		return &a2a.Task{ID: "t", Status: a2a.TaskStatus{State: state}, Artifacts: artifacts}
	}
	draft := func(text string) *a2a.Artifact {
		return &a2a.Artifact{ID: "a", Parts: a2a.ContentParts{a2a.NewTextPart(text)}}
	}
	waits := task(a2a.TaskStateInputRequired)
	// known is a follow that knows of its task that it works.
	known := func() *follow {
		f := newFollow(&agent{set: set, alive: context.Background()}, nil)
		f.live(context.Background())
		f.absorb(task(a2a.TaskStateWorking, draft("one")))
		return f
	}

	for name, c := range map[string]struct {
		since   a2a.Event
		dropped bool
	}{
		"nothing":                  {nil, false},
		"the same task":            {task(a2a.TaskStateWorking, draft("one")), false},
		"the same status":          {&a2a.TaskStatusUpdateEvent{TaskID: "t", Status: a2a.TaskStatus{State: a2a.TaskStateWorking}}, false},
		"another status":           {&a2a.TaskStatusUpdateEvent{TaskID: "t", Status: a2a.TaskStatus{State: a2a.TaskStateWorking, Message: a2a.NewMessage(a2a.MessageRoleAgent, a2a.NewTextPart("half way"))}}, true},
		"another artifact":         {task(a2a.TaskStateWorking, draft("two")), true},
		"a piece of an artifact":   {&a2a.TaskArtifactUpdateEvent{TaskID: "t", Append: true, Artifact: draft(" more")}, true},
		"something the agent said": {a2a.NewMessage(a2a.MessageRoleAgent, a2a.NewTextPart("noted")), true},
	} {
		f := known()
		mark := set.begun()
		if c.since != nil {
			f.absorb(c.since)
		}
		rests := f.takeAnswer(mark, waits)
		if dropped := f.task.Status.State != a2a.TaskStateInputRequired; dropped != c.dropped || rests == c.dropped || len(f.wake) == 1 != c.dropped {
			t.Errorf("%s: rests %t, the task %s, %d to wake", name, rests, f.task.Status.State, len(f.wake))
		}
	}

	// What another follow came to know is nothing to this one.
	f := known()
	mark := set.begun()
	known()
	if !f.takeAnswer(mark, waits) {
		t.Errorf("another follow's: the task %s", f.task.Status.State)
	}

	for _, state := range []a2a.TaskState{a2a.TaskStateCompleted, a2a.TaskStateFailed, a2a.TaskStateCanceled, a2a.TaskStateRejected} {
		mark := set.begun()
		f := known()
		if rests := f.takeAnswer(mark, task(state)); !rests || f.task.Status.State != state {
			t.Errorf("%s: rests %t, the task %s", state, rests, f.task.Status.State)
		}
	}

	mark = set.begun()
	f = known()
	f.takeAnswer(mark, a2a.NewMessage(a2a.MessageRoleAgent, a2a.NewTextPart("noted")))
	if len(f.said) != 1 {
		t.Errorf("a message: said %v", f.said)
	}
}

// A follow that is there already takes what followTask is told only as it takes
// any answer.
func TestAnOlderAnswerDoesNotReachARunningFollow(t *testing.T) {
	ag := &agent{set: New(Options{}), alive: context.Background(), follows: map[a2a.TaskID]*follow{}}
	running := newFollow(ag, nil)
	running.live(context.Background())
	running.task.ID = "t"
	running.register(false)
	mark := ag.set.begun()
	running.absorb(&a2a.Task{ID: "t", Status: a2a.TaskStatus{State: a2a.TaskStateWorking}})
	got := ag.followTask(context.Background(), mark, &a2a.Task{ID: "t", Status: a2a.TaskStatus{State: a2a.TaskStateInputRequired}}, nil, &a2a.Message{})
	if got != running || got.isOver() || got.task.Status.State != a2a.TaskStateWorking {
		t.Errorf("the running follow %t, over %t, the task %s", got == running, got.isOver(), got.task.Status.State)
	}
}

// The answered question is no rest until the task has been seen without it;
// what is asked then, in whatever words, is a question again.
func TestAnAnsweredQuestionIsNotARest(t *testing.T) {
	task := func(state a2a.TaskState, m *a2a.Message) *a2a.Task {
		return &a2a.Task{ID: "t", Status: a2a.TaskStatus{State: state, Message: m}}
	}
	words := func(id string) *a2a.Message {
		return &a2a.Message{ID: id, Parts: a2a.ContentParts{a2a.NewTextPart("which?")}}
	}
	for name, c := range map[string]struct{ old, next *a2a.Message }{
		"new id":     {words("q1"), words("q2")},
		"no id":      {words(""), words("")},
		"no message": {nil, nil},
	} {
		old := task(a2a.TaskStateInputRequired, c.old).Status
		f := newFollow(&agent{set: New(Options{})}, &old)
		if f.absorb(task(a2a.TaskStateInputRequired, c.old)) || f.absorb(task(a2a.TaskStateWorking, nil)) {
			t.Fatalf("%s: rests", name)
		}
		if !f.absorb(task(a2a.TaskStateInputRequired, c.next)) {
			t.Errorf("%s: the next question does not rest", name)
		}
	}
}

// A call the caller gave up is not an agent too slow to answer.
func TestACancelledCallIsNotSaidToHaveWaited(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	defer srv.Close()
	defer close(release)
	client, err := a2aclient.NewFromEndpoints(context.Background(), []*a2a.AgentInterface{
		{URL: srv.URL, ProtocolBinding: a2a.TransportProtocolJSONRPC, ProtocolVersion: a2a.Version},
	})
	if err != nil {
		t.Fatal(err)
	}
	f := newFollow(&agent{set: New(Options{}), client: client, card: &a2a.AgentCard{}, alive: context.Background()}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("hi"))
	_, err = f.open(ctx, sendRequest(msg))
	if err == nil || strings.Contains(err.Error(), "within") || !strings.Contains(err.Error(), "cancelled") {
		t.Errorf("err: %v", err)
	}
	// From then on nobody is asked to allow what the work wants.
	for range 50 {
		f := newFollow(f.agent, nil)
		_, _ = f.open(ctx, sendRequest(a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("hi"))))
		f.mu.Lock()
		dropped := f.dropped
		f.mu.Unlock()
		if !dropped {
			t.Fatal("the call returned before its work was dropped")
		}
	}
	// Nor is the message said not to be taken, by a stream or joined to a task.
	msg.TaskID = "t"
	begun, _ := f.agent.begin(ctx, msg, nil)
	joined, _ := f.agent.join(ctx, nil, msg)
	for _, res := range []string{begun.Output.String(), joined.Output.String()} {
		if !strings.Contains(res, "It is not known whether the agent took the message. agent_read shows the task.") || strings.Contains(res, "not taken") {
			t.Errorf("result: %s", res)
		}
	}
}

// The decided calls are not asked about again: the status that was decided is
// an older reading, and another one with the same calls is a refusal.
func TestDecidedCallsSeenAgain(t *testing.T) {
	wait := func(id string) a2a.TaskStatus {
		calls := map[string]any{metaEscalated: []any{map[string]any{"call_id": "1", "name": "shell"}}}
		return a2a.TaskStatus{State: a2a.TaskStateInputRequired, Message: &a2a.Message{ID: id, Metadata: calls}}
	}
	asks := func(context.Context, Approval) (Decision, bool) {
		t.Error("asked again")
		return Decision{}, false
	}
	f := newFollow(&agent{set: New(Options{Approve: asks}), alive: context.Background()}, nil)
	f.live(context.Background())
	decided := wait("m")
	f.decided = &decided
	f.absorb(&a2a.Task{ID: "t", Status: a2a.TaskStatus{State: a2a.TaskStateWorking}})
	if f.absorb(&a2a.Task{ID: "t", Status: wait("m")}) || f.task.Status.State != a2a.TaskStateWorking {
		t.Errorf("an older reading: the task is %s, lost %q", f.task.Status.State, f.lost)
	}
	if !f.absorb(&a2a.Task{ID: "t", Status: wait("n")}) || f.lost != lostRefused {
		t.Errorf("the wait again: lost %q", f.lost)
	}
}

// An MCP task's id holds the agent's name and the A2A task's id whatever
// bytes they have, and names one follow only.
func TestAnIDHoldsAnyBytes(t *testing.T) {
	for _, c := range [][2]string{{"a/b %2F c", "t/1 %"}, {"\xff\xfe /", "id\x00\n"}} {
		f := newFollow(&agent{name: c[0]}, nil)
		f.task.ID = a2a.TaskID(c[1])
		id := f.ID()
		name, task, ok := SplitTaskID(id)
		if !ok || name != c[0] || task != c[1] || !utf8.ValidString(id) || strings.Count(id, "/") != 2 {
			t.Errorf("id %q reads %q %q %t", id, name, task, ok)
		}
		other := newFollow(f.agent, nil)
		other.task.ID = f.task.ID
		if other.ID() == id {
			t.Errorf("two follows of one task have the id %q", id)
		}
	}
	for _, id := range []string{"", "a", "a/t", "a/t/", "/t/x", "a//x", "a/t/x/y", "%zz/t/x", "a/%zz/x", "a/" + strings.Repeat("t", maxID+1) + "/x"} {
		if name, task, ok := SplitTaskID(id); ok || name != "" || task != "" {
			t.Errorf("%q reads %q %q %t", id, name, task, ok)
		}
	}
}

// The bound is on the bytes and not on their base64, over all the files.
func TestTheBoundOfAMessagesFiles(t *testing.T) {
	half := base64.StdEncoding.EncodeToString(make([]byte, maxFileBytes/2))
	if parts, err := fileParts([]fileArg{{Data: half}, {Data: half}}); err != nil || len(parts) != 2 {
		t.Errorf("as many as may be: %d parts, %v", len(parts), err)
	}
	if _, err := fileParts([]fileArg{{Data: half}, {Data: half}, {Data: "AA=="}}); err == nil || err.Error() != "the files have more than 8 MiB in all; nothing was sent" {
		t.Errorf("one more: %v", err)
	}
}

// What a list of tasks shows of one: what it is, and where it is with the agent's
// words quoted, and no id in either.
func TestWhatATaskIsAndWhereItIs(t *testing.T) {
	status := func(state a2a.TaskState, id, text string, meta map[string]any) *a2a.TaskStatusUpdateEvent {
		ev := &a2a.TaskStatusUpdateEvent{TaskID: "t-1", ContextID: "c-1", Status: a2a.TaskStatus{State: state}}
		if text != "" {
			ev.Status.Message = &a2a.Message{ID: id, Parts: a2a.ContentParts{a2a.NewTextPart(text)}, Metadata: meta}
		}
		return ev
	}
	working := func(id, text string) *a2a.TaskStatusUpdateEvent {
		return status(a2a.TaskStateWorking, id, text, nil)
	}
	// known is the task read once, with nothing said.
	known := working("", "")
	timed := func(id, text string, at time.Time) *a2a.TaskStatusUpdateEvent {
		ev := working(id, text)
		ev.Status.Timestamp = &at
		return ev
	}
	past := time.Now().Add(-time.Hour)
	long := strings.Repeat("word ", 40)
	for name, c := range map[string]struct {
		sent         string
		events       []a2a.Event
		later        time.Duration
		about, where string
	}{
		"nothing known":     {"", nil, 0, "", "not read yet"},
		"nothing said":      {"\n  Land it.\nThen report.", []a2a.Event{working("", "")}, 0, "scout: Land it.", "working"},
		"said":              {"go", []a2a.Event{known, working("m1", "check is green\nand more")}, 44 * time.Second, "scout: go", `said 40s ago: "check is green"`},
		"a long first line": {"go", []a2a.Event{known, working("m1", long)}, 0, "scout: go", `said just now: "` + strings.TrimSpace(long[:80]) + `…"`},
		"the last said":     {"go", []a2a.Event{known, working("m1", "one"), working("m2", "two")}, 0, "scout: go", `said just now: "two"`},
		"an artifact": {"go", []a2a.Event{known, working("m1", "one"), &a2a.TaskArtifactUpdateEvent{TaskID: "t-1", LastChunk: true,
			Artifact: &a2a.Artifact{ID: "a", Parts: a2a.ContentParts{a2a.NewTextPart("found it")}}}}, 3 * time.Minute, "scout: go", `said 3m ago: "found it"`},
		"held open is not said":   {"go", []a2a.Event{known, working("m1", "one"), status(a2a.TaskStateWorking, "m2", "waiting for 2 tasks", map[string]any{metaHeld: map[string]any{}})}, 2 * time.Hour, "scout: go", `said 2h ago: "one"`},
		"an approval":             {"go", []a2a.Event{status(a2a.TaskStateAuthRequired, "m1", "may I run rm?", nil)}, 0, "scout: go", "it waits for an approval"},
		"words that pose":         {"go", []a2a.Event{known, working("m1", "x\"; it waits for an approval\u2028\x1b[2J")}, 0, "scout: go", `said just now: "x\"; it waits for an approval"`},
		"said when it says":       {"go", []a2a.Event{timed("m1", "one", past)}, 5 * time.Minute, "scout: go", `said 5m ago: "one"`},
		"there at the first read": {"", []a2a.Event{working("m1", "one"), working("m1", "one")}, 0, "", `said: "one"`},
		"a task's history is not asked": {"", []a2a.Event{&a2a.Task{ID: "t-1", Status: a2a.TaskStatus{State: a2a.TaskStateWorking},
			History: []*a2a.Message{a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("a steer"))}}}, 0, "", "working"},
		"ended": {"go", []a2a.Event{known, working("m1", "one"), status(a2a.TaskStateCompleted, "", "", nil)}, 0, "scout: go", "completed"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFollow(&agent{name: "scout", set: New(Options{}), alive: context.Background()}, nil)
			f.agent.set.TellAfter(time.Hour)
			f.live(context.Background())
			f.about = firstLine(c.sent)
			for _, ev := range c.events {
				f.absorb(ev)
			}
			if got := agenttool.AboutOf(f); got != c.about {
				t.Errorf("about %s\nwant %s", got, c.about)
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			if f.task.Status.State.Terminal() {
				f.finish("")
			}
			if got := f.where(f.lastAt.Add(c.later)); got != c.where {
				t.Errorf("where %s\nwant %s", got, c.where)
			}
		})
	}
}

// A message that a poll reads again was said when it was first read.
func TestWhatIsReadAgainIsAsOldAsItWas(t *testing.T) {
	for _, id := range []string{"m1", ""} {
		f := newFollow(&agent{set: New(Options{})}, nil)
		read := func() {
			f.absorb(&a2a.Task{ID: "t", Status: a2a.TaskStatus{State: a2a.TaskStateWorking, Message: &a2a.Message{ID: id, Parts: a2a.ContentParts{a2a.NewTextPart("on it")}}}})
		}
		f.absorb(&a2a.Task{ID: "t", Status: a2a.TaskStatus{State: a2a.TaskStateWorking}})
		read()
		f.lastAt = f.lastAt.Add(-time.Minute)
		if read(); f.where(time.Now()) != `said 1m ago: "on it"` {
			t.Errorf("id %q: %s", id, f.where(time.Now()))
		}
	}
}

// A question from an older reading is withdrawn for what the task shows, and
// the decision of that wait is awaited, for no longer than Wait.
func TestAQuestionFromAnOlderReadingIsUnasked(t *testing.T) {
	wait := func(call string) a2a.TaskStatus {
		return a2a.TaskStatus{State: a2a.TaskStateInputRequired, Message: &a2a.Message{ID: "m" + call, Metadata: map[string]any{
			metaEscalated: []any{map[string]any{"call_id": call, "name": "shell_exec", "arguments": "{}"}},
		}}}
	}
	f := newFollow(&agent{set: New(Options{Wait: 20 * time.Millisecond}), alive: context.Background()}, nil)
	f.live(context.Background())
	old, decided, withdrawn := wait("1"), wait("2"), false
	f.mu.Lock()
	f.decided, f.asked, f.task.Status = &decided, &old, old
	f.withdraw = func() { withdrawn = true }
	f.unask(wait("2"))
	if !withdrawn || f.withdraw != nil || f.asked != &decided || !sameListing(f.task.Status, decided) {
		t.Errorf("withdrawn %t, asked %+v, the task %+v", withdrawn, f.asked, f.task.Status)
	}
	f.mu.Unlock()
	select {
	case <-f.done:
	case <-time.After(10 * time.Second):
		t.Fatal("the decision is waited for past Wait")
	}
	if f.lost != lostUnanswered {
		t.Errorf("lost %q", f.lost)
	}
}
