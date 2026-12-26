package a2amcp

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2aclient"
)

// The tests' agents answer at once.
func init() { firstPoll, maxPoll = 10*time.Millisecond, 50*time.Millisecond }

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
		name, task, ok := splitID(id)
		if !ok || name != c[0] || string(task) != c[1] || !utf8.ValidString(id) || strings.Count(id, "/") != 2 {
			t.Errorf("id %q reads %q %q %t", id, name, task, ok)
		}
		other := newFollow(f.agent, nil)
		other.task.ID = f.task.ID
		if other.ID() == id {
			t.Errorf("two follows of one task have the id %q", id)
		}
	}
}
