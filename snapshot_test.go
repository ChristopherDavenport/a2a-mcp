package a2amcp_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	a2amcp "github.com/ChristopherDavenport/a2a-mcp"
)

// The first event of a stream taken up again is the task as it was stored when
// the stream was asked for. Like the answer to a read, it may come after what
// is newer.

// found has two sets over one agent: a first that sends input, and a second
// that finds the task and takes up its stream, its first event kept back as
// hold says.
func found(t *testing.T, input, hold string) (agent *served, first, second *session, task string, p *person) {
	t.Helper()
	agent = serve(t, serveOptions{})
	p = newPerson()
	one := &rig{t: t, agents: newSet(a2amcp.Options{}), agent: agent}
	two := &rig{t: t, agents: newSet(a2amcp.Options{Approve: p.approve}), agent: agent}
	one.add("fake", agent.client(t), agent.card)
	two.add("fake", agent.client(t), agent.card)
	first, second = one.connect(), two.connect()
	res := first.send(input, "")
	task, _ = ids(t, res)
	agent.hold(hold)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	if _, err := two.agents.Find(ctx, res.Task.ID()); err != nil {
		t.Fatal(err)
	}
	receive(t, "the stream asked for", agent.gate("held"))
	return agent, first, second, task, p
}

// late lets the kept event come and fails when it moves the question the
// person was asked. It is taken once the task is read again, or it has moved it.
func late(t *testing.T, agent *served, p *person) {
	t.Helper()
	before := len(agent.requests())
	agent.release("old")
	eventually(t, "the event taken", func() bool {
		return len(agent.requests()) > before || len(p.gone) > 0 || len(p.asked) > 0
	})
	stands(t, p)
}

// shows waits until the agent's task shows words to a read.
func shows(t *testing.T, s *session, task, words string) {
	t.Helper()
	eventually(t, "the agent says "+words, func() bool {
		return strings.Contains(text(s.task("agent_read", task)), words)
	})
}

// A question learned while the stream's first event was on its way is not
// withdrawn by it: it was put again, with nothing changed.
func TestASnapshotOlderThanAQuestion(t *testing.T) {
	agent, first, second, task, p := found(t, "later q", "snapshot")
	agent.release("q")
	shows(t, first, task, "approval or a sign-in")
	second.task("agent_read", task)
	receive(t, "asked", p.asked)
	late(t, agent, p)
}

// A call that was decided is not asked about again by a first event from
// before the decision of the call after it. Only the decided calls last are
// kept, so this takes two.
func TestASnapshotOlderThanTwoDecisions(t *testing.T) {
	agent := serve(t, serveOptions{})
	p := newPerson()
	one := &rig{t: t, agents: newSet(a2amcp.Options{}), agent: agent}
	two := &rig{t: t, agents: newSet(a2amcp.Options{Approve: p.approve}), agent: agent}
	one.add("fake", agent.client(t), agent.card)
	two.add("fake", agent.client(t), agent.card)
	res := one.connect().send("series q", "")
	task, _ := ids(t, res)
	agent.release("q")
	shows(t, one.connect(), task, "approval or a sign-in")
	// The second set finds the task waiting, asks, and takes up a stream whose
	// first event says so too.
	agent.hold("snapshot")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err := two.agents.Find(ctx, res.Task.ID()); err != nil {
		t.Fatal(err)
	}
	receive(t, "the stream asked for", agent.gate("held"))
	second := two.connect()
	if got := receive(t, "the first call", p.asked); got.CallID != "1" {
		t.Fatalf("asked %+v", got)
	}
	p.says <- &a2amcp.Decision{Approve: true}
	var got a2amcp.Approval
	eventually(t, "the second call", func() bool {
		second.task("agent_read", task)
		select {
		case got = <-p.asked:
			return true
		default:
			return false
		}
	})
	if got.CallID != "2" {
		t.Fatalf("asked %+v", got)
	}
	p.says <- &a2amcp.Decision{Approve: true}
	eventually(t, "both decisions", func() bool { return len(agent.taken()) == 2 })
	late(t, agent, p)
}

// However late an event of a stream comes, a call is sent one yes: what it
// shows may be asked about again, and before anything is sent the task as read
// must list the calls decided. The first event is kept from before both
// decisions, or the one after it, which is taken for the newest.
func TestNoCallIsSentTwoDecisions(t *testing.T) {
	for _, kept := range []string{"snapshot", "second"} {
		t.Run(kept, func(t *testing.T) {
			agent := serve(t, serveOptions{})
			p := newPerson()
			one := &rig{t: t, agents: newSet(a2amcp.Options{}), agent: agent}
			two := &rig{t: t, agents: newSet(a2amcp.Options{Approve: p.approve}), agent: agent}
			one.add("fake", agent.client(t), agent.card)
			two.add("fake", agent.client(t), agent.card)
			res := one.connect().send("series q", "")
			task, _ := ids(t, res)
			// The stream is taken up before the first question for its second
			// event to hold it, and after for its first to.
			if kept == "snapshot" {
				agent.release("q")
				shows(t, one.connect(), task, "approval or a sign-in")
			}
			agent.hold(kept)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			found, err := two.agents.Find(ctx, res.Task.ID())
			if err != nil {
				t.Fatal(err)
			}
			if kept == "second" {
				eventually(t, "the stream taken up", agent.watching)
				agent.release("q")
			}
			receive(t, "an event kept", agent.gate("held"))
			second := two.connect()
			yes := func(call string) {
				t.Helper()
				var got a2amcp.Approval
				eventually(t, "the call "+call, func() bool {
					second.task("agent_read", task)
					select {
					case got = <-p.asked:
						return true
					default:
						return false
					}
				})
				if got.CallID != call {
					t.Fatalf("asked %+v, want %s", got, call)
				}
				p.says <- &a2amcp.Decision{Approve: true}
			}
			yes("1")
			yes("2")
			eventually(t, "both decisions", func() bool { return len(agent.taken()) == 2 })
			before := len(agent.requests())
			agent.release("old")
			eventually(t, "the event taken", func() bool { return len(agent.requests()) > before || len(p.asked) > 0 })
			select {
			case got := <-p.asked:
				// A later event is not told from a new one: the person is asked,
				// and the task is read before their yes is sent.
				if got.CallID != "1" {
					t.Fatalf("asked %+v", got)
				}
				before = len(agent.requests())
				p.says <- &a2amcp.Decision{Approve: true}
				eventually(t, "the task read", func() bool { return len(agent.requests()) > before })
			case <-time.After(100 * time.Millisecond):
				if kept == "second" {
					t.Error("not asked: the event was not taken for the newest")
				}
			}
			time.Sleep(100 * time.Millisecond)
			var sent []string
			for _, d := range agent.steeredData() {
				sent = append(sent, fmt.Sprintf("%v=%v", d["call_id"], d["approve"]))
			}
			if got := strings.Join(sent, " "); got != "1=true 2=true" {
				t.Errorf("sent %q, want one yes for each call", got)
			}
			if len(p.asked) != 0 {
				t.Errorf("asked again of %+v", <-p.asked)
			}
			// The follow has the task still, and its end.
			agent.release("go")
			want(t, outcome(t, found), "completed")
		})
	}
}

// A first event that is dropped may have been the newer, and the agent say no
// more: the task is then read, at once. The pauses of a follow are an hour
// here, in a process of its own.
func TestADroppedSnapshotIsReadAtOnce(t *testing.T) {
	if os.Getenv(a2amcp.LongPolls) == "" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestADroppedSnapshotIsReadAtOnce$", "-test.timeout=60s")
		cmd.Env = append(os.Environ(), a2amcp.LongPolls+"=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		return
	}
	agent, first, second, task, p := found(t, "steps q", "subscribing")
	// Something is heard while the stream is asked for.
	agent.release("q")
	shows(t, first, task, "step two")
	second.task("agent_read", task)
	// And the question comes before the stream is taken up: its first event has
	// it, and no event after.
	agent.release("q step")
	shows(t, first, task, "approval or a sign-in")
	agent.release("old")
	receive(t, "asked", p.asked)
}
