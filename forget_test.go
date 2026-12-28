package a2amcp_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"

	a2amcp "github.com/ChristopherDavenport/a2a-mcp"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/a2aproject/a2a-go/v2/a2a"
)

// addHeld adds the rig's agent once more, as "held", and counts what is freed of
// the two things a harness gives with one: the client, and what the function of
// its metadata holds.
func (r *rig) addHeld() (freed *atomic.Int32) {
	r.t.Helper()
	freed = &atomic.Int32{}
	client, kit := r.agent.client(r.t), &struct{ words []string }{[]string{"mine"}}
	runtime.AddCleanup(client, func(n *atomic.Int32) { n.Add(1) }, freed)
	runtime.AddCleanup(kit, func(n *atomic.Int32) { n.Add(1) }, freed)
	err := r.agents.Add("held", client, r.agent.card, a2amcp.WithMessageMetadata(func(context.Context, *a2a.Message) map[string]any {
		return map[string]any{"kit": kit.words[0]}
	}))
	if err != nil {
		r.t.Fatal(err)
	}
	return freed
}

// holdCancels has the agent keep a cancel until the gate "cancel" is open, and
// says when it has one.
func (s *served) holdCancels() (came <-chan struct{}) {
	working := *s.handler.Load()
	in := make(chan struct{}, 8)
	var holding http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), `"CancelTask"`) {
			in <- struct{}{}
			select {
			case <-s.gate("cancel"):
			case <-r.Context().Done():
			}
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		working.ServeHTTP(w, r)
	})
	s.handler.Store(&holding)
	return in
}

// What a harness gave with an agent is let go once the agent is forgotten and
// no call to it is under way, while the server still keeps the MCP task and
// gives its result.
func TestAForgottenAgentIsHeldByNothing(t *testing.T) {
	const removed = "removed from this server"
	reads := func(r *rig) (n int) {
		r.agent.mu.Lock()
		defer r.agent.mu.Unlock()
		for _, h := range r.agent.histories {
			if strings.HasPrefix(h, "get") {
				n++
			}
		}
		return n
	}
	for name, tc := range map[string]struct {
		// input is what is sent to the agent, "" for nothing.
		input string
		// before is done with the task before the agent is forgotten, and after
		// once it is.
		before, after func(*testing.T, *rig, agenttool.Result)
		want          string
	}{
		"never sent to": {},
		"its task ended": {
			input: "slow x",
			before: func(t *testing.T, r *rig, res agenttool.Result) {
				r.agent.release("x")
				end(t, res)
			},
			want: "  | done x",
		},
		"its task at work": {input: "slow x", want: removed},
		// The last read of a task that rests is under way.
		"its task ending": {
			input: "slow x",
			before: func(t *testing.T, r *rig, _ agenttool.Result) {
				r.agent.mu.Lock()
				r.agent.holdsReads = true
				r.agent.mu.Unlock()
				had := reads(r)
				r.agent.release("x")
				eventually(t, "the last read", func() bool { return reads(r) > had })
			},
			after: func(_ *testing.T, r *rig, _ agenttool.Result) { r.agent.release("read") },
			want:  removed,
		},
		"a cancel under way": {
			input: "slow x",
			before: func(t *testing.T, r *rig, res agenttool.Result) {
				came := r.agent.holdCancels()
				go func() { _ = res.Task.Cancel(context.Background()) }()
				receive(t, "the cancel", came)
			},
			after: func(_ *testing.T, r *rig, _ agenttool.Result) { r.agent.release("cancel") },
			want:  removed,
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, a2amcp.Options{}, serveOptions{})
			freed := r.addHeld()
			var res agenttool.Result
			if tc.input != "" {
				res = r.connect().call("agent_send", `{"agent":"held","input":"`+tc.input+`"}`)
				if res.Task == nil {
					t.Fatalf("no MCP task: %s", text(res))
				}
			}
			if tc.before != nil {
				tc.before(t, r, res)
			}
			runtime.GC()
			if n := freed.Load(); n != 0 {
				t.Fatalf("%d freed of an agent that is there", n)
			}
			r.agents.Forget("held")
			if tc.input != "" {
				end(t, res)
			}
			if tc.after != nil {
				tc.after(t, r, res)
			}
			eventually(t, "the client and the metadata's function are freed", func() bool { runtime.GC(); return freed.Load() == 2 })
			if tc.input != "" {
				// Another client reads it from the server.
				found := r.connect().found(res.Task.ID())
				want(t, outcome(t, found), `agent "held"`, tc.want)
				if about := agenttool.AboutOf(found); about != "held: "+tc.input {
					t.Errorf("the task says it is about %q", about)
				}
			}
		})
	}
}
