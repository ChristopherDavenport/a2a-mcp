package a2amcp_test

// What a trial with a real model found: calls of one response that did not
// wait for each other, reads cut off that were not run again, and a model
// waiting for an answer that was on its way.

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"

	a2amcp "github.com/ChristopherDavenport/a2a-mcp"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agenttool/mcpclient"
)

func (s *session) tool(name string) agenttool.Tool {
	s.t.Helper()
	for _, tool := range s.remote.Tools() {
		if tool.Name() == name {
			return tool
		}
	}
	s.t.Fatalf("no tool %q", name)
	return nil
}

// A model makes an agent and sends it work in one response, whose calls run
// side by side but for what the tools say: the send waits for the agent, and a
// close takes its place too.
func TestCallsOfABatchWaitForAnAgentToBeMadeAndClosed(t *testing.T) {
	t.Parallel()
	_, s := making(t, newMaker(t), a2amcp.Options{})
	var jobs []agenttool.Job
	for i, call := range [][2]string{
		{"agents", `{}`},
		{"agent_create", `{"name":"scout","description":"looks things up"}`},
		{"agent_send", `{"agent":"scout","input":"echo x"}`},
		{"agent_close", `{"name":"scout","drop_work":true}`},
	} {
		jobs = append(jobs, agenttool.Job{Tool: s.tool(call[0]), Call: agenttool.Call{ID: string(rune('a' + i)), Args: []byte(call[1])}})
	}
	if got, want := (agenttool.Executor{}).Preceding(jobs), [][]int{nil, {0}, {1}, {2}}; !reflect.DeepEqual(got, want) {
		t.Errorf("each call runs after %v, want %v", got, want)
	}
	for ev := range (agenttool.Executor{}).Execute(s.ctx(), jobs) {
		if ev.Final && (ev.Err != nil || ev.Result.IsError) {
			t.Errorf("call %d: %v %s", ev.Index, ev.Err, text(ev.Result))
		}
	}
}

// The tools that only read are run again after a call was cut off.
func TestTheToolsThatOnlyReadAreSafeToRunAgain(t *testing.T) {
	t.Parallel()
	r, _ := making(t, newMaker(t), a2amcp.Options{})
	s := r.connect(mcpclient.WithClaims())
	for name, tc := range map[string]struct {
		args string
		want agenttool.Replay
	}{
		"agents":       {`{}`, agenttool.ReplaySafe},
		"agent_read":   {`{"agent":"fake","task":"t","wait":true}`, agenttool.ReplaySafe},
		"agent_send":   {`{"agent":"fake","input":"x"}`, agenttool.ReplayUnknown},
		"agent_cancel": {`{"agent":"fake","task":"t"}`, agenttool.ReplayUnknown},
		"agent_create": {`{"name":"a","description":"d"}`, agenttool.ReplayUnknown},
		"agent_close":  {`{"name":"a"}`, agenttool.ReplayUnknown},
	} {
		if got := agenttool.ReplayOf(s.ctx(), s.tool(name), []byte(tc.args)); got != tc.want {
			t.Errorf("%s: %v, want %v", name, got, tc.want)
		}
	}
}

// A call that is handed back says so in a line of its own. A client may read
// that line, whole, to draw a call that runs on (dax does): rewording it, or
// putting anything else on it, breaks such a client. What a model is told beside
// it goes on other lines: that it is not to wait for the answer.
func TestAnAnswerThatFollowsIsNotToBeWaitedFor(t *testing.T) {
	t.Parallel()
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect()
	res := s.send("slow one", "")
	lines := strings.Split(text(res), "\n")
	for _, line := range []string{"The answer follows when the task ends or waits.", "It comes by itself: do not wait for it with agent_read."} {
		if !slices.Contains(lines, line) {
			t.Errorf("no line %q in %q", line, lines)
		}
	}
	schema, err := json.Marshal(s.tool("agent_read").Parameters())
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(schema), "Not for an answer that follows by itself.") {
		t.Errorf("agent_read's arguments: %s", schema)
	}
	r.agent.release("one")
	ended(t, res)
}
