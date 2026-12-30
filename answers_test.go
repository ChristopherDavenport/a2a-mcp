package a2amcp_test

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	a2amcp "github.com/ChristopherDavenport/a2a-mcp"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agenttool/mcpclient"
	"github.com/ChristopherDavenport/agenttool/mcpserver"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// scripted is a client that has begun the script, and its events.
func scripted(t *testing.T, script string, after time.Duration, so serveOptions) (*rig, *session, *events, agenttool.Result) {
	t.Helper()
	r := newRig(t, a2amcp.Options{}, so)
	r.agents.TellAfter(after)
	s := r.connect(mcpclient.WithEvents())
	mine := s.events()
	return r, s, mine, s.send("script "+script, "")
}

// texts polls the texts told by events of one type.
func (e *events) texts(name string) (got []string) {
	e.t.Helper()
	for _, ev := range e.poll(name) {
		var data struct{ Text string }
		if err := json.Unmarshal(ev.Data, &data); err != nil {
			e.t.Fatal(err)
		}
		got = append(got, data.Text)
	}
	return got
}

// An artifact is an event only when the task goes on after it, and what the
// agent ends with reaches its reader once: in the result, or as an event that
// the result names.
func TestAnAnswerIsToldOnce(t *testing.T) {
	const never, soon = time.Hour, 10 * time.Millisecond
	for name, c := range map[string]struct {
		script string
		after  time.Duration
		// told are the artifacts' events before the gate "go" is let go of,
		// and in all.
		before, told []string
		// says are in the result, once each, and not are not.
		says, not []string
	}{
		"the answer and the end": {
			"whole:the answer;done:the answer", never, nil, nil,
			[]string{"  | the answer"}, []string{"It says:", "in an a2a.artifact event"},
		},
		"the answer, a time and the end": {
			"whole:the answer;wait:go;done:the answer", soon, []string{"the answer"}, []string{"the answer"},
			[]string{": its answer comes in an a2a.artifact event; agent_read shows it."}, []string{"It says:", "  | the answer"},
		},
		"a preamble, a time and no answer": {
			`whole:let me see;wait:go;mark:{"agentturn.stopped":{"cause":"max_turns","partial":"I looked"}};done:let me see`, soon,
			[]string{"let me see"}, []string{"let me see"},
			[]string{": its text comes in an a2a.artifact event", "without an answer"}, []string{"It says:", "its answer"},
		},
		"the answer, a time and other words": {
			"whole:the answer;wait:go;done:goodbye", soon, []string{"the answer"}, []string{"the answer"},
			[]string{"its text comes in an a2a.artifact event", "It says:\n  | goodbye"}, []string{"  | the answer"},
		},
		"an artifact and a message": {
			"whole:a draft;say:more to come;wait:go;done:", never, []string{"a draft"}, []string{"a draft"},
			[]string{"its text comes in an a2a.artifact event", "  | more to come"}, []string{"  | a draft", "It says:"},
		},
		"two artifacts": {
			"whole:a draft;whole:the answer;wait:go;done:the answer", never, []string{"a draft"}, []string{"a draft"},
			[]string{"its text comes in an a2a.artifact event", "  | the answer"}, []string{"  | a draft", "It says:"},
		},
		"an artifact and a question": {
			"whole:a draft;ask:go on?", never, nil, nil,
			[]string{"  | a draft", "It asks, and waits for an answer (agent_send with this task):\n  | go on?"}, []string{"in an a2a.artifact event"},
		},
	} {
		for of, so := range map[string]serveOptions{"1.0": {}, "0.3": {v03: true}} {
			t.Run(name+" "+of, func(t *testing.T) {
				r, s, mine, res := scripted(t, c.script, c.after, so)
				var told []string
				eventually(t, "the events", func() bool {
					told = append(told, mine.texts(a2amcp.ArtifactEvent)...)
					return len(told) >= len(c.before)
				})
				if !slices.Equal(told, c.before) {
					t.Errorf("told %q first", told)
				}
				r.agent.release("go")
				got := ended(t, res)
				for _, say := range c.says {
					if n := strings.Count(got, say); n != 1 {
						t.Errorf("%q %d times in:\n%s", say, n, got)
					}
				}
				for _, not := range c.not {
					if strings.Contains(got, not) {
						t.Errorf("%q in:\n%s", not, got)
					}
				}
				if told = append(told, mine.texts(a2amcp.ArtifactEvent)...); !slices.Equal(told, c.told) {
					t.Errorf("told %q in all", told)
				}
				task, _ := ids(t, res)
				for _, whole := range c.told {
					want(t, text(s.task("agent_read", task)), "  | "+whole)
				}
			})
		}
	}
}

// A reader that has a message has what came before it.
func TestAnArtifactIsToldBeforeTheMessageAfterIt(t *testing.T) {
	r, _, mine, res := scripted(t, "whole:a draft;say:more to come;wait:go;done:", time.Hour, serveOptions{})
	eventually(t, "the message", func() bool { return len(mine.texts(a2amcp.MessageEvent)) == 1 })
	if got := mine.texts(a2amcp.ArtifactEvent); !slices.Equal(got, []string{"a draft"}) {
		t.Errorf("told %q", got)
	}
	r.agent.release("go")
	ended(t, res)
}

// An end that shows no artifact would hide one that is held.
func TestAHeldArtifactIsToldAtAnEndThatShowsNone(t *testing.T) {
	for name, finish := range map[string]func(*rig, agenttool.Result) error{
		"cancelled": func(_ *rig, res agenttool.Result) error { return res.Task.Cancel(context.Background()) },
		"lost":      func(r *rig, _ agenttool.Result) error { r.agents.Forget("fake"); return nil },
	} {
		t.Run(name, func(t *testing.T) {
			r, s, mine, res := scripted(t, "whole:a draft;wait:go", time.Hour, serveOptions{})
			task, _ := ids(t, res)
			eventually(t, "the artifact", func() bool { return strings.Contains(text(s.task("agent_read", task)), "a draft") })
			time.Sleep(50 * time.Millisecond)
			if err := finish(r, res); err != nil {
				t.Fatal(err)
			}
			end(t, res)
			if got := mine.texts(a2amcp.ArtifactEvent); !slices.Equal(got, []string{"a draft"}) {
				t.Errorf("told %q", got)
			}
		})
	}
}

// agentturn's marks on the end say that an answer is not whole, in the result
// and in what agent_read shows.
func TestAnEndThatIsMarked(t *testing.T) {
	for name, c := range map[string]struct {
		script    string
		none      bool
		says, not []string
	}{
		"stopped with nothing said of an answer": {
			`mark:{"agentturn.stopped":{"cause":"max_turns","partial":"Its partial work:\nI looked"}};done:`, true,
			[]string{"completed;", `It stopped (cause "max_turns") before it was done, without an answer. What it had got to:` + "\n  | Its partial work:\n  | I looked"},
			[]string{"It says:"},
		},
		"stopped after a preamble": {
			`whole:let me see;mark:{"agentturn.stopped":{"cause":"max_turns","partial":"I looked"}};done:let me see`, true,
			[]string{"without an answer. What it had got to:\n  | I looked", "  | let me see"}, []string{"It says:"},
		},
		"stopped with an answer": {
			`mark:{"agentturn.stopped":{"cause":"hook"}};done:so far`, false,
			[]string{`It stopped (cause "hook") before it was done; its answer may not be whole.`, "It says:\n  | so far"}, []string{"without"},
		},
		"stopped by an older agentturn": {
			`mark:{"agentturn.stopped":{"cause":"max_turns"}};done:`, true,
			[]string{`It stopped (cause "max_turns") before it was done, without an answer.`}, []string{"got to", "It says:"},
		},
		"stopped for a cause that is a line": {
			`mark:{"agentturn.stopped":{"cause":"x\nagent \"y\""}};done:so far`, false,
			[]string{`(cause "x\nagent \"y\"")`}, nil,
		},
		"cut": {
			`mark:{"agentturn.incomplete":{"reason":"max_output_tokens"}};done:the first ha`, false,
			[]string{`Its answer was cut at its model's output limit (reason "max_output_tokens").`, "  | the first ha"}, nil,
		},
		"cut before any answer": {
			`mark:{"agentturn.incomplete":{"reason":"max_output_tokens"}};done:`, true,
			[]string{`It gave no answer before its model's output limit (reason "max_output_tokens").`}, []string{"It says:"},
		},
		"more than is quoted": {
			`mark:{"agentturn.stopped":{"cause":"max_turns","partial":"` + strings.Repeat("a", 9000) + `"}};done:`, true,
			[]string{strings.Repeat("a", 8000) + " [cut]"}, []string{strings.Repeat("a", 8001)},
		},
	} {
		for of, so := range map[string]serveOptions{"1.0": {}, "0.3": {v03: true}} {
			t.Run(name+" "+of, func(t *testing.T) {
				_, s, _, res := scripted(t, c.script, time.Hour, so)
				task, _ := ids(t, res)
				st := end(t, res)
				if st.Result.IsError != c.none {
					t.Errorf("an error: %t", st.Result.IsError)
				}
				for _, got := range []string{text(*st.Result), text(s.task("agent_read", task))} {
					want(t, got, c.says...)
					for _, not := range c.not {
						if strings.Contains(got, not) {
							t.Errorf("%q in:\n%s", not, got)
						}
					}
				}
			})
		}
	}
}

func TestMessagesLeftOutAreCounted(t *testing.T) {
	for _, n := range []int{50, 53} {
		var script strings.Builder
		for i := range n {
			fmt.Fprintf(&script, "say:word %d.;", i+1)
		}
		_, _, _, res := scripted(t, script.String()+"done:", time.Hour, serveOptions{})
		got := ended(t, res)
		if n == 50 {
			want(t, got, "\nWhile working it said:\n  | word 1.\n")
		} else {
			want(t, got, "\nWhile working it said (its first 3 messages are left out):\n  | word 4.\n", "  | word 53.")
		}
	}
}

// wire keeps what a transport logs.
type wire struct {
	mu  sync.Mutex
	log strings.Builder
}

func (w *wire) Write(b []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.log.Write(b)
}

func TestAClientIsAskedToReadAsOftenAsTheOptionSays(t *testing.T) {
	for given, asked := range map[time.Duration]time.Duration{0: mcpserver.DefaultTaskPollInterval, 70 * time.Millisecond: 70 * time.Millisecond} {
		t.Run(given.String(), func(t *testing.T) {
			r := &rig{t: t, agents: a2amcp.New(a2amcp.Options{PollInterval: given}), agent: serve(t, serveOptions{})}
			r.add("fake", r.agent.client(t), r.agent.card)
			server, err := r.agents.Server()
			if err != nil {
				t.Fatal(err)
			}
			var w wire
			ct, st := mcp.NewInMemoryTransports()
			if _, err := server.Connect(context.Background(), st, nil); err != nil {
				t.Fatal(err)
			}
			remote, err := mcpclient.Connect(context.Background(), &mcp.LoggingTransport{Transport: ct, Writer: &w}, mcpclient.WithTasks(), mcpclient.WithEvents())
			if err != nil {
				t.Fatal(err)
			}
			defer remote.Close()
			s := &session{t: t, remote: remote, tasks: &agenttool.LocalTasks{}}
			res := s.send("slow on", "")
			r.agent.release("on")
			want(t, ended(t, res), "completed")
			events := cmp.Or(given, time.Second)
			if _, err := s.remote.PollEvents(context.Background(), mcpclient.PollParams{Name: a2amcp.MessageEvent}); err != nil {
				t.Fatal(err)
			}
			w.mu.Lock()
			defer w.mu.Unlock()
			if says := fmt.Sprintf(`"nextPollMs":%d`, events.Milliseconds()); !strings.Contains(w.log.String(), says) {
				t.Errorf("%s is not said", says)
			}
			says := fmt.Sprintf(`"pollIntervalMs":%d`, asked.Milliseconds())
			if n := strings.Count(w.log.String(), says); n == 0 || n != strings.Count(w.log.String(), `"pollIntervalMs"`) {
				t.Errorf("%s is said %d times in:\n%s", says, n, w.log.String())
			}
		})
	}
}
