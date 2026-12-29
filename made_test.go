package a2amcp_test

// The agents a caller makes, with a maker that serves a fake for each.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	a2amcp "github.com/ChristopherDavenport/a2a-mcp"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agenttool/mcpclient"
	"github.com/a2aproject/a2a-go/v2/a2a"
)

// maker makes fakes, and keeps what it was asked and told.
type maker struct {
	t    *testing.T
	args a2amcp.Arguments
	// edit changes what is made, before it is given.
	edit func(e a2amcp.Entry, m *a2amcp.Made)
	// gate, when it is set, is waited for by each Make, which says so in began.
	gate, began chan struct{}

	mu    sync.Mutex
	err   error
	asked []a2amcp.Entry
	again []bool
	there map[string]*served
	ended []string
	kept  []a2amcp.Entry
}

func newMaker(t *testing.T) *maker {
	return &maker{t: t, there: map[string]*served{}, began: make(chan struct{}, 8)}
}

func (m *maker) Arguments() a2amcp.Arguments { return m.args }

func (m *maker) Make(ctx context.Context, e a2amcp.Entry, again bool) (*a2amcp.Made, error) {
	m.mu.Lock()
	m.asked, m.again = append(m.asked, e), append(m.again, again)
	err, gate := m.err, m.gate
	m.mu.Unlock()
	if gate != nil {
		m.began <- struct{}{}
		<-gate
	}
	if err != nil {
		return nil, err
	}
	name := e.Spec.Name
	s := serve(m.t, serveOptions{extension: true})
	m.mu.Lock()
	m.there[name] = s
	m.mu.Unlock()
	made := &a2amcp.Made{Client: s.client(m.t), Card: s.card, End: func(context.Context) (string, error) {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.ended = append(m.ended, name)
		return "", nil
	}}
	if m.edit != nil {
		m.edit(e, made)
	}
	return made, nil
}

func (m *maker) keep(_ context.Context, e a2amcp.Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.kept = append(m.kept, e)
	return nil
}

// fails has every Make from now on return err.
func (m *maker) fails(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.err = err
}

func (m *maker) fake(name string) *served {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.there[name]
}

func (m *maker) ends() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.ended)
}

func (m *maker) makes() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.asked)
}

// making is a set with the maker and the agent "fake" added, and its client.
func making(t *testing.T, m *maker, o a2amcp.Options) (*rig, *session) {
	t.Helper()
	o.Maker = m
	if o.Keep == nil {
		o.Keep = m.keep
	}
	r := newRig(t, o, serveOptions{})
	return r, r.connect()
}

func (s *session) create(name, extra string) agenttool.Result {
	s.t.Helper()
	if extra != "" {
		extra = "," + extra
	}
	return s.call("agent_create", fmt.Sprintf(`{"name":%q,"description":"looks things up"%s}`, name, extra))
}

func (s *session) made(name string) {
	s.t.Helper()
	if res := s.create(name, ""); res.IsError {
		s.t.Fatalf("not made: %s", text(res))
	}
}

func (s *session) to(agent, input, extra string) agenttool.Result {
	s.t.Helper()
	if extra != "" {
		extra = "," + extra
	}
	return s.call("agent_send", fmt.Sprintf(`{"agent":%q,"input":%q%s}`, agent, input, extra))
}

func (s *session) closes(name string, drop bool) agenttool.Result {
	s.t.Helper()
	return s.call("agent_close", fmt.Sprintf(`{"name":%q,"drop_work":%t}`, name, drop))
}

// refuses is that a call was refused, in these words.
func refuses(t *testing.T, res agenttool.Result, says ...string) {
	t.Helper()
	if !res.IsError {
		t.Errorf("not refused: %s", text(res))
	}
	want(t, text(res), says...)
}

func TestWhatAgentCreateTakes(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		args     a2amcp.Arguments
		has      []string
		required []string
	}{
		"nothing more": {has: []string{"description", "name"}, required: []string{"name", "description"}},
		"one kind":     {args: a2amcp.Arguments{Kinds: map[string]string{"coder": "writes"}}, has: []string{"description", "name"}, required: []string{"name", "description"}},
		"all of them": {
			args: a2amcp.Arguments{Instructions: true, Workdir: true, Kinds: map[string]string{"coder": "writes", "reader": "reads"},
				Extra: map[string]json.RawMessage{"model": json.RawMessage(`{"type":"string","description":"The model."}`)}, Describe: map[string]string{"workdir": "Where it is."}},
			has: []string{"description", "instructions", "kind", "model", "name", "workdir"}, required: []string{"name", "description", "kind"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			m := newMaker(t)
			m.args = tc.args
			_, s := making(t, m, a2amcp.Options{})
			var tools []string
			for _, tool := range s.remote.Tools() {
				tools = append(tools, tool.Name())
				if tool.Name() != "agent_create" {
					continue
				}
				var schema struct {
					Properties map[string]struct{ Description string }
					Required   []string
				}
				if err := json.Unmarshal(tool.Parameters(), &schema); err != nil {
					t.Fatal(err)
				}
				var has []string
				for k, p := range schema.Properties {
					if has = append(has, k); p.Description == "" {
						t.Errorf("nothing is said of %s", k)
					}
				}
				slices.Sort(has)
				if !slices.Equal(has, tc.has) || !slices.Equal(schema.Required, tc.required) {
					t.Errorf("takes %v, requires %v", has, schema.Required)
				}
				if tc.args.Describe != nil && schema.Properties["workdir"].Description != "Where it is." {
					t.Errorf("workdir: %q", schema.Properties["workdir"].Description)
				}
			}
			slices.Sort(tools)
			if got := strings.Join(tools, " "); got != "agent_cancel agent_close agent_create agent_read agent_send agents" {
				t.Errorf("tools %s", got)
			}
		})
	}
}

func TestAnArgumentOfTheHarnesssIsNotOneOfTheTools(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"name", "description", "instructions", "workdir", "kind"} {
		m := newMaker(t)
		m.args = a2amcp.Arguments{Extra: map[string]json.RawMessage{name: json.RawMessage(`{"type":"string"}`)}}
		if _, err := a2amcp.New(a2amcp.Options{Maker: m}).Server(); err == nil || !strings.Contains(err.Error(), strconv.Quote(name)+" of Arguments.Extra") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestAnAgentIsMadeUsedAndClosed(t *testing.T) {
	t.Parallel()
	m := newMaker(t)
	m.args = a2amcp.Arguments{Instructions: true, Workdir: true, Kinds: map[string]string{"coder": "writes"}, Extra: map[string]json.RawMessage{"model": json.RawMessage(`{"type":"string"}`)}}
	m.edit = func(_ a2amcp.Entry, made *a2amcp.Made) { made.Says = "It runs on small." }
	_, s := making(t, m, a2amcp.Options{})
	want(t, text(s.create("scout", `"instructions":"be brief","workdir":"/src","model":"small"`)), "Made the agent scout.", "It has run nothing", "It runs on small.")
	if n := len(m.fake("scout").messages()); n != 0 {
		t.Errorf("%d messages of nobody's", n)
	}
	got := m.asked[0]
	if sp := got.Spec; sp.Name != "scout" || sp.Description != "looks things up" || sp.Instructions != "be brief" || sp.Workdir != "/src" || sp.Kind != "coder" || string(sp.Extra["model"]) != `"small"` || m.again[0] {
		t.Errorf("asked for %+v", got)
	}
	want(t, text(s.call("agents", `{}`)), `agent "fake"`, `agent "scout", for "looks things up": you made it; idle; no context yet`, "  | A fake agent.")

	// A message to its working task steers it.
	res := s.to("scout", "steer", "")
	task, at := ids(t, res)
	eventually(t, "it takes messages", m.fake("scout").takes)
	want(t, text(s.call("agents", `{}`)), "you made it; working; contexts "+fmt.Sprintf("%q (working)", at))
	// It ends once it is steered, so this is answered with its end or before it.
	if took := s.to("scout", "left", fmt.Sprintf(`"task":%q`, task)); took.IsError || took.Task != nil {
		t.Errorf("the message to its work: %s", text(took))
	}
	want(t, ended(t, res), "completed", "  | steered: left")
	if got := m.fake("scout").steered[0].Metadata["agentturn.steer"]; got != true {
		t.Errorf("the message to its work is marked %v", got)
	}

	want(t, text(s.closes("scout", false)), "Closed the agent scout.")
	if got := m.ends(); !slices.Equal(got, []string{"scout"}) {
		t.Errorf("ended %v", got)
	}
	refuses(t, s.to("scout", "echo x", ""), `there is no agent "scout"; the agents are ["fake"]`)
	if len(m.kept) != 2 || m.kept[0].Closed || m.kept[0].Spec.Instructions != "be brief" || !m.kept[1].Closed || m.kept[1].Spec.Name != "scout" || m.kept[1].Spec.Instructions != "" {
		t.Errorf("kept %+v", m.kept)
	}
}

// A name used again is another agent: what a caller had with the old one is
// nobody's, whatever its form.
func TestANameUsedAgainIsAnotherAgent(t *testing.T) {
	t.Parallel()
	m := newMaker(t)
	_, s := making(t, m, a2amcp.Options{})
	s.made("scout")
	first := s.to("scout", "slow x", "")
	task, at := ids(t, first)
	m.fake("scout").release("x")
	end(t, first)
	want(t, ended(t, s.to("scout", "echo more", fmt.Sprintf(`"context":%q,"refers_to":[%q]`, at, task))), `context "`+at+`"`)
	s.closes("scout", false)
	s.made("scout")
	if e := m.asked[1]; e.Generation != 1 || e.Spec.Name != "scout" {
		t.Errorf("asked for %+v", e)
	}
	const none = "no such context or task of yours with the agent scout"
	refuses(t, s.to("scout", "echo x", fmt.Sprintf(`"context":%q`, at)), none)
	refuses(t, s.to("scout", "echo x", fmt.Sprintf(`"refers_to":[%q]`, task)), none)
	refuses(t, s.to("scout", "echo x", fmt.Sprintf(`"task":%q`, task)), none)
	for _, tool := range []string{"agent_read", "agent_cancel"} {
		refuses(t, s.call(tool, fmt.Sprintf(`{"agent":"scout","task":%q}`, task)), none)
	}
	if n := len(m.fake("scout").messages()); n != 0 {
		t.Errorf("the new one was sent %d messages", n)
	}
	// An id of the old one's, in a form the server never served: it is looked for,
	// and the new agent is not asked.
	if _, err := s.find("scout/" + task + "/other"); !errors.Is(err, agenttool.ErrTaskLost) {
		t.Errorf("the old one's MCP task: %v", err)
	}
}

func TestAnAgentThatIsNotMade(t *testing.T) {
	t.Parallel()
	m := newMaker(t)
	m.args.Workdir = true
	r, s := making(t, m, a2amcp.Options{MaxMade: 2})
	s.made("there")
	for name, tc := range map[string]struct{ args, says string }{
		"no name":            {`{"description":"d"}`, `missing properties: ["name"]`},
		"a name in capitals": {`{"name":"Scout","description":"d"}`, "want lowercase"},
		"a long name":        {`{"name":"a23456789012345678901234567890123","description":"d"}`, "at most 32"},
		"no description":     {`{"name":"x","description":" "}`, "description is empty"},
		"a long description": {`{"name":"x","description":"` + strings.Repeat("d", 201) + `"}`, "one line of at most 200 bytes"},
		"two lines":          {`{"name":"x","description":"a\nb"}`, "one line"},
		"one that exists":    {`{"name":"there","description":"d"}`, "an agent named there exists"},
		"one that was added": {`{"name":"fake","description":"d"}`, "is an agent that was configured"},
		"a wrong argument":   {`{"name":"x","description":"d","model":"m"}`, `there is no argument "model"; the arguments are description, name, workdir`},
		"another case":       {`{"name":"x","description":"d","Name":"y"}`, `there is no argument "Name"`},
		"a number":           {`{"name":"x","description":"d","workdir":1}`, `want "string"`},
		"an empty name":      {`{"name":"","description":"d"}`, `name "": want lowercase`},
	} {
		t.Run(name, func(t *testing.T) {
			before := m.makes()
			refuses(t, s.call("agent_create", tc.args), tc.says)
			if m.makes() != before {
				t.Error("the maker was asked")
			}
		})
	}
	s.made("two")
	refuses(t, s.create("three", ""), "there are 2 agents made here, the most there may be")
	s.closes("two", false)
	m.fails(errors.New("no room on this machine"))
	refuses(t, s.create("three", ""), "the agent three was not made: no room on this machine")
	m.fails(nil)
	s.made("three")
	if err := r.agents.Add("three", r.agent.client(t), r.agent.card); err == nil {
		t.Error("an agent was added under a made one's name")
	}
}

// What the maker made and the caller cannot have is ended.
func TestAnAgentNobodyHasIsEnded(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		o    func(*maker) a2amcp.Options
		edit func(a2amcp.Entry, *a2amcp.Made)
		says string
	}{
		"not kept": {o: func(*maker) a2amcp.Options {
			return a2amcp.Options{Keep: func(context.Context, a2amcp.Entry) error { return errors.New("the disk is full") }}
		}, says: "it could not be kept: the disk is full"},
		"out of reach": {edit: func(_ a2amcp.Entry, made *a2amcp.Made) { made.Card = nil }, says: "made no agent that can be reached"},
	} {
		t.Run(name, func(t *testing.T) {
			m := newMaker(t)
			m.edit = tc.edit
			var o a2amcp.Options
			if tc.o != nil {
				o = tc.o(m)
			}
			_, s := making(t, m, o)
			refuses(t, s.create("scout", ""), "the agent scout was not made", tc.says)
			if got := m.ends(); !slices.Equal(got, []string{"scout"}) {
				t.Errorf("ended %v", got)
			}
			refuses(t, s.to("scout", "echo x", ""), "there is no agent")
		})
	}
	t.Run("the call given up", func(t *testing.T) {
		m := newMaker(t)
		m.gate = make(chan struct{})
		_, s := making(t, m, a2amcp.Options{})
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			for _, tool := range s.remote.Tools() {
				if tool.Name() == "agent_create" {
					_, _ = tool.Execute(ctx, agenttool.Call{ID: "1", Args: []byte(`{"name":"scout","description":"d"}`)})
				}
			}
		}()
		receive(t, "the making", m.began)
		cancel()
		receive(t, "the end of the call", done)
		// The server learns of the cancel by a notification of its own.
		time.Sleep(100 * time.Millisecond)
		close(m.gate)
		eventually(t, "the agent is ended", func() bool { return slices.Equal(m.ends(), []string{"scout"}) })
		m.mu.Lock()
		m.gate = nil
		m.mu.Unlock()
		eventually(t, "the name is free", func() bool { return !s.create("scout", "").IsError })
	})
}

// Until the agent of a failed create has ended, a message to it waits and has no
// other made, and the set is not closed.
func TestAFailedCreateBesideOthers(t *testing.T) {
	t.Parallel()
	m := newMaker(t)
	ending, go_ := make(chan struct{}, 8), make(chan struct{})
	release := sync.OnceFunc(func() { close(go_) })
	m.edit = func(_ a2amcp.Entry, made *a2amcp.Made) {
		end := made.End
		made.End = func(ctx context.Context) (string, error) { ending <- struct{}{}; <-go_; return end(ctx) }
	}
	r, s := making(t, m, a2amcp.Options{Keep: func(context.Context, a2amcp.Entry) error { return errors.New("full") }})
	t.Cleanup(release)
	made, sent, closed := make(chan agenttool.Result, 1), make(chan agenttool.Result, 1), make(chan error, 1)
	go func() { made <- s.create("scout", "") }()
	receive(t, "the end", ending)
	go func() { sent <- s.to("scout", "echo x", "") }()
	select {
	case res := <-sent:
		t.Fatalf("answered before the agent had ended: %s", text(res))
	case <-time.After(50 * time.Millisecond):
	}
	go func() { closed <- r.agents.Close(context.Background()) }()
	select {
	case <-closed:
		t.Fatal("closed before the agent had ended")
	case <-time.After(50 * time.Millisecond):
	}
	release()
	refuses(t, receive(t, "the create", made), "the agent scout was not made: it could not be kept: full")
	refuses(t, receive(t, "the message", sent), "this server is ending")
	if err := receive(t, "the close", closed); err != nil || m.makes() != 1 || len(m.ends()) != 1 {
		t.Errorf("closed: %v; made %d, ended %v", err, m.makes(), m.ends())
	}
}

// Whatever creates, messages and closes meet, each agent made is ended, once, and
// no place in a limit is lost.
func TestEveryAgentMadeIsEnded(t *testing.T) {
	t.Parallel()
	m := newMaker(t)
	var mu sync.Mutex
	made, ended := 0, 0
	m.edit = func(_ a2amcp.Entry, one *a2amcp.Made) {
		mu.Lock()
		defer mu.Unlock()
		made++
		one.End = func(context.Context) (string, error) {
			// For what comes between.
			time.Sleep(time.Duration(rand.IntN(3)) * time.Millisecond)
			mu.Lock()
			defer mu.Unlock()
			ended++
			return "", nil
		}
	}
	limit := a2amcp.NewLimit(4, "")
	r, s := making(t, m, a2amcp.Options{Limits: []*a2amcp.Limit{limit}, CloseWait: 200 * time.Millisecond, Keep: func(context.Context, a2amcp.Entry) error {
		if rand.IntN(4) == 0 {
			return errors.New("full")
		}
		return nil
	}})
	var calls sync.WaitGroup
	for range 8 {
		calls.Go(func() {
			for range 40 {
				switch name := []string{"a", "b", "c"}[rand.IntN(3)]; rand.IntN(4) {
				case 0, 1:
					s.create(name, "")
				case 2:
					s.to(name, "echo x", "")
				case 3:
					s.closes(name, rand.IntN(2) == 0)
				}
			}
		})
	}
	calls.Wait()
	if err := r.agents.Close(context.Background()); err != nil {
		t.Error(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if made == 0 || made != ended {
		t.Errorf("made %d, ended %d", made, ended)
	}
	other := newRig(t, a2amcp.Options{Limits: []*a2amcp.Limit{limit}}, serveOptions{})
	defer other.agent.release("x")
	for c, i := other.connect(), 0; i < 5; i++ {
		if res := c.send("slow x", ""); res.IsError != (i == 4) {
			t.Errorf("message %d: %s", i+1, text(res))
		}
	}
}

func TestAMessageToAnAgentBeingMadeWaits(t *testing.T) {
	t.Parallel()
	m := newMaker(t)
	m.gate = make(chan struct{})
	_, s := making(t, m, a2amcp.Options{})
	made, sent := make(chan agenttool.Result, 1), make(chan agenttool.Result, 1)
	go func() { made <- s.create("scout", "") }()
	receive(t, "the making", m.began)
	go func() { sent <- s.to("scout", "echo hi", "") }()
	want(t, text(s.call("agents", `{}`)), "you made it; being made")
	refuses(t, s.create("scout", ""), "an agent named scout exists")
	select {
	case res := <-sent:
		t.Fatalf("answered before there was an agent: %s", text(res))
	case <-time.After(50 * time.Millisecond):
	}
	close(m.gate)
	want(t, text(receive(t, "the create", made)), "Made the agent scout")
	want(t, ended(t, receive(t, "the message", sent)), "  | hi")
}

func TestClosing(t *testing.T) {
	t.Parallel()
	busy := func(_ a2amcp.Entry, made *a2amcp.Made) { made.Busy = func() bool { return true } }
	for name, tc := range map[string]struct {
		agent string
		// work is sent first, "" for none, and deaf has the agent never take the
		// cancel of it.
		work string
		deaf bool
		edit func(a2amcp.Entry, *a2amcp.Made)
		drop bool
		// says is the close's result, and stays that the agent is there after.
		says      []string
		stays     bool
		outcome   []string
		cancelled bool
	}{
		"idle":                    {says: []string{"Closed the agent scout."}},
		"idle, with drop_work":    {drop: true, says: []string{"Closed the agent scout."}},
		"working":                 {work: "slow x", says: []string{"is still working", "agent_cancel", "drop_work"}, stays: true},
		"working, with drop_work": {work: "slow x", drop: true, says: []string{"Closed the agent scout. Its work was cancelled"}, cancelled: true},
		"a cancel not taken":      {work: "slow x", deaf: true, drop: true, says: []string{"Closed the agent scout."}, outcome: []string{"lost", "The agent was closed, and the task ended with it."}},
		"working by its own word": {edit: busy, says: []string{"is still working"}, stays: true},
		"its own word, dropped":   {edit: busy, drop: true, says: []string{"Closed the agent scout. Its work was cancelled"}},
		"with a word of the end": {edit: func(_ a2amcp.Entry, made *a2amcp.Made) {
			made.End = func(context.Context) (string, error) { return "Its files are in /tmp/x.", nil }
		}, says: []string{"Closed the agent scout.\nIts files are in /tmp/x."}},
		"an end refused": {edit: func(_ a2amcp.Entry, made *a2amcp.Made) {
			made.End = func(context.Context) (string, error) { return "", errors.New("it holds a workspace") }
		}, says: []string{"the agent scout stays: it holds a workspace. Call agent_close again"}, stays: true},
		"one that was added": {agent: "fake", says: []string{"was configured: only one you made can be closed"}, stays: true},
		"nobody":             {agent: "who", says: []string{`there is no agent "who"`}, stays: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			m := newMaker(t)
			m.edit = tc.edit
			_, s := making(t, m, a2amcp.Options{CloseWait: 300 * time.Millisecond})
			s.made("scout")
			var res agenttool.Result
			if tc.work != "" {
				res = s.to("scout", tc.work, "")
			}
			if tc.deaf {
				m.fake("scout").holdCancels()
				t.Cleanup(func() { m.fake("scout").release("cancel") })
			}
			agent := "scout"
			if tc.agent != "" {
				agent = tc.agent
			}
			got := s.closes(agent, tc.drop)
			want(t, text(got), tc.says...)
			if got.IsError != tc.stays {
				t.Errorf("an error: %v", got.IsError)
			}
			if after := s.to("scout", "echo still", ""); after.IsError == tc.stays {
				t.Errorf("a message after: %s", text(after))
			}
			if tc.outcome != nil {
				want(t, ended(t, res), tc.outcome...)
			}
			if tc.cancelled {
				if st := end(t, res); st.Status != agenttool.TaskCancelled {
					t.Errorf("its task ended %s", st.Status)
				}
			}
		})
	}
}

func TestAnAgentBeingClosedTakesNothing(t *testing.T) {
	t.Parallel()
	m := newMaker(t)
	ending, go_ := make(chan struct{}, 1), make(chan struct{})
	m.edit = func(_ a2amcp.Entry, made *a2amcp.Made) {
		made.End = func(context.Context) (string, error) { ending <- struct{}{}; <-go_; return "", nil }
	}
	_, s := making(t, m, a2amcp.Options{})
	s.made("scout")
	closed := make(chan agenttool.Result, 1)
	go func() { closed <- s.closes("scout", false) }()
	receive(t, "the end", ending)
	refuses(t, s.to("scout", "echo x", ""), "the agent scout is being closed; it takes no message")
	refuses(t, s.closes("scout", false), "is being closed already")
	refuses(t, s.create("scout", ""), "is being closed; make one of that name once it is")
	want(t, text(s.call("agents", `{}`)), "being closed")
	close(go_)
	want(t, text(receive(t, "the close", closed)), "Closed the agent scout.")
}

// A message that is taken and a close that finds the agent idle are never both:
// whichever comes second is refused.
func TestASendAndACloseAtOnce(t *testing.T) {
	t.Parallel()
	m := newMaker(t)
	_, s := making(t, m, a2amcp.Options{})
	for i := range 60 {
		name := fmt.Sprintf("a%d", i)
		s.made(name)
		sent := make(chan agenttool.Result, 1)
		go func() { sent <- s.to(name, "slow x", "") }()
		if i%3 == 0 {
			time.Sleep(time.Duration(rand.IntN(1000)) * time.Microsecond)
		}
		closed := s.closes(name, false)
		if res := receive(t, "the send", sent); res.IsError == closed.IsError {
			t.Fatalf("round %d: %s\nand %s", i, text(res), text(closed))
		}
		// One whose close came second is still there, and there is a most.
		s.closes(name, true)
	}
}

// One that cannot be made again is made anew by its name, and its caller goes on
// with its contexts. While that fails too, what there was stays.
func TestAnotherInThePlaceOfOneThatIsNotMadeAgain(t *testing.T) {
	t.Parallel()
	m := newMaker(t)
	r, s := making(t, m, a2amcp.Options{MaxMade: 1})
	if err := r.agents.Restore([]a2amcp.Entry{{Spec: a2amcp.Spec{Name: "scout", Description: "of before"}, Generation: 2, Contexts: []string{"one"}}}); err != nil {
		t.Fatal(err)
	}
	refuses(t, s.create("scout", ""), "an agent named scout exists")
	m.fails(errors.New("its tools are gone"))
	refuses(t, s.to("scout", "echo hi", ""), "could not be made again: its tools are gone")
	refuses(t, s.create("scout", ""), "was not made: its tools are gone")
	want(t, text(s.call("agents", `{}`)), `for "of before"`, "it could not be made again", `contexts "one"`)
	m.fails(nil)
	s.made("scout")
	for i, e := range m.asked {
		if !slices.Equal(e.Contexts, []string{"one"}) {
			t.Errorf("the maker is asked, time %d, with the contexts %q", i, e.Contexts)
		}
	}
	list := text(s.call("agents", `{}`))
	want(t, list, `for "looks things up": you made it; idle; contexts "one"`)
	want(t, ended(t, s.to("scout", "echo hi", `"context":"one"`)), "  | hi")
	if last := m.kept[len(m.kept)-1]; last.Generation != 2 || last.Closed || last.Spec.Description != "looks things up" {
		t.Errorf("kept %+v", last)
	}
	refuses(t, s.create("scout", ""), "an agent named scout exists")
}

// An agent the harness gives the caller is made and sent to as the caller's own is, and
// is not said to be one it made: it takes no place, no name twice, and is not closed by
// the caller.
func TestAnAgentTheCallerWasGiven(t *testing.T) {
	t.Parallel()
	m := newMaker(t)
	r, s := making(t, m, a2amcp.Options{MaxMade: 1})
	if err := r.agents.Restore([]a2amcp.Entry{{Spec: a2amcp.Spec{Name: "lent", Description: "of another"}, Given: true}}); err != nil {
		t.Fatal(err)
	}
	want(t, text(s.call("agents", `{}`)), `agent "lent", for "of another": you were given it; not started`)
	want(t, ended(t, s.to("lent", "echo hi", "")), "  | hi")
	list := text(s.call("agents", `{}`))
	want(t, list, "you were given it; idle")
	if strings.Contains(list, "you made it") {
		t.Errorf("listed as made: %s", list)
	}
	refuses(t, s.create("lent", ""), "an agent named lent exists")
	m.fails(errors.New("its tools are gone"))
	if err := r.agents.Restore([]a2amcp.Entry{{Spec: a2amcp.Spec{Name: "broken", Description: "of another"}, Given: true}}); err != nil {
		t.Fatal(err)
	}
	refuses(t, s.to("broken", "echo hi", ""), "could not be made again: its tools are gone")
	refuses(t, s.create("broken", ""), "the name broken is an agent you were given that could not be made again (its tools are gone); choose another name")
	m.fails(nil)
	refuses(t, s.closes("lent", true), "the agent lent was given to you and is not yours to close")
	s.made("scout")
	refuses(t, s.create("two", ""), "there are 1 agents made here, the most there may be")
	if len(m.kept) != 1 {
		t.Errorf("kept %+v, want scout alone", m.kept)
	}
	if err := r.agents.Close(t.Context()); err != nil || !slices.Contains(m.ends(), "lent") {
		t.Errorf("closing the set: %v, with %q ended", err, m.ends())
	}
}

// Many agents of before a restart do not fill the list: those past the first
// twenty are named, and one that is started is in it in full.
func TestTheListStaysShort(t *testing.T) {
	t.Parallel()
	m := newMaker(t)
	r, s := making(t, m, a2amcp.Options{})
	var of []a2amcp.Entry
	for i := range 23 {
		of = append(of, a2amcp.Entry{Spec: a2amcp.Spec{Name: fmt.Sprintf("p%02d", i), Description: "of before"}})
	}
	if err := r.agents.Restore(of); err != nil {
		t.Fatal(err)
	}
	want(t, ended(t, s.to("p22", "echo hi", "")), "  | hi")
	list := text(s.call("agents", `{}`))
	want(t, list, `agent "p19", for`, `agent "p22", for "of before": you made it; idle`, "2 more of yours are not started; a message to one does that: p20, p21")
	if strings.Contains(list, `agent "p20"`) {
		t.Errorf("listed in full: %s", list)
	}
}

// An agent of before a restart is made when a message is sent to it, and not
// before, with the contexts that are the caller's with it.
func TestAgentsOfBeforeARestart(t *testing.T) {
	t.Parallel()
	m := newMaker(t)
	r, s := making(t, m, a2amcp.Options{})
	entry := func(name string, generation int, closed bool, contexts ...string) a2amcp.Entry {
		return a2amcp.Entry{Spec: a2amcp.Spec{Name: name, Description: "of before"}, Generation: generation, Closed: closed, Contexts: contexts}
	}
	err := r.agents.Restore([]a2amcp.Entry{
		entry("scout", 0, false), entry("scout", 0, true), entry("scout", 1, false, "one", "two"),
		entry("gone", 0, false), entry("gone", 0, true),
		entry("fake", 0, false), entry("No Name", 0, false), entry("lost", 0, false),
	})
	if err == nil {
		t.Fatal("names that cannot be were taken")
	}
	want(t, err.Error(), `the name "fake" is another agent's`, `"No Name" is no made agent's name`)
	want(t, text(s.call("agents", `{}`)), `agent "scout", for "of before": you made it; not started; a message to it does that; contexts "two", "one"`)
	if m.makes() != 0 {
		t.Fatal("one was made before it was wanted")
	}
	refuses(t, s.to("gone", "echo x", ""), `there is no agent "gone"`)
	const past = "A task from before this server started cannot be followed here: go on with agent_send and its context alone"
	for _, tool := range []string{"agent_read", "agent_cancel"} {
		refuses(t, s.call(tool, `{"agent":"scout","task":"old"}`), "the agent scout is not started and has no task here", past)
	}
	if m.makes() != 0 {
		t.Fatal("a call about a task had one made")
	}
	want(t, text(s.to("scout", "echo hi", `"context":"one"`)), `context "one"`)
	refuses(t, s.to("scout", "echo hi", `"context":"one","refers_to":["old"]`), "no such context or task of yours", past)
	if m.makes() != 1 || !m.again[0] || m.asked[0].Generation != 1 || len(m.kept) != 0 {
		t.Errorf("asked %+v (%v), kept %v", m.asked, m.again, m.kept)
	}
	m.fails(errors.New("its tools are gone"))
	refuses(t, s.to("lost", "echo hi", ""), "the agent lost could not be made again: its tools are gone")
	want(t, text(s.call("agents", `{}`)), "it could not be made again (its tools are gone); a message to it tries once more")
	m.fails(nil)
	want(t, ended(t, s.to("lost", "echo hi", "")), "  | hi")
	// One that is closed without having been made is noted as closed all the same.
	if err := r.agents.Restore([]a2amcp.Entry{entry("idle", 3, false)}); err != nil {
		t.Fatal(err)
	}
	want(t, text(s.closes("idle", false)), "Closed the agent idle.")
	if last := m.kept[len(m.kept)-1]; !last.Closed || last.Generation != 3 || last.Spec.Name != "idle" {
		t.Errorf("kept %+v", last)
	}
}

// A limit is one for all the sets that have it, and a task that waits for its
// caller takes no place in it.
func TestALimitOfWhatIsWorkedOn(t *testing.T) {
	t.Parallel()
	all := a2amcp.NewLimit(2, "max_agents")
	one := newRig(t, a2amcp.Options{Limits: []*a2amcp.Limit{a2amcp.NewLimit(1, ""), all}}, serveOptions{})
	two := newRig(t, a2amcp.Options{Limits: []*a2amcp.Limit{all}}, serveOptions{})
	three := newRig(t, a2amcp.Options{Limits: []*a2amcp.Limit{all}}, serveOptions{})
	a, b, c := one.connect(), two.connect(), three.connect()
	first := a.send("slow x", "")
	refuses(t, a.send("echo x", ""), "1 messages to agents are being worked on, the most there may be; wait for one's answer")
	if n := len(one.agent.messages()); n != 1 {
		t.Errorf("a refused message was sent: %d", n)
	}
	second := b.send("asks y", "")
	refuses(t, c.send("echo x", ""), "2 messages", "(max_agents)")
	two.agent.release("y")
	want(t, ended(t, second), "which one?")
	want(t, ended(t, c.send("echo x", "")), "  | x")
	one.agent.release("x")
	end(t, first)
	for range 3 {
		// A message alone as the answer, a failure and an unknown agent give back
		// what they took.
		want(t, text(a.send("message hi", "")), "just saying hi")
		want(t, ended(t, a.send("nonsense", "")), "failed")
		refuses(t, a.to("who", "x", ""), "there is no agent")
	}
	mend := one.agent.fail()
	refuses(t, a.send("echo x", ""), "error")
	mend()
	want(t, ended(t, a.send("echo x", "")), "  | x")
}

func TestTheSetClosed(t *testing.T) {
	t.Parallel()
	m := newMaker(t)
	r, s := making(t, m, a2amcp.Options{CloseWait: time.Second})
	s.made("scout")
	s.made("idle")
	if err := r.agents.Restore([]a2amcp.Entry{{Spec: a2amcp.Spec{Name: "before", Description: "d"}}}); err != nil {
		t.Fatal(err)
	}
	mine, theirs := s.to("scout", "slow x", ""), s.send("slow y", "")
	kept := len(m.kept)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := r.agents.Close(ctx); err != nil {
		t.Fatal(err)
	}
	got := m.ends()
	slices.Sort(got)
	if !slices.Equal(got, []string{"idle", "scout"}) || m.makes() != 2 || len(m.kept) != kept {
		t.Errorf("ended %v, made %d, kept %d more", got, m.makes(), len(m.kept)-kept)
	}
	if st := end(t, mine); st.Status != agenttool.TaskCancelled {
		t.Errorf("the made agent's task ended %s", st.Status)
	}
	for _, res := range []agenttool.Result{s.send("echo x", ""), s.create("more", ""), s.closes("idle", false)} {
		refuses(t, res, "this server is ending")
	}
	task, _ := ids(t, theirs)
	want(t, text(s.call("agent_read", fmt.Sprintf(`{"agent":"fake","task":%q}`, task))), "working")
	r.agent.release("y")
	want(t, ended(t, theirs), "  | done y")
	if len(r.agent.cancels()) != 0 {
		t.Error("work at an agent that was added was cancelled")
	}
	if err := r.agents.Close(ctx); err != nil {
		t.Errorf("closed again: %v", err)
	}
}

func TestTheSetClosedWhileOneIsBeingMade(t *testing.T) {
	t.Parallel()
	m := newMaker(t)
	m.gate = make(chan struct{})
	r, s := making(t, m, a2amcp.Options{})
	made := make(chan agenttool.Result, 1)
	go func() { made <- s.create("scout", "") }()
	receive(t, "the making", m.began)
	closed := make(chan error, 1)
	go func() { closed <- r.agents.Close(context.Background()) }()
	select {
	case <-closed:
		t.Fatal("closed with an agent on its way")
	case <-time.After(50 * time.Millisecond):
	}
	close(m.gate)
	refuses(t, receive(t, "the create", made), "this server is ending")
	if err := receive(t, "the close", closed); err != nil {
		t.Error(err)
	}
	if got := m.ends(); !slices.Equal(got, []string{"scout"}) {
		t.Errorf("ended %v", got)
	}
}

// The harness may use the set in everything it is called in.
func TestTheHarnessMayUseTheSet(t *testing.T) {
	t.Parallel()
	m := newMaker(t)
	var r *rig
	var used sync.Map
	uses := func(where string) {
		used.Store(where, true)
		// Each takes the set's lock.
		_ = r.agents.Add("fake", r.agent.client(t), r.agent.card)
		r.agents.Forget("who")
	}
	m.edit = func(_ a2amcp.Entry, made *a2amcp.Made) {
		uses("Make")
		made.Busy = func() bool { uses("Busy"); return false }
		made.NewContext = func() string { uses("NewContext"); return "chosen" }
		made.Metadata = func(context.Context, *a2a.Message) map[string]any { uses("Metadata"); return nil }
		made.End = func(context.Context) (string, error) { uses("End"); return "", nil }
	}
	r, s := making(t, m, a2amcp.Options{Keep: func(context.Context, a2amcp.Entry) error { uses("Keep"); return nil }})
	s.made("scout")
	s.call("agents", `{}`)
	want(t, ended(t, s.to("scout", "echo x", "")), `context "chosen"`)
	want(t, text(s.closes("scout", false)), "Closed")
	for _, where := range []string{"Make", "Busy", "NewContext", "Metadata", "End", "Keep"} {
		if _, ok := used.Load(where); !ok {
			t.Errorf("%s was not called", where)
		}
	}
}

// A context a harness chose for a message that came to nothing is not one to go on
// with.
func TestAChosenContextThatCameToNothing(t *testing.T) {
	t.Parallel()
	m := newMaker(t)
	n := 0
	m.edit = func(_ a2amcp.Entry, made *a2amcp.Made) {
		made.NewContext = func() string { n++; return fmt.Sprintf("c%d", n) }
	}
	_, s := making(t, m, a2amcp.Options{})
	s.made("scout")
	mend := m.fake("scout").fail()
	refuses(t, s.to("scout", "echo x", ""))
	mend()
	want(t, text(s.call("agents", `{}`)), "no context yet")
	refuses(t, s.to("scout", "echo x", `"context":"c1"`), "no such context")
	want(t, text(s.to("scout", "echo x", "")), `context "c2"`)
	want(t, text(s.to("scout", "echo x", `"context":"c2"`)), `context "c2"`)
}

// A client that takes neither MCP tasks nor events waits by agent_read.
func TestAReadThatWaits(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		work, gate string
		wait       time.Duration
		says       []string
	}{
		"for the end":         {work: "holds x", gate: "x", says: []string{"completed", "While working it said:", "  | holding on"}},
		"for a question":      {work: "asks x", gate: "x", says: []string{"input-required", "  | which one?"}},
		"no longer than Wait": {work: "slow x", wait: time.Second, says: []string{"working"}},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, a2amcp.Options{Wait: tc.wait}, serveOptions{})
			s := r.connect()
			s.tasks = nil
			task, _ := ids(t, s.send(tc.work, ""))
			read := make(chan agenttool.Result, 1)
			go func() { read <- s.call("agent_read", fmt.Sprintf(`{"agent":"fake","task":%q,"wait":true}`, task)) }()
			if tc.gate != "" {
				select {
				case res := <-read:
					t.Fatalf("it did not wait: %s", text(res))
				case <-time.After(50 * time.Millisecond):
				}
				r.agent.release(tc.gate)
			}
			want(t, text(receive(t, "the read", read)), tc.says...)
			if tc.gate != "" {
				// One that rests is not waited for.
				want(t, text(s.call("agent_read", fmt.Sprintf(`{"agent":"fake","task":%q,"wait":true}`, task))), tc.says[0])
			}
		})
	}
}

func TestAnEventNamesItsTask(t *testing.T) {
	t.Parallel()
	r := newRig(t, a2amcp.Options{}, serveOptions{})
	s := r.connect(mcpclient.WithEvents())
	evs := s.events()
	evs.poll(a2amcp.MessageEvent)
	res := s.send("holds x", "")
	r.agent.release("x")
	end(t, res)
	got := evs.poll(a2amcp.MessageEvent)
	if len(got) == 0 {
		t.Fatal("nothing was told")
	}
	related, _ := got[0].Meta["io.modelcontextprotocol/related-task"].(map[string]any)
	if related["taskId"] != res.Task.ID() {
		t.Errorf("about %v, the MCP task is %q", related, res.Task.ID())
	}
}

// What the caller wrote for the agent goes before the first message of each
// context, and no other.
func TestAPrefaceGoesWithTheFirstMessage(t *testing.T) {
	t.Parallel()
	m := newMaker(t)
	m.args.Instructions = true
	m.edit = func(e a2amcp.Entry, made *a2amcp.Made) { made.Preface = "echo " + e.Spec.Instructions + ": " }
	_, s := making(t, m, a2amcp.Options{})
	s.create("scout", `"instructions":"be brief"`)
	res := s.to("scout", "hi", "")
	want(t, ended(t, res), "  | be brief: hi")
	if about := agenttool.AboutOf(res.Task); res.Task != nil && about != "scout: hi" {
		t.Errorf("about %q", about)
	}
	_, at := ids(t, res)
	want(t, ended(t, s.to("scout", "echo more", fmt.Sprintf(`"context":%q`, at))), "  | more")
	want(t, ended(t, s.to("scout", "anew", "")), "  | be brief: anew")
}

// An agent whose program died is not waited for: its task ends, it says so, and
// its name is free once it is closed.
func TestAnAgentThatEndedByItself(t *testing.T) {
	t.Parallel()
	m := newMaker(t)
	gone := make(chan struct{})
	m.edit = func(_ a2amcp.Entry, made *a2amcp.Made) { made.Gone = gone }
	_, s := making(t, m, a2amcp.Options{})
	s.made("scout")
	res := s.to("scout", "slow x", "")
	close(gone)
	want(t, ended(t, res), "lost", "The agent ended by itself, and the task with it.")
	want(t, text(s.call("agents", `{}`)), "it ended by itself and takes no message")
	refuses(t, s.to("scout", "echo x", ""), "has ended by itself and takes no message; close it with agent_close")
	want(t, text(s.closes("scout", false)), "Closed the agent scout.")
	if got := m.ends(); !slices.Equal(got, []string{"scout"}) {
		t.Errorf("ended %v", got)
	}
}
