//go:build unix

package command

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	a2amcp "github.com/ChristopherDavenport/a2a-mcp"
	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
)

// TestMain runs an agent of a kind, when a test starts this binary as it.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "agent" {
		program(os.Args[2:])
	}
	os.Exit(m.Run())
}

// tokenEnv is the variable the agent of these tests has its token in.
const tokenEnv = "A2A_TEST_AGENT_TOKEN"

// program is the agent a test starts this binary as: "agent MODE PORT ...". It
// serves one that says what it was started with.
func program(args []string) {
	mode, port := args[0], args[1]
	token := os.Getenv(tokenEnv)
	// In two writes, as a buffer that fills up does.
	if half := len(token) / 2; half > 0 {
		fmt.Print("my token is ", token[:half])
		time.Sleep(20 * time.Millisecond)
		fmt.Println(token[half:] + ", and it is secret")
	}
	switch mode {
	case "early":
		fmt.Fprintln(os.Stderr, "no such model, with", token)
		os.Exit(3)
	case "never":
		time.Sleep(time.Hour)
	case "quotes":
		_ = http.ListenAndServe("127.0.0.1:"+port, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "http://elsewhere.example/"+token, http.StatusFound)
		}))
	case "stubborn":
		signal.Ignore(syscall.SIGTERM)
	case "parent":
		// What it starts outlives it, unless it is ended with it.
		child := exec.Command("sleep", "3600")
		if err := child.Start(); err != nil {
			panic(err)
		}
		fmt.Println("child", child.Process.Pid)
	}
	mux := http.NewServeMux()
	at := "http://127.0.0.1:" + port
	card := &a2a.AgentCard{Name: "told", Description: "Tells.", SupportedInterfaces: []*a2a.AgentInterface{
		{URL: at + "/rpc", ProtocolBinding: a2a.TransportProtocolJSONRPC, ProtocolVersion: a2a.Version},
	}}
	var is a2asrv.AgentExecutor = tells{}
	if mode == "asks" {
		is = asks{}
	}
	mux.Handle("/rpc", a2asrv.NewJSONRPCHandler(a2asrv.NewHandler(is)))
	mux.Handle(a2asrv.WellKnownAgentCardPath, a2asrv.NewStaticAgentCardHandler(card))
	err := http.ListenAndServe("127.0.0.1:"+port, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if token != "" && r.Header.Get("Authorization") != "Bearer "+token {
			http.Error(w, "who are you?", http.StatusUnauthorized)
			return
		}
		mux.ServeHTTP(w, r)
	}))
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}

type told struct {
	Pid                    int
	Dir, Configured, Token string
	Args, Parts            []string
}

type tells struct{ echo }

func (tells) Execute(_ context.Context, x *a2asrv.ExecutorContext) iter.Seq2[a2a.Event, error] {
	dir, _ := os.Getwd()
	is := told{Pid: os.Getpid(), Dir: dir, Configured: os.Getenv("CONFIGURED_TOKEN"), Token: "none", Args: os.Args}
	if len(os.Getenv(tokenEnv)) >= 32 {
		is.Token = "one"
	}
	for _, p := range x.Message.Parts {
		is.Parts = append(is.Parts, p.Text())
	}
	if is.Parts[len(is.Parts)-1] == "die" {
		os.Exit(1)
	}
	raw, _ := json.Marshal(is)
	return func(yield func(a2a.Event, error) bool) {
		yield(a2a.NewMessage(a2a.MessageRoleAgent, a2a.NewTextPart(string(raw))), nil)
	}
}

// asks is an agent that wants a call of its own allowed, in agentturn's form, and
// says what it was told.
type asks struct{ echo }

func (asks) Execute(_ context.Context, x *a2asrv.ExecutorContext) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) {
		if x.StoredTask == nil {
			m := a2a.NewMessage(a2a.MessageRoleAgent, a2a.NewTextPart("May I?"))
			m.Metadata = map[string]any{"agentturn.escalated_calls": []any{
				map[string]any{"call_id": "1", "name": "bash", "arguments": `{"command":"ls"}`, "reason": "a rule asks"},
			}}
			if yield(a2a.NewSubmittedTask(x, x.Message), nil) {
				yield(a2a.NewStatusUpdateEvent(x, a2a.TaskStateInputRequired, m), nil)
			}
			return
		}
		raw, _ := json.Marshal(x.Message.Parts)
		yield(a2a.NewStatusUpdateEvent(x, a2a.TaskStateCompleted, a2a.NewMessage(a2a.MessageRoleAgent, a2a.NewTextPart("told "+string(raw)))), nil)
	}
}

// testKind is a kind whose program is this binary in the mode.
func testKind(mode string, dirs ...string) kind {
	return kind{Description: "Tells.", Command: []string{os.Args[0], "agent", mode, "{port}", "{name}", "{state}", "{workdir}"}, URL: "http://127.0.0.1:{port}",
		TokenEnv: tokenEnv, Dirs: dirs, StartSeconds: 20}
}

// loaded are the agents of the config, which end with the test.
func loaded(t *testing.T, cfg config) *a2amcp.Agents {
	t.Helper()
	if cfg.StateDir == "" {
		cfg.StateDir = t.TempDir()
	}
	agents, err := Load(context.Background(), write(t, cfg), a2amcp.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = agents.Close(context.Background()) })
	return agents
}

// tell sends input to the agent and reads what it says.
func tell(t *testing.T, agents *a2amcp.Agents, name, input string) (is told) {
	t.Helper()
	got := call(t, agents, "agent_send", map[string]any{"agent": name, "input": input})
	_, raw, _ := strings.Cut(got, "  | ")
	raw, _, _ = strings.Cut(raw, "\n")
	if err := json.Unmarshal([]byte(raw), &is); err != nil {
		t.Fatalf("%v in: %s", err, got)
	}
	return is
}

func alive(pid int) bool { return !errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) }

func gone(t *testing.T, pid int) {
	t.Helper()
	for range 200 {
		if !alive(pid) {
			return
		}
		// A child of nobody's that has ended may stay until init looks.
		if stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid)); err == nil && strings.Contains(string(stat), ") Z ") {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Errorf("the process %d is there still", pid)
}

func TestAnAgentOfAKind(t *testing.T) {
	var record seen
	t.Setenv("CONFIGURED_TOKEN", "of-another")
	work, state := t.TempDir(), t.TempDir()
	work, err := filepath.EvalSymlinks(work)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(work, "sub"), 0o700); err != nil {
		t.Fatal(err)
	}
	agents := loaded(t, config{
		Agents:   map[string]entry{"configured": {URL: agentServer(t, false, &record).URL, TokenEnv: "CONFIGURED_TOKEN"}},
		Kinds:    map[string]kind{"teller": testKind("serve", work)},
		StateDir: state,
	})
	said := call(t, agents, "agent_create", map[string]any{"name": "one", "description": "d", "instructions": "Be brief."})
	if !strings.Contains(said, "Made the agent one.") {
		t.Fatal(said)
	}
	// A second one of the kind, beside it.
	call(t, agents, "agent_create", map[string]any{"name": "two", "description": "d", "workdir": "sub"})
	one, two := tell(t, agents, "one", "hi"), tell(t, agents, "two", "hi")
	if one.Dir != work || two.Dir != filepath.Join(work, "sub") || one.Pid == two.Pid {
		t.Errorf("they work in %s and %s, as %d and %d", one.Dir, two.Dir, one.Pid, two.Pid)
	}
	if one.Configured != "" || one.Token != "one" {
		t.Errorf("its environment has the configured agent's token %q and %s of its own", one.Configured, one.Token)
	}
	if len(one.Parts) != 2 || !strings.Contains(one.Parts[0], "Be brief.") || one.Parts[1] != "hi" || len(two.Parts) != 1 {
		t.Errorf("they heard %q and %q", one.Parts, two.Parts)
	}
	if args := one.Args; args[4] != "one" || filepath.Dir(args[5]) != state || args[6] != work {
		t.Errorf("started as %q", args)
	}
	said = call(t, agents, "agent_close", map[string]any{"name": "one"})
	if want := "Closed the agent one.\nWhat it kept is in " + one.Args[5] + "."; said != want {
		t.Errorf("%q, want %q", said, want)
	}
	gone(t, one.Pid)
	if !alive(two.Pid) {
		t.Error("the other ended with it")
	}
	log, err := os.ReadFile(filepath.Join(one.Args[5], "log"))
	if err != nil || !strings.Contains(string(log), "my token is [token], and it is secret") {
		t.Errorf("its log: %q, %v", log, err)
	}
}

// A harness decides what an agent started from the file waits to be allowed, keeps
// what is made, and none of it is in the file.
func TestAHarnessApprovesForAnAgentOfAKind(t *testing.T) {
	var asked []a2amcp.Approval
	var kept []string
	agents, err := Load(context.Background(), write(t, config{Kinds: map[string]kind{"teller": testKind("asks", t.TempDir())}, StateDir: t.TempDir()}), a2amcp.Options{
		Approve: func(_ context.Context, a a2amcp.Approval) (a2amcp.Decision, bool) {
			asked = append(asked, a)
			return a2amcp.Decision{Approve: true, Note: "go on"}, true
		},
		Keep: func(_ context.Context, e a2amcp.Entry) error {
			kept = append(kept, e.Spec.Name)
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = agents.Close(context.Background()) })
	call(t, agents, "agent_create", map[string]any{"name": "one", "description": "d"})
	got := call(t, agents, "agent_send", map[string]any{"agent": "one", "input": "hi"})
	if task := regexp.MustCompile(`; task "([^"]+)"`).FindStringSubmatch(got); !strings.Contains(got, "  | told ") && task != nil {
		got = call(t, agents, "agent_read", map[string]any{"agent": "one", "task": task[1], "wait": true})
	}
	for _, s := range []string{"  | told ", "agentturn.approval", `"approve":true`, "go on"} {
		if !strings.Contains(got, s) {
			t.Errorf("lacks %q:\n%s", s, got)
		}
	}
	if len(asked) != 1 || asked[0].Agent != "one" || asked[0].Name != "bash" || string(asked[0].Arguments) != `{"command":"ls"}` {
		t.Errorf("asked %+v", asked)
	}
	if !slices.Equal(kept, []string{"one"}) {
		t.Errorf("kept %q", kept)
	}
}

// What the harness gives and what the file says stand together, or are refused.
func TestTheFileAndTheOptions(t *testing.T) {
	file := write(t, config{Kinds: map[string]kind{"teller": testKind("serve", t.TempDir())}, StateDir: t.TempDir(), MaxAgents: 1})
	if _, err := Load(context.Background(), file, a2amcp.Options{Maker: makes{}}); err == nil || !strings.Contains(err.Error(), "there is a Maker already") {
		t.Errorf("two Makers: %v", err)
	}
	if _, err := Load(context.Background(), write(t, `{}`), a2amcp.Options{Maker: makes{}}); err != nil {
		t.Errorf("a Maker and an empty file: %v", err)
	}
	agents, err := Load(context.Background(), file, a2amcp.Options{MaxMade: 5})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = agents.Close(context.Background()) })
	call(t, agents, "agent_create", map[string]any{"name": "one", "description": "d"})
	if said := call(t, agents, "agent_create", map[string]any{"name": "two", "description": "d"}); strings.Contains(said, "Made the agent") {
		t.Errorf("max_agents of the file is 1: %s", said)
	}
}

// The token is in the program's environment and nowhere else: not on its command
// line, which any user of the machine may list, nor in its log, nor in what a
// client is told, whether it starts or not.
func TestTheTokenIsNowhere(t *testing.T) {
	// secret is the form of a token, and of no other word here.
	secret := regexp.MustCompile(`\b[A-Z2-7]{52}\b`)
	for mode, starts := range map[string]bool{"serve": true, "early": false, "never": false, "quotes": false} {
		t.Run(mode, func(t *testing.T) {
			k, state := testKind(mode, t.TempDir()), t.TempDir()
			if mode == "never" || mode == "quotes" {
				k.StartSeconds = 1
			}
			agents := loaded(t, config{Kinds: map[string]kind{"teller": k}, StateDir: state})
			said := call(t, agents, "agent_create", map[string]any{"name": "one", "description": "d"})
			if strings.Contains(said, "Made the agent") != starts {
				t.Fatal(said)
			}
			if starts {
				is := tell(t, agents, "one", "hi")
				if is.Token != "one" {
					t.Fatal("it has no token, so nothing is shown here")
				}
				line, err := exec.Command("ps", "-o", "args=", "-p", strconv.Itoa(is.Pid)).Output()
				if err != nil || !strings.Contains(string(line), "agent serve") {
					t.Fatalf("listed as %q, %v", line, err)
				}
				said += string(line) + call(t, agents, "agents", map[string]any{}) + call(t, agents, "agent_close", map[string]any{"name": "one"})
			}
			logs, err := filepath.Glob(filepath.Join(state, "*", "*"))
			if err != nil || len(logs) == 0 {
				t.Fatalf("logs %v, %v", logs, err)
			}
			for _, path := range logs {
				log, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				if !strings.Contains(string(log), "[token]") {
					t.Errorf("the program did not say its token: %q", log)
				}
				said += string(log)
			}
			if found := secret.FindString(said); found != "" {
				t.Errorf("the token %s is in:\n%s", found, said)
			}
		})
	}
}

// A call that comes as the server is told to stop starts nothing.
func TestNoProgramStartsOnceTheServerEnds(t *testing.T) {
	serving, stop := context.WithCancel(context.Background())
	state := t.TempDir()
	p, err := newPrograms(serving, config{Kinds: map[string]kind{"teller": testKind("serve", t.TempDir())}, StateDir: state})
	if err != nil {
		t.Fatal(err)
	}
	stop()
	made, err := p.Make(context.Background(), a2amcp.Entry{Spec: a2amcp.Spec{Name: "one", Kind: "teller"}}, false)
	if made != nil || err == nil || !strings.Contains(err.Error(), "this server is ending") {
		t.Errorf("made %v, %v", made, err)
	}
	if kept, err := os.ReadDir(state); err != nil || len(kept) != 0 {
		t.Errorf("begun: %v, %v", kept, err)
	}
}

func TestAProgramThatDoesNotServe(t *testing.T) {
	for mode, says := range map[string][]string{
		"early": {"the agent one was not made: its program ended before it served its card (exit status 3)", "the last it wrote:", "  | no such model, with [token]"},
		"never": {"its program did not serve its card within 1s"},
	} {
		t.Run(mode, func(t *testing.T) {
			k := testKind(mode, t.TempDir())
			if mode == "never" {
				k.StartSeconds = 1
			}
			agents := loaded(t, config{Kinds: map[string]kind{"teller": k}})
			said := call(t, agents, "agent_create", map[string]any{"name": "one", "description": "d"})
			for _, s := range says {
				if !strings.Contains(said, s) {
					t.Errorf("lacks %q:\n%s", s, said)
				}
			}
			if got := call(t, agents, "agents", map[string]any{}); got != "There are no agents." {
				t.Errorf("listed: %s", got)
			}
		})
	}
}

// A program that does not end when it is asked to is killed, and what it started
// ends with it.
func TestAProgramThatIsHardToEnd(t *testing.T) {
	had := stopWait
	t.Cleanup(func() { stopWait = had })
	stopWait = 300 * time.Millisecond
	for _, mode := range []string{"stubborn", "parent"} {
		t.Run(mode, func(t *testing.T) {
			agents := loaded(t, config{Kinds: map[string]kind{"teller": testKind(mode, t.TempDir())}})
			call(t, agents, "agent_create", map[string]any{"name": "one", "description": "d"})
			is := tell(t, agents, "one", "hi")
			call(t, agents, "agent_close", map[string]any{"name": "one"})
			gone(t, is.Pid)
			if mode == "parent" {
				log, err := os.ReadFile(filepath.Join(is.Args[5], "log"))
				if err != nil {
					t.Fatal(err)
				}
				_, after, _ := strings.Cut(string(log), "child ")
				pid, err := strconv.Atoi(strings.TrimSpace(after))
				if err != nil {
					t.Fatalf("%v in %q", err, log)
				}
				gone(t, pid)
			}
		})
	}
}

// With no state_dir nothing is kept, and an error still says what was written.
func TestAProgramWithNothingKept(t *testing.T) {
	t.Chdir(t.TempDir())
	for mode, says := range map[string]string{"serve": "Made the agent one.", "early": "  | no such model, with [token]"} {
		k := testKind(mode, t.TempDir())
		k.Command = slices.DeleteFunc(k.Command, func(arg string) bool { return arg == "{state}" })
		agents, err := Load(context.Background(), write(t, config{Kinds: map[string]kind{"teller": k}}), a2amcp.Options{})
		if err != nil {
			t.Fatal(err)
		}
		if said := call(t, agents, "agent_create", map[string]any{"name": "one", "description": "d"}); !strings.Contains(said, says) {
			t.Errorf("%s: %s", mode, said)
		}
		if mode == "serve" {
			if said := call(t, agents, "agent_close", map[string]any{"name": "one"}); said != "Closed the agent one." {
				t.Errorf("closed: %s", said)
			}
		}
	}
	if left, err := os.ReadDir("."); err != nil || len(left) != 0 {
		t.Errorf("left %v, %v", left, err)
	}
}

func TestAProgramThatDies(t *testing.T) {
	agents := loaded(t, config{Kinds: map[string]kind{"teller": testKind("serve", t.TempDir())}})
	call(t, agents, "agent_create", map[string]any{"name": "one", "description": "d"})
	call(t, agents, "agent_send", map[string]any{"agent": "one", "input": "die"})
	const says = "has ended by itself and takes no message"
	got := ""
	for range 200 {
		if got = call(t, agents, "agent_send", map[string]any{"agent": "one", "input": "hi"}); strings.Contains(got, says) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !strings.Contains(got, says) {
		t.Error(got)
	}
	if got := call(t, agents, "agent_close", map[string]any{"name": "one"}); !strings.Contains(got, "Closed the agent one.") {
		t.Error(got)
	}
}

func TestWhereAnAgentMayWork(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	at := func(parts ...string) string { return filepath.Join(append([]string{root}, parts...)...) }
	for _, d := range []string{at("a", "in"), at("b"), at("ab"), at("out", "deep")} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(at("a", "file"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for link, to := range map[string]string{at("a", "inside"): at("a", "in"), at("a", "leaves"): at("out"), at("a", "up"): "..", at("a", "over"): at("b"), at("out", "back"): at("a", "in"), at("linked"): at("a")} {
		if err := os.Symlink(to, link); err != nil {
			t.Fatal(err)
		}
	}
	// The directories of a config may be links themselves.
	k := testKind("serve", at("linked"), at("b"))
	if err := k.check(); err != nil {
		t.Fatal(err)
	}
	for given, want := range map[string]string{
		"": at("a"), ".": at("a"), "in": at("a", "in"), "inside": at("a", "in"), at("linked", "in"): at("a", "in"),
		"over": at("b"), at("b"): at("b"), at("out", "back"): at("a", "in"),
		"..": "", "../out": "", "leaves": "", "leaves/deep": "", "up": "", at("ab"): "", at("out"): "", "/": "",
		"file": "", "nowhere": "", "in/../../out": "",
	} {
		got, err := k.workdir(given)
		if got != want || (err == nil) != (want != "") {
			t.Errorf("%q: %q, %v; want %q", given, got, err, want)
		}
		if err != nil && !strings.Contains(err.Error(), "is not a directory in "+at("a")+" or "+at("b")) {
			t.Errorf("%q: %v", given, err)
		}
	}
}

func TestAKindThatIsNotOne(t *testing.T) {
	for name, tc := range map[string]struct {
		edit func(*kind)
		says string
	}{
		"no description":       {func(k *kind) { k.Description = " " }, "description is empty"},
		"no command":           {func(k *kind) { k.Command = nil }, "command is empty"},
		"no port in the url":   {func(k *kind) { k.URL = "http://127.0.0.1:80" }, "url has no {port}"},
		"no port in the call":  {func(k *kind) { k.Command = k.Command[:1] }, "command has no {port}"},
		"another machine":      {func(k *kind) { k.URL = "http://agent.example:{port}" }, "url is not one of this machine"},
		"a port of the path":   {func(k *kind) { k.URL = "http://127.0.0.1/{port}" }, "url is not one of this machine"},
		"a program not there":  {func(k *kind) { k.Command[0] = "no-such-program-here" }, "executable file not found"},
		"no token":             {func(k *kind) { k.TokenEnv = "" }, "token_env is empty"},
		"a state and no place": {func(*kind) {}, "command has {state}, and there is no state_dir"},
		"a token and no name":  {func(k *kind) { k.TokenEnv = "A=B" }, "is not the name of a variable"},
		"a relative directory": {func(k *kind) { k.Dirs = []string{"src"} }, `"src" is not an absolute path`},
		"no such directory":    {func(k *kind) { k.Dirs = []string{"/no/such/place"} }, "no such file"},
		"a time of before":     {func(k *kind) { k.StartSeconds = -1 }, "start_seconds"},
	} {
		k := testKind("serve")
		tc.edit(&k)
		_, err := Load(context.Background(), write(t, config{Kinds: map[string]kind{"x": k}}), a2amcp.Options{})
		if err == nil || !strings.Contains(err.Error(), tc.says) || !strings.Contains(err.Error(), `kind "x"`) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// The program is the config's: one named from here is not found in the directory
// a model picks.
func TestTheProgramIsNotTheDirectorys(t *testing.T) {
	here, there := t.TempDir(), t.TempDir()
	for _, d := range []string{here, there} {
		if err := os.WriteFile(filepath.Join(d, "agent"), []byte("#!/bin/sh\necho "+filepath.Base(d)+"\n"), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	t.Chdir(here)
	k := testKind("serve", there)
	k.Command[0] = "./agent"
	if err := k.check(); err != nil {
		t.Fatal(err)
	}
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if k.Command[0] != filepath.Join(wd, "agent") {
		t.Errorf("the program is %s", k.Command[0])
	}
}

// Whatever a program is split into, its token is not in the log.
func TestTheTokenIsHiddenWhereverItIsCut(t *testing.T) {
	const token, all = "SECRET", "a SECRET b SECSECRET SECRETSECRET SECRE"
	for size := 1; size <= len(all); size++ {
		var log strings.Builder
		h := &hiding{to: &log, secret: []byte(token)}
		for i := 0; i < len(all); i += size {
			if n, err := h.Write([]byte(all[i:min(i+size, len(all))])); err != nil || n == 0 {
				t.Fatal(n, err)
			}
		}
		h.end()
		if got := log.String(); got != "a [token] b SEC[token] [token][token] [cut: like a beginning of the token]" || got != string(h.last()) {
			t.Errorf("by %d: %q, last %q", size, got, h.last())
		}
	}
}
