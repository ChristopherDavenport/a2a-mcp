//go:build unix

package main

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"iter"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// TestMain runs the command itself, or an agent of a kind, when a test starts this
// binary as it.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "agent" {
		if os.Args[2] == "never" {
			time.Sleep(time.Hour)
		}
		at := "127.0.0.1:" + os.Args[3]
		fmt.Fprintln(os.Stderr, http.ListenAndServe(at, agent("http://"+at)))
		os.Exit(1)
	}
	if os.Getenv("A2A_MCP_TEST_COMMAND") != "" {
		main()
	}
	os.Exit(m.Run())
}

type echo struct{}

func (echo) Execute(_ context.Context, x *a2asrv.ExecutorContext) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) {
		yield(a2a.NewMessage(a2a.MessageRoleAgent, a2a.NewTextPart(fmt.Sprintf("%d heard %s", os.Getpid(), x.Message.Parts[0].Text()))), nil)
	}
}

func (echo) Cancel(context.Context, *a2asrv.ExecutorContext) iter.Seq2[a2a.Event, error] {
	return func(func(a2a.Event, error) bool) {}
}

// agent serves echo and its card at the URL.
func agent(at string) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/rpc", a2asrv.NewJSONRPCHandler(a2asrv.NewHandler(echo{})))
	mux.Handle(a2asrv.WellKnownAgentCardPath, a2asrv.NewStaticAgentCardHandler(&a2a.AgentCard{Name: "echo", Description: "Echoes.", SupportedInterfaces: []*a2a.AgentInterface{
		{URL: at + "/rpc", ProtocolBinding: a2a.TransportProtocolJSONRPC, ProtocolVersion: a2a.Version},
	}}))
	return mux
}

// configured is a config of one agent that is served already.
func configured(t *testing.T) string {
	t.Helper()
	srv := httptest.NewUnstartedServer(nil)
	srv.Config.Handler = agent("http://" + srv.Listener.Addr().String())
	srv.Start()
	t.Cleanup(srv.Close)
	return write(t, map[string]any{"agents": map[string]any{"echo": map[string]any{"url": srv.URL}}})
}

// ofAKind is a config of one kind, whose program is this binary in the mode.
func ofAKind(t *testing.T, mode, state string) string {
	t.Helper()
	return write(t, map[string]any{"state_dir": state, "kinds": map[string]any{"teller": map[string]any{
		"description": "Tells.", "command": []string{os.Args[0], "agent", mode, "{port}"},
		"url": "http://127.0.0.1:{port}", "token_env": "A2A_TEST_AGENT_TOKEN", "dirs": []string{t.TempDir()},
	}}})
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

// started is the command serving the config, and a client of it.
func started(t *testing.T, config string) (*exec.Cmd, *mcp.ClientSession) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, os.Args[0], "serve", "--config", config)
	cmd.Env = append(os.Environ(), "A2A_MCP_TEST_COMMAND=1")
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "t", Version: "0"}, nil).Connect(ctx, &mcp.IOTransport{Reader: out, Writer: in}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return cmd, cs
}

// Files past their bound may make a message longer than the SDK reads unless
// told, which ends the connection. A ping is as long, and quicker.
func TestAMessageLongerThanTheSDKReads(t *testing.T) {
	cmd, cs := started(t, configured(t))
	long := strings.Repeat("A", base64.StdEncoding.EncodedLen(16<<20))
	if err := cs.Ping(context.Background(), &mcp.PingParams{Meta: mcp.Meta{"long": long}}); err != nil {
		t.Fatal(err)
	}
	if err := cs.Close(); err != nil {
		t.Error(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Errorf("ended: %v", err)
	}
}

// The command serves over its standard streams until a stop signal, and ends
// well then.
func TestServeEndsOnAStopSignal(t *testing.T) {
	config := configured(t)
	for _, sig := range []syscall.Signal{syscall.SIGINT, syscall.SIGTERM, syscall.SIGQUIT, syscall.SIGHUP} {
		t.Run(sig.String(), func(t *testing.T) {
			cmd, cs := started(t, config)
			if got := cs.InitializeResult().ServerInfo.Version; got != version() {
				t.Errorf("the server reports %q, the command %q", got, version())
			}
			res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: "agent_send", Arguments: map[string]any{"agent": "echo", "input": "hi"}})
			if err != nil {
				t.Fatal(err)
			}
			if text := res.Content[0].(*mcp.TextContent).Text; !strings.Contains(text, " heard hi") {
				t.Errorf("answer %q", text)
			}
			if err := cmd.Process.Signal(sig); err != nil {
				t.Fatal(err)
			}
			if err := cmd.Wait(); err != nil {
				t.Errorf("ended: %v", err)
			}
		})
	}
}

// The programs end with the server, by a signal or as its client hangs up.
func TestTheProgramsEndWithTheServer(t *testing.T) {
	for _, how := range []string{"a signal", "the client hangs up", "it is killed"} {
		t.Run(how, func(t *testing.T) {
			if how == "it is killed" && runtime.GOOS != "linux" {
				t.Skip("only Linux ends them then")
			}
			cmd, cs := started(t, ofAKind(t, "serve", t.TempDir()))
			do := func(tool string, args map[string]any) string {
				res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: tool, Arguments: args})
				if err != nil {
					t.Fatal(err)
				}
				return res.Content[0].(*mcp.TextContent).Text
			}
			if said := do("agent_create", map[string]any{"name": "one", "description": "d"}); !strings.Contains(said, "Made the agent one.") {
				t.Fatal(said)
			}
			_, raw, _ := strings.Cut(do("agent_send", map[string]any{"agent": "one", "input": "hi"}), "  | ")
			first, _, _ := strings.Cut(raw, " ")
			pid, err := strconv.Atoi(first)
			if err != nil || !alive(pid) {
				t.Fatalf("%v in %q", err, raw)
			}
			switch how {
			case "a signal":
				err = cmd.Process.Signal(syscall.SIGTERM)
			case "it is killed":
				err = cmd.Process.Kill()
			default:
				err = cs.Close()
			}
			if err != nil {
				t.Error(err)
			}
			if err := cmd.Wait(); (err != nil) != (how == "it is killed") {
				t.Errorf("ended: %v", err)
			}
			gone(t, pid)
		})
	}
}

// The server's end does not wait for a program that has not served its card yet.
func TestTheServerEndsWhileAProgramStarts(t *testing.T) {
	for _, how := range []string{"a signal", "the client hangs up"} {
		t.Run(how, func(t *testing.T) {
			state := t.TempDir()
			cmd := exec.Command(os.Args[0], "serve", "--config", ofAKind(t, "never", state))
			cmd.Env = append(os.Environ(), "A2A_MCP_TEST_COMMAND=1")
			in, err := cmd.StdinPipe()
			if err == nil {
				err = cmd.Start()
			}
			if err != nil {
				t.Fatal(err)
			}
			// By hand: a client of the SDK's waits for its calls before it hangs up.
			fmt.Fprintln(in, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"t","version":"0"}}}
{"jsonrpc":"2.0","method":"notifications/initialized"}
{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"agent_create","arguments":{"name":"one","description":"d"}}}`)
			for range 500 {
				if logs, _ := filepath.Glob(filepath.Join(state, "*", "log")); len(logs) == 1 {
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			began := time.Now()
			if how == "a signal" {
				err = cmd.Process.Signal(syscall.SIGTERM)
			} else {
				err = in.Close()
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := cmd.Wait(); err != nil {
				t.Errorf("ended: %v", err)
			}
			if took := time.Since(began); took > 10*time.Second {
				t.Errorf("it took %s", took)
			}
		})
	}
}
