//go:build unix

package main

import (
	"context"
	"encoding/base64"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// TestMain runs the command itself, or an agent of a kind, when a test starts this
// binary as it.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "agent" {
		program(os.Args[2:])
	}
	if os.Getenv("A2A_MCP_TEST_COMMAND") != "" {
		main()
	}
	os.Exit(m.Run())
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
	var record seen
	cmd, cs := started(t, write(t, config{Agents: map[string]entry{"echo": {URL: agentServer(t, false, &record).URL}}}))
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
	var record seen
	config := write(t, config{Agents: map[string]entry{"echo": {URL: agentServer(t, false, &record).URL}}})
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
			if text := res.Content[0].(*mcp.TextContent).Text; !strings.Contains(text, "  | heard hi") {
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
