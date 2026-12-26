//go:build unix

package main

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// TestMain runs the command itself when a test starts this binary as it.
func TestMain(m *testing.M) {
	if os.Getenv("A2A_MCP_TEST_COMMAND") != "" {
		main()
	}
	os.Exit(m.Run())
}

// The command serves over its standard streams until a stop signal, and ends
// well then.
func TestServeEndsOnAStopSignal(t *testing.T) {
	var record seen
	config := write(t, config{Agents: map[string]entry{"echo": {URL: agentServer(t, false, &record).URL}}})
	for _, sig := range []syscall.Signal{syscall.SIGINT, syscall.SIGTERM, syscall.SIGQUIT, syscall.SIGHUP} {
		t.Run(sig.String(), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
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
			if got := cs.InitializeResult().ServerInfo.Version; got != version() {
				t.Errorf("the server reports %q, the command %q", got, version())
			}
			res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "send", Arguments: map[string]any{"agent": "echo", "input": "hi"}})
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
