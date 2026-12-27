// Command a2a-mcp serves A2A agents to any MCP client, over MCP on standard
// input and output.
//
//	a2a-mcp serve --config agents.json
//	a2a-mcp version
//	a2a-mcp help
//
// The config names the agents:
//
//	{"agents": {"reviewer": {"url": "https://host.example", "token_env": "REVIEWER_TOKEN"}}}
//
// Each is reached as package connect reaches it, with the value of the
// variable token_env names as its token.
//
// serve runs until its input closes or a stop signal arrives: SIGINT,
// SIGTERM, SIGQUIT or SIGHUP, the last unless the program was started with it
// ignored, as nohup starts it.
//
// Exit statuses are 0 for success, 1 for a failure to serve and 2 for a
// usage error.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"os/signal"
	"runtime/debug"
	"slices"
	"syscall"

	a2amcp "github.com/ChristopherDavenport/a2a-mcp"
	"github.com/ChristopherDavenport/a2a-mcp/connect"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type config struct {
	Agents map[string]entry `json:"agents"`
}

type entry struct {
	URL string `json:"url"`
	// TokenEnv names the environment variable holding the bearer token.
	TokenEnv string `json:"token_env,omitempty"`
}

const usage = `Usage: a2a-mcp <command>

  serve --config FILE  serve the agents of the JSON file FILE over MCP on standard input and output
  version              print the version
  help                 print this
`

// maxLine is the most bytes of one MCP message. The SDK ends the connection on
// a longer one, and its own bound is 16 MiB: this leaves room for an
// agent_send with files of more than their 8 MiB to be refused in words.
const maxLine = 64 << 20

// stopSignals are the signals that end serve. SIGHUP is one only when it is
// not ignored now: nohup starts a program with it ignored so that the program
// outlives its terminal, and catching it would undo that.
func stopSignals() []os.Signal {
	sigs := []os.Signal{os.Interrupt, syscall.SIGTERM, syscall.SIGQUIT}
	if !signal.Ignored(syscall.SIGHUP) {
		sigs = append(sigs, syscall.SIGHUP)
	}
	return sigs
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run runs the command args names and returns its exit status.
func run(args []string, stdout, stderr io.Writer) int {
	if len(args) > 0 {
		switch args[0] {
		case "serve":
			return serve(args[1:], stderr)
		case "version":
			if len(args) == 1 {
				fmt.Fprintf(stdout, "a2a-mcp %s\n", version())
				return 0
			}
		case "help", "-h", "-help", "--help":
			fmt.Fprint(stdout, usage)
			return 0
		}
	}
	fmt.Fprint(stderr, usage)
	return 2
}

// version is the version the binary was built at, or (devel).
func version() string {
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" {
		return info.Main.Version
	}
	return "(devel)"
}

func serve(args []string, stderr io.Writer) int {
	flags := flag.NewFlagSet("a2a-mcp serve", flag.ContinueOnError)
	flags.SetOutput(stderr)
	path := flags.String("config", "", "the JSON file of the agents")
	switch err := flags.Parse(args); {
	case errors.Is(err, flag.ErrHelp):
		return 0
	case err != nil:
		return 2
	case *path == "" || flags.NArg() > 0:
		fmt.Fprint(stderr, usage)
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), stopSignals()...)
	defer stop()
	agents, err := load(ctx, *path)
	var server *mcp.Server
	if err == nil {
		server, err = agents.Server()
	}
	if err == nil {
		err = server.Run(ctx, &mcp.StdioTransport{MaxLineLength: maxLine})
	}
	if err != nil && ctx.Err() == nil {
		fmt.Fprintf(stderr, "a2a-mcp: %v\n", err)
		return 1
	}
	return 0
}

// load makes the set of the agents the file at path names.
func load(ctx context.Context, path string) (*a2amcp.Agents, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var cfg config
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if len(cfg.Agents) == 0 {
		return nil, fmt.Errorf("%s: no agents", path)
	}
	agents := a2amcp.New(a2amcp.Options{Version: version()})
	for _, name := range slices.Sorted(maps.Keys(cfg.Agents)) {
		if err := add(ctx, agents, name, cfg.Agents[name]); err != nil {
			return nil, fmt.Errorf("agent %q: %w", name, err)
		}
	}
	return agents, nil
}

// add reaches the agent of one entry and adds it under name.
func add(ctx context.Context, agents *a2amcp.Agents, name string, e entry) error {
	var token string
	if e.TokenEnv != "" {
		if token = os.Getenv(e.TokenEnv); token == "" {
			return fmt.Errorf("the environment variable %s is empty", e.TokenEnv)
		}
	}
	client, card, err := connect.Dial(ctx, e.URL, connect.Options{Token: token})
	if err != nil {
		return err
	}
	return agents.Add(name, client, card)
}
