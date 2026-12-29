// Package command makes a set of agents from the JSON config the command a2a-mcp
// serves: the agents it names, and the kinds of agent a caller may make, each a
// program of this machine. A Go harness that loads the same file adds what no file
// holds: who approves ([a2amcp.Options.Approve]), and where the agents made are kept.
package command

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"slices"

	a2amcp "github.com/ChristopherDavenport/a2a-mcp"
	"github.com/ChristopherDavenport/a2a-mcp/connect"
)

type config struct {
	Agents map[string]entry `json:"agents,omitempty"`
	// Kinds are the kinds of agent the client may make (kinds.go).
	Kinds map[string]kind `json:"kinds,omitempty"`
	// MaxAgents is how many of them there may be at once, and MaxWorking how many
	// messages to agents, these and the configured, may be worked on at once.
	MaxAgents  int `json:"max_agents,omitempty"`
	MaxWorking int `json:"max_working,omitempty"`
	// StateDir holds a directory for each agent made, which stays after it. With
	// none nothing is kept.
	StateDir string `json:"state_dir,omitempty"`
}

// The defaults of MaxAgents and MaxWorking.
const (
	defaultAgents  = 8
	defaultWorking = 8
)

type entry struct {
	URL string `json:"url"`
	// TokenEnv names the environment variable holding the bearer token.
	TokenEnv string `json:"token_env,omitempty"`
}

// Load makes the set of the agents the file at path names, with the options o. Of
// those the file decides Maker, when it has kinds, and MaxMade, when it has
// max_agents (8 where neither says); its max_working is one more of the Limits, and o's Limits stand in for
// its default.
//
// ctx bounds the reach for the configured agents, and once it ends no program is
// started, one that is starting included. Those that run end with [a2amcp.Agents.Close],
// which the harness calls. A program gets this process's environment but for the
// tokens of the configured agents.
func Load(ctx context.Context, path string, o a2amcp.Options) (*a2amcp.Agents, error) {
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
	switch {
	case len(cfg.Agents) == 0 && len(cfg.Kinds) == 0 && o.Maker == nil:
		return nil, fmt.Errorf("%s: no agents and no kinds", path)
	case cfg.MaxAgents < 0 || cfg.MaxWorking < 0:
		return nil, fmt.Errorf("%s: max_agents and max_working are not less than 0", path)
	case len(cfg.Kinds) > 0 && o.Maker != nil:
		return nil, fmt.Errorf("%s: kinds: there is a Maker already, and a set has one", path)
	}
	if len(cfg.Kinds) > 0 {
		if o.Maker, err = newPrograms(ctx, cfg); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
	}
	o.MaxMade = cmp.Or(cfg.MaxAgents, o.MaxMade, defaultAgents)
	if cfg.MaxWorking > 0 || o.Maker != nil && len(o.Limits) == 0 {
		o.Limits = append(slices.Clip(o.Limits), a2amcp.NewLimit(cmp.Or(cfg.MaxWorking, defaultWorking), "max_working"))
	}
	agents := a2amcp.New(o)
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
