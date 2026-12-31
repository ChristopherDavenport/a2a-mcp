package a2amcp

// The tools agent_create and agent_close, whose arguments are the server's own and
// those the Maker adds.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/ChristopherDavenport/agenttool"
)

// The arguments of agent_create.
const (
	argName         = "name"
	argDescription  = "description"
	argInstructions = "instructions"
	argKind         = "kind"
	argWorkdir      = "workdir"
)

const (
	createSays = "Make an agent of your own, which you then send work to with " + toolSend + ". It runs nothing until you do, and sees only what you send it. " +
		"It is there until you close it with " + toolClose + " or this server ends."
	closeSays = "End an agent you made with " + toolCreate + ": its conversations end, and its name is free again. " +
		"One that is still working is not closed: wait for it or cancel its task, or close it with drop_work, which cancels what it does. An agent that was configured cannot be closed."
)

// property is what a schema says of an argument.
type property struct {
	Type        string   `json:"type"`
	Description string   `json:"description"`
	Enum        []string `json:"enum,omitempty"`
}

type closeArgs struct {
	Name     string `json:"name" desc:"The agent's name, as agents lists it."`
	DropWork bool   `json:"drop_work,omitempty" desc:"Close the agent even while it is working, which cancels its work. Leave out to close an idle one."`
}

func (a *closeArgs) UnmarshalJSON(b []byte) error {
	type plain closeArgs
	return known(b, (*plain)(a), "name and drop_work")
}

// makingTools are agent_create and agent_close.
func (a *Agents) makingTools() []agenttool.Tool {
	takes := a.args
	properties, required := map[string]any{}, []string{argName, argDescription}
	add := func(name, says string, enum ...string) {
		if own, ok := takes.Describe[name]; ok {
			says = own
		}
		properties[name] = property{Type: "string", Description: says, Enum: enum}
	}
	for name, schema := range takes.Extra {
		properties[name] = schema
	}
	add(argName, "The agent's name, for messages to it: lowercase letters, digits and hyphens, a letter first, at most 32.")
	add(argDescription, "What the agent is for, in one line of at most "+strconv.Itoa(maxDescription)+" bytes.")
	if takes.Instructions {
		add(argInstructions, "The agent's instructions, written by you: who it is and how it works.")
	}
	if takes.Workdir {
		add(argWorkdir, "The directory the agent works in.")
	}
	if len(takes.Kinds) > 1 {
		var says []string
		kinds := slices.Sorted(maps.Keys(takes.Kinds))
		for _, k := range kinds {
			says = append(says, k+": "+takes.Kinds[k])
		}
		add(argKind, "The kind of agent. "+strings.Join(says, "; "), kinds...)
		required = append(required, argKind)
	}
	// What can fail is a schema of the Maker's own, and the server then refuses the
	// tool.
	schema, _ := json.Marshal(map[string]any{"type": "object", "properties": properties, "required": required})
	says := func(own, more string) string { return strings.TrimSpace(own + " " + more) }
	// Each is a barrier: a model makes an agent and sends it work, or reads it and
	// closes it, in one response, whose calls otherwise run side by side. MCP has no
	// field for it; agenttool's client reads it from the tool's _meta.
	return []agenttool.Tool{
		agenttool.NewFunc(toolCreate, says(createSays, takes.Create), schema, a.createTool,
			agenttool.WithAnnotations(agenttool.Annotations{OpenWorld: true}), agenttool.WithBarrier()),
		agenttool.New(toolClose, says(closeSays, takes.Close), a.closeTool,
			agenttool.WithAnnotations(agenttool.Annotations{Destructive: true, OpenWorld: true}), agenttool.WithBarrier()),
	}
}

// members are the arguments of a call by their exact names, one that is null left
// out. An argument the tool does not have is refused, one in another case among
// them: what a harness read of the call under the right name is what is done.
func members(b []byte, has []string) (map[string]json.RawMessage, error) {
	out := map[string]json.RawMessage{}
	if len(bytes.TrimSpace(b)) == 0 {
		return out, nil
	}
	if err := json.Unmarshal(b, &out); err != nil {
		return nil, fmt.Errorf("arguments: %w", err)
	}
	for k, v := range out {
		if !slices.Contains(has, k) {
			return nil, fmt.Errorf("there is no argument %q; the arguments are %s", k, strings.Join(slices.Sorted(slices.Values(has)), ", "))
		}
		if string(bytes.TrimSpace(v)) == "null" {
			delete(out, k)
		}
	}
	return out, nil
}

func (a *Agents) createTool(ctx context.Context, call agenttool.Call) (agenttool.Result, error) {
	takes := a.args
	var s Spec
	into := map[string]*string{argName: &s.Name, argDescription: &s.Description}
	if takes.Instructions {
		into[argInstructions] = &s.Instructions
	}
	if takes.Workdir {
		into[argWorkdir] = &s.Workdir
	}
	if len(takes.Kinds) > 0 {
		into[argKind] = &s.Kind
	}
	args, err := members(call.Args, slices.AppendSeq(slices.Collect(maps.Keys(takes.Extra)), maps.Keys(into)))
	if err != nil {
		return agenttool.Result{}, err
	}
	for name, raw := range args {
		if to := into[name]; to == nil {
			if s.Extra == nil {
				s.Extra = map[string]json.RawMessage{}
			}
			s.Extra[name] = raw
		} else if err := json.Unmarshal(raw, to); err != nil {
			return agenttool.Result{}, fmt.Errorf("%s: %w", name, err)
		}
	}
	kinds := slices.Sorted(maps.Keys(takes.Kinds))
	switch {
	case len(kinds) == 1 && s.Kind == "":
		s.Kind = kinds[0]
	case len(kinds) > 0 && !slices.Contains(kinds, s.Kind):
		return agenttool.Result{}, fmt.Errorf("kind %q: the kinds are %q", s.Kind, kinds)
	}
	got, err := a.create(ctx, s)
	if err != nil {
		return agenttool.Result{}, err
	}
	said := "Made the agent " + s.Name + ". It has run nothing: send it a message with " + toolSend + "."
	if got.Says != "" {
		said += "\n" + got.Says
	}
	return agenttool.Text(said), nil
}

func (a *Agents) closeTool(ctx context.Context, args closeArgs) (agenttool.Result, error) {
	said, err := a.close(ctx, args.Name, args.DropWork)
	if err != nil {
		return agenttool.Result{}, err
	}
	return agenttool.Text(said), nil
}
