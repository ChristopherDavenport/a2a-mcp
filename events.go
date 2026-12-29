package a2amcp

// What an agent says to its caller while it works, and an artifact its task
// goes on after, are MCP events: a copy of what the result holds, which a
// client may read before the result or after. The end, a question and an
// approval are the MCP task's.

import (
	"cmp"
	"encoding/json"
	"time"

	"github.com/ChristopherDavenport/agenttool/mcpserver"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// The event types.
const (
	// MessageEvent is something an agent said while working. Its data
	// has agent, task, context and text.
	MessageEvent = "a2a.message"
	// ArtifactEvent is an artifact that is whole, told when its task goes
	// on after it: before the next message or whole artifact, or after a
	// second. One the task ends or waits with is in the result alone. Its
	// data has agent, task, context, artifact and text. For a client that
	// polls them the result names such an artifact and does not repeat it.
	ArtifactEvent = "a2a.artifact"

	// relatedTask is MCP's name in _meta for the MCP task a message is about.
	relatedTask = "io.modelcontextprotocol/related-task"
)

const eventSchema = `{"type":"object","properties":{"agent":{"type":"string"},"task":{"type":"string"},"context":{"type":"string"},"artifact":{"type":"string"},"text":{"type":"string"}},"required":["agent","task","text"]}`

func (a *Agents) addEvents(s *mcp.Server) (map[string]*mcpserver.EventType, error) {
	events, err := mcpserver.AddEvents(s, mcpserver.EventsOptions{DefaultNextPoll: cmp.Or(a.opts.PollInterval, time.Second)})
	if err != nil {
		return nil, err
	}
	types := map[string]*mcpserver.EventType{}
	for _, def := range []mcpserver.EventDef{
		{Name: MessageEvent, Description: "What an agent says while it works on a task of yours. The text is the agent's own."},
		{
			Name: ArtifactEvent, Description: "An artifact an agent made while its task went on, the text the agent's own. " +
				"An early artifact comes from agents that stream and mark the last chunk.",
			// Match runs for each event a poll gives out, and for no other.
			Match: func(mcpserver.EventContext, mcpserver.Event, json.RawMessage) bool {
				a.polled.Store(true)
				return true
			},
		},
	} {
		def.EmitOnly, def.PayloadSchema = true, json.RawMessage(eventSchema)
		if types[def.Name], err = events.Register(def); err != nil {
			return nil, err
		}
	}
	return types, nil
}

// emit tells one thing of the follow's task, thing naming it within the task
// the same each time it is told. origin is that of what it says, nil for none.
// f.mu is held. It never waits on a client.
func (f *follow) emit(name, thing string, data map[string]any, origin json.RawMessage) {
	data["agent"], data["task"], data["context"] = f.agent.name, string(f.task.ID), f.task.ContextID
	raw, err := json.Marshal(data)
	if err != nil {
		return
	}
	// An event that does not fit its schema is a fault here, and the task's
	// result still comes.
	meta := f.wordsMeta(origin)
	if meta == nil {
		meta = map[string]any{}
	}
	meta[relatedTask] = map[string]any{"taskId": f.handle(f.task.ID)}
	_ = f.agent.set.events[name].Emit(mcpserver.Event{ID: f.agent.name + "/" + string(f.task.ID) + "/" + thing, Data: raw, Meta: meta})
}
