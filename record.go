package a2amcp

// What a result says of the agent beside its text, for a client that keeps a
// record of its calls: in _meta, under mcpserver.RecordMetaKey, which no model
// reads.

import (
	"encoding/json"
	"slices"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agenttool/mcpserver"
	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2aclient"
)

// ReachedNS is the namespace of a [Reached] record.
const ReachedNS = "a2a-mcp:reached"

const (
	// RelationSubsession is the relation of the work a call gives an agent:
	// the caller's own, since giving the call up asks the agent to stop.
	RelationSubsession = "subsession"
	// CancelSent says that the agent was asked to cancel the task and took it.
	CancelSent = "sent"
)

// The most bytes an origin has as JSON, and the most origins of one record.
const (
	maxOrigin  = 512
	maxOrigins = 64
)

// Reached is the record beside a result: the agent the call reached, in A2A's
// own terms. Its JSON is the contract, for any harness. It crosses MCP as
// agenttool's mcpserver sends a record: {"ns": ReachedNS, "data": the JSON as a
// string} under mcpserver.RecordMetaKey in _meta. agenttool's mcpclient takes a
// record only of a namespace its host asked the server for, so such a host
// connects with mcpclient.WithRecords(a2amcp.ReachedNS), and has none without.
//
// An agent_send that the agent took has one with a Relation, once for each
// message: with the call's MCP task where there is one, and a message to a task
// already working too. One that was not sent, or of which it is not known whether
// the agent took it, has none. A cancel the agent took has one
// with Cancel: an agent_cancel's, and that of an MCP task that ends cancelled
// because its client cancelled it.
//
// An event and an agent_read's result have one that says whose words they give, by
// URL, Task and Context, since they are of no call that began the work. So has an
// agent's refusal of an agent_send, an agent_read or an agent_cancel, by URL, and by
// Task when the agent itself gave the task the call names: one that is followed, or
// was read before the message. It has no Relation, since the agent took no work.
//
// The record of a result or an event that gives an agent's words has the Origins
// the agent gave with them. That of the end of an MCP task has nothing else beside
// the ids, and is there only when there are some: the end is the agent_send's that
// began it, which said whom it reached.
type Reached struct {
	// URL is the endpoint the agent's client was made for, never a name the
	// agent gives itself: empty when the client given to [Agents.Add] is of
	// none of the endpoints its card lists.
	URL string `json:"url,omitempty"`
	// Task and Context are the agent's ids. An answer that is a message
	// alone has no task.
	Task    string `json:"task,omitempty"`
	Context string `json:"context,omitempty"`
	// Relation is [RelationSubsession] where the call gave the agent work.
	Relation string `json:"relation,omitempty"`
	// Cancel is [CancelSent] or empty.
	Cancel string `json:"cancel,omitempty"`
	// Origins say where the agent wrote the words, by its own word: what a
	// message or an artifact of its has under "agentturn.origin", each once and
	// as it came. They are not read here, and no result or event says one to a
	// model. One that is no JSON object, or over 512 bytes, is left out, and so
	// is any past the first 64.
	Origins []json.RawMessage `json:"origins,omitempty"`
}

// RecordNS implements agenttool.Recordable.
func (Reached) RecordNS() string { return ReachedNS }

// took is res as the result of a message the agent took, on task when there is
// one.
func (ag *agent) took(res agenttool.Result, task a2a.TaskID, contextID string) agenttool.Result {
	r, _ := res.Details.(Reached)
	r.Relation = RelationSubsession
	res.Details = r
	return ag.told(res, task, contextID)
}

// words is res, which gives the agent's words of a task to a call that did not
// begin its work, with a record that says whose they are.
func (ag *agent) words(res agenttool.Result, task a2a.TaskID, contextID string) agenttool.Result {
	r, _ := res.Details.(Reached)
	res.Details = r
	return ag.told(res, task, contextID)
}

// told is res, its record, where it has one, saying whose words res gives.
func (ag *agent) told(res agenttool.Result, task a2a.TaskID, contextID string) agenttool.Result {
	if r, ok := res.Details.(Reached); ok {
		r.URL, r.Task, r.Context = ag.url, string(task), contextID
		res.Details = r
	}
	return res
}

// saying is something an agent said, with its origin, nil for none.
type saying struct {
	text   string
	origin json.RawMessage
}

// originIn is the origin in the metadata of a message or an artifact, nil for
// none that is passed on.
func originIn(meta map[string]any) json.RawMessage {
	o, ok := meta[metaOrigin].(map[string]any)
	if !ok {
		return nil
	}
	raw, err := json.Marshal(o)
	if err != nil || len(raw) > maxOrigin {
		return nil
	}
	return raw
}

// from adds the origin of words that are on the page.
func (p *page) from(origin json.RawMessage) {
	has := func(o json.RawMessage) bool { return string(o) == string(origin) }
	if origin != nil && len(p.origins) < maxOrigins && !slices.ContainsFunc(p.origins, has) {
		p.origins = append(p.origins, origin)
	}
}

// wordsMeta is an event's _meta, the record of whose words it gives, with their
// origin, nil for none. f.mu is held.
func (f *follow) wordsMeta(origin json.RawMessage) map[string]any {
	r := Reached{URL: f.agent.url, Task: string(f.task.ID), Context: f.task.ContextID}
	if origin != nil {
		r.Origins = []json.RawMessage{origin}
	}
	data, err := json.Marshal(r)
	if err != nil {
		return nil
	}
	return map[string]any{mcpserver.RecordMetaKey: map[string]any{"ns": ReachedNS, "data": string(data)}}
}

// endpoint is the URL the client sends to, of those card lists, "" for none.
// a2a-go tells it to no one but a call's interceptors, which are fixed when the
// client is made; but a client takes a new card only when that lists its
// endpoint, so it is asked about each. The card it had is given back. A client
// that had none keeps card, since none can be taken away again; it is then as
// one made from card is, and of no other effect here: whether to stream is
// asked of the agent's card before the client's.
func endpoint(client *a2aclient.Client, card *a2a.AgentCard) string {
	had := client.Card()
	if had == nil {
		had = card
	}
	for _, i := range card.SupportedInterfaces {
		one := *had
		one.SupportedInterfaces = []*a2a.AgentInterface{i}
		if i != nil && client.UpdateCard(&one) == nil {
			_ = client.UpdateCard(had)
			return i.URL
		}
	}
	return ""
}
