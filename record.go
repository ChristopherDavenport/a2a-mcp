package a2amcp

// What a result says of the agent beside its text, for a client that keeps a
// record of its calls: in _meta, under mcpserver.RecordMetaKey, which no model
// reads.

import (
	"github.com/ChristopherDavenport/agenttool"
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

// Reached is the record beside a result: the agent the call reached, in A2A's
// own terms. Its JSON is the contract, for any harness. It crosses MCP as
// agenttool's mcpserver sends a record: {"ns": ReachedNS, "data": the JSON as a
// string} under mcpserver.RecordMetaKey in _meta.
//
// An agent_send that the agent took has one with a Relation, once for each
// message: with the call's MCP task where there is one, and a message to a task
// already working too. One that was refused, not sent, or of which it is not
// known whether the agent took it, has none. A cancel the agent took has one
// with Cancel: an agent_cancel's, and that of an MCP task that ends cancelled
// because its client cancelled it.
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
}

// RecordNS implements agenttool.Recordable.
func (Reached) RecordNS() string { return ReachedNS }

// took is res as the result of a message the agent took, on task when there is
// one.
func (ag *agent) took(res agenttool.Result, task a2a.TaskID, contextID string) agenttool.Result {
	res.Details = Reached{URL: ag.url, Task: string(task), Context: contextID, Relation: RelationSubsession}
	return res
}

// endpoint is the URL the client sends to, of those card lists, "" for none.
// a2a-go tells it to no one but a call's interceptors, which are fixed when the
// client is made; but a client takes a new card only when that lists its
// endpoint, so it is asked about each. The card it had is given back.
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
