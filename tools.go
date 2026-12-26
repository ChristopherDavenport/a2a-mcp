package a2amcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/a2aproject/a2a-go/v2/a2a"
)

type sendArgs struct {
	Agent    string   `json:"agent" desc:"The agent's name, as agents lists it."`
	Input    string   `json:"input" desc:"The message. With a task that asked a question, the answer."`
	Context  string   `json:"context,omitempty" desc:"A conversation with the agent to go on with, as a result gave it. Without it the agent starts fresh."`
	Task     string   `json:"task,omitempty" desc:"A task that has not ended, to answer its question or to add to its work. Its id is in the result of the send that began it, so wait for that result; without task a message is separate work the agent does not connect."`
	RefersTo []string `json:"refers_to,omitempty" desc:"Ids of finished tasks the message is about."`
}

// notTaken is said before the agent's own refusal of a message.
const notTaken = "The message was not taken."

type taskArgs struct {
	Agent string `json:"agent" desc:"The agent's name, as agents lists it."`
	Task  string `json:"task" desc:"The task's id, as a result gave it."`
}

func (a *sendArgs) UnmarshalJSON(b []byte) error {
	type plain sendArgs
	return known(b, (*plain)(a), "agent, input, context, task and refers_to")
}

func (a *taskArgs) UnmarshalJSON(b []byte) error {
	type plain taskArgs
	return known(b, (*plain)(a), "agent and task")
}

// known decodes a tool's arguments, refusing one the tool does not have: one
// ignored, a conversation's name for a context among them, sends the message
// where the caller did not mean it to go.
func known(b []byte, args any, names string) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err := d.Decode(args); err != nil {
		return fmt.Errorf("%w; the arguments are %s", err, names)
	}
	return nil
}

func (a *Agents) tools() []agenttool.Tool {
	reads := agenttool.WithAnnotations(agenttool.Annotations{ReadOnly: true, OpenWorld: true})
	return []agenttool.Tool{
		agenttool.New("agents", "List the agents, with what each says it does.", a.list, reads),
		agenttool.New("send", "Send a message to an agent: new work, an answer to its question, or more for a task still working. "+
			"Work that takes long goes on as a task.", a.send),
		agenttool.New("read", "Show a task's state, what the agent says and what it made, also after it ended.", a.read, reads),
		agenttool.New("cancel", "Ask an agent to cancel a task.", a.cancel),
	}
}

func (a *Agents) list(context.Context, agenttool.NoArgs) (agenttool.Result, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.agents) == 0 {
		return agenttool.Text("There are no agents."), nil
	}
	var p page
	for _, name := range slices.Sorted(maps.Keys(a.agents)) {
		p.note("agent " + strconv.Quote(name))
		p.quote(cardText(a.agents[name].card))
	}
	return p.result(false), nil
}

func (a *Agents) send(ctx context.Context, args sendArgs) (agenttool.Result, error) {
	ag, err := a.agent(args.Agent)
	if err != nil {
		return agenttool.Result{}, err
	}
	if args.Input == "" {
		return agenttool.Result{}, errors.New("input is empty")
	}
	if err := checkIDs(append([]string{args.Context, args.Task}, args.RefersTo...)...); err != nil {
		return agenttool.Result{}, err
	}
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart(args.Input))
	msg.ContextID, msg.TaskID = args.Context, a2a.TaskID(args.Task)
	for _, id := range args.RefersTo {
		msg.ReferenceTasks = append(msg.ReferenceTasks, a2a.TaskID(id))
	}
	if msg.TaskID == "" {
		return ag.begin(ctx, msg, nil)
	}

	// A message to a task: what the task is decides what may be sent.
	t, err := ag.get(ctx, msg.TaskID)
	ag.learned(msg.TaskID, t, err)
	if err != nil {
		return refused(ag.name, msg.TaskID, msg.ContextID, "The message was not sent.", err), nil
	}
	state := t.Status.State
	head := line(ag.name, t.ID, stateWord(state), t.ContextID)
	switch {
	case state.Terminal():
		return failure(head + fmt.Sprintf("\nThe task has ended, and nothing was sent. For more work, send without task, with context %q and refers_to [%q].", t.ContextID, t.ID)), nil
	case approval(t.Status):
		return failure(head + "\nThe task waits for an approval or a sign-in, which a message does not give. Nothing was sent."), nil
	}
	if msg.ContextID == "" {
		msg.ContextID = t.ContextID
	}
	// The message answers the question the task waits on, or adds to its
	// work.
	var asked *a2a.TaskStatus
	if state == a2a.TaskStateInputRequired {
		asked = &t.Status
	} else if ag.extended() {
		msg.SetMeta(metaSteer, true)
	}
	// A follow still running after the read above takes the answer too.
	if f := ag.following(msg.TaskID); f != nil {
		return ag.join(ctx, f, msg)
	}
	return ag.begin(ctx, msg, asked)
}

// begin sends msg, which answers the question asked when there is one, and
// follows the task the agent names.
func (ag *agent) begin(ctx context.Context, msg *a2a.Message, asked *a2a.TaskStatus) (agenttool.Result, error) {
	f := newFollow(ag, asked)
	reply, err := f.open(ctx, sendRequest(msg))
	switch {
	case err != nil:
		return refused(ag.name, msg.TaskID, msg.ContextID, notTaken, err), nil
	case reply != nil:
		return replyResult(ag.name, msg.TaskID, reply), nil
	}
	return handBack(ctx, f), nil
}

// join sends msg to a task already followed, whose end carries the answer.
func (ag *agent) join(ctx context.Context, f *follow, msg *a2a.Message) (agenttool.Result, error) {
	sctx, cancel := context.WithTimeout(ctx, ag.set.opts.Wait)
	defer cancel()
	res, err := ag.client.SendMessage(sctx, sendRequest(msg))
	if err != nil {
		return refused(ag.name, msg.TaskID, msg.ContextID, notTaken, err), nil
	}
	switch r := res.(type) {
	case *a2a.Message:
		if err := checkIDs(string(r.TaskID), r.ContextID); err != nil {
			return refused(ag.name, msg.TaskID, msg.ContextID, "", err), nil
		}
		return replyResult(ag.name, msg.TaskID, r), nil
	case *a2a.Task:
		f.observe(r)
		// Without the extension's mark the agent may have taken the message
		// for the answer to a question it had just asked, and works on with
		// nothing following it.
		if q := f.question(); q != nil && !ag.extended() && checkIDs(string(r.ID), r.ContextID) == nil {
			f = ag.followTask(ctx, r, q)
		}
	}
	return handBack(ctx, f), nil
}

// handBack is the result of a send that named a task: its end, when it has
// ended or waits already, else the follow as the call's MCP task, once, for
// a client that takes tasks.
func handBack(ctx context.Context, f *follow) agenttool.Result {
	if f.isOver() {
		return f.result()
	}
	st, _ := f.State(ctx)
	_, takes := agenttool.TasksFrom(ctx)
	switch {
	case !takes:
		return agenttool.Text(st.Message + "\nThe task has not ended. Read it with read.")
	case f.handed.Swap(true):
		return agenttool.Text(st.Message + "\nSent. The answer comes with the task already running.")
	}
	res := agenttool.Text(st.Message + "\nThe answer follows when the task ends or waits.")
	res.Task = f
	return res
}

func (a *Agents) read(ctx context.Context, args taskArgs) (agenttool.Result, error) {
	ag, id, err := a.task(args)
	if err != nil {
		return agenttool.Result{}, err
	}
	t, err := ag.get(ctx, id)
	ag.learned(id, t, err)
	if err != nil {
		return refused(ag.name, id, "", "", err), nil
	}
	return taskResult(ag.name, t, nil, nil), nil
}

func (a *Agents) cancel(ctx context.Context, args taskArgs) (agenttool.Result, error) {
	ag, id, err := a.task(args)
	if err != nil {
		return agenttool.Result{}, err
	}
	t, err := ag.cancel(ctx, id)
	if err != nil {
		return refused(ag.name, id, "", "The task was not cancelled.", err), nil
	}
	return agenttool.Text(line(ag.name, t.ID, stateWord(t.Status.State), t.ContextID) + "\nThe agent took the cancel; the state is what it says."), nil
}

func (a *Agents) task(args taskArgs) (*agent, a2a.TaskID, error) {
	ag, err := a.agent(args.Agent)
	if err != nil {
		return nil, "", err
	}
	if args.Task == "" {
		return nil, "", errors.New("task is empty")
	}
	return ag, a2a.TaskID(args.Task), checkIDs(args.Task)
}
