package a2amcp

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/a2aproject/a2a-go/v2/a2a"
)

// The tools' names. A client may show them with no prefix.
const (
	toolAgents = "agents"
	toolSend   = "agent_send"
	toolRead   = "agent_read"
	toolCancel = "agent_cancel"
)

// The most files a message has, and the most bytes in them all, which fit as
// base64 in the 16 MiB the MCP Go SDK reads of a message.
const (
	maxFiles     = 10
	maxFileBytes = 8 << 20
)

type sendArgs struct {
	Agent    string    `json:"agent" desc:"The agent's name, as agents lists it."`
	Input    string    `json:"input" desc:"The message. With a task that asked a question, the answer."`
	Files    []fileArg `json:"files,omitempty" desc:"Files to send with the message: at most 10, and 8 MiB in all."`
	Context  string    `json:"context,omitempty" desc:"A conversation with the agent to go on with, as a result gave it. Without it the agent starts fresh."`
	Task     string    `json:"task,omitempty" desc:"A task that has not ended, to answer its question or to add to its work. Its id is in the result of the call that began it, so wait for that result; without task a message is separate work the agent does not connect."`
	RefersTo []string  `json:"refers_to,omitempty" desc:"Ids of finished tasks the message is about."`
}

type fileArg struct {
	Name      string `json:"name,omitempty" desc:"The file's name."`
	MediaType string `json:"media_type,omitempty" desc:"Its media type, such as image/png."`
	Data      string `json:"data" desc:"Its bytes, as base64."`
}

type taskArgs struct {
	Agent string `json:"agent" desc:"The agent's name, as agents lists it."`
	Task  string `json:"task" desc:"The task's id, as a result gave it."`
}

func (a *sendArgs) UnmarshalJSON(b []byte) error {
	type plain sendArgs
	return known(b, (*plain)(a), "agent, input, files (each with name, media_type and data), context, task and refers_to")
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
	// Destructive is MCP's default for a tool that does not say.
	acts := agenttool.WithAnnotations(agenttool.Annotations{Destructive: true, OpenWorld: true})
	return []agenttool.Tool{
		agenttool.New(toolAgents, "List the agents, with what each says it does.", a.list, reads),
		agenttool.New(toolSend, "Send a message to an agent: new work, an answer to its question, or more for a task still working. "+
			"Work that takes long goes on as a task.", a.send, acts),
		agenttool.New(toolRead, "Show a task's state, what the agent says and what it made, also after it ended.", a.read, reads),
		agenttool.New(toolCancel, "Ask an agent to cancel a task.", a.cancel, acts),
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
	files, err := fileParts(args.Files)
	if err != nil {
		return agenttool.Result{}, err
	}
	msg := a2a.NewMessage(a2a.MessageRoleUser, append([]*a2a.Part{a2a.NewTextPart(args.Input)}, files...)...)
	msg.ContextID, msg.TaskID = args.Context, a2a.TaskID(args.Task)
	for _, id := range args.RefersTo {
		msg.ReferenceTasks = append(msg.ReferenceTasks, a2a.TaskID(id))
	}
	if msg.TaskID == "" {
		return ag.begin(ctx, msg, nil)
	}

	// A message to a task: what the task is decides what may be sent.
	known := ag.following(msg.TaskID) != nil
	t, err := ag.get(ctx, msg.TaskID)
	ag.learned(msg.TaskID, t, err)
	if err != nil {
		return ag.refused(msg.TaskID, known, msg.ContextID, "The message was not sent.", err), nil
	}
	state := t.Status.State
	head := line(ag.name, t.ID, stateWord(state), t.ContextID)
	switch {
	case state.Terminal():
		return failure(head + fmt.Sprintf("\nThe task has ended, and nothing was sent. For more work, use "+toolSend+" without task, with context %q and refers_to [%q].", t.ContextID, t.ID)), nil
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
	f := ag.following(msg.TaskID)
	if f == nil && asked != nil {
		return ag.begin(ctx, msg, asked)
	}
	return ag.join(ctx, f, msg)
}

// fileParts is files as parts of a message. No error holds any of the bytes.
func fileParts(files []fileArg) (parts []*a2a.Part, err error) {
	if len(files) > maxFiles {
		return nil, fmt.Errorf("%d files are more than the %d a message may have; nothing was sent", len(files), maxFiles)
	}
	size := 0
	for i, file := range files {
		data, err := base64.StdEncoding.DecodeString(file.Data)
		switch size += len(data); {
		case err != nil:
			return nil, fmt.Errorf("the data of file %d is not base64; nothing was sent", i+1)
		case len(data) == 0:
			// An agent on a2a-go 0.3 refuses a message with one, as a parse error.
			which := fmt.Sprintf("file %d", i+1)
			if file.Name != "" {
				which += " (" + strconv.Quote(cut(file.Name, maxID)) + ")"
			}
			return nil, fmt.Errorf("%s is empty; send the message without it. Nothing was sent", which)
		case size > maxFileBytes:
			return nil, fmt.Errorf("the files have more than %d MiB in all; nothing was sent", maxFileBytes>>20)
		}
		part := a2a.NewRawPart(data)
		part.Filename, part.MediaType = file.Name, file.MediaType
		parts = append(parts, part)
	}
	return parts, nil
}

// begin sends msg, which answers the question asked when there is one, and
// follows the task the agent names.
func (ag *agent) begin(ctx context.Context, msg *a2a.Message, asked *a2a.TaskStatus) (agenttool.Result, error) {
	f := newFollow(ag, asked)
	f.about = firstLine(partsText(msg.Parts, "\n", nil))
	reply, err := f.open(ctx, sendRequest(ag.addressed(ctx, msg)))
	switch {
	case err != nil:
		return ag.untaken(msg, err), nil
	case reply != nil:
		return ag.took(replyResult(ag.name, msg.TaskID, reply), msg.TaskID, reply.ContextID), nil
	}
	return handBack(ctx, f), nil
}

// join sends msg to a task at work, whose end carries the answer: f follows
// it, or nothing does and f is nil. Its follow then begins with the reply and
// not with the message's stream, on which an agent of 0.3 is silent until the
// task's next event.
func (ag *agent) join(ctx context.Context, f *follow, msg *a2a.Message) (agenttool.Result, error) {
	sctx, cancel := context.WithTimeout(ctx, ag.set.opts.Wait)
	defer cancel()
	res, err := ag.client.SendMessage(sctx, sendRequest(ag.addressed(ctx, msg)))
	if err != nil {
		return ag.untaken(msg, err), nil
	}
	switch r := res.(type) {
	case *a2a.Message:
		if err := checkIDs(string(r.TaskID), r.ContextID); err != nil {
			return ag.refused(msg.TaskID, true, msg.ContextID, "", err), nil
		}
		return ag.took(replyResult(ag.name, msg.TaskID, r), msg.TaskID, r.ContextID), nil
	case *a2a.Task:
		if f != nil {
			f.observe(r)
		} else if err := checkIDs(string(r.ID), r.ContextID); err != nil {
			return ag.refused(msg.TaskID, true, msg.ContextID, "", err), nil
		} else {
			f = ag.followTask(ctx, r, nil, msg)
		}
		// Without the extension's mark the agent may have taken the message
		// for the answer to a question it had just asked, and works on with
		// nothing following it.
		if q := f.question(); q != nil && !ag.extended() && checkIDs(string(r.ID), r.ContextID) == nil {
			f = ag.followTask(ctx, r, q, msg)
		}
	}
	return handBack(ctx, f), nil
}

// untaken is the result of a message whose send failed. Only the agent's own
// answer says that it did not take it. A task the message names is the agent's,
// which gave it when it was read before the send.
func (ag *agent) untaken(msg *a2a.Message, err error) agenttool.Result {
	what := "The message was not taken."
	if !answered(err) {
		what = "It is not known whether the agent took the message."
		if msg.TaskID != "" {
			what += " " + toolRead + " shows the task."
		}
	}
	return ag.refused(msg.TaskID, true, msg.ContextID, what, err)
}

// handBack is the result of a send that named a task: its end, when it has
// ended or waits already, else the follow as the call's MCP task, once, for
// a client that takes tasks.
func handBack(ctx context.Context, f *follow) agenttool.Result {
	head := f.head()
	_, takes := agenttool.TasksFrom(ctx)
	var res agenttool.Result
	switch {
	case f.isOver():
		res = f.result()
	case !takes:
		res = agenttool.Text(head + "\nThe task has not ended. Read it with " + toolRead + ".")
	case f.handed.Swap(true):
		res = agenttool.Text(head + "\nSent. The answer comes with the task already running.")
	default:
		res = agenttool.Text(head + "\nThe answer follows when the task ends or waits.")
		res.Task = f
	}
	task, contextID := f.ids()
	ag, _ := f.reach()
	return ag.took(res, task, contextID)
}

// head is the line a result of a task still followed begins with.
func (f *follow) head() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := line(f.agent.name, f.task.ID, stateWord(f.task.Status.State), f.task.ContextID)
	if approval(f.task.Status) {
		s += "; it waits for an approval"
	}
	return s
}

func (a *Agents) read(ctx context.Context, args taskArgs) (agenttool.Result, error) {
	ag, id, err := a.task(args)
	if err != nil {
		return agenttool.Result{}, err
	}
	known := ag.following(id) != nil
	t, err := ag.get(ctx, id)
	ag.learned(id, t, err)
	if err != nil {
		return ag.refused(id, known, "", "", err), nil
	}
	return ag.words(taskResult(ag.name, t, nil, 0, nil), t.ID, t.ContextID), nil
}

func (a *Agents) cancel(ctx context.Context, args taskArgs) (agenttool.Result, error) {
	ag, id, err := a.task(args)
	if err != nil {
		return agenttool.Result{}, err
	}
	known := ag.following(id) != nil
	t, err := ag.cancel(ctx, id)
	if err != nil {
		return ag.refused(id, known, "", "The task was not cancelled.", err), nil
	}
	res := agenttool.Text(line(ag.name, t.ID, stateWord(t.Status.State), t.ContextID) + "\nThe agent took the cancel; the state is what it says.")
	res.Details = Reached{URL: ag.url, Task: string(t.ID), Context: t.ContextID, Cancel: CancelSent}
	return res, nil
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
