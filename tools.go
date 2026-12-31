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
	"strings"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/a2aproject/a2a-go/v2/a2a"
)

// The tools' names. A client may show them with no prefix.
const (
	toolAgents = "agents"
	toolSend   = "agent_send"
	toolRead   = "agent_read"
	toolCancel = "agent_cancel"
	toolCreate = "agent_create"
	toolClose  = "agent_close"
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

type readArgs struct {
	Agent string `json:"agent" desc:"The agent's name, as agents lists it."`
	Task  string `json:"task" desc:"The task's id, as a result gave it."`
	Wait  bool   `json:"wait,omitempty" desc:"Wait a while for the task to end or to ask something, and answer then. If it still works after that, read it again. Not for an answer that follows by itself."`
}

func (a *sendArgs) UnmarshalJSON(b []byte) error {
	type plain sendArgs
	return known(b, (*plain)(a), "agent, input, files (each with name, media_type and data), context, task and refers_to")
}

func (a *taskArgs) UnmarshalJSON(b []byte) error {
	type plain taskArgs
	return known(b, (*plain)(a), "agent and task")
}

func (a *readArgs) UnmarshalJSON(b []byte) error {
	type plain readArgs
	return known(b, (*plain)(a), "agent, task and wait")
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
	// A call that only reads is run again when its harness was cut off.
	again := agenttool.WithReplay(func(context.Context, json.RawMessage) agenttool.Replay { return agenttool.ReplaySafe })
	tools := []agenttool.Tool{
		agenttool.New(toolAgents, "List the agents, with what each says it does.", a.list, reads, again),
		agenttool.New(toolSend, "Send a message to an agent: new work, an answer to its question, or more for a task still working. "+
			"Work that takes long goes on as a task.", a.send, acts),
		agenttool.New(toolRead, "Show a task's state, what the agent says and what it made, also after it ended.", a.read, reads, again),
		agenttool.New(toolCancel, "Ask an agent to cancel a task.", a.cancel, acts),
	}
	if a.opts.Maker != nil {
		tools = append(tools, a.makingTools()...)
	}
	return tools
}

func (a *Agents) list(context.Context, agenttool.NoArgs) (agenttool.Result, error) {
	busy := a.busy()
	a.mu.Lock()
	defer a.mu.Unlock()
	names := slices.AppendSeq(slices.Collect(maps.Keys(a.agents)), maps.Keys(a.made))
	slices.Sort(names)
	if len(names) == 0 {
		return agenttool.Text("There are no agents."), nil
	}
	var p page
	var idle []string
	for _, name := range slices.Compact(names) {
		m, ag := a.made[name], a.agents[name]
		if m != nil && m.unstarted() {
			if idle = append(idle, name); len(idle) > maxUnstarted {
				continue
			}
		}
		if m == nil {
			p.note("agent " + strconv.Quote(name))
		} else {
			p.note("agent " + strconv.Quote(name) + ", for " + strconv.Quote(m.entry.Spec.Description) + ": " + m.state(busy[name]))
		}
		if ag != nil {
			p.quote(cardText(ag.card))
		}
	}
	if len(idle) > maxUnstarted {
		p.note(fmt.Sprintf("%d more of yours are not started; a message to one does that: %s", len(idle)-maxUnstarted, strings.Join(idle[maxUnstarted:], ", ")))
	}
	return p.result(false), nil
}

// busy are the made agents that say they are, asked with nothing locked.
func (a *Agents) busy() map[string]bool {
	asks := map[string]func() bool{}
	a.mu.Lock()
	for name, m := range a.made {
		if m.m != nil && m.m.Busy != nil {
			asks[name] = m.m.Busy
		}
	}
	a.mu.Unlock()
	busy := map[string]bool{}
	for name, ask := range asks {
		busy[name] = ask()
	}
	return busy
}

func (a *Agents) send(ctx context.Context, args sendArgs) (agenttool.Result, error) {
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
	ag, err := a.reach(ctx, args.Agent)
	if err != nil {
		return agenttool.Result{}, err
	}
	if err := ag.owns(args.Context, append(args.RefersTo, args.Task)...); err != nil {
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
	mark := ag.set.begun()
	t, err := ag.get(ctx, msg.TaskID)
	ag.learned(mark, msg.TaskID, t, err)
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
	free, err := ag.place(true)
	if err != nil {
		return agenttool.Result{}, err
	}
	fresh, chosen := msg.ContextID == "" && msg.TaskID == "", ""
	if fresh && ag.newContext != nil {
		chosen = ag.newContext()
		msg.ContextID = chosen
		ag.began(chosen, "")
	}
	f := newFollow(ag, asked)
	f.free, f.about = free, firstLine(partsText(msg.Parts, "\n", nil))
	if ag.preface != "" && fresh {
		msg.Parts = slices.Insert(msg.Parts, 0, a2a.NewTextPart(ag.preface))
	}
	reply, err := f.open(ctx, sendRequest(ag.addressed(ctx, msg)))
	switch {
	case err != nil:
		if !f.isDropped() {
			free()
			if chosen != "" {
				ag.unbegun(chosen)
			}
		}
		return ag.untaken(msg, err), nil
	case reply != nil:
		free()
		ag.began(reply.ContextID, reply.TaskID)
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
	mark := ag.set.begun()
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
			f.observe(mark, r)
		} else if err := checkIDs(string(r.ID), r.ContextID); err != nil {
			return ag.refused(msg.TaskID, true, msg.ContextID, "", err), nil
		} else {
			f = ag.followTask(ctx, mark, r, nil, msg)
		}
		// Without the extension's mark the agent may have taken the message
		// for the answer to a question it had just asked, and works on with
		// nothing following it.
		if q := f.question(); q != nil && !ag.extended() && checkIDs(string(r.ID), r.ContextID) == nil {
			f = ag.followTask(ctx, mark, r, q, msg)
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
		res = agenttool.Text(head + "\nThe task has not ended. Read it with " + toolRead + "; wait: true has it answer at the end.")
	case f.handed.Swap(true):
		res = agenttool.Text(head + "\nSent. The answer comes with the task already running.")
	default:
		// The first of the two lines is stable: clients read it.
		res = agenttool.Text(head + "\nThe answer follows when the task ends or waits.\nIt comes by itself: do not wait for it with " + toolRead + ".")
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

func (a *Agents) read(ctx context.Context, args readArgs) (agenttool.Result, error) {
	ag, id, err := a.task(taskArgs{Agent: args.Agent, Task: args.Task})
	if err != nil {
		return agenttool.Result{}, err
	}
	f := ag.following(id)
	mark := ag.set.begun()
	t, err := ag.get(ctx, id)
	ag.learned(mark, id, t, err)
	if err != nil {
		return ag.refused(id, f != nil, "", "", err), nil
	}
	if !args.Wait || rests(t.Status.State) && f == nil {
		return ag.words(taskResult(ag.name, t, nil, 0, nil), t.ID, t.ContextID), nil
	}
	if f == nil {
		f = ag.followTask(ctx, mark, t, nil, &a2a.Message{})
	}
	return ag.atEnd(ctx, f, t)
}

// atEnd is the task of f read again once f is over, or after Options.Wait: with
// what the agent said meanwhile, which a client that takes neither MCP tasks nor
// events is told by nothing else. t is what was read of the task before.
func (ag *agent) atEnd(ctx context.Context, f *follow, t *a2a.Task) (agenttool.Result, error) {
	select {
	case <-f.done:
	case <-time.After(ag.set.opts.Wait):
	case <-ctx.Done():
		return agenttool.Result{}, errors.New("the call was cancelled while it waited; the task goes on")
	}
	f.mu.Lock()
	said, left, lost := slices.Clone(f.said), f.left, f.lost
	f.mu.Unlock()
	if lost != "" {
		return failure(line(ag.name, t.ID, "lost", t.ContextID) + "\n" + lost), nil
	}
	now, err := ag.get(ctx, t.ID)
	if err != nil {
		return ag.refused(t.ID, true, t.ContextID, "", err), nil
	}
	return ag.words(taskResult(ag.name, now, said, left, nil), now.ID, now.ContextID), nil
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
	if args.Task == "" {
		return nil, "", errors.New("task is empty")
	}
	if err := checkIDs(args.Task); err != nil {
		return nil, "", err
	}
	ag, err := a.agent(args.Agent)
	if err != nil {
		return nil, "", err
	}
	return ag, a2a.TaskID(args.Task), ag.owns("", args.Task)
}
