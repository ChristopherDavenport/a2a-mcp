package a2amcp

// An approval is the harness's to decide, by a function it gives. Nothing of
// it goes through MCP: the call is in no result, no event and no question.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"slices"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
)

// Approval is one call of an agent's own tools that a task waits to be
// allowed. All but Agent is the agent's words.
type Approval struct {
	Agent, Task, Context string
	CallID, Name         string
	// Arguments is what the call runs with if it is allowed, as the agent
	// gave it: meant to be JSON, and not checked to be.
	Arguments json.RawMessage
	// Reason is why the agent asks.
	Reason string
}

// Decision answers one Approval.
type Decision struct {
	Approve bool
	// Note is said to the agent with the decision.
	Note string
	// By is who decided, "human", "policy" or "agent", and is sent only when
	// set. agentturn's front/a2a takes it only where its host lets the caller
	// say who decided, and else fails the task: leave it empty unless the
	// agent is known to take it.
	By string
}

// asks is the calls a status waits to be allowed. It is nil when a decision
// cannot be sent: not agentturn's form, a call with no id or name, or calls
// of the caller's own tools waiting too.
func asks(s a2a.TaskStatus) (calls []Approval) {
	if !approval(s) || s.Message == nil {
		return nil
	}
	if pending, _ := s.Message.Metadata[metaPending].([]any); len(pending) > 0 {
		return nil
	}
	listed, _ := s.Message.Metadata[metaEscalated].([]any)
	for _, l := range listed {
		m, _ := l.(map[string]any)
		id, _ := m["call_id"].(string)
		name, _ := m["name"].(string)
		if id == "" || name == "" {
			return nil
		}
		reason, _ := m["reason"].(string)
		calls = append(calls, Approval{CallID: id, Name: name, Arguments: arguments(m), Reason: reason})
	}
	return calls
}

// arguments is what a listed call runs with: a string as it is, any other value
// as its JSON, and empty where none is given.
func arguments(call map[string]any) json.RawMessage {
	v, given := call["arguments"]
	if text, ok := v.(string); ok || !given {
		return json.RawMessage(text)
	}
	var b bytes.Buffer
	e := json.NewEncoder(&b)
	// It is read by whoever decides: "&&" and "<" as they were written.
	e.SetEscapeHTML(false)
	// A value that was decoded from JSON is encoded.
	_ = e.Encode(v)
	return bytes.TrimSuffix(b.Bytes(), []byte("\n"))
}

// sameCalls reports whether b waits for the calls a did.
func sameCalls(a, b a2a.TaskStatus) bool {
	ids := func(s a2a.TaskStatus) (ids []string) {
		for _, c := range asks(s) {
			ids = append(ids, c.CallID)
		}
		slices.Sort(ids)
		return ids
	}
	of := ids(b)
	return len(of) > 0 && slices.Equal(of, ids(a))
}

// shown is a digest of what whoever decides a call is shown of what it does: its
// name and its arguments, as [Approval] has them.
func shown(c Approval) string {
	sum := sha256.Sum256(fmt.Appendf(nil, "%q %q", c.Name, c.Arguments))
	return hex.EncodeToString(sum[:16])
}

// sameListing reports whether b lists the calls a does, each by the same id and
// shown the same.
func sameListing(a, b a2a.TaskStatus) bool {
	of := func(s a2a.TaskStatus) (listed []string) {
		for _, c := range asks(s) {
			listed = append(listed, fmt.Sprintf("%q %s", c.CallID, shown(c)))
		}
		slices.Sort(listed)
		return listed
	}
	return slices.Equal(of(a), of(b))
}

// sameWait reports whether s waits for what asked did: the same calls to be
// allowed, in whatever message says so, or else, of a question, the same status.
func sameWait(asked, s a2a.TaskStatus) bool {
	if asks(asked) != nil {
		return sameListing(asked, s)
	}
	return sameStatus(asked, s)
}

// askLocked asks the harness about a wait it has not been asked about. The
// wait is from then on as a question answered: not a rest, and not asked
// again until the task is seen without it.
func (f *follow) askLocked() {
	if f.agent.set.opts.Approve == nil || f.over || f.dropped || f.asked != nil || asks(f.task.Status) == nil {
		return
	}
	status := f.task.Status
	ctx, withdraw := context.WithCancel(f.ctx)
	f.asked, f.withdraw = &status, withdraw
	msg := a2a.NewMessage(a2a.MessageRoleUser)
	msg.TaskID, msg.ContextID = f.task.ID, f.task.ContextID
	go f.ask(ctx, f.agent, &status, msg)
}

// ask asks the harness about each call of a wait, outside the lock, and
// sends its answers as one message. ctx is done once the task waits so no
// longer, and then nothing is sent.
func (f *follow) ask(ctx context.Context, ag *agent, asked *a2a.TaskStatus, msg *a2a.Message) {
	for _, call := range asks(*asked) {
		call.Agent, call.Task, call.Context = ag.name, string(msg.TaskID), msg.ContextID
		d, ok := ag.set.opts.Approve(ctx, call)
		if !ok || ctx.Err() != nil {
			msg.Parts = nil
			break
		}
		data := map[string]any{"type": approvalType, "call_id": call.CallID, "approve": d.Approve, "note": d.Note}
		if d.By != "" {
			data["by"] = d.By
		}
		msg.Parts = append(msg.Parts, a2a.NewDataPart(data))
	}
	var now a2a.TaskStatus
	if msg.Parts != nil {
		var read bool
		if now, read = f.look(ctx, ag, msg.TaskID); !read {
			return
		}
	}
	f.mu.Lock()
	current := ctx.Err() == nil
	// A decision is sent only for calls the task as just read lists, each as it
	// was shown, whatever the follow holds of it.
	if current && msg.Parts != nil && !sameListing(*asked, now) {
		f.unask(now)
		current = false
	}
	if current {
		// The wait as it was said last, which may be a message since.
		asked = f.asked
		f.withdraw = nil
		if msg.Parts == nil {
			// No decision: the follow ends saying that the task waits.
			f.finish("")
		} else {
			f.decided = asked
		}
	}
	f.mu.Unlock()
	if current && msg.Parts != nil {
		f.send(ag, asked, ag.addressed(f.ctx, msg))
	}
}

// unask withdraws the question that stands, of whose calls now, the task as
// just read, does not list each as it was shown. Only a reading of the wait
// decided last leaves such a question standing: any other is taken, and
// withdraws it. So now is what the task shows, and that decision is awaited.
// f.mu is held.
func (f *follow) unask(now a2a.TaskStatus) {
	f.withdraw()
	f.task.Status = now
	f.asked, f.withdraw = f.decided, nil
	f.await(f.asked, f.agent.set.opts.Wait)
}

// look reads the task before a decision on its wait is sent, so that a change
// of the wait that nothing told of is taken first and withdraws the question. A
// read that fails, or that is dropped because something was heard since it
// began, does not count, and the task is read again. It gives the status read
// and reports whether the task was read; when it was not and ctx is not done,
// the follow has ended.
func (f *follow) look(ctx context.Context, ag *agent, id a2a.TaskID) (a2a.TaskStatus, bool) {
	for began, pause := time.Now(), firstPoll; ; pause = min(2*pause, maxPoll) {
		if now, read := f.reread(ctx, ag, id); read {
			return now, true
		}
		if time.Since(began) >= ag.set.opts.LostAfter {
			f.giveUpAsking(ctx, lostUnread)
			return a2a.TaskStatus{}, false
		}
		select {
		case <-ctx.Done():
			return a2a.TaskStatus{}, false
		case <-time.After(pause):
		}
	}
}

// reread reads the task once. It gives the status read and reports whether what
// was read was taken.
func (f *follow) reread(ctx context.Context, ag *agent, id a2a.TaskID) (a2a.TaskStatus, bool) {
	rctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	mark := ag.set.begun()
	t, err := ag.get(rctx, id)
	if err != nil {
		return a2a.TaskStatus{}, false
	}
	rests, dropped := f.take(mark, t)
	if rests {
		f.settle()
	}
	return t.Status, !dropped
}

// send sends the decisions, again while they do not arrive and the task
// waits for them, and wakes the follow to see what comes of it. Nothing is
// sent again before the task has been read and shows the calls as decided.
func (f *follow) send(ag *agent, asked *a2a.TaskStatus, msg *a2a.Message) {
	opts := ag.set.opts
	began, pause := time.Now(), firstPoll
	// mayArrive is set once a send may have reached the agent.
	mayArrive := false
	for f.shows(asked) {
		mark := ag.set.begun()
		sctx, cancel := context.WithTimeout(f.ctx, opts.Wait)
		res, err := ag.client.SendMessage(sctx, sendRequest(msg))
		cancel()
		if err == nil {
			f.takeAnswer(mark, res)
			f.await(asked, opts.Wait)
			break
		}
		refused := errors.Is(err, a2a.ErrInvalidParams)
		mayArrive = mayArrive || !unsent(err)
		// It may have arrived, or the task have moved on: look before doing
		// more. A read that does not count is made again while the task shows
		// the wait.
		read := false
		var now a2a.TaskStatus
		for {
			select {
			case <-f.ctx.Done():
			case <-time.After(pause):
			}
			pause = min(2*pause, maxPoll)
			now, read = f.reread(f.ctx, ag, msg.TaskID)
			if read || refused || time.Since(began) >= opts.LostAfter || !f.shows(asked) {
				break
			}
		}
		// Each of these does nothing when the task waits so no longer.
		switch {
		case refused && read:
			f.giveUp(asked, lostRefused)
		case refused:
			f.giveUp(asked, lostRefusedUnread)
		case time.Since(began) < opts.LostAfter:
			// Sent again under the same rule as the first time.
			if read && !sameListing(*asked, now) {
				f.await(asked, opts.Wait)
				f.wakeUp()
				return
			}
		case read && mayArrive:
			// A read cannot show that a message will not arrive.
			f.giveUp(asked, lostMaybeSent)
		case read:
			f.giveUp(asked, lostUnsent)
		case mayArrive:
			f.giveUp(asked, lostUnsure)
		default:
			f.giveUp(asked, lostUnsentUnread)
		}
	}
	f.wakeUp()
}

// unsent reports whether err proves that nothing of a request left: no
// connection to the agent was made.
func unsent(err error) bool {
	var op *net.OpError
	return errors.As(err, &op) && op.Op == "dial"
}
