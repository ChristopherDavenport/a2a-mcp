package a2amcp

// A follow is one stretch of one A2A task's work, from a message until the
// task ends or waits. It reads the task by its stream, takes a lost stream
// up again with subscribe, and reads the task at growing pauses when that
// fails or there is no streaming. It gives the task up as lost when the
// agent no longer knows it, when reads fail for Options.LostAfter, or when
// the agent is forgotten, and gives up on an answer the task has still not
// taken after Options.Wait. It is the agenttool.Task of the MCP task.

import (
	"cmp"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/a2aproject/a2a-go/v2/a2a"
)

// maxSaid is how many of the things said while working are kept.
const maxSaid = 50

// readTimeout bounds one read of a task by a follow.
const readTimeout = 30 * time.Second

// Why a task is followed no longer.
const (
	lostUnknown   = "The agent no longer knows the task."
	lostContact   = "Contact with the agent was lost: the task could not be read for %s. It may still be running there."
	lostForgotten = "The agent was removed from this server, which follows the task no longer. It was not cancelled and may still be running."
	// lostUnanswered is said of a task that is as it was: its line keeps the
	// state.
	lostUnanswered = "The agent did not take the answer: the task still waits."
)

type follow struct {
	agent *agent
	// stop ends the following.
	stop context.CancelFunc
	done chan struct{}

	mu sync.Mutex
	// task is what is known of the task.
	task a2a.Task
	// lost says why the task is followed no longer, "" while it is not so.
	lost string
	// over is set once, as done is closed; nothing changes after.
	over             bool
	created, updated time.Time
	// handed is set when the client was given the follow's MCP task.
	handed atomic.Bool
	// asked is the question this follow's message answers, until the task is
	// seen without it: one read or sent as it was stored still holds it.
	asked *a2a.TaskStatus
	// said is what the agent said while working, heard naming the last.
	said  []string
	heard string
	// told is the text of each artifact an event has told.
	told map[a2a.ArtifactID]string
}

func newFollow(ag *agent, asked *a2a.TaskStatus) *follow {
	now := time.Now()
	return &follow{
		agent: ag, done: make(chan struct{}), created: now, updated: now, asked: asked,
		told: map[a2a.ArtifactID]string{},
	}
}

// opened is the first thing an agent gave to a message: a message as the
// whole answer, or nothing, the task being followed.
type opened struct {
	reply *a2a.Message
	err   error
}

// open sends req and returns once the agent has answered with a message,
// which is returned, or named a task, which is then followed.
func (f *follow) open(ctx context.Context, req *a2a.SendMessageRequest) (*a2a.Message, error) {
	// The following outlives the call that began it.
	fctx, stop := context.WithCancel(context.WithoutCancel(ctx))
	f.stop = stop
	first := make(chan opened, 1)
	forgotten := context.AfterFunc(f.agent.alive, func() { f.lose(lostForgotten) })
	go func() {
		defer forgotten()
		f.run(fctx, req, first)
	}()
	wctx, cancel := context.WithTimeout(ctx, f.agent.set.opts.Wait)
	defer cancel()
	select {
	case o := <-first:
		return o.reply, o.err
	case <-wctx.Done():
		err := fmt.Errorf("the agent did not answer within %s", f.agent.set.opts.Wait)
		if ctx.Err() != nil {
			err = errors.New("the call was cancelled before the agent answered")
		}
		err = fmt.Errorf("%w; nothing is known of what it did with the message", err)
		f.lose(err.Error())
		return nil, err
	}
}

func (f *follow) run(ctx context.Context, req *a2a.SendMessageRequest, first chan<- opened) {
	defer f.stop()
	named := false
	for ev, err := range f.agent.stream(ctx, req) {
		if !named {
			if err != nil {
				first <- opened{err: err}
				return
			}
			if m, ok := ev.(*a2a.Message); ok {
				first <- opened{reply: m, err: checkIDs(string(m.TaskID), m.ContextID)}
				return
			}
			info := ev.TaskInfo()
			if info.TaskID == "" {
				first <- opened{err: errors.New("the agent answered with neither a message nor a task")}
				return
			}
			if err := checkIDs(string(info.TaskID), info.ContextID); err != nil {
				first <- opened{err: err}
				return
			}
			named = true
			if f.absorb(ev) {
				f.settle()
			} else {
				f.register()
			}
			// However long the stream is silent, an answer not taken is not
			// waited for past Wait.
			defer time.AfterFunc(time.Until(f.created.Add(f.agent.set.opts.Wait)), f.giveUp).Stop()
			first <- opened{}
		} else if err != nil || f.absorb(ev) {
			break
		}
	}
	if !named {
		first <- opened{err: errors.New("the agent ended without answering")}
		return
	}
	f.follow(ctx)
}

// follow goes on with a task whose first stream has ended.
func (f *follow) follow(ctx context.Context) {
	ag := f.agent
	pause := firstPoll
	id := f.id()
	// failing is when reads of the task began to fail, zero while they do
	// not.
	var failing time.Time
	for !f.resting() && ctx.Err() == nil {
		if ag.streams() {
			for ev, err := range ag.client.SubscribeToTask(ctx, &a2a.SubscribeToTaskRequest{ID: id}) {
				if err != nil {
					break
				}
				failing = time.Time{}
				if f.absorb(ev) {
					break
				}
			}
		}
		if f.resting() {
			break
		}
		rctx, cancel := context.WithTimeout(ctx, readTimeout)
		t, err := ag.get(rctx, id)
		cancel()
		switch {
		case errors.Is(err, a2a.ErrTaskNotFound):
			f.lose(lostUnknown)
			return
		case err == nil:
			failing = time.Time{}
			if f.absorb(t) {
				continue
			}
		case failing.IsZero():
			failing = time.Now()
		case time.Since(failing) >= ag.set.opts.LostAfter:
			f.lose(fmt.Sprintf(lostContact, ag.set.opts.LostAfter))
			return
		}
		select {
		case <-ctx.Done():
		case <-time.After(pause):
		}
		pause = min(2*pause, maxPoll)
	}
	// The task rests, or the follow is over already.
	f.settle()
}

// checkIDs refuses an id of more than maxID bytes, the caller's or an
// agent's.
func checkIDs(ids ...string) error {
	for _, id := range ids {
		if len(id) > maxID {
			return fmt.Errorf("an id of more than %d bytes is refused", maxID)
		}
	}
	return nil
}

func (f *follow) resting() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.over || f.restsLocked()
}

// restsLocked reports whether the task has ended, or waits for something
// this follow's message did not answer.
func (f *follow) restsLocked() bool {
	s := f.task.Status.State
	return f.asked == nil && (s.Terminal() || s == a2a.TaskStateInputRequired || s == a2a.TaskStateAuthRequired)
}

func (f *follow) isOver() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.over
}

func (f *follow) id() a2a.TaskID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.task.ID
}

// register lets a later send join the follow, while it is not over.
func (f *follow) register() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.over {
		f.agent.set.mu.Lock()
		defer f.agent.set.mu.Unlock()
		f.agent.follows[f.task.ID] = f
	}
}

// observe takes a task as read by someone else, and ends the follow when
// it says the task rests.
func (f *follow) observe(t *a2a.Task) {
	if f.absorb(t) {
		f.settle()
	}
}

// absorb applies one event and reports whether the task now rests.
func (f *follow) absorb(ev a2a.Event) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	// The first rest stands: an older reading may come after it.
	if f.over || f.restsLocked() {
		return true
	}
	if info := ev.TaskInfo(); info.TaskID != "" {
		f.task.ID = info.TaskID
		if info.ContextID != "" {
			f.task.ContextID = info.ContextID
		}
	}
	switch ev.(type) {
	case *a2a.TaskArtifactUpdateEvent, *a2a.Message:
		// The agent is at work on the message: the question it answers is
		// behind it, and what the status says next is new, even the same.
		if f.asked != nil {
			f.asked, f.task.Status = nil, a2a.TaskStatus{State: a2a.TaskStateWorking}
		}
	}
	switch e := ev.(type) {
	case *a2a.Task:
		f.task.Artifacts = slices.Clone(e.Artifacts)
		f.status(e.Status)
	case *a2a.TaskStatusUpdateEvent:
		f.status(e.Status)
	case *a2a.TaskArtifactUpdateEvent:
		f.artifact(e)
	case *a2a.Message:
		f.say(e)
	}
	f.updated = time.Now()
	return f.restsLocked()
}

// status takes the task's status; the message of a working one that is
// marked so is something the agent said.
func (f *follow) status(s a2a.TaskStatus) {
	f.task.Status = s
	if f.asked != nil && !sameStatus(*f.asked, s) {
		f.asked = nil
	}
	if s.State == a2a.TaskStateWorking && s.Message != nil {
		if said, _ := s.Message.Metadata[metaMessage].(bool); said {
			f.say(s.Message)
		}
	}
}

// sameStatus reports whether two statuses are one: the same state with the
// same message, by its id, else by its text.
func sameStatus(a, b a2a.TaskStatus) bool {
	x, y := a.Message, b.Message
	switch {
	case a.State != b.State || (x == nil) != (y == nil):
		return false
	case x == nil:
		return true
	case x.ID != "" || y.ID != "":
		return x.ID == y.ID
	}
	return partsText(x.Parts, "\n", nil) == partsText(y.Parts, "\n", nil)
}

func (f *follow) say(m *a2a.Message) {
	text := partsText(m.Parts, "\n", nil)
	key := cmp.Or(m.ID, digest(text))
	if key == f.heard {
		return
	}
	f.heard = key
	f.emit(MessageEvent, key, map[string]any{"text": text})
	f.said = append(f.said, text)
	if len(f.said) > maxSaid {
		f.said = f.said[1:]
	}
}

// artifact applies a chunk. The last one of an artifact tells it, whole.
func (f *follow) artifact(e *a2a.TaskArtifactUpdateEvent) {
	// The event's own artifact is not changed: a copy grows.
	art := *e.Artifact
	i := slices.IndexFunc(f.task.Artifacts, func(a *a2a.Artifact) bool { return a.ID == art.ID })
	if i >= 0 && e.Append {
		art = *f.task.Artifacts[i]
		art.Parts = slices.Concat(art.Parts, e.Artifact.Parts)
	}
	if i < 0 {
		f.task.Artifacts = append(f.task.Artifacts, &art)
	} else {
		f.task.Artifacts[i] = &art
	}
	if e.LastChunk {
		text := partsText(art.Parts, "", nil)
		f.told[art.ID] = text
		f.emit(ArtifactEvent, string(art.ID)+"/"+digest(text), map[string]any{"artifact": string(art.ID), "text": text})
	}
}

func digest(s string) string {
	sum := sha256.Sum256([]byte(s))
	return fmt.Sprintf("%x", sum[:8])
}

// lose ends the follow of a task for why.
func (f *follow) lose(why string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.finish(why)
}

// giveUp ends a follow whose task still shows the question its message
// answered.
func (f *follow) giveUp() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.asked != nil {
		f.finish(lostUnanswered)
	}
}

// settle ends the follow of a task that rests. The task is read once
// more: a stream may not have carried all that was made before.
func (f *follow) settle() {
	if f.isOver() {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), readTimeout)
	defer cancel()
	t, err := f.agent.get(ctx, f.id())
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.over && err == nil && t.Status.State == f.task.Status.State {
		f.task.ContextID, f.task.Status, f.task.Artifacts = t.ContextID, t.Status, t.Artifacts
	}
	f.finish("")
}

// finish ends the follow, once: for why, when it is not the task that ended
// or waits. f.mu is held, and nothing changes after.
func (f *follow) finish(why string) {
	if f.over {
		return
	}
	f.over, f.lost, f.updated = true, why, time.Now()
	set := f.agent.set
	set.mu.Lock()
	if f.agent.follows[f.task.ID] == f {
		delete(f.agent.follows, f.task.ID)
	}
	set.mu.Unlock()
	close(f.done)
	f.stop()
}

// result is the call's result once the follow is over.
func (f *follow) result() agenttool.Result {
	s := f.task.Status.State
	if f.lost != "" {
		state := "lost"
		if f.lost == lostUnanswered {
			state = stateWord(s)
		}
		return failure(line(f.agent.name, f.task.ID, state, f.task.ContextID) + "\n" + f.lost)
	}
	res := taskResult(f.agent.name, &f.task, f.said, func(a *a2a.Artifact) bool {
		// A client that polls events has had an artifact told as one, though
		// never a file's bytes.
		text, told := f.told[a.ID]
		return told && f.agent.set.polled.Load() && text == partsText(a.Parts, "", nil) && !hasFile(a.Parts)
	})
	res.IsError = s == a2a.TaskStateFailed || s == a2a.TaskStateRejected
	return res
}

// ID implements agenttool.Task.
func (f *follow) ID() string { return string(f.id()) }

// Done implements agenttool.Task.
func (f *follow) Done() <-chan struct{} { return f.done }

// State implements agenttool.Task.
func (f *follow) State(context.Context) (agenttool.TaskState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	st := agenttool.TaskState{
		ID: string(f.task.ID), Status: agenttool.TaskWorking, Created: f.created, Updated: f.updated,
		Message: line(f.agent.name, f.task.ID, stateWord(f.task.Status.State), f.task.ContextID),
	}
	switch {
	case !f.over:
	case f.lost == "" && f.task.Status.State == a2a.TaskStateCanceled:
		st.Status = agenttool.TaskCancelled
	default:
		res := f.result()
		st.Status, st.Result = agenttool.TaskCompleted, &res
	}
	return st, nil
}

// Cancel implements agenttool.Task: it asks the agent to cancel the A2A
// task. How the task ended is what the agent says.
func (f *follow) Cancel(ctx context.Context) error {
	if f.isOver() {
		return nil
	}
	if _, err := f.agent.cancel(ctx, f.id()); err != nil && !errors.Is(err, a2a.ErrTaskNotFound) {
		return errors.New("the agent did not take the cancel:\n" + marked(errorWords(err)))
	}
	return nil
}
