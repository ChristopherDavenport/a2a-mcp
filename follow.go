package a2amcp

// A follow is one stretch of one A2A task's work, from a message until the
// task ends or waits. It reads the task by the message's stream. After that
// stream, and at growing pauses, it reads the task and takes its stream up
// again with subscribe; without streaming it only reads. It gives the task up
// as lost when the agent no longer knows it, when reads fail for
// Options.LostAfter, or when the agent is forgotten, and gives up on an
// answer the task has still not taken after Options.Wait. It is the
// agenttool.Task of the MCP task.

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/url"
	"reflect"
	"slices"
	"strings"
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
	// The last three are said of a task that is as it was.
	lostUnanswered = "The agent did not take the answer: the task still waits."
	lostRefused    = "The agent refused the decision: the task still waits."
	lostUnsent     = "The decision could not be sent to the agent: the task still waits."
	lostMaybeSent  = "Sending the decision to the agent failed: it may have arrived, and the task still waited when it was read."
	// Of these the agent's word on the task is not had.
	lostUnsure        = "It is not known whether the agent took the decision: it gave no answer to it, and the task could not be read."
	lostUnread        = "The decision was not sent: the task could not be read from the agent."
	lostRefusedUnread = "The agent refused the decision, and the task could not be read from it."
	lostUnsentUnread  = "The decision could not be sent to the agent, and the task could not be read."
)

type follow struct {
	// agent is guarded by mu from live on. Once the follow is over it is bare,
	// so that an MCP task whose result may still be read holds nothing of a
	// forgotten agent; what calls the agent has one from before.
	agent *agent
	// ctx is the following's, and stop ends it.
	ctx  context.Context
	stop context.CancelFunc
	done chan struct{}
	// wake has the follow read again at once.
	wake chan struct{}

	mu sync.Mutex
	// task is what is known of the task.
	task a2a.Task
	// lost says why the task is followed no longer, "" while it is not so.
	lost string
	// over is set once, as done is closed; nothing changes after.
	over             bool
	created, updated time.Time
	// own is the part of the follow's ID that no other follow has.
	own string
	// free gives up the place of the message in what is being worked on, nil
	// where it took none.
	free func()
	// dropped is set when the call that began the work was cancelled before
	// it had an answer: the work is only to be cancelled.
	dropped bool
	// canceled is set when the agent took a cancel of the MCP task.
	canceled atomic.Bool
	// handed is set when the client was given the follow's MCP task.
	handed atomic.Bool
	// asked is the question this follow's message answers, until the task is
	// seen without it: one read or sent as it was stored still holds it.
	asked *a2a.TaskStatus
	// withdraw ends the question to the harness about asked, while it is
	// asked.
	withdraw context.CancelFunc
	// decided is the last wait the harness decided.
	decided *a2a.TaskStatus
	// news is when what is known of the task last changed, by the set's count, 0
	// when nothing is known.
	news uint64
	// said is what the agent said while working, heard naming the last, and
	// left counts the first ones, no longer in said.
	said  []saying
	heard string
	left  int
	// about is the first line of the message that began the stretch, "" when it
	// is not known. last is what the agent said last while working, progress and
	// artifacts too, brief, lastKey names it and lastAt is when it was said, zero
	// when that is not known. read is set once anything of the task was.
	about, last, lastKey string
	lastAt               time.Time
	read                 bool
	// held is an artifact that is whole and not told: only one the task goes
	// on after is, which telling, a timer, waits to see.
	held    *a2a.Artifact
	telling *time.Timer
	// told is the text of each artifact an event has told.
	told map[a2a.ArtifactID]string
}

func newFollow(ag *agent, asked *a2a.TaskStatus) *follow {
	now := time.Now()
	return &follow{
		agent: ag, done: make(chan struct{}), created: now, updated: now, asked: asked, own: rand.Text(),
		told: map[a2a.ArtifactID]string{}, wake: make(chan struct{}, 1),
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
	ag := f.agent
	forgotten := f.live(ctx)
	first := make(chan opened, 1)
	go func() {
		defer forgotten()
		f.run(f.ctx, ag, req, first)
	}()
	wctx, cancel := context.WithTimeout(ctx, ag.set.opts.Wait)
	defer cancel()
	select {
	case o := <-first:
		return o.reply, o.err
	case <-wctx.Done():
		err := fmt.Errorf("the agent did not answer within %s", ag.set.opts.Wait)
		if ctx.Err() != nil {
			err = errors.New("the call was cancelled before the agent answered")
			if req.Message.TaskID == "" {
				f.mu.Lock()
				f.dropped = true
				f.mu.Unlock()
				go f.drop(ag, first)
				return nil, fmt.Errorf("%w; a task it names now is cancelled", err)
			}
		}
		f.lose(err.Error())
		return nil, err
	}
}

// drop waits, for a time, for the agent to name a task for a cancelled call's
// message, and has it cancelled. The message named none, and A2A lets an agent
// name no existing one there: the task is the call's own.
func (f *follow) drop(ag *agent, first <-chan opened) {
	select {
	case o := <-first:
		if o.err == nil && o.reply == nil {
			// The follow is over already when the task's first word was a rest.
			ctx, cancel := context.WithTimeout(ag.alive, readTimeout)
			defer cancel()
			_, _ = ag.cancel(ctx, f.id())
		}
	case <-time.After(readTimeout):
	case <-ag.alive.Done():
	}
	f.lose("The call was cancelled.")
}

// live readies f to follow. The follow's context outlives the call that
// began it and is done when the follow ends; the follow ends when its agent
// is forgotten, until the returned function is called.
func (f *follow) live(call context.Context) (unhook func() bool) {
	f.ctx, f.stop = context.WithCancel(context.WithoutCancel(call))
	alive := f.agent.alive
	return context.AfterFunc(alive, func() { f.lose(context.Cause(alive).Error()) })
}

// track takes the first thing known of the task, from the stream of the message.
func (f *follow) track(ev a2a.Event) {
	asked := f.asked
	f.started(asked, f.absorb(ev))
}

// started readies a follow whose first word of the task is taken, rests saying
// that the task does.
func (f *follow) started(asked *a2a.TaskStatus, rests bool) {
	if rests {
		f.settle()
	} else {
		f.register(false)
	}
	// However long the stream is silent, an answer not taken is not waited
	// for past Wait.
	ag, _ := f.reach()
	f.await(asked, time.Until(f.created.Add(ag.set.opts.Wait)))
}

// followTask follows a task that is known, sending nothing: from what t says
// on, the answer to a request begun at mark, asked being a question it may
// still show and msg what was sent to it. With none asked, a follow of the task
// there already is told t and returned.
func (ag *agent) followTask(ctx context.Context, mark uint64, t *a2a.Task, asked *a2a.TaskStatus, msg *a2a.Message) *follow {
	// The work goes on already: there is no asking for a place.
	free, _ := ag.place(false)
	f := newFollow(ag, asked)
	f.free = free
	f.task.ID, f.about = t.ID, firstLine(partsText(msg.Parts, "\n", nil))
	unhook := f.live(ctx)
	if running := f.register(asked == nil); running != f {
		unhook()
		f.stop()
		free()
		running.observe(mark, t)
		return running
	}
	f.started(asked, f.takeAnswer(mark, t))
	go func() {
		defer unhook()
		f.follow(f.ctx, ag)
	}()
	return f
}

func (f *follow) run(ctx context.Context, ag *agent, req *a2a.SendMessageRequest, first chan<- opened) {
	defer f.stop()
	named := false
	for ev, err := range ag.stream(ctx, req) {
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
			ag.began(info.ContextID, info.TaskID)
			f.track(ev)
			first <- opened{}
		} else if err != nil || f.absorb(ev) {
			break
		}
	}
	if !named {
		first <- opened{err: errors.New("the agent ended without answering")}
		return
	}
	f.follow(ctx, ag)
}

// follow goes on with a task whose first stream has ended.
func (f *follow) follow(ctx context.Context, ag *agent) {
	pause := firstPoll
	id := f.id()
	// failing is when reads of the task began to fail, zero while they do
	// not.
	var failing time.Time
	for !f.resting() && ctx.Err() == nil {
		// The read comes first: an agent that speaks 0.3 (a2a-go v0.3.15)
		// begins a resubscribe with no snapshot of the task. Of such an agent, a
		// change between the read and the subscribe is seen with the next event.
		rctx, cancel := context.WithTimeout(ctx, readTimeout)
		mark := ag.set.begun()
		t, err := ag.get(rctx, id)
		cancel()
		switch {
		case errors.Is(err, a2a.ErrTaskNotFound):
			f.lose(lostUnknown)
			return
		case err == nil:
			failing = time.Time{}
			f.takeAnswer(mark, t)
		case failing.IsZero():
			failing = time.Now()
		case time.Since(failing) >= ag.set.opts.LostAfter:
			f.lose(fmt.Sprintf(lostContact, ag.set.opts.LostAfter))
			return
		}
		// Only after a read: of an agent back since, a stream without a snapshot
		// would be followed with nothing known of the task.
		if err == nil && ag.streams() && !f.resting() {
			// The first event is the task as it was stored when the stream was
			// asked for: like the answer to a read, it may be older than what was
			// heard since.
			mark, first := ag.set.begun(), true
			for ev, err := range ag.client.SubscribeToTask(ctx, &a2a.SubscribeToTaskRequest{ID: id}) {
				if err != nil {
					break
				}
				failing = time.Time{}
				var rested, dropped bool
				if first {
					first = false
					rested, dropped = f.take(mark, ev)
				} else {
					rested = f.absorb(ev)
				}
				// A dropped one may have been the newer all the same, and the
				// agent say no more: the stream is left and the task read.
				if rested || dropped {
					break
				}
			}
		}
		if f.resting() {
			break
		}
		select {
		case <-ctx.Done():
		case <-f.wake:
			pause = firstPoll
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
	return f.asked == nil && rests(f.task.Status.State)
}

// rests reports a state in which a task has ended or waits.
func rests(s a2a.TaskState) bool {
	return s.Terminal() || s == a2a.TaskStateInputRequired || s == a2a.TaskStateAuthRequired
}

// isDropped reports whether the call that began the work was given up, whose task
// is still to be cancelled.
func (f *follow) isDropped() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.dropped
}

// question is the question the follow rests on, nil when it rests on none.
func (f *follow) question() (q *a2a.TaskStatus) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if s := f.task.Status; f.restsLocked() && s.State == a2a.TaskStateInputRequired && !approval(s) {
		q = &s
	}
	return q
}

func (f *follow) isOver() bool {
	_, over := f.reach()
	return over
}

// reach is the follow's agent, and whether the follow is over: the agent is
// then not to be called.
func (f *follow) reach() (ag *agent, over bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.agent, f.over
}

func (f *follow) id() a2a.TaskID {
	task, _ := f.ids()
	return task
}

// ids are the task's and its context's.
func (f *follow) ids() (a2a.TaskID, string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.task.ID, f.task.ContextID
}

// register lets a later send join the follow, while it is not over. With
// only set, a follow of the task there already keeps its place and is
// returned; else f is.
func (f *follow) register(only bool) *follow {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.over {
		f.agent.set.mu.Lock()
		defer f.agent.set.mu.Unlock()
		if running := f.agent.follows[f.task.ID]; only && running != nil {
			return running
		}
		f.agent.follows[f.task.ID] = f
	}
	return f
}

// observe takes a task as the answer to a call about it, begun at mark, and
// ends the follow when it says the task rests.
func (f *follow) observe(mark uint64, t *a2a.Task) {
	if f.takeAnswer(mark, t) {
		f.settle()
	}
}

// absorb applies one event of a stream, which says things in their order, and
// reports whether the task now rests.
func (f *follow) absorb(ev a2a.Event) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.apply(ev)
}

// takeAnswer takes ev, the answer to a request begun at mark, and reports whether
// the task now rests. The answer was made at some time since: when what is known
// of the task has changed since mark, nobody can say which of the two is newer,
// so a task in it is dropped, but for one that has ended, which is older than
// nothing. A follow with no stream open then reads again at once; with one, the
// stream brings what is new, and when the dropped one is its first event the
// follow leaves it and reads. A message is taken whenever it comes: it is
// something said, and of the task it says only that what it answers is behind it.
func (f *follow) takeAnswer(mark uint64, ev a2a.Event) (rests bool) {
	rests, _ = f.take(mark, ev)
	return rests
}

// take is takeAnswer that says too whether ev was dropped.
func (f *follow) take(mark uint64, ev a2a.Event) (rests, dropped bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if t, ok := ev.(*a2a.Task); ok && f.news > mark && !t.Status.State.Terminal() {
		f.wakeUp()
		return false, true
	}
	return f.apply(ev), false
}

// wakeUp has the follow read again at once, after its stream when one is open.
func (f *follow) wakeUp() {
	select {
	case f.wake <- struct{}{}:
	default:
	}
}

// sameArtifacts reports whether two readings of a task have the same artifacts.
func sameArtifacts(a, b []*a2a.Artifact) bool {
	return slices.EqualFunc(a, b, func(x, y *a2a.Artifact) bool { return reflect.DeepEqual(x, y) })
}

// apply takes what ev says of the task and reports whether it now rests. f.mu
// is held.
func (f *follow) apply(ev a2a.Event) bool {
	// The first rest stands: an older reading may come after it.
	set := f.agent.set
	if f.over || f.restsLocked() {
		return true
	}
	// A reading that only repeats what is known changes nothing, and no answer on
	// its way is older for it.
	was, made := f.task.Status, f.task.Artifacts
	defer func() {
		_, isTask := ev.(*a2a.Task)
		_, isStatus := ev.(*a2a.TaskStatusUpdateEvent)
		if (isTask || isStatus) && sameStatus(was, f.task.Status) && sameListing(was, f.task.Status) && sameArtifacts(made, f.task.Artifacts) {
			return
		}
		f.news = set.applied.Add(1)
	}()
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
		if f.asked != nil && f.withdraw == nil {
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
	f.updated, f.read = time.Now(), true
	f.askLocked()
	return f.over || f.restsLocked()
}

// status takes the task's status; the message of a working one that is
// marked so is something the agent said.
func (f *follow) status(s a2a.TaskStatus) {
	// The decided calls are asked about once: agentturn gives no two calls of a
	// conversation one id. In the status that was decided they are an older
	// reading, and in another one the agent refused the decision.
	// A call that has changed is not the one decided, and is asked about.
	if f.decided != nil && sameCalls(*f.decided, s) && sameListing(*f.decided, s) {
		if !sameStatus(*f.decided, s) {
			f.task.Status = s
			f.finish(lostRefused)
		}
		return
	}
	f.task.Status = s
	// A question is withdrawn when the task waits so no longer. A wait for the
	// same calls, shown the same, is the same wait in whatever message.
	switch {
	case f.asked == nil:
	case !sameWait(*f.asked, s):
		if f.withdraw != nil {
			f.withdraw()
		}
		f.asked, f.withdraw = nil, nil
	case f.withdraw != nil && !sameStatus(*f.asked, s):
		f.asked = &s
	}
	if s.State == a2a.TaskStateWorking && s.Message != nil {
		if s.Message.Metadata[metaHeld] == nil {
			text := partsText(s.Message.Parts, "\n", nil)
			f.spoke(cmp.Or(s.Message.ID, digest(text)), text, s.Timestamp)
		}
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
	f.spoke(key, text, nil)
	f.tell()
	origin := originIn(m.Metadata)
	f.emit(MessageEvent, key, map[string]any{"text": text}, origin)
	f.said = append(f.said, saying{text, origin})
	if len(f.said) > maxSaid {
		f.said = f.said[1:]
		f.left++
	}
}

// spoke keeps text, named by key, as what the agent said last, at the time it gives.
// Without one it is said as it is heard, but for words that were there when the
// task was first read: how old those are is not known. One read again is as old as
// it was.
func (f *follow) spoke(key, text string, at *time.Time) {
	if text = brief(text); text == "" || key == f.lastKey {
		return
	}
	f.last, f.lastKey, f.lastAt = text, key, time.Time{}
	switch {
	case at != nil:
		f.lastAt = *at
	case f.read:
		f.lastAt = time.Now()
	}
}

// artifact applies a chunk. The last one makes the artifact whole: it is held,
// and told once the task has gone on after it. The answer an agent ends with is
// so in the result alone.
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
		f.tell()
		f.spoke(string(art.ID), partsText(art.Parts, "", nil), nil)
		f.held = &art
		f.telling = time.AfterFunc(f.agent.set.tellAfter, func() {
			f.mu.Lock()
			defer f.mu.Unlock()
			if f.held == &art && !f.restsLocked() {
				f.tell()
			}
		})
	}
}

// tell tells the artifact that is held, when there is one. f.mu is held.
func (f *follow) tell() {
	art := f.held
	if art == nil {
		return
	}
	f.telling.Stop()
	f.held = nil
	text := partsText(art.Parts, "", nil)
	f.told[art.ID] = text
	f.emit(ArtifactEvent, string(art.ID)+"/"+digest(text), map[string]any{"artifact": string(art.ID), "text": text}, originIn(art.Metadata))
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

// shows reports whether the task still shows what asked answers.
func (f *follow) shows(asked *a2a.TaskStatus) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return !f.over && asked != nil && f.asked == asked
}

// giveUp ends a follow for why, when the task still shows what asked
// answers.
func (f *follow) giveUp(asked *a2a.TaskStatus, why string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if asked != nil && f.asked == asked {
		f.finish(why)
	}
}

// giveUpAsking ends a follow for why while the question whose context ctx is
// still stands, in whatever message the wait was said last.
func (f *follow) giveUpAsking(ctx context.Context, why string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if ctx.Err() == nil {
		f.finish(why)
	}
}

// await gives up, after d, on an answer the task then still does not show
// taken.
func (f *follow) await(asked *a2a.TaskStatus, d time.Duration) {
	time.AfterFunc(d, func() { f.giveUp(asked, lostUnanswered) })
}

// settle ends the follow of a task that rests. The task is read once
// more: a stream may not have carried all that was made before.
func (f *follow) settle() {
	ag, over := f.reach()
	if over {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), readTimeout)
	defer cancel()
	t, err := ag.get(ctx, f.id())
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
	if why != "" || f.task.Status.State == a2a.TaskStateCanceled {
		// The end shows no artifact: one held is told, or never seen.
		f.tell()
	} else if f.held != nil {
		f.telling.Stop()
		f.held = nil
	}
	f.over, f.lost, f.updated = true, why, time.Now()
	set := f.agent.set
	set.mu.Lock()
	if f.agent.follows[f.task.ID] == f {
		delete(f.agent.follows, f.task.ID)
	}
	set.mu.Unlock()
	if f.free != nil {
		f.free()
		f.free = nil
	}
	f.agent = f.agent.bare()
	close(f.done)
	f.stop()
}

// stands says that the task is as it was: an answer to it did not get through.
// Where the task could not be read after, as for lostUnsentUnread, nobody can
// say how it is, and the call says it is lost.
func (f *follow) stands() bool {
	return f.lost == lostUnanswered || f.lost == lostRefused || f.lost == lostUnsent || f.lost == lostMaybeSent
}

// result is the call's result once the follow is over.
func (f *follow) result() agenttool.Result {
	s := f.task.Status.State
	if f.lost != "" {
		state := "lost"
		if f.stands() {
			state = stateWord(s)
		}
		return failure(line(f.agent.name, f.task.ID, state, f.task.ContextID) + "\n" + f.lost)
	}
	res := taskResult(f.agent.name, &f.task, f.said, f.left, func(a *a2a.Artifact) bool {
		// A client that polls events gets an artifact as one, before this or
		// after, though never a file's bytes.
		text, told := f.told[a.ID]
		return told && f.agent.set.polled.Load() && text == partsText(a.Parts, "", nil) && !hasFile(a.Parts)
	})
	_, _, none := short(&f.task)
	res.IsError = s == a2a.TaskStateFailed || s == a2a.TaskStateRejected || none
	return f.agent.told(res, f.task.ID, f.task.ContextID)
}

// ID implements agenttool.Task, and is the MCP task's: the agent's name, the
// A2A task's id and a part of this follow's own, an A2A task having one
// follow for each stretch of its work. Each is escaped, so find reads them
// back whatever bytes they hold.
func (f *follow) ID() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.handle(f.task.ID)
}

// handle is the follow's ID with task as the A2A task's. f.mu is held.
func (f *follow) handle(task a2a.TaskID) string {
	return url.PathEscape(f.agent.name) + "/" + url.PathEscape(string(task)) + "/" + f.own
}

// SplitTaskID reads the agent's name and the A2A task's id out of the id of
// an MCP task this package made. ok is false for an id of any other form.
func SplitTaskID(id string) (agent, task string, ok bool) {
	parts := strings.Split(id, "/")
	if len(parts) != 3 || parts[2] == "" {
		return "", "", false
	}
	agent, aerr := url.PathUnescape(parts[0])
	task, terr := url.PathUnescape(parts[1])
	if aerr != nil || terr != nil || agent == "" || task == "" || len(agent) > maxID || len(task) > maxID {
		return "", "", false
	}
	return agent, task, true
}

// find is the task behind an MCP task id this server does not serve: one a
// server of the same agents served before it, or one served so long ago that
// it was forgotten. The A2A task's follow is the one already running, else a
// new one, which sends nothing.
func (a *Agents) find(ctx context.Context, id string) (agenttool.Task, error) {
	name, task, ok := SplitTaskID(id)
	ag, err := a.agent(name)
	// A task of an agent the caller made does not outlive the agent, whose name
	// may be another's by now.
	if !ok || err != nil || ag.owns("", task) != nil {
		return nil, agenttool.ErrTaskLost
	}
	free, _ := ag.place(false)
	f := newFollow(ag, nil)
	f.free = free
	f.task.ID = a2a.TaskID(task)
	// The client has this MCP task, so a send that joins it gives no other.
	f.handed.Store(true)
	unhook := f.live(ctx)
	if running := f.register(true); running != f {
		unhook()
		f.stop()
		free()
		return running, nil
	}
	rctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	mark := a.begun()
	switch t, err := ag.get(rctx, f.id()); {
	case errors.Is(err, a2a.ErrTaskNotFound):
		f.lose(lostUnknown)
		unhook()
		return nil, agenttool.ErrTaskLost
	case err == nil:
		if f.takeAnswer(mark, t) {
			// It has ended, or waits for an answer: what is known is all.
			f.lose("")
		}
	}
	// Any other failure is the follow's to outlast: an agent that is only away
	// has not lost the task.
	go func() {
		defer unhook()
		f.follow(f.ctx, ag)
	}()
	return f, nil
}

// Done implements agenttool.Task.
func (f *follow) Done() <-chan struct{} { return f.done }

// State implements agenttool.Task.
func (f *follow) State(context.Context) (agenttool.TaskState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	st := agenttool.TaskState{
		ID: f.handle(f.task.ID), Status: agenttool.TaskWorking, Created: f.created, Updated: f.updated,
		Message: f.where(time.Now()),
	}
	switch {
	case !f.over:
	case f.lost == "" && f.task.Status.State == a2a.TaskStateCanceled:
		// It has no result: whoever began it is told of the end by this.
		st.Status, st.Message = agenttool.TaskCancelled, line(f.agent.name, f.task.ID, stateWord(f.task.Status.State), f.task.ContextID)
		if f.canceled.Load() {
			st.Result = &agenttool.Result{Details: f.cancelSent(Reached{})}
		}
	default:
		res := f.result()
		if f.canceled.Load() {
			// It ended some other way all the same.
			said, _ := res.Details.(Reached)
			res.Details = f.cancelSent(said)
		}
		st.Status, st.Result = agenttool.TaskCompleted, &res
	}
	return st, nil
}

// About implements agenttool.TaskAbout: the agent's name and what it was sent, or
// nothing for a task found again. The client has its call, which says more than a
// name.
func (f *follow) About() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.about == "" {
		return ""
	}
	return f.agent.name + ": " + f.about
}

// where says where the work is, for whoever lists tasks: the ids are the task's own
// id's, and in the result that began it, and About says what it is. What the agent
// says is quoted. f.mu is held.
func (f *follow) where(now time.Time) string {
	var out []string
	add := func(s string) {
		if s != "" {
			out = append(out, s)
		}
	}
	switch s := f.task.Status.State; {
	case f.over && f.lost != "":
		add("lost")
	case f.over:
		add(stateWord(s))
	case s == a2a.TaskStateUnspecified:
		// Found while its agent is away: nothing is known of it yet.
		add("not read yet")
	default:
		if f.last != "" {
			when := ""
			if !f.lastAt.IsZero() {
				when = " " + ago(now.Sub(f.lastAt))
			}
			add("said" + when + ": " + f.last)
		}
		if approval(f.task.Status) {
			add("it waits for an approval")
		}
	}
	return cmp.Or(strings.Join(out, "; "), "working")
}

// ago is how long ago d is, in steps coarse enough that a client that reads often
// is not told something new each time.
func ago(d time.Duration) string {
	switch {
	case d < 10*time.Second:
		return "just now"
	case d < time.Minute:
		return fmt.Sprintf("%ds ago", int(d/(10*time.Second))*10)
	case d < time.Hour:
		return fmt.Sprintf("%dm ago", int(d/time.Minute))
	}
	return fmt.Sprintf("%dh ago", int(d/time.Hour))
}

// cancelSent is r, the record of the task's end, saying that the agent took a
// cancel. f.mu is held.
func (f *follow) cancelSent(r Reached) Reached {
	r.URL, r.Task, r.Context, r.Cancel = f.agent.url, string(f.task.ID), f.task.ContextID, CancelSent
	return r
}

// Cancel implements agenttool.Task: it asks the agent to cancel the A2A
// task. How the task ended is what the agent says.
func (f *follow) Cancel(ctx context.Context) error {
	ag, over := f.reach()
	if over {
		return nil
	}
	// Said before it is sent: the end may be read before the answer is.
	f.canceled.Store(true)
	_, err := ag.cancel(ctx, f.id())
	if err != nil {
		f.canceled.Store(false)
	}
	if err != nil && !errors.Is(err, a2a.ErrTaskNotFound) {
		return errors.New("the agent did not take the cancel:\n" + marked(errorWords(err)))
	}
	return nil
}
