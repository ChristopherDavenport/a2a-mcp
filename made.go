package a2amcp

// The agents a caller makes: what a harness gives to have some (Maker), and what
// the set keeps of each from its making to its close. The harness builds one,
// serves it over A2A and ends it; the names, the generations, which contexts and
// tasks are the caller's, what is being worked on and the close are the set's.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2aclient"
)

// Defaults of [Options] for the agents a caller makes.
const (
	DefaultMaxMade   = 32
	DefaultCloseWait = 5 * time.Second

	// maxDescription is the most bytes of a made agent's description.
	maxDescription = 200
	// closePoll is how often a close looks whether the work is over.
	closePoll = 20 * time.Millisecond
)

// Maker makes agents for the set's caller, which then has the tools agent_create
// and agent_close. Its methods, and the functions of what it makes, are called
// with nothing of the set locked, and may call the set.
type Maker interface {
	// Make starts the agent e says and runs none of its work. again says that it
	// is not a new one: it was made before ([Agents.Restore]). ctx is the call's: it
	// ends when the call is given up, and the agent outlives it. An error is said to
	// the model as it is, so it holds no secret.
	Make(ctx context.Context, e Entry, again bool) (*Made, error)
	// Arguments says what agent_create takes. It is asked once, by [New].
	Arguments() Arguments
}

// Spec is an agent as its caller asked for it.
type Spec struct {
	Name         string `json:"name"`
	Description  string `json:"description"`
	Instructions string `json:"instructions,omitempty"`
	// Kind is one of [Arguments.Kinds].
	Kind string `json:"kind,omitempty"`
	// Workdir is the directory it is to work in, as given. What it may be is the
	// maker's to decide.
	Workdir string `json:"workdir,omitempty"`
	// Extra are the arguments of [Arguments.Extra] the call has, as given.
	Extra map[string]json.RawMessage `json:"extra,omitempty"`
}

// Made is an agent a [Maker] made.
type Made struct {
	// Client and Card are as for [Agents.Add].
	Client *a2aclient.Client
	Card   *a2a.AgentCard
	// Metadata is as [WithMessageMetadata]'s; nil adds none.
	Metadata func(ctx context.Context, msg *a2a.Message) map[string]any
	// NewContext gives the id of the context of new work, for a harness that names
	// its agents' contexts. With nil the agent does.
	NewContext func() string
	// Preface goes to the agent before the first message of each context the
	// caller begins, as a part of that message: what the caller wrote for one that
	// has no other way to be told ([Spec.Instructions]).
	Preface string
	// Busy says that the agent does work this server cannot see, such as a run an
	// event of its own began. nil is never.
	Busy func() bool
	// End ends the agent for good; its tasks were cancelled before, and what of
	// them is left ends with it. What it returns is said to the model. With an
	// error the agent has not ended, stays, and may be closed again. It bounds
	// itself: ctx has the call's values and not its end.
	End func(ctx context.Context) (note string, err error)
	// Gone is closed when the agent has ended without End, as a program that died:
	// its tasks end as lost and it takes no message, until it is closed. End is
	// called then all the same. nil is for one that cannot.
	Gone <-chan struct{}
	// Says is said to the model of the agent as made, beside the server's words.
	Says string
}

// Entry is what is kept of an agent that was made, for a harness that has it
// again after a restart.
type Entry struct {
	Spec Spec `json:"spec"`
	// Generation counts the agents of the name that were closed before this one. A
	// name used again is another agent, which has none of the old one's contexts.
	Generation int `json:"generation,omitempty"`
	// Closed says that the agent was closed: nothing of Spec but the name is set.
	Closed bool `json:"closed,omitempty"`
	// Given says that the caller did not make the agent: the harness gives it one
	// ([Agents.Restore]). It is made and sent to as any, does not count against
	// [Options.MaxMade], and is not the caller's to close: it ends with the set.
	Given bool `json:"given,omitempty"`
	// Contexts are the caller's with it, for [Agents.Restore], and for the [Maker]
	// where the caller had the agent, or another it stands in for. [Options.Keep] is
	// given none.
	Contexts []string `json:"-"`
}

// Arguments is what agent_create takes beside a name and a description.
type Arguments struct {
	// Instructions and Workdir offer the arguments of those names.
	Instructions, Workdir bool
	// Kinds are the kinds of agent there are, by name with what each is for. One
	// alone is every agent's.
	Kinds map[string]string
	// Extra are arguments of the harness's own, each the JSON schema of its value.
	// What a call gives them comes in [Spec.Extra], not checked. One of a name that
	// is agent_create's own, asked for here or not, is an error of [Agents.Server].
	Extra map[string]json.RawMessage
	// Describe replaces what the tool says of an argument, by its name.
	Describe map[string]string
	// Create and Close are added to the tools' descriptions.
	Create, Close string
}

// made is an agent of its caller's making, not closed. All but entry and before
// are guarded by the set's mu.
type made struct {
	entry Entry
	// before says that it was made before a restart: the set does not know its tasks
	// of then.
	before bool
	// making is open while the maker makes it, or ends one that cannot be had:
	// whoever wants the agent waits.
	making chan struct{}
	// agent and m are nil until it is made, and why is why it was not when it was
	// last tried.
	agent *agent
	m     *Made
	why   string
	// instead is the one of the name that could not be made again, which this one, still
	// being made, takes the place of with its contexts.
	instead *made
	// fell says that it ended by itself ([Made.Gone]).
	fell bool
	// closing says it is being closed, and gone is closed once it is, or is not
	// after all.
	closing bool
	gone    chan struct{}
	// contexts are the caller's with it in the order they began, and tasks those
	// the agent named to it, with their contexts.
	contexts []string
	tasks    map[a2a.TaskID]string
	// working counts the messages it is at work on.
	working int
}

// madeName is the form of a made agent's name.
var madeName = regexp.MustCompile(`^[a-z][a-z0-9-]{0,31}$`)

// Why an agent's follows end with it.
const (
	lostClosed = "The agent was closed, and the task ended with it."
	lostEnded  = "The server ended, and the agent it had made with it."
	lostFell   = "The agent ended by itself, and the task with it."
)

// errEnding is what a call gets once the set is closing.
var errEnding = errors.New("this server is ending: it makes no agent and sends no message")

func errClosing(name string) error {
	return fmt.Errorf("the agent %s is being closed; it takes no message", name)
}

// reach is the agent of the name for a message, made first when it is one the
// caller has and that is not there yet.
func (a *Agents) reach(ctx context.Context, name string) (*agent, error) {
	for {
		a.mu.Lock()
		m := a.made[name]
		switch {
		case a.ending:
			a.mu.Unlock()
			return nil, errEnding
		case m != nil && m.closing:
			a.mu.Unlock()
			return nil, errClosing(name)
		case m == nil || m.agent != nil:
			a.mu.Unlock()
			return a.agent(name)
		case m.making != nil:
			making := m.making
			a.mu.Unlock()
			select {
			case <-making:
			case <-ctx.Done():
				return nil, fmt.Errorf("the agent %s is still being made", name)
			}
		default:
			m.making = make(chan struct{})
			a.mu.Unlock()
			if _, err := a.make(ctx, m, true); err != nil {
				return nil, fmt.Errorf("the agent %s could not be made again: %w", name, err)
			}
		}
	}
}

// make has the maker make m, whose making is open, and puts it in the set. An
// agent that cannot be had is ended.
func (a *Agents) make(ctx context.Context, m *made, again bool) (*Made, error) {
	name := m.entry.Spec.Name
	e := m.entry
	a.mu.Lock()
	e.Contexts = slices.Clone(m.contexts)
	a.mu.Unlock()
	got, err := a.opts.Maker.Make(ctx, e, again)
	if err == nil && (got == nil || got.Client == nil || got.Card == nil) {
		err = errors.New("the harness made no agent that can be reached")
	}
	if err == nil && ctx.Err() != nil {
		err = errors.New("the call was cancelled before the agent was there")
	}
	if err == nil && !again && a.opts.Keep != nil {
		if kerr := a.opts.Keep(context.WithoutCancel(ctx), m.entry); kerr != nil {
			err = fmt.Errorf("it could not be kept: %w", kerr)
		}
	}
	var ag *agent
	if err == nil {
		ag = newAgent(a, name, got.Client, got.Card)
		ag.metadata, ag.newContext, ag.preface, ag.made = got.Metadata, got.NewContext, got.Preface, m
	}
	a.mu.Lock()
	if err == nil && a.ending {
		err = errEnding
	}
	if err != nil && got != nil && got.End != nil {
		// Its making is still open: nobody makes another of the name, and no Close
		// is over, before it has ended.
		a.mu.Unlock()
		if _, end := got.End(context.WithoutCancel(ctx)); end != nil {
			err = fmt.Errorf("%w; and it could not be ended: %w", err, end)
		}
		a.mu.Lock()
	}
	switch {
	case err == nil:
		m.agent, m.m, m.why, m.instead = ag, got, "", nil
		a.agents[name] = ag
	case again:
		m.why = err.Error()
	case m.instead != nil:
		a.made[name] = m.instead
	default:
		// With the end of its making: a call that waited for it finds no agent.
		delete(a.made, name)
	}
	close(m.making)
	m.making = nil
	a.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if got.Gone != nil {
		go a.watch(m, ag, got.Gone)
	}
	return got, nil
}

// watch marks m when its agent ends by itself, while there is one to watch.
func (a *Agents) watch(m *made, ag *agent, gone <-chan struct{}) {
	select {
	case <-ag.alive.Done():
	case <-gone:
		a.mu.Lock()
		// One being closed ends for that.
		fell := !m.closing
		m.fell = m.fell || fell
		a.mu.Unlock()
		if fell {
			ag.forget(reason(lostFell))
		}
	}
}

// create makes the agent s says for the caller.
func (a *Agents) create(ctx context.Context, s Spec) (*Made, error) {
	if !madeName.MatchString(s.Name) {
		return nil, fmt.Errorf("name %q: want lowercase letters, digits and hyphens, a letter first, at most 32", s.Name)
	}
	s.Description = strings.TrimSpace(s.Description)
	switch {
	case s.Description == "":
		return nil, errors.New("description is empty: say in a line what the agent is for")
	case len(s.Description) > maxDescription || firstLine(s.Description) != s.Description:
		return nil, fmt.Errorf("description: want one line of at most %d bytes", maxDescription)
	}
	m, err := a.reserve(s)
	if err != nil {
		return nil, err
	}
	got, err := a.make(ctx, m, false)
	if err != nil {
		return nil, fmt.Errorf("the agent %s was not made: %w", s.Name, err)
	}
	return got, nil
}

// reserve is the agent s asks for with the name its own, its making open.
func (a *Agents) reserve(s Spec) (*made, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.ending {
		return nil, errEnding
	}
	if had := a.made[s.Name]; had != nil {
		switch {
		case had.closing:
			return nil, fmt.Errorf("the agent %s is being closed; make one of that name once it is", s.Name)
		case had.why != "" && had.making == nil && had.entry.Given:
			// Nobody can take its place, and it is not the caller's to close.
			return nil, fmt.Errorf("the name %s is an agent you were given that could not be made again (%s); choose another name", s.Name, had.why)
		case had.why != "" && had.making == nil:
			m := &made{entry: Entry{Spec: s, Generation: had.entry.Generation}, before: had.before, making: make(chan struct{}), contexts: slices.Clone(had.contexts), tasks: maps.Clone(had.tasks), instead: had}
			a.made[s.Name] = m
			return m, nil
		}
		return nil, fmt.Errorf("an agent named %s exists; send to it with %s, or choose another name", s.Name, toolSend)
	}
	if a.agents[s.Name] != nil {
		return nil, fmt.Errorf("the name %s is an agent that was configured; send to it with %s, or choose another name", s.Name, toolSend)
	}
	n := 0
	for _, m := range a.made {
		if !m.entry.Given {
			n++
		}
	}
	if n >= a.opts.MaxMade {
		return nil, fmt.Errorf("there are %d agents made here, the most there may be; send to one of them, or close one with %s", n, toolClose)
	}
	m := &made{entry: Entry{Spec: s, Generation: a.closed[s.Name]}, making: make(chan struct{}), tasks: map[a2a.TaskID]string{}}
	a.made[s.Name] = m
	return m, nil
}

// close closes the agent of the name, made by the caller, and says what is to be
// said of it. One that is working is closed only with drop, which cancels what it
// does.
func (a *Agents) close(ctx context.Context, name string, drop bool) (string, error) {
	a.mu.Lock()
	m := a.made[name]
	for m != nil && m.making != nil {
		making := m.making
		a.mu.Unlock()
		select {
		case <-making:
		case <-ctx.Done():
			return "", fmt.Errorf("the agent %s is still being made", name)
		}
		a.mu.Lock()
		m = a.made[name]
	}
	var err error
	switch {
	case a.ending:
		err = errEnding
	case m == nil && a.agents[name] != nil:
		err = fmt.Errorf("the agent %s was configured: only one you made can be closed", name)
	case m == nil:
		err = fmt.Errorf("there is no agent %q; %s lists them", name, toolAgents)
	case m.entry.Given:
		err = fmt.Errorf("the agent %s was given to you and is not yours to close: it ends when you do", name)
	case m.closing:
		err = fmt.Errorf("the agent %s is being closed already", name)
	}
	if err != nil {
		a.mu.Unlock()
		return "", err
	}
	// From here no message gets to it, and one that did before is counted.
	m.closing, m.gone = true, make(chan struct{})
	working, got := m.working > 0, m.m
	a.mu.Unlock()
	stays := func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		m.closing = false
		close(m.gone)
	}
	note := ""
	if got != nil {
		working = working || got.Busy != nil && got.Busy()
		if working && !drop {
			stays()
			return "", fmt.Errorf("the agent %s is still working: wait for it, cancel its task with %s, or close it with drop_work", name, toolCancel)
		}
		if note, err = a.end(context.WithoutCancel(ctx), m, working, lostClosed); err != nil {
			stays()
			cancelled := ""
			if working {
				cancelled = " Its work was cancelled."
			}
			return "", fmt.Errorf("the agent %s stays: %w.%s Call %s again to close it", name, err, cancelled, toolClose)
		}
	}
	a.mu.Lock()
	generation := m.entry.Generation
	a.closed[name] = generation + 1
	a.mu.Unlock()
	if a.opts.Keep != nil {
		if kerr := a.opts.Keep(context.WithoutCancel(ctx), Entry{Spec: Spec{Name: name}, Generation: generation, Closed: true}); kerr != nil {
			note = strings.TrimSpace(note + "\nThat it is closed could not be kept: " + kerr.Error())
		}
	}
	a.mu.Lock()
	delete(a.made, name)
	close(m.gone)
	a.mu.Unlock()
	said := "Closed the agent " + name + "."
	if working {
		said += " Its work was cancelled: no answer comes from it."
	}
	if note != "" {
		said += "\n" + note
	}
	return said, nil
}

// end ends an agent that is made and closing: its tasks are cancelled where it is
// working, waited for until CloseWait or ctx's end, and those that go on all the
// same end with it, for why.
func (a *Agents) end(ctx context.Context, m *made, working bool, why string) (note string, err error) {
	a.mu.Lock()
	ag, got := m.agent, m.m
	a.mu.Unlock()
	if working {
		wctx, cancel := context.WithTimeout(ctx, a.opts.CloseWait)
		defer cancel()
		var asks sync.WaitGroup
		// A task may be named only now, for a message sent before.
		for asked := map[*follow]bool{}; a.atWork(m) && wctx.Err() == nil; {
			a.mu.Lock()
			open := slices.Collect(maps.Values(ag.follows))
			a.mu.Unlock()
			for _, f := range open {
				if !asked[f] {
					asked[f] = true
					asks.Go(func() { _ = f.Cancel(wctx) })
				}
			}
			select {
			case <-wctx.Done():
			case <-time.After(closePoll):
			}
		}
		// Each ends by wctx at the latest.
		asks.Wait()
	}
	if got.End != nil {
		if note, err = got.End(ctx); err != nil {
			return "", err
		}
	}
	a.mu.Lock()
	delete(a.agents, m.entry.Spec.Name)
	a.mu.Unlock()
	ag.forget(reason(why))
	return note, nil
}

// atWork says whether m is working, by the messages sent to it or its own word.
func (a *Agents) atWork(m *made) bool {
	a.mu.Lock()
	working, got := m.working > 0, m.m
	a.mu.Unlock()
	return working || got.Busy != nil && got.Busy()
}

// Close ends every agent made here, for a harness whose caller is done: no message
// is sent and no agent made any more, the work of the made ones is cancelled and
// waited for, and each is ended. They are not said to be closed to [Options.Keep],
// so that [Agents.Restore] may bring them back. Work at an agent that was added
// goes on there, and is still followed. Until ctx ends it waits for a call that is
// making or closing one.
func (a *Agents) Close(ctx context.Context) error {
	a.mu.Lock()
	a.ending = true
	all := slices.Collect(maps.Values(a.made))
	a.mu.Unlock()
	errs := make([]error, len(all))
	var ends sync.WaitGroup
	for i, m := range all {
		ends.Go(func() { errs[i] = a.endMade(ctx, m) })
	}
	ends.Wait()
	return errors.Join(errs...)
}

// endMade ends m as the set closes.
func (a *Agents) endMade(ctx context.Context, m *made) error {
	for {
		a.mu.Lock()
		name, busy := m.entry.Spec.Name, m.making
		if m.closing {
			busy = m.gone
		}
		if busy == nil {
			there := a.made[name] == m && m.agent != nil
			if there {
				m.closing, m.gone = true, make(chan struct{})
			}
			a.mu.Unlock()
			if !there {
				return nil
			}
			break
		}
		a.mu.Unlock()
		select {
		case <-busy:
		case <-ctx.Done():
			return fmt.Errorf("the agent %s was still being made or closed: %w", name, ctx.Err())
		}
	}
	_, err := a.end(ctx, m, true, lostEnded)
	a.mu.Lock()
	defer a.mu.Unlock()
	if err != nil {
		m.closing = false
		close(m.gone)
		return fmt.Errorf("the agent %s: %w", m.entry.Spec.Name, err)
	}
	delete(a.made, m.entry.Spec.Name)
	close(m.gone)
	return nil
}

// Restore gives the set the agents made in it before a restart, from what
// [Options.Keep] was given, in that order: the last entry of a name is the one
// that holds. Each is made again when a message is sent to it, and not before. Its
// contexts can be gone on with; its tasks of before cannot be read, cancelled or
// followed here. An error names those that were not taken, for a name that is
// another agent's by now or is not one; the others are there.
func (a *Agents) Restore(entries []Entry) error {
	if a.opts.Maker == nil {
		return errors.New("a2amcp: a set with no Maker makes no agent")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	var errs []error
	for _, e := range entries {
		name := e.Spec.Name
		if had := a.made[name]; had != nil && had.agent == nil && had.making == nil {
			delete(a.made, name)
		}
		switch {
		case e.Closed:
			a.closed[name] = max(a.closed[name], e.Generation+1)
		case !madeName.MatchString(name):
			errs = append(errs, fmt.Errorf("a2amcp: %q is no made agent's name", name))
		case a.agents[name] != nil || a.made[name] != nil:
			errs = append(errs, fmt.Errorf("a2amcp: the name %q is another agent's", name))
		default:
			a.made[name] = &made{entry: e, before: true, contexts: slices.Clone(e.Contexts), tasks: map[a2a.TaskID]string{}}
		}
	}
	return errors.Join(errs...)
}

// owns refuses a context or a task a call names that is not the caller's with a
// made agent: another agent's, or a closed one's of the name. It does so before the
// agent is asked, in words that do not say whether there is one. An agent that was
// added decides this itself.
func (ag *agent) owns(contextID string, tasks ...string) error {
	m := ag.made
	if m == nil {
		return nil
	}
	ag.set.mu.Lock()
	defer ag.set.mu.Unlock()
	ok := contextID == "" || slices.Contains(m.contexts, contextID)
	for _, id := range tasks {
		_, named := m.tasks[a2a.TaskID(id)]
		ok = ok && (named || id == "")
	}
	if !ok {
		return fmt.Errorf("no such context or task of yours with the agent %s: use an id that a result of yours with it gave, or leave them out to start fresh%s", ag.name, m.past())
	}
	return nil
}

// past says what became of the tasks of an agent made before a restart, "" for one
// made since.
func (m *made) past() string {
	if !m.before {
		return ""
	}
	return ". A task from before this server started cannot be followed here: go on with " + toolSend + " and its context alone"
}

// began notes a context and a task as the caller's with a made agent, either ""
// for none.
func (ag *agent) began(contextID string, task a2a.TaskID) {
	m := ag.made
	if m == nil {
		return
	}
	ag.set.mu.Lock()
	defer ag.set.mu.Unlock()
	if contextID != "" && !slices.Contains(m.contexts, contextID) {
		m.contexts = append(m.contexts, contextID)
	}
	if task != "" {
		m.tasks[task] = contextID
	}
}

// unbegun forgets a context chosen for a message that came to nothing.
func (ag *agent) unbegun(contextID string) {
	ag.set.mu.Lock()
	defer ag.set.mu.Unlock()
	m := ag.made
	for _, at := range m.tasks {
		if at == contextID {
			return
		}
	}
	m.contexts = slices.DeleteFunc(m.contexts, func(id string) bool { return id == contextID })
}

// maxUnstarted is how many of the made agents that are not started the list gives
// in full; it names the others.
const maxUnstarted = 20

// unstarted says m is of before a restart and nothing was sent to it since. The
// caller holds a.mu.
func (m *made) unstarted() bool {
	return m.agent == nil && m.making == nil && !m.closing && m.why == ""
}

// maxContexts is how many contexts the list gives of a made agent.
const maxContexts = 5

// state is what the list says of m beside its card, in the server's words but for
// the description, which is its caller's. The caller holds a.mu.
func (m *made) state(busy bool) string {
	at := "idle"
	var working []string
	switch {
	case m.closing:
		at = "being closed"
	case m.making != nil:
		at = "being made"
	case m.why != "":
		at = "it could not be made again (" + m.why + "); a message to it tries once more"
	case m.agent == nil:
		at = "not started; a message to it does that"
	case m.fell:
		at = "it ended by itself and takes no message"
	default:
		if m.working > 0 || busy {
			at = "working"
		}
		for task := range m.agent.follows {
			working = append(working, m.tasks[task])
		}
	}
	whose := "you made it; "
	if m.entry.Given {
		whose = "you were given it; "
	}
	return whose + at + "; " + goOn(m.contexts, working)
}

// goOn says which contexts there are to go on with, the last begun first, and
// which of them are being worked in.
func goOn(contexts, working []string) string {
	if len(contexts) == 0 {
		return "no context yet"
	}
	var out []string
	for _, id := range slices.Backward(contexts) {
		if len(out) == maxContexts {
			return fmt.Sprintf("its last contexts %s, and %d before them", strings.Join(out, ", "), len(contexts)-maxContexts)
		}
		said := fmt.Sprintf("%q", id)
		if slices.Contains(working, id) {
			said += " (working)"
		}
		out = append(out, said)
	}
	return "contexts " + strings.Join(out, ", ")
}
