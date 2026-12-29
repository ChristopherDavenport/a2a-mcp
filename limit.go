package a2amcp

import (
	"fmt"
	"slices"
	"sync"
)

// Limit is the most messages to agents that may be worked on at once, by every
// set that has it in its [Options.Limits]. A message counts from when it is sent
// until its task ends or waits: a task that waits for its caller does no work,
// and its caller may never answer.
type Limit struct {
	n    int
	says string
	mu   sync.Mutex
	used int
}

// NewLimit is a limit of n messages. says names it to a model that is refused by
// it, as a setting's name does; it may be empty.
func NewLimit(n int, says string) *Limit { return &Limit{n: n, says: says} }

// take takes a place, which there is always when it is not asked for.
func (l *Limit) take(ask bool) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if ask && l.used >= l.n {
		says := ""
		if l.says != "" {
			says = " (" + l.says + ")"
		}
		return fmt.Errorf("%d messages to agents are being worked on, the most there may be%s; wait for one's answer, or stop one with %s", l.used, says, toolCancel)
	}
	l.used++
	return nil
}

func (l *Limit) give() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.used--
}

// place counts one message to the agent as being worked on, until free is called,
// a second time to no effect. With ask it is refused where there is no room, or
// the agent is being closed.
func (ag *agent) place(ask bool) (free func(), err error) {
	set := ag.set
	if m := ag.made; m != nil {
		set.mu.Lock()
		if ask && m.closing {
			set.mu.Unlock()
			return nil, errClosing(ag.name)
		}
		m.working++
		set.mu.Unlock()
	}
	for i, l := range set.opts.Limits {
		if err := l.take(ask); err != nil {
			for _, had := range slices.Backward(set.opts.Limits[:i]) {
				had.give()
			}
			ag.rests()
			return nil, err
		}
	}
	return sync.OnceFunc(func() {
		for _, l := range set.opts.Limits {
			l.give()
		}
		ag.rests()
	}), nil
}

// rests counts one message less at a made agent.
func (ag *agent) rests() {
	if m := ag.made; m != nil {
		ag.set.mu.Lock()
		defer ag.set.mu.Unlock()
		m.working--
	}
}
