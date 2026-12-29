package command

// The kinds of agent a client may make: each a command of the config's that serves
// one agent over A2A on this machine. A program is started for each agent, with a
// port, a token and a directory of its own, and stopped when the agent is closed or
// this server ends.

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	a2amcp "github.com/ChristopherDavenport/a2a-mcp"
	"github.com/ChristopherDavenport/a2a-mcp/connect"
	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2aclient"
)

type kind struct {
	Description string `json:"description"`
	// Command is the program and its arguments, in which {port}, {state}, {workdir}
	// and {name} stand for the agent's own.
	Command []string `json:"command"`
	// URL is where the program serves its card, with {port}.
	URL string `json:"url"`
	// TokenEnv names the variable the program is given a token of its own in.
	TokenEnv string `json:"token_env"`
	// Dirs are the directories an agent may work in or under, the first being
	// where it works when none is named; the server's own when empty.
	Dirs []string `json:"dirs,omitempty"`
	// StartSeconds is how long the program may take until its card can be read.
	StartSeconds int `json:"start_seconds,omitempty"`
}

const (
	defaultStart = time.Minute
	// lastWords is the most of a program's output an error repeats.
	lastWords = 1000
)

// stopWait is how long a program has to end after it was asked to, before it is
// killed. A test shortens it.
var stopWait = 10 * time.Second

// envName is the form of a variable's name.
var envName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// programs is the a2amcp.Maker of the kinds.
type programs struct {
	kinds map[string]kind
	// serving ends when the server is told to stop, and with it the start of a program.
	serving context.Context
	// state is the directory that holds each agent's own, "" for none, and drop are
	// variables no program is given: the tokens of the agents that are configured.
	state string
	drop  []string
}

// newPrograms checks the kinds. Paths are made whole here, so that nothing about
// which program runs, or where, is found from a directory a model names.
func newPrograms(serving context.Context, cfg config) (_ *programs, err error) {
	p := &programs{kinds: map[string]kind{}, serving: serving}
	for _, e := range cfg.Agents {
		if e.TokenEnv != "" {
			p.drop = append(p.drop, e.TokenEnv)
		}
	}
	for name, k := range cfg.Kinds {
		if err := k.check(); err != nil {
			return nil, fmt.Errorf("kind %q: %w", name, err)
		}
		if cfg.StateDir == "" && k.has("{state}") {
			return nil, fmt.Errorf("kind %q: command has {state}, and there is no state_dir", name)
		}
		p.kinds[name] = k
	}
	if cfg.StateDir != "" {
		p.state, err = filepath.Abs(cfg.StateDir)
	}
	return p, err
}

// has says that an argument of the command has what.
func (k kind) has(what string) bool {
	return slices.ContainsFunc(k.Command, func(arg string) bool { return strings.Contains(arg, what) })
}

func (k *kind) check() error {
	switch {
	case strings.TrimSpace(k.Description) == "":
		return errors.New("description is empty: it says to a model what the kind is for")
	case len(k.Command) == 0:
		return errors.New("command is empty")
	case !strings.Contains(k.URL, "{port}"):
		return errors.New("url has no {port}, and each agent serves on one of its own")
	case !k.has("{port}"):
		return errors.New("command has no {port}, and each agent serves on one of its own")
	case k.TokenEnv == "":
		return errors.New("token_env is empty: without a token any process of this machine can talk to the agent")
	case !envName.MatchString(k.TokenEnv):
		return fmt.Errorf("token_env %q is not the name of a variable", k.TokenEnv)
	case k.StartSeconds < 0:
		return errors.New("start_seconds is less than 0")
	}
	u, err := url.Parse(strings.ReplaceAll(k.URL, "{port}", "1"))
	if err != nil || u.Port() != "1" || !loopback(u.Hostname()) {
		return errors.New("url is not one of this machine with {port} as its port, as http://127.0.0.1:{port}")
	}
	program, err := exec.LookPath(k.Command[0])
	if err != nil {
		return err
	}
	if program, err = filepath.Abs(program); err != nil {
		return err
	}
	k.Command = append([]string{program}, k.Command[1:]...)
	if len(k.Dirs) == 0 {
		k.Dirs = []string{"."}
	} else if i := slices.IndexFunc(k.Dirs, func(d string) bool { return !filepath.IsAbs(d) }); i >= 0 {
		return fmt.Errorf("dirs: %q is not an absolute path", k.Dirs[i])
	}
	dirs := make([]string, len(k.Dirs))
	for i, d := range k.Dirs {
		if dirs[i], err = directory(d); err != nil {
			return fmt.Errorf("dirs: %w", err)
		}
	}
	k.Dirs = dirs
	return nil
}

func loopback(host string) bool {
	return strings.EqualFold(host, "localhost") || net.ParseIP(host).IsLoopback()
}

// directory is the directory at path, whole and with no link in it.
func directory(path string) (string, error) {
	whole, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	if whole, err = filepath.EvalSymlinks(whole); err != nil {
		return "", err
	}
	info, err := os.Stat(whole)
	if err == nil && !info.IsDir() {
		err = fmt.Errorf("%s is not a directory", path)
	}
	return whole, err
}

// workdir is where an agent of the kind works: what was given, relative to the
// first of the kind's directories, which must lie in one of them once its links
// are followed.
func (k kind) workdir(given string) (string, error) {
	if given == "" {
		return k.Dirs[0], nil
	}
	at := given
	if !filepath.IsAbs(at) {
		at = filepath.Join(k.Dirs[0], at)
	}
	real, err := directory(at)
	if err == nil {
		for _, d := range k.Dirs {
			if rel, rerr := filepath.Rel(d, real); rerr == nil && filepath.IsLocal(rel) {
				return real, nil
			}
		}
	}
	// One message for a directory that is not there and one outside: which it is
	// says something of what is outside.
	return "", fmt.Errorf("workdir %q is not a directory in %s", given, strings.Join(k.Dirs, " or "))
}

// Arguments implements a2amcp.Maker.
func (p *programs) Arguments() a2amcp.Arguments {
	a := a2amcp.Arguments{Instructions: true, Workdir: true, Kinds: map[string]string{}, Describe: map[string]string{}}
	var dirs []string
	for _, name := range slices.Sorted(maps.Keys(p.kinds)) {
		k := p.kinds[name]
		in := strings.Join(k.Dirs, " or ")
		a.Kinds[name] = k.Description
		dirs = append(dirs, name+": in "+in+", else "+k.Dirs[0])
		if len(p.kinds) == 1 {
			a.Create = "It is this: " + k.Description
		}
	}
	a.Describe["workdir"] = "The directory the agent works in. By kind, where it may be and what it is when left out: " + strings.Join(dirs, "; ") + "."
	return a
}

// Make implements a2amcp.Maker: it starts the program and waits until its card can
// be read.
func (p *programs) Make(ctx context.Context, e a2amcp.Entry, _ bool) (*a2amcp.Made, error) {
	if p.serving.Err() != nil {
		return nil, errors.New("this server is ending, and starts no program")
	}
	k := p.kinds[e.Spec.Kind]
	workdir, err := k.workdir(e.Spec.Workdir)
	if err != nil {
		return nil, err
	}
	state, err := p.stateOf(e.Spec.Name)
	if err != nil {
		return nil, err
	}
	port, err := freePort()
	if err != nil {
		return nil, fmt.Errorf("no port for it: %w", err)
	}
	fill := strings.NewReplacer("{port}", strconv.Itoa(port), "{state}", state, "{workdir}", workdir, "{name}", e.Spec.Name).Replace
	args := make([]string, len(k.Command))
	for i, arg := range k.Command {
		if args[i] = arg; i > 0 {
			args[i] = fill(arg)
		}
	}
	// Twice, as an agent may refuse a short one: dax wants 32 bytes.
	token := rand.Text() + rand.Text()
	r, err := start(args, workdir, p.env(k.TokenEnv, token), state, token)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(p.serving, cancel)()
	client, card, err := r.ready(ctx, fill(k.URL), token, k.patience())
	if err != nil {
		r.stop()
		// The program may have answered with what it was asked with.
		return nil, errors.New(r.log.hide(err.Error() + r.said()))
	}
	made := &a2amcp.Made{Client: client, Card: card, Gone: r.done, End: func(context.Context) (string, error) {
		r.stop()
		if state == "" {
			return "", nil
		}
		return "What it kept is in " + state + ".", nil
	}}
	if e.Spec.Instructions != "" {
		made.Preface = "What follows first are your instructions, from whoever made you, for this whole conversation. The message comes after them.\n\n" + e.Spec.Instructions + "\n\nThe message:"
	}
	return made, nil
}

func (k kind) patience() time.Duration {
	if k.StartSeconds == 0 {
		return defaultStart
	}
	return time.Duration(k.StartSeconds) * time.Second
}

// stateOf makes the directory of a new agent's own, named so that a list of them
// is one by date, or "" where nothing is kept.
func (p *programs) stateOf(name string) (string, error) {
	if p.state == "" {
		return "", nil
	}
	if err := os.MkdirAll(p.state, 0o700); err != nil {
		return "", err
	}
	return os.MkdirTemp(p.state, time.Now().Format("2006-01-02")+"-"+name+"-")
}

// freePort is a port nothing listens on. Something else may take it before the
// program does, which then ends, and with it the making.
func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

// env is the server's own environment without the tokens of other agents, and
// with the program's.
func (p *programs) env(name, token string) []string {
	return append(slices.DeleteFunc(os.Environ(), func(v string) bool {
		has, _, _ := strings.Cut(v, "=")
		return has == name || slices.Contains(p.drop, has)
	}), name+"="+token)
}

// running is a program that was started.
type running struct {
	cmd *exec.Cmd
	// done is closed once it has ended and its output is in the log.
	done chan struct{}
	log  *hiding
}

// start starts a program in dir, its log in state when there is one.
func start(args []string, dir string, env []string, state, token string) (*running, error) {
	r := &running{cmd: exec.Command(args[0], args[1:]...), done: make(chan struct{}), log: &hiding{to: io.Discard, secret: []byte(token)}}
	var file *os.File
	if state != "" {
		var err error
		if file, err = os.OpenFile(filepath.Join(state, "log"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600); err != nil {
			return nil, err
		}
		r.log.to = file
	}
	r.cmd.Dir, r.cmd.Env = dir, env
	r.cmd.Stdout, r.cmd.Stderr = r.log, r.log
	// What it started may hold its output open after it.
	r.cmd.WaitDelay = time.Second
	alone(r.cmd)
	started := make(chan error)
	go func() {
		defer close(r.done)
		defer file.Close() // nil's does nothing
		// Never unlocked: the thread is the program's parent (withServer).
		runtime.LockOSThread()
		err := r.cmd.Start()
		started <- err
		if err != nil {
			return
		}
		_ = r.cmd.Wait()
		// What it left behind, now: later its number may be another's.
		kill(r.cmd)
		r.log.end()
	}()
	if err := <-started; err != nil {
		return nil, err
	}
	return r, nil
}

// ready is the program's client and card, once it serves them.
func (r *running) ready(ctx context.Context, at, token string, patience time.Duration) (*a2aclient.Client, *a2a.AgentCard, error) {
	wctx, cancel := context.WithTimeout(ctx, patience)
	defer cancel()
	go func() {
		select {
		case <-r.done:
			cancel()
		case <-wctx.Done():
		}
	}()
	for pause := 50 * time.Millisecond; ; pause = min(2*pause, time.Second) {
		client, card, err := connect.Dial(wctx, at, connect.Options{Token: token})
		select {
		case <-r.done:
			// Whatever answered was not the program.
			return nil, nil, fmt.Errorf("its program ended before it served its card (%s)", r.cmd.ProcessState)
		default:
		}
		if err == nil {
			return client, card, nil
		}
		select {
		case <-time.After(pause):
		case <-wctx.Done():
			select {
			case <-r.done:
				continue
			default:
			}
			if ctx.Err() != nil {
				return nil, nil, errors.New("the call was cancelled, or this server ended, before its program was ready")
			}
			return nil, nil, fmt.Errorf("its program did not serve its card within %s: %w", patience, err)
		}
	}
}

// stop ends the program and what it started: asked first, and killed when it has
// not ended by stopWait. It returns once it has.
func (r *running) stop() {
	select {
	case <-r.done:
		return
	default:
		terminate(r.cmd)
	}
	select {
	case <-r.done:
	case <-time.After(stopWait):
		kill(r.cmd)
		<-r.done
	}
}

// said is the end of what the program wrote, on marked lines, for an error.
func (r *running) said() string {
	words := strings.TrimSpace(string(r.log.last()))
	if words == "" {
		return ""
	}
	return "\nthe last it wrote:\n  | " + strings.ReplaceAll(words, "\n", "\n  | ")
}

// hiding writes a program's output to its log with its token taken out, wherever
// one write ends and the next begins, and keeps the last of it.
type hiding struct {
	mu     sync.Mutex
	to     io.Writer
	secret []byte
	// held is an end of what was written that may be a beginning of the secret.
	held, tail []byte
}

func (h *hiding) Write(b []byte) (int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	all := bytes.ReplaceAll(append(h.held, b...), h.secret, []byte("[token]"))
	keep := 0
	for n := min(len(h.secret)-1, len(all)); n > 0; n-- {
		if bytes.HasPrefix(h.secret, all[len(all)-n:]) {
			keep = n
			break
		}
	}
	h.held = bytes.Clone(all[len(all)-keep:])
	h.put(all[:len(all)-keep])
	return len(b), nil
}

// hide is text with no secret in it.
func (h *hiding) hide(text string) string {
	return strings.ReplaceAll(text, string(h.secret), "[token]")
}

// put writes what holds no secret. A log that cannot be written does not end the
// program. The caller holds h.mu.
func (h *hiding) put(b []byte) {
	_, _ = h.to.Write(b)
	h.tail = append(h.tail, b...)
	if len(h.tail) > lastWords {
		h.tail = bytes.Clone(h.tail[len(h.tail)-lastWords:])
	}
}

// end says that something was held back, which may be a beginning of the secret.
func (h *hiding) end() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.held) > 0 {
		h.put([]byte("[cut: like a beginning of the token]"))
		h.held = nil
	}
}

func (h *hiding) last() []byte {
	h.mu.Lock()
	defer h.mu.Unlock()
	return bytes.ToValidUTF8(h.tail, nil)
}
