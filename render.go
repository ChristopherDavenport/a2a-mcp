package a2amcp

// What a model reads: one line in one form, then the server's own words,
// with the agent's on marked lines.

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"mime"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/a2aproject/a2a-go/v2/a2a"
)

// maxCard is the most bytes of one agent's card text.
const maxCard = 2000

// line is the first line of every result about an agent.
func line(agent string, task a2a.TaskID, state, contextID string) string {
	t, c := "none", "none"
	if task != "" {
		t = strconv.Quote(string(task))
	}
	if contextID != "" {
		c = strconv.Quote(contextID)
	}
	return fmt.Sprintf("agent %s; task %s %s; context %s", strconv.Quote(agent), t, state, c)
}

// stateWord is a task's state as a result says it.
func stateWord(s a2a.TaskState) string {
	if s == a2a.TaskStateUnspecified {
		return "unknown"
	}
	return strings.ReplaceAll(strings.ToLower(strings.TrimPrefix(string(s), "TASK_STATE_")), "_", "-")
}

var lineBreaks = strings.NewReplacer("\r\n", "\n", "\r", "\n", "\v", "\n", "\f", "\n", "\u0085", "\n", "\u2028", "\n", "\u2029", "\n")

// marked is an agent's text with every line marked, so that none reads as
// the server's.
func marked(text string) string {
	return "  | " + strings.ReplaceAll(lineBreaks.Replace(text), "\n", "\n  | ")
}

// page is a result being written: the text, and the files beside it.
type page struct {
	lines []string
	files []openresponses.Content
	// origins are those of the agent's words on the page.
	origins []json.RawMessage
}

// note adds words of the server's own.
func (p *page) note(s string) {
	if s != "" {
		p.lines = append(p.lines, s)
	}
}

// quote adds words of an agent's.
func (p *page) quote(s string) {
	if s != "" {
		p.lines = append(p.lines, marked(s))
	}
}

func (p *page) words() string { return strings.Join(p.lines, "\n") }

// parts adds an agent's parts, keeping the bytes of a file to go beside
// the text.
func (p *page) parts(parts a2a.ContentParts, sep string) {
	p.quote(partsText(parts, sep, &p.files))
}

// partsText is an agent's parts as text, runs of them joined by sep. The
// bytes of a file are added to files, when it is given.
func partsText(parts a2a.ContentParts, sep string, files *[]openresponses.Content) string {
	var text []string
	for _, part := range parts {
		if part == nil {
			continue
		}
		switch c := part.Content.(type) {
		case a2a.Text:
			text = append(text, string(c))
		case a2a.Data:
			data, err := json.Marshal(c.Value)
			if err != nil {
				data = []byte("(data that is not JSON)")
			}
			text = append(text, string(data))
		case a2a.URL:
			text = append(text, fmt.Sprintf("[file %q (%s) at %s]", part.Filename, part.MediaType, c))
		case a2a.Raw:
			text = append(text, fmt.Sprintf("[file %q (%s), %d bytes]", part.Filename, part.MediaType, len(c)))
			if files != nil {
				*files = append(*files, fileContent(part, c))
			}
		}
	}
	return strings.Join(text, sep)
}

// fileContent is a file's bytes as a content part.
func fileContent(part *a2a.Part, data []byte) openresponses.Content {
	media, _, err := mime.ParseMediaType(part.MediaType)
	if err != nil {
		media = "application/octet-stream"
	}
	url := "data:" + media + ";base64," + base64.StdEncoding.EncodeToString(data)
	if strings.HasPrefix(media, "image/") {
		return &openresponses.InputImage{ImageURL: url}
	}
	name := strings.Map(func(r rune) rune {
		if r < ' ' || r == 0x7f {
			return -1
		}
		return r
	}, part.Filename)
	return &openresponses.InputFile{Filename: name, FileData: url}
}

func (p *page) result(isError bool) agenttool.Result {
	res := agenttool.Text(p.words())
	if len(p.files) > 0 {
		res = agenttool.Parts(append([]openresponses.Content{&openresponses.InputText{Text: p.words()}}, p.files...)...)
	}
	res.IsError = isError
	if len(p.origins) > 0 {
		res.Details = Reached{Origins: p.origins}
	}
	return res
}

// approval reports whether a task waits for an approval or a sign-in, which
// no message of a model's gives: A2A's auth-required, or agentturn's
// input-required that lists the calls it asks to be allowed.
func approval(s a2a.TaskStatus) bool {
	return s.State == a2a.TaskStateAuthRequired ||
		s.State == a2a.TaskStateInputRequired && s.Message != nil && s.Message.Metadata[metaEscalated] != nil
}

// short is what agentturn's marks on a completed task's message say of an answer
// that is not whole: in the server's words, what the agent had got to, and
// whether there is no answer. An older agentturn sends no partial work: then
// there is none when the task holds nothing.
func short(t *a2a.Task) (words, partial string, none bool) {
	m := t.Status.Message
	if t.Status.State != a2a.TaskStateCompleted || m == nil {
		return "", "", false
	}
	quoted := func(v any) string {
		s, _ := v.(string)
		return strconv.Quote(cut(s, maxID))
	}
	empty := len(m.Parts) == 0 && len(t.Artifacts) == 0
	if stopped, ok := m.Metadata[metaStopped].(map[string]any); ok {
		partial, none = stopped["partial"].(string)
		words = "It stopped (cause " + quoted(stopped["cause"]) + ") before it was done"
		switch none = none || empty; {
		case partial != "":
			words += ", without an answer. What it had got to:"
		case none:
			words += ", without an answer."
		default:
			words += "; its answer may not be whole."
		}
		return words, cut(partial, 4*maxCard), none
	}
	if cutOff, ok := m.Metadata[metaIncomplete].(map[string]any); ok {
		words = "Its answer was cut at its model's output limit"
		if empty {
			words = "It gave no answer before its model's output limit"
		}
		return words + " (reason " + quoted(cutOff["reason"]) + ").", "", empty
	}
	return "", "", false
}

// taskResult is a task as a result says it: said is what the agent said
// while it worked but for the first messages, left in number, and came reports
// an artifact the client gets as an event.
func taskResult(agent string, t *a2a.Task, said []saying, left int, came func(*a2a.Artifact) bool) agenttool.Result {
	had := func(a *a2a.Artifact) bool { return came != nil && came(a) }
	var p page
	p.note(line(agent, t.ID, stateWord(t.Status.State), t.ContextID))
	if len(said) > 0 {
		head := "While working it said:"
		if left > 0 {
			head = fmt.Sprintf("While working it said (its first %d messages are left out):", left)
		}
		p.note(head)
		for _, s := range said {
			p.quote(s.text)
			p.from(s.origin)
		}
	}
	words, partial, none := short(t)
	p.note(words)
	p.quote(partial)
	status := t.Status.Message
	if partial != "" {
		p.from(originIn(status.Metadata))
	}
	// last reports an artifact that holds the agent's last words too.
	last := func(a *a2a.Artifact) bool {
		return t.Status.State.Terminal() && status != nil && len(status.Parts) > 0 && !hasFile(status.Parts) &&
			strings.TrimSpace(partsText(a.Parts, "", nil)) == strings.TrimSpace(partsText(status.Parts, "", nil))
	}
	switch {
	case approval(t.Status):
		// What is wanted is for the harness or the person, not a model.
		p.note("It waits for an approval or a sign-in. These tools do not give one.")
	case status == nil:
	case t.Status.State == a2a.TaskStateInputRequired:
		p.note("It asks, and waits for an answer (" + toolSend + " with this task):")
		p.parts(status.Parts, "\n")
		p.from(originIn(status.Metadata))
	case len(status.Parts) == 0:
	case slices.ContainsFunc(t.Artifacts, last):
		// They are quoted there, or come as its event.
	default:
		p.note("It says:")
		p.parts(status.Parts, "\n")
		p.from(originIn(status.Metadata))
	}
	for _, a := range t.Artifacts {
		head := "artifact " + strconv.Quote(string(a.ID))
		if a.Name != "" {
			head += " named " + strconv.Quote(cut(a.Name, maxID))
		}
		if had(a) {
			what := "text"
			if last(a) && !none {
				what = "answer"
			}
			p.note(head + ": its " + what + " comes in an " + ArtifactEvent + " event; " + toolRead + " shows it.")
			continue
		}
		p.note(head)
		p.parts(a.Parts, "")
		p.from(originIn(a.Metadata))
	}
	return p.result(false)
}

// hasFile reports a file's bytes among parts, which their text does not
// hold.
func hasFile(parts a2a.ContentParts) bool {
	return slices.ContainsFunc(parts, func(p *a2a.Part) bool {
		if p == nil {
			return false
		}
		_, ok := p.Content.(a2a.Raw)
		return ok
	})
}

// replyResult is a message as the whole answer to a send, to task when it
// was sent to one.
func replyResult(agent string, task a2a.TaskID, m *a2a.Message) agenttool.Result {
	var p page
	p.note(line(agent, task, "answered", m.ContextID))
	p.note("It answered with a message:")
	p.parts(m.Parts, "\n")
	p.from(originIn(m.Metadata))
	if task == "" && m.ContextID == "" {
		p.note("Nothing continues this.")
	}
	return p.result(false)
}

func failure(text string) agenttool.Result {
	res := agenttool.Text(text)
	res.IsError = true
	return res
}

// refused is the result of a request the agent did not take, or that could
// not be made. The agent's own words have a record that says whose they are, and
// names no work of its: it took none. known says that the task is this agent's by
// its own word: one a model names may be another's, which the record is not to
// put these words under.
func (ag *agent) refused(task a2a.TaskID, known bool, contextID, what string, err error) agenttool.Result {
	// "refused" is what the agent answered; anything else went wrong on
	// the way.
	state := "error"
	if answered(err) {
		state = "refused"
	}
	if errors.Is(err, a2a.ErrTaskNotFound) {
		state = "unknown"
		what = strings.TrimSpace("The agent knows no such task: it never had it, or lost it. " + what)
	}
	var p page
	p.note(line(ag.name, task, state, contextID))
	p.note(what)
	p.quote(errorWords(err))
	res := p.result(true)
	if answered(err) {
		if !known {
			task = ""
		}
		res = ag.words(res, task, "")
	}
	return res
}

// answered reports whether err is an A2A error the agent returned. a2a-go makes
// one too, of these words, of an HTTP status with none, a gateway's among them.
func answered(err error) bool {
	var e *a2a.Error
	return errors.As(err, &e) && !strings.HasPrefix(e.Message, "unexpected HTTP status")
}

// urls finds the URLs in an error.
var urls = regexp.MustCompile(`(?i)\b[a-z][a-z0-9+.-]*://[^\s"]*`)

// errorWords is an error as an agent or its connection worded it, with no URL:
// that of the request may hold a secret, and a redirect names another's.
func errorWords(err error) string {
	words := err.Error()
	var e *a2a.Error
	if errors.As(err, &e) && len(e.Details) > 0 {
		if data, merr := json.Marshal(e.Details); merr == nil {
			words += "\ndetails: " + string(data)
		}
	}
	return cut(urls.ReplaceAllString(words, "[url]"), maxCard)
}

// cardText is what a card says of an agent.
func cardText(card *a2a.AgentCard) string {
	var b strings.Builder
	b.WriteString(card.Description)
	for _, s := range card.Skills {
		fmt.Fprintf(&b, "\nskill %s: %s", s.Name, s.Description)
	}
	return cut(b.String(), maxCard)
}

// briefRunes is the most of a message one line about a task holds.
const briefRunes = 80

// brief is the first line of what an agent says, shortened and quoted; "" for
// none.
func brief(text string) string {
	s := firstLine(text)
	if r := []rune(s); len(r) > briefRunes {
		s = strings.TrimRight(string(r[:briefRunes]), " ") + "…"
	}
	if s == "" {
		return ""
	}
	return strconv.Quote(s)
}

// firstLine is the first line of text that is not blank, which holds no more of
// text than that: a follow keeps it as long as its task.
func firstLine(text string) string {
	for s := range strings.SplitSeq(lineBreaks.Replace(text), "\n") {
		if s = strings.TrimSpace(s); s != "" {
			return strings.Clone(s)
		}
	}
	return ""
}

// cut is s in at most n bytes, cut at a character.
func cut(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n] + " [cut]"
}
