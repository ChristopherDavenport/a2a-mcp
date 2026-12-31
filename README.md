# a2a-mcp

Use [A2A](https://a2a-protocol.org) agents from any MCP client. It is an
ordinary MCP server with four tools, each of which takes the agent's name, and
two more where a client may make agents of its own. Agents that speak A2A 1.0 or
0.3 work.

Status: before v1.0.0; the API may change.

## The tools

| Tool | What it does |
| --- | --- |
| `agents` | Lists the agents, with each card's description and skills. |
| `agent_send` | `agent`, `input`, and optionally `files`, `context`, `task`, `refers_to`: new work, the answer to a task's question, or more for a task still working. |
| `agent_read` | `agent`, `task`, and optionally `wait`: the task's state, what the agent says and what it made, also after it ended. With `wait` it answers when the task ends or asks something, or after a while (`Options.Wait`). |
| `agent_cancel` | `agent`, `task`: asks the agent to cancel the task. |
| `agent_create` | `name`, `description`, and what the server takes beside them: makes an agent. Only where there is something to make one with (below). |
| `agent_close` | `name`, and optionally `drop_work`: ends an agent that `agent_create` made. |

Work that goes on is an MCP task (`io.modelcontextprotocol/tasks`, protocol
2026-07-28). The `agent_send` returns at once with the task's ids, and the MCP task
ends when the A2A task ends or waits for something, with the answer or the
question. A client that takes no MCP tasks, such as Claude Code 2.1, gets the ids
and uses `agent_read` with `wait`. A call cancelled before the agent named a task has
the task cancelled, if the agent names it soon after.

The result of a call that hands back its MCP task has the line
`The answer follows when the task ends or waits.` That line is stable: a client
may read it, whole, to draw a call that runs on. What else the result says to a
model may change.

`files` is a list of `{"name", "media_type", "data"}`, with `data` as base64:
at most 10 files and 8 MiB in all, which as base64 fits the 16 MiB the MCP Go
SDK takes of one message. Each goes to the agent after the text, whatever the
card says the agent takes. An empty file is refused.

Every result begins with one line naming the agent, the task, its state and
the context. The agent's own words, its card included, are on lines marked
`  | `.

A client that subscribes to MCP events also gets, while the work goes on,
`a2a.message` (what the agent says to its caller) and `a2a.artifact` (an
artifact, from an agent that streams and marks the last chunk). They are
copies, which a client may read before the result or after: the result holds
what they carried, except that an artifact is only named there once the client
has polled artifact events. An artifact is told when the task goes on after it,
which is before the next message or artifact, or after a second. The answer an
agent ends with is so in the result alone. A result holds the last 50 messages,
and says how many it leaves out.

Each event names in `_meta`, under `io.modelcontextprotocol/related-task`, the MCP
task it belongs to.

A result says so when agentturn marks a task that completed as stopped short, or
its answer as cut at its model's output limit. It is an error when there was no
answer.

One server is one caller: everyone on its connections shares its tasks and
events. Give each caller a server of its own.

## Agents a client makes

With `agent_create` a client's model makes an agent for some work, sends to it as
to any other, and ends it with `agent_close`. The command has the two tools when
its config has `kinds`, and a Go harness when it loads such a config or gives a
`Maker`; otherwise neither is there.

- A made agent runs nothing until it is sent something, and sees only what it is
  sent. `agents` lists it with what it is for, whether it works, and its contexts.
- One that is working is not closed: its task is waited for or cancelled first, or
  the close says `drop_work`, which cancels it. An agent that was configured is
  never closed.
- A name closed is free again. An agent made under it is another one: contexts and
  tasks of the old one are refused.
- Every made agent ends with the server.

## The command

```sh
go install github.com/ChristopherDavenport/a2a-mcp/cmd/a2a-mcp@latest
```

```
a2a-mcp serve --config FILE   serve the agents of FILE over MCP on standard input and output
a2a-mcp version               print the version
a2a-mcp help                  print the usage
```

`serve` runs until its client hangs up or on a stop signal (SIGINT, SIGTERM,
SIGQUIT, or SIGHUP unless it was ignored at the start). `version` prints the
version the binary was built at, or `(devel)`. With no command, or a wrong one,
it prints the usage and exits with status 2.

The config is a JSON file:

```json
{
  "agents": {
    "reviewer": { "url": "https://reviewer.example", "token_env": "REVIEWER_TOKEN" }
  }
}
```

The url is the agent's base: its card is read from
`/.well-known/agent-card.json` under the url's path, and where that answers
404, from the url itself. A url whose path ends in `.json` is the card's own. A
query in the url goes with each request for the card. The token is the value of the variable
`token_env` names; it goes in the `Authorization` header. Leave `token_env`
out for an agent without authentication.

Requests go to the url's own scheme, host and port and nowhere else: an
endpoint a card names elsewhere is not used, a card that names none there is
refused, and no redirect to another origin is followed. The url holds no user
or password. With a token it is https, or http to `localhost` or a loopback
address; without one it may be http to any host, and the messages then cross
the network in the clear. A card may hold 1 MiB.

### Kinds: agents started here

`kinds` are what `agent_create` may start: each a program that serves one agent
over A2A on this machine.

```json
{
  "kinds": {
    "coder": {
      "description": "A coding agent for one directory.",
      "command": ["dax", "serve", "--a2a", "--listen", "127.0.0.1:{port}", "--sessions", "{state}/sessions"],
      "url": "http://127.0.0.1:{port}",
      "token_env": "DAX_SERVE_A2A_TOKEN",
      "dirs": ["/home/me/src"],
      "start_seconds": 60
    }
  },
  "state_dir": "/home/me/.local/state/a2a-mcp",
  "max_agents": 8,
  "max_working": 8
}
```

| Field | What it is |
| --- | --- |
| `description` | What a model is told the kind is for. |
| `command` | The program and its arguments, run by no shell. In the arguments `{port}` is a free port, `{state}` a directory of the agent's own, `{workdir}` where it works and `{name}` its name. |
| `url` | Where the program serves its card: loopback, with `{port}` as the port. |
| `token_env` | The variable the program finds its token in: a new random one for each agent, 52 characters. It is required: without a token any process of this machine could talk to the agent. |
| `dirs` | Absolute directories an agent may work in or under. The first is the default. Left out, it is the directory the command was started in. |
| `start_seconds` | How long the program may take until its card can be read; 60 when left out. |

`max_agents` bounds the agents made and not closed, and `max_working` the messages
being worked on, at configured agents too; both are 8 when left out. `max_working`
bounds nothing in a config without `kinds` that does not name it.

A model picks the kind, the name, the instructions and the `workdir`, and nothing
else: which program runs is the config's. A `workdir` is followed through its links
and refused outside `dirs`. That bounds where an agent starts, not what it can
reach: the program runs as you, and keeping it to its directory is its own to do.
An agent at work in `dirs` could put a link in the place of a directory between that
check and the start of the next program.
What it can do is up to its own flags and config. **Nobody approves anything
here**, so a kind has to be allowed what its work needs, or its task ends saying
that it waits.

The program gets the command's environment without the tokens of the configured
agents, and its own token there and nowhere else: not in its arguments, which every
user of the machine can list, and taken out of its log and of what an error
repeats. The `instructions` of `agent_create` go before the first message of each
context, since A2A has no place for them.

An agent ends when it is closed or the command ends: its process group gets SIGTERM
and, 10 seconds later, SIGKILL. When the command itself is killed, Linux sends the
programs SIGTERM; on macOS and the BSDs nothing ends them, and they are left running.
On Windows a program is killed at once, and what it started is left. An agent made
before a restart is not found again.

**`{state}` is kept** when an agent ends, so that what it did can be looked up. It
is `DATE-NAME-NUMBER` in `state_dir`; `agent_close` names it. It holds `log`, what
the program wrote, and whatever the program puts there. One whose start failed is
kept too, for its log. Nothing removes them and nothing bounds their size: delete
those you do not need, while no agent of theirs runs. Without `state_dir` there is
no log and nothing is kept, and a command cannot have `{state}`. For those of more
than 30 days ago:

```sh
find ~/.local/state/a2a-mcp -mindepth 1 -maxdepth 1 -type d -mtime +30 -exec rm -r {} +
```

### Starting it

The command does not start while the card of any agent cannot be read:
serving without that agent would tell a client that asks for one of its tasks
that the task is lost. Nor does it start with a kind whose program or directory is
not there.

An entry for it, as [dax](https://github.com/ChristopherDavenport/dax) writes
one:

```json
{
  "mcp_servers": {
    "a2a": {
      "command": "a2a-mcp serve --config /home/me/agents.json",
      "in": "host",
      "secret_env": ["REVIEWER_TOKEN"]
    }
  }
}
```

dax takes variables that look like credentials out of a server's environment,
so a token's variable is named in `secret_env`. Without a token, `command` is
enough.

## From Go

Package `connect` reaches an agent at its URL as the command does, by the same
rules:

```go
client, card, err := connect.Dial(ctx, "https://reviewer.example", connect.Options{Token: os.Getenv("REVIEWER_TOKEN")})
if err != nil {
	log.Fatal(err)
}
agents := a2amcp.New(a2amcp.Options{})
if err := agents.Add("reviewer", client, card); err != nil {
	log.Fatal(err)
}
server, err := agents.Server()
if err != nil {
	log.Fatal(err)
}
if err := server.Run(ctx, &mcp.StdioTransport{}); err != nil {
	log.Fatal(err)
}
```

`Add` and `Forget` work while the server runs, and the tools do not change.

### From the command's config

Package `command` makes the same set from the same file, so that a harness adds what
no file holds: who approves, what is kept, a limit shared with other sets.

```go
agents, err := command.Load(ctx, "agents.json", a2amcp.Options{Approve: approve}) // approve is yours
if err != nil {
	log.Fatal(err)
}
defer agents.Close(context.Background()) // ends the programs
```

Once `ctx` ends no program is started; those that run end with `Close`. The file's
`max_agents` goes before `Options.MaxMade`, its `max_working` is one more of
`Options.Limits`, and a file with `kinds` is refused beside a `Maker`.

### Making agents

A harness that can start agents of its own way gives a `Maker`, and its model gets `agent_create`
and `agent_close`:

```go
agents := a2amcp.New(a2amcp.Options{
	Maker:  maker,                                                    // yours
	Keep:   func(ctx context.Context, e a2amcp.Entry) error { ... },  // yours
	Limits: []*a2amcp.Limit{a2amcp.NewLimit(8, "max_working")},
})
```

`Make` starts one agent and returns its client and card, with `End` to end it. The
names, which contexts and tasks are the caller's, the limits and the close are this
package's. `Arguments` says what `agent_create` takes: `instructions`, `workdir` and
`kind`, and any of the harness's own. Whether a caller may make an
agent is the harness's to decide, before it passes the call on.

- `Keep` is told of each agent made, before it can be sent to, and of each closed.
  `Restore` gives them back after a restart, each made again at its first message.
  Its contexts can be gone on with. Its tasks of before cannot be read, cancelled or
  followed here, and a call that names one is told so.
  One that cannot be made again is replaced by an `agent_create` of its name, which goes on with its contexts.
- A restored entry with `Given` is an agent the harness gives its caller, one of
  another's say. The list says it was given, it takes none of the `MaxMade` places,
  and the caller cannot close or replace it.
- A `Limit` may be given to several sets, and bounds them together. A task that
  waits for its caller is not counted.
- `Agents.Close` ends every made agent, for a caller that is done. Call it before
  the program ends.

## Approvals and sign-ins

No model can answer an approval or a sign-in, and nothing of one goes through
MCP. To a model, and to any MCP client, the task only waits or works: what is
wanted is in no result, and `agent_send` refuses a message to a task that waits.

A Go harness that embeds the package can decide approvals, for the agents of the
command's config too (package `command`):

```go
agents := a2amcp.New(a2amcp.Options{
	Approve: func(ctx context.Context, a a2amcp.Approval) (a2amcp.Decision, bool) {
		ok, answered := askThePerson(ctx, a) // yours
		return a2amcp.Decision{Approve: ok}, answered
	},
})
```

It is asked once for each call of a wait, with the agent's name and, in the
agent's own words, the task, the call's id, name and arguments and the reason.
The MCP task is working meanwhile and says that it waits; nothing bounds how
long the answer takes, and the function's context ends when the task no longer
waits. Returning false leaves the task waiting and ends the MCP task.
`Decision.By` says who decided, and is for agents known to take it:
agentturn's front/a2a fails the task unless its host lets the caller say
(`WithChosenBy`). `Arguments` is as the agent gave it, and may not be valid
JSON. An agent that replies to a decision by waiting for the same calls again
has refused it: the MCP task ends saying so, and nobody is asked twice.

Only agentturn's escalated calls can be decided this way. A sign-in
(`auth-required`), and any wait with no such calls, ends the MCP task saying
that it waits, as every wait does without `Approve`, the command's included.
It is then settled at the agent, outside this server, or the task is cancelled
with `agent_cancel`; use `agent_read` to see how it went on.

## Which agent a call reached

A result carries, beside its text, a record for a client that keeps one of its
calls: `{url, task, context, relation}`, as JSON under the namespace
`a2a-mcp:reached`, in `_meta` under
`io.github.christopherdavenport.agenttool/record`. `agent_send` has it when the
agent took the message, and `agent_cancel`, with `cancel` in place of
`relation`, when it took the cancel. Every event and every `agent_read` has
one, naming the agent, the task and the context its words are of, and an agent's
refusal one with the `url`, and the `task` when it is known to be that agent's. A
result or an event that gives an agent's words has the `origins` the agent sent
with them. No model reads `_meta`. `Reached` documents it.

A Go host that connects with agenttool's `mcpclient` asks for the record, or
gets none, of a result, a task's end or an event:

```go
remote, err := mcpclient.Connect(ctx, transport, mcpclient.WithTasks(), mcpclient.WithRecords(a2amcp.ReachedNS))
```

Ask only a server you know to be this one: a record is the server's word, and any
server may send one of any namespace.

## After a restart

A client that kept an MCP task's id finds the task again from a server that
started since: work still going on is followed again, with an approval it waits
for asked about anew, and work that has ended or asks a question is given as
`agent_read` shows it. Add the agents under the same names before the client asks.
An id is unknown when its agent is not added, or no longer knows the task. An
agent that cannot be reached is not one that lost the task: it is looked for
until `Options.LostAfter`. A task of an agent the caller made is not found again. The id of an earlier stretch of a task, before a
question was answered, shows the work as it is now. An agent that works on an
answer without saying so in the task's status still shows the question, and is
found waiting on it. Without the id, `agent_read` shows the task.
`SplitTaskID` gives the agent's name and the A2A task's id of an MCP task's id.

## Not there yet

- A file in a message by its URL. Files in an answer come back as MCP content.
- Giving an approval from the command, or over MCP.
- An agent the command made, after a restart of it.
- Push notifications.
