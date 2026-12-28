# a2a-mcp

Use [A2A](https://a2a-protocol.org) agents from any MCP client. It is an
ordinary MCP server with four tools, each of which takes the agent's name.
Agents that speak A2A 1.0 or 0.3 work.

Status: before v1.0.0; the API may change.

## The tools

| Tool | What it does |
| --- | --- |
| `agents` | Lists the agents, with each card's description and skills. |
| `agent_send` | `agent`, `input`, and optionally `files`, `context`, `task`, `refers_to`: new work, the answer to a task's question, or more for a task still working. |
| `agent_read` | `agent`, `task`: the task's state, what the agent says and what it made, also after it ended. |
| `agent_cancel` | `agent`, `task`: asks the agent to cancel the task. |

Work that goes on is an MCP task (`io.modelcontextprotocol/tasks`, protocol
2026-07-28). The `agent_send` returns at once with the task's ids, and the MCP task
ends when the A2A task ends or waits for something, with the answer or the
question. A client that takes no MCP tasks gets the ids and uses `agent_read`. A
call cancelled before the agent named a task has the task cancelled, if the
agent names it soon after.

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

A result says so when agentturn marks a task that completed as stopped short, or
its answer as cut at its model's output limit. It is an error when there was no
answer.

One server is one caller: everyone on its connections shares its tasks and
events. Give each caller a server of its own.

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

The command does not start while the card of any agent cannot be read:
serving without that agent would tell a client that asks for one of its tasks
that the task is lost.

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

## Approvals and sign-ins

No model can answer an approval or a sign-in, and nothing of one goes through
MCP. To a model, and to any MCP client, the task only waits or works: what is
wanted is in no result, and `agent_send` refuses a message to a task that waits.

A Go harness that embeds the package can decide approvals:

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
until `Options.LostAfter`. The id of an earlier stretch of a task, before a
question was answered, shows the work as it is now. An agent that works on an
answer without saying so in the task's status still shows the question, and is
found waiting on it. Without the id, `agent_read` shows the task.
`SplitTaskID` gives the agent's name and the A2A task's id of an MCP task's id.

## Not there yet

- A file in a message by its URL. Files in an answer come back as MCP content.
- Giving an approval from the command, or over MCP.
- Push notifications.
