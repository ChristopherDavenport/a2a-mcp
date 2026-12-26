# a2a-mcp

Use [A2A](https://a2a-protocol.org) agents from any MCP client. It is an
ordinary MCP server with four tools, each of which takes the agent's name.
Agents that speak A2A 1.0 or 0.3 work.

Status: a prototype; nothing is released.

## The tools

| Tool | What it does |
| --- | --- |
| `agents` | Lists the agents, with each card's description and skills. |
| `send` | `agent`, `input`, and optionally `context`, `task`, `refers_to`: new work, the answer to a task's question, or more for a task still working. |
| `read` | `agent`, `task`: the task's state, what the agent says and what it made, also after it ended. |
| `cancel` | `agent`, `task`: asks the agent to cancel the task. |

Work that goes on is an MCP task (`io.modelcontextprotocol/tasks`, protocol
2026-07-28). The `send` returns at once with the task's ids, and the MCP task
ends when the A2A task ends or waits for something, with the answer or the
question. A client that takes no MCP tasks gets the ids and uses `read`.

Every result begins with one line naming the agent, the task, its state and
the context. The agent's own words, its card included, are on lines marked
`  | `.

A client that subscribes to MCP events also gets, while the work goes on,
`a2a.message` (what the agent says to its caller) and `a2a.artifact` (an
artifact, from an agent that streams and marks the last chunk). They are
early copies: the result holds what they carried, except that an artifact
is only named there once the client has polled artifact events.

One server is one caller: everyone on its connections shares its tasks and
events. Give each caller a server of its own.

## The command

Build it with `go build ./cmd/a2a-mcp`. It serves over stdio the agents of a
JSON file:

```json
{
  "agents": {
    "reviewer": { "url": "https://reviewer.example", "token_env": "REVIEWER_TOKEN" }
  }
}
```

An agent's card is read from `/.well-known/agent-card.json` when the url has
no path, else from the url itself. The token is the value of the variable
`token_env` names; it goes in the `Authorization` header to the url's own
scheme and host and nowhere else. Leave `token_env` out for an agent without
authentication.

An entry for it, as [dax](https://github.com/ChristopherDavenport/dax) writes
one:

```json
{
  "mcp_servers": {
    "a2a": {
      "command": "a2a-mcp /home/me/agents.json",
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

```go
card, err := agentcard.DefaultResolver.Resolve(ctx, "https://reviewer.example")
if err != nil {
	log.Fatal(err)
}
client, err := a2aclient.NewFromCard(ctx, card)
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

When an agent asks to be allowed something, or for a sign-in (A2A's
`auth-required`, or the `input-required` of agentturn's escalated calls), the
task waits. The result says only that it waits: what is wanted is not shown to
the model, and `send` refuses a message to the task. No model can answer it.

This server has no way for a person to answer it either. It is settled at the
agent, outside this server, or the task is cancelled with `cancel`. The MCP
task has ended by then, so use `read` to see how the task went on.

## Not there yet

- Files in a message. Files in an answer come back as MCP content.
- Following a task again after the server restarts. `read` finds it; `send`
  follows it again only if the agent takes a message while it works, which
  an agent served by a2a-go's own handler does not. MCP tasks end with the
  process.
- Giving an approval.
- Push notifications.
