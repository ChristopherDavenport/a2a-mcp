# a2a-mcp

An ordinary MCP server for A2A agents: the package `a2amcp` and the command
`cmd/a2a-mcp`.

## What holds

- One server is one caller. Whoever connects to a set's server shares its
  tasks and events; a harness gives each caller its own set and connection.
  There are no session keys.
- A normal MCP client can use all of it. Nothing may need help from one
  harness.
- It does not depend on agentturn, in code or tests. The names of
  agentturn's extension of A2A that are read are copied as constants.
- No model gives an approval or a sign-in. A decision comes from the
  function the harness gives (`Options.Approve`), and nothing of an approval
  goes through MCP: no question, no `_meta`, no event, no tool.
- What an agent says is data: every result begins with one line of the
  server's own, and the agent's words are on lines marked `  | `.
- An MCP task's id is its follow's `ID()`: the agent's name, the A2A task's
  id and a part of the follow's own, each path-escaped, joined by `/`. A
  server started since reads it back, so its form is not to change. A model
  and an event see the A2A id alone.
- No follow runs for ever without a bound or a way to end it: a task lost,
  reads failing, an agent forgotten, an answer not taken.

## Layout

- `agents.go`: the set of agents, its options and MCP server, and the calls
  to an agent.
- `tools.go`: the four tools.
- `follow.go`: following one stretch of a task by stream, subscribe and
  reads; it is the MCP task, and is found again by its id.
- `approve.go`: asking the harness about a wait and sending what it decides.
- `render.go`: what a model reads.
- `events.go`: the two event types.
- `cmd/a2a-mcp`: the command.

## Checks

`make check` (fmt, tidy-check, vet, staticcheck, govulncheck, race tests)
must pass before any commit. Run it as
`GOWORK=off GOFLAGS=-mod=readonly make check`, which keeps a `go.work` and
your own Go flags out of it. Tests are offline: agents written with a2a-go
served by `httptest`, and an MCP client over in-memory transports.

## Module

`github.com/ChristopherDavenport/a2a-mcp`; Go 1.26 is the floor. Siblings are
used at their published tags: never commit a `replace` directive or a
`go.work`.
