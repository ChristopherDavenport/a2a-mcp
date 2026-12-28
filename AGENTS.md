# a2a-mcp

An ordinary MCP server for A2A agents: the package `a2amcp`, the package
`connect`, which reaches an agent at a URL, and the command `cmd/a2a-mcp`.
The design is `docs/design.md`; read it before changing the shape.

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
  server's own, and the agent's words are on lines marked `  | `. In an MCP
  task's status message, one line, they are quoted.
- An MCP task's id is its follow's `ID()`: the agent's name, the A2A task's
  id and a part of the follow's own, each path-escaped, joined by `/`. A
  server started since reads it back, so its form is not to change. A model
  and an event see the A2A id alone.
- No follow runs for ever without a bound or a way to end it: a task lost,
  reads failing, an agent forgotten, an answer not taken.

## Module

- Module path: `github.com/ChristopherDavenport/a2a-mcp`. Go 1.26.
- One module, no nested modules. The root package is `a2amcp`.
- The module depends on `agenttool` (its `mcpserver`; the tests use its
  `mcpclient` too), `openresponses`, the MCP Go SDK
  (`github.com/modelcontextprotocol/go-sdk`), `a2a-go/v2` and the standard
  library. What those bring is allowed as their requirements and no further:
  `a2a-go` for agents that speak 0.3, `google/uuid`, gRPC, protobuf and
  genproto from `a2a-go`; `google/jsonschema-go`, `segmentio/asm` and
  `segmentio/encoding`, `yosida95/uritemplate/v3` and `golang.org/x` modules
  from the SDK and those. `make deps` enforces it for the packages a build
  uses. agentturn is not among them.
- Siblings are used at their published tags: never commit a `replace`
  directive or a `go.work`.

## Layout

- The root package, `a2amcp`: `agents.go`, the set of agents, its options and
  MCP server, and the calls to an agent; `tools.go`, the four tools;
  `follow.go`, following one stretch of a task by stream, reads and
  subscribe, which is the MCP task and is found again by its id;
  `approve.go`, asking the harness about a wait and sending what it decides;
  `render.go`, what a model reads; `record.go`, what a client's record is
  told beside it; `events.go`, the two event types.
- `connect`: `Dial`, an agent's client and card from its URL. Requests stay at
  the URL's origin, and a token goes over https or loopback alone. It imports
  no other package of the module.
- `cmd/a2a-mcp`: the command, `serve`, `version` and `help`, over `a2amcp`
  and `connect`.
- `docs/design.md`: why it has this shape.

## Conventions

- `make check` must pass before any commit. Run it as
  `GOWORK=off GOFLAGS=-mod=readonly make check`, which keeps a `go.work` and
  your own Go flags out of it.
- Tests are table-driven and offline: agents written with a2a-go served by
  `httptest`, and an MCP client over in-memory transports.
- Changes go under `## Unreleased` in `CHANGELOG.md`, each a line that begins
  `- Added:`, `- Changed:` or `- Fixed:`. The user merges and releases:
  `make release VERSION=vX.Y.Z` is the user's command.
